//! Contract §2.2-§2.4 and §3 driven through the real JSON-RPC dispatcher.
//!
//! The backend seam is scripted: the watchdog surface must behave the same whether the health
//! numbers come from a kernel probe or from a deterministic script, so these tests never depend on
//! how much CPU a real child happened to burn.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use dsh_win_jobd::backend::{Backend, LogGuard, LogSignal, SpawnedChild, SpawnSpec};
use dsh_win_jobd::dispatch::{decode_response_frame, process_frame, ConnectionState};
use dsh_win_jobd::session::{Session, SessionConfig, TimingConfig};
use dsh_win_jobd::watchdog::SILENT_RENEW_LIMIT;
use dsh_win_jobd::unix_ms_now;
use jobd_proto::{HealthSample, IoCounters, JobState};
use win_ffi::job::JobObject;
use win_ffi::process::ProcessIdentity;
use win_ffi::sys::OwnedHandle;

// --------------------------------------------------------------- scaffolding ----

/// A backend whose health numbers are scripted, and whose stdin is a real anonymous pipe.
struct ScriptedBackend {
    /// CPU milliseconds the tree appears to burn per sample.
    cpu_step_ms: AtomicU64,
    /// Bytes the tree appears to read per sample.
    io_step_bytes: AtomicU64,
    /// Value reported for the console echo probe.
    echo_disabled: bool,
    /// Samples taken so far, so the scripted counters advance monotonically.
    samples: AtomicU64,
    /// Log sink signal sender, handed over by `start_log`.
    sink: Mutex<Option<mpsc::Sender<LogSignal>>>,
    /// Write end of the job stdin pipe, handed over by `spawn`.
    stdin: Mutex<Option<OwnedHandle>>,
}

impl ScriptedBackend {
    fn new(cpu_step_ms: u64, echo_disabled: bool) -> Arc<Self> {
        Arc::new(Self {
            cpu_step_ms: AtomicU64::new(cpu_step_ms),
            io_step_bytes: AtomicU64::new(0),
            echo_disabled,
            samples: AtomicU64::new(0),
            sink: Mutex::new(None),
            stdin: Mutex::new(None),
        })
    }

    fn log_sender(&self) -> mpsc::Sender<LogSignal> {
        self.sink
            .lock()
            .expect("sink lock")
            .clone()
            .expect("the job log sink registered")
    }

    fn set_stdin(&self, write_end: OwnedHandle) {
        *self.stdin.lock().expect("stdin lock") = Some(write_end);
    }
}

impl Backend for ScriptedBackend {
    fn spawn(&self, _spec: SpawnSpec, job: JobObject) -> Result<SpawnedChild, String> {
        let stdin = self.stdin.lock().expect("stdin lock").take();
        Ok(SpawnedChild {
            // 0 keeps the teardown ladder from signalling a real process group in tests.
            pid: 0,
            identity: ProcessIdentity {
                pid: 0,
                process_seq: 1,
                creation_time_100ns: 1,
            },
            job,
            // A scripted job has no real process, so no handle can be handed over.
            process: None,
            stdout: None,
            stderr: None,
            conpty_input: stdin,
            conpty_console: None,
        })
    }

    fn start_log(
        &self,
        _child: &mut SpawnedChild,
        log_path: &Path,
        _cap: u64,
        signals: mpsc::Sender<LogSignal>,
    ) -> Result<LogGuard, String> {
        std::fs::write(log_path, b"").map_err(|error| error.to_string())?;
        *self.sink.lock().expect("sink lock") = Some(signals);
        Ok(LogGuard::new(()))
    }

    fn sample(&self, _job: &JobObject, _root_pid: u32, now_ms: i64) -> HealthSample {
        let index = self.samples.fetch_add(1, Ordering::SeqCst) + 1;
        let cpu_ms = index * self.cpu_step_ms.load(Ordering::SeqCst);
        let io_bytes = index * self.io_step_bytes.load(Ordering::SeqCst);
        HealthSample {
            state: JobState::Working,
            active_processes: 1,
            cpu_time_100ns: cpu_ms.saturating_mul(10_000),
            io: IoCounters {
                read_bytes: io_bytes,
                ..IoCounters::default()
            },
            root_handle_count: Some(12),
            listening_ports: Vec::new(),
            wct_cycle: None,
            echo_input_disabled: Some(self.echo_disabled),
            drain3_novelty: None,
            sampled_at_ms: now_ms,
        }
    }

    fn close_conpty(&self, console: win_ffi::conpty::PseudoConsole) {
        drop(console);
    }
}

/// One decoded JSON-RPC outcome.
enum Rpc {
    Ok(Value),
    Error {
        code: i32,
        message: String,
        data: Option<Value>,
    },
}

fn rpc(session: &Arc<Session>, method: &str, params: Value) -> Rpc {
    let request = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    let frame = request.to_string().into_bytes();
    let mut state = ConnectionState { handshaken: true };
    let (reply, _close) = process_frame(&frame, session, "00", &mut state);
    let response = decode_response_frame(&reply).expect("decodable reply frame");
    match response.error {
        Some(error) => Rpc::Error {
            code: error.code,
            message: error.message,
            data: error.data,
        },
        None => Rpc::Ok(response.result.unwrap_or(Value::Null)),
    }
}

fn ok(rpc: Rpc) -> Value {
    match rpc {
        Rpc::Ok(value) => value,
        Rpc::Error { code, message, data } => {
            panic!("expected success, got {code} {message} {data:?}")
        }
    }
}

fn error(rpc: Rpc) -> (i32, String, Option<Value>) {
    match rpc {
        Rpc::Error { code, message, data } => (code, message, data),
        Rpc::Ok(value) => panic!("expected an error, got {value}"),
    }
}

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn scratch(tag: &str) -> PathBuf {
    let unique = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "dsh-sidecar-w2-{tag}-{}-{unique}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("scratch dir");
    dir
}

fn session(
    dir: &Path,
    backend: Arc<ScriptedBackend>,
    probe_interval_ms: u64,
    lease_ms: u64,
) -> Arc<Session> {
    let cfg = SessionConfig {
        state_dir: dir.to_path_buf(),
        pipe_name: "\\\\.\\pipe\\dsh-jobd-test-w2".to_string(),
        token_hex: "ab".repeat(32),
        pid: std::process::id(),
        user_hash: "deadbeef".to_string(),
        stop_budget_ms: 2_000,
    };
    Session::start(
        cfg,
        backend,
        TimingConfig {
            probe_interval_ms,
            lease_ms,
            // These tests exercise the pre-grace supervision rules; the startup grace is covered
            // end-to-end in tests/supervision.rs.
            startup_grace_ms: 0,
            sample_memory: false,
        },
    )
    .expect("session")
}

fn start_job(session: &Arc<Session>, dir: &Path) -> String {
    let result = ok(rpc(
        session,
        "start_job",
        json!({
            "session_id": "s1",
            "command": "scripted worker",
            "cwd": dir.to_string_lossy(),
            "mode": "pipe",
            "log_path": dir.join("job.log").to_string_lossy(),
            "output_bytes_cap": 1_048_576
        }),
    ));
    result["job_id"].as_str().expect("job id").to_string()
}

fn row(session: &Arc<Session>, job_id: &str) -> dsh_win_jobd::JobRow {
    session
        .registry()
        .get_job(job_id)
        .expect("select")
        .expect("row")
}

fn wait_until(budget: Duration, condition: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + budget;
    loop {
        if condition() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn events(session: &Arc<Session>) -> Vec<Value> {
    let result = ok(rpc(
        session,
        "attach_events",
        json!({"since_seq": 0, "limit": 1000}),
    ));
    result["events"].as_array().cloned().unwrap_or_default()
}

fn event_of_kind(session: &Arc<Session>, kind: &str) -> Option<Value> {
    events(session)
        .into_iter()
        .find(|event| event["kind"] == json!(kind))
}

fn append_line(path: &Path, line: &[u8]) {
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(path)
        .expect("open log");
    file.write_all(line).expect("append log");
    file.flush().expect("flush log");
}

// ------------------------------------------------------------------- §3 ----

#[test]
fn progress_windows_auto_renew_the_lease_and_bump_the_token() {
    let dir = scratch("renew");
    // Wave 4: output progress means new log bytes, not CPU/IO. A writer appends a fresh line
    // every 20 ms, so every 100 ms probe window sees stdout_delta_bytes > 0.
    let backend = ScriptedBackend::new(0, false);
    let session = session(&dir, Arc::clone(&backend), 100, 400);
    let job_id = start_job(&session, &dir);
    let log_path = dir.join("job.log");
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let stop = Arc::clone(&stop);
        let log_path = log_path.clone();
        std::thread::spawn(move || {
            let mut line = 0u32;
            while !stop.load(Ordering::SeqCst) {
                // Alphabetic words only: the Drain3 novelty tracker collapses digits, so lines
                // that differ only by a number would read as repetitive spam (a livelock).
                let mut word = String::new();
                let mut value = line;
                loop {
                    word.push((b'a' + (value % 26) as u8) as char);
                    value /= 26;
                    if value == 0 {
                        break;
                    }
                }
                append_line(&log_path, format!("progress {word}\n").as_bytes());
                line += 1;
                std::thread::sleep(Duration::from_millis(20));
            }
        })
    };

    let grew = wait_until(Duration::from_secs(4), || {
        row(&session, &job_id).fencing_token >= 4
    });
    let current = row(&session, &job_id);
    println!(
        "auto-renew: fencing_token={} silent_windows={:?} lease_ms=400 probe_ms=100",
        current.fencing_token,
        session.probe().expect("probe").silent_windows(&job_id)
    );
    assert!(
        grew,
        "fencing token stopped at {} after auto-renew windows",
        current.fencing_token
    );
    assert_eq!(current.state, JobState::Working);
    assert!(current.lease_expires_at_ms > unix_ms_now() - 2_000);
    assert!(
        event_of_kind(&session, "auto_renewed").is_some(),
        "auto renew must be recorded as an event"
    );
    // Five more windows: every one of them proves CPU progress, so every one must renew.
    std::thread::sleep(Duration::from_millis(500));
    let later = row(&session, &job_id);
    println!(
        "auto-renew over 500 ms: fencing_token {} -> {}, state {:?}",
        current.fencing_token,
        later.fencing_token,
        later.state
    );
    assert!(
        later.fencing_token > current.fencing_token,
        "a job producing new log bytes must keep renewing"
    );
    let probe = session.probe().expect("probe loop");
    assert_eq!(probe.silent_windows(&job_id), Some(0));
    assert_eq!(probe.busy_no_output_windows(&job_id), Some(0));
    assert_eq!(probe.output_progress_seen(&job_id), Some(true));
    assert_eq!(probe.interval_ms(), 100);

    let health: Value = serde_json::from_str(
        current
            .health_json
            .as_deref()
            .expect("health_json persisted"),
    )
    .expect("health json");
    for key in [
        "sampled_at_ms",
        "cpu_delta_ms",
        "io_read_bytes_delta",
        "io_write_bytes_delta",
        "handle_count",
        "listening_ports",
        "stdout_delta_bytes",
        "console_echo_disabled",
        "drain3_livelock",
        "wct_is_cycle",
        "silent_windows",
        "output_progress",
        "resource_activity",
        "busy_no_output_windows",
        "grace_active",
        "grace_expires_at_ms",
        "has_progress_contract",
        "contract_satisfied",
        "wct_scanned_threads",
        "wct_total_threads",
        "wct_cursor",
    ] {
        assert!(health.get(key).is_some(), "health_json is missing {key}: {health}");
    }
    assert_eq!(health["output_progress"], json!(true), "{health}");
    assert_eq!(health["contract_satisfied"], json!(false), "{health}");
    assert_eq!(health["has_progress_contract"], json!(false), "{health}");
    assert_eq!(health["grace_active"], json!(false), "{health}");
    assert!(
        health.get("memory").is_none(),
        "memory must stay off the default periodic path: {health}"
    );

    stop.store(true, Ordering::SeqCst);
    let _ = writer.join();
    session.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn silent_windows_escalate_to_suspected_stall_with_an_event() {
    let dir = scratch("escalate");
    let backend = ScriptedBackend::new(0, false);
    let session = session(&dir, Arc::clone(&backend), 100, 200);
    let job_id = start_job(&session, &dir);

    let escalated = wait_until(Duration::from_secs(4), || {
        row(&session, &job_id).state == JobState::SuspectedStall
    });
    let stalled = row(&session, &job_id);
    assert!(escalated, "state: {:?}", stalled.state);
    assert!(
        !stalled.state.is_terminal(),
        "a stall must never terminate the tree (R8)"
    );

    // The lease watchdog may be the one that flips the state; the probe then owes the evidence
    // event on its next window, so wait for it instead of assuming it is already there.
    assert!(
        wait_until(Duration::from_secs(2), || event_of_kind(
            &session,
            "watchdog_escalation"
        )
        .is_some()),
        "no watchdog_escalation event for {job_id}"
    );
    let event = event_of_kind(&session, "watchdog_escalation").expect("escalation event");
    assert_eq!(event["job_id"], json!(job_id));
    let payload: Value = serde_json::from_str(
        event["payload_json"].as_str().expect("payload text"),
    )
    .expect("payload json");
    assert_eq!(payload["job_id"], json!(job_id));
    assert!(
        payload["health"]["silent_windows"].as_u64().unwrap_or(0) >= 2,
        "payload: {payload}"
    );
    assert!(
        payload["tail_excerpt"].is_string(),
        "an escalation must carry the log tail: {payload}"
    );
    assert!(
        payload["reason"]
            .as_str()
            .unwrap_or_default()
            .contains("silent")
        || payload["reason"].as_str().unwrap_or_default().contains("livelock"),
        "payload: {payload}"
    );

    session.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}


/// Contract G8 analogue: repetitive output is not progress. The spam keeps `stdout_delta_bytes`
/// positive, yet the Drain3 window proves the job repeats itself, so no lease is renewed and the
/// watchdog escalates instead of killing (R8).
#[test]
fn repetitive_spam_escalates_as_a_livelock_and_stops_renewing_the_lease() {
    let dir = scratch("livelock");
    let backend = ScriptedBackend::new(0, false);
    let session = session(&dir, Arc::clone(&backend), 100, 200);
    let job_id = start_job(&session, &dir);
    let log_path = dir.join("job.log");

    let spam_path = log_path.clone();
    let spam = std::thread::spawn(move || {
        for _ in 0..400 {
            append_line(&spam_path, b"ERROR boom at 127.0.0.1:80 retry=7\n");
            std::thread::sleep(Duration::from_millis(20));
        }
    });

    let escalated = wait_until(Duration::from_secs(6), || {
        row(&session, &job_id).state == JobState::SuspectedStall
    });
    let stalled = row(&session, &job_id);
    assert!(escalated, "state: {:?}", stalled.state);
    let event = event_of_kind(&session, "watchdog_escalation").expect("escalation event");
    let payload: Value =
        serde_json::from_str(event["payload_json"].as_str().expect("payload text")).expect("json");
    assert_eq!(payload["reason"], json!("drain3_livelock"), "{payload}");
    assert_eq!(payload["health"]["drain3_livelock"], json!(true), "{payload}");
    assert_eq!(payload["health"]["wct_is_cycle"], json!(false), "{payload}");

    // While the spam continues, a livelocked window must not renew the lease any more.
    let token_before = stalled.fencing_token;
    std::thread::sleep(Duration::from_millis(400));
    let after = row(&session, &job_id);
    assert_eq!(
        after.fencing_token, token_before,
        "a livelocked window must not bump the fencing token"
    );
    assert_eq!(after.state, JobState::SuspectedStall);
    spam.join().ok();

    session.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}


/// G6 analogue: an alive job that produces nothing still keeps its lease through the bounded
/// liveness heartbeat, and the token therefore advances without pretending work happened.
#[test]
fn an_idle_live_job_heartbeats_its_lease_up_to_the_budget() {
    let dir = scratch("heartbeat");
    let backend = ScriptedBackend::new(0, false);
    let session = session(&dir, Arc::clone(&backend), 100, 200);
    let job_id = start_job(&session, &dir);

    let budget = ok(rpc(&session, "list_jobs", json!({})))["jobs"][0]["fencing_token"]
        .as_u64()
        .unwrap_or(1);
    assert_eq!(budget, 1, "the job starts on its first token");
    let advanced = wait_until(Duration::from_secs(3), || {
        row(&session, &job_id).fencing_token >= 1 + SILENT_RENEW_LIMIT as u64
    });
    let current = row(&session, &job_id);
    assert!(
        advanced,
        "a live idle job must spend its heartbeat budget, token stopped at {}",
        current.fencing_token
    );
    let heartbeats = events(&session)
        .into_iter()
        .filter(|event| event["kind"] == json!("auto_renewed"))
        .filter(|event| {
            event["payload_json"]
                .as_str()
                .map(|text| text.contains("liveness_heartbeat"))
                .unwrap_or(false)
        })
        .count();
    assert_eq!(
        heartbeats, SILENT_RENEW_LIMIT as usize,
        "the budget must be spent exactly once per silence epoch"
    );
    session.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

/// G7 analogue: one `watchdog_escalation` per stall, never a stream of duplicates.
#[test]
fn a_stall_emits_the_escalation_event_exactly_once() {
    let dir = scratch("escalate-once");
    let backend = ScriptedBackend::new(0, false);
    let session = session(&dir, Arc::clone(&backend), 100, 200);
    let job_id = start_job(&session, &dir);
    assert!(wait_until(Duration::from_secs(4), || {
        row(&session, &job_id).state == JobState::SuspectedStall
    }));
    assert!(wait_until(Duration::from_secs(2), || event_of_kind(
        &session,
        "watchdog_escalation"
    )
    .is_some()));
    // Several more windows pass in the stalled state; the evidence event must stay single.
    std::thread::sleep(Duration::from_millis(500));
    let count = events(&session)
        .into_iter()
        .filter(|event| event["kind"] == json!("watchdog_escalation"))
        .count();
    assert_eq!(count, 1, "escalation events: {count}");
    session.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

// ----------------------------------------------------------------- §2.2 ----

#[test]
fn a_stale_verdict_is_rejected_with_the_current_token_and_state() {
    let dir = scratch("stale");
    let backend = ScriptedBackend::new(0, false);
    let session = session(&dir, Arc::clone(&backend), 600_000, 15_000);
    let job_id = start_job(&session, &dir);
    let before = row(&session, &job_id);

    let (code, message, data) = error(rpc(
        &session,
        "apply_watchdog_verdict",
        json!({
            "job_id": job_id,
            "expected_fencing_token": before.fencing_token + 7,
            "verdict": "RENEW_LEASE",
            "reason": "stale reviewer"
        }),
    ));
    assert_eq!(code, -32009);
    assert_eq!(message, "ERR_STALE_FENCING_TOKEN");
    let data = data.expect("stale payload");
    assert_eq!(data["current_fencing_token"], json!(before.fencing_token));
    assert_eq!(data["state"], json!(JobState::Working.as_str()));

    let after = row(&session, &job_id);
    assert_eq!(after, before, "a stale verdict must not touch the row");
    session.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn renew_lease_extends_the_lease_and_recovers_suspected_stall() {
    let dir = scratch("verdict-renew");
    let backend = ScriptedBackend::new(0, false);
    let session = session(&dir, Arc::clone(&backend), 100, 200);
    let job_id = start_job(&session, &dir);
    assert!(wait_until(Duration::from_secs(4), || {
        row(&session, &job_id).state == JobState::SuspectedStall
    }));

    let stalled = row(&session, &job_id);
    let result = ok(rpc(
        &session,
        "apply_watchdog_verdict",
        json!({
            "job_id": job_id,
            "expected_fencing_token": stalled.fencing_token,
            "verdict": "RENEW_LEASE",
            "extend_ms": 900,
            "reason": "reviewer saw progress in the tail"
        }),
    ));
    assert_eq!(result["verdict"], json!("RENEW_LEASE"));
    assert_eq!(result["state"], json!("working"));
    assert_eq!(result["fencing_token"], json!(stalled.fencing_token + 1));
    let deadline = result["lease_expires_at_ms"].as_i64().expect("lease deadline");
    assert!(deadline > stalled.lease_expires_at_ms, "{deadline}");

    let renewed = row(&session, &job_id);
    assert_eq!(renewed.state, JobState::Working);
    assert_eq!(renewed.fencing_token, stalled.fencing_token + 1);
    assert_eq!(renewed.lease_expires_at_ms, deadline);
    session.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn terminate_and_postmortem_marks_the_job_and_persists_a_receipt() {
    let dir = scratch("terminate");
    let backend = ScriptedBackend::new(0, false);
    let session = session(&dir, Arc::clone(&backend), 100, 200);
    let job_id = start_job(&session, &dir);
    assert!(wait_until(Duration::from_secs(4), || {
        row(&session, &job_id).state == JobState::SuspectedStall
    }));
    let stalled = row(&session, &job_id);

    let result = ok(rpc(
        &session,
        "apply_watchdog_verdict",
        json!({
            "job_id": job_id,
            "expected_fencing_token": stalled.fencing_token,
            "verdict": "TERMINATE_AND_POSTMORTEM",
            "reason": "two silent windows past the lease"
        }),
    ));
    assert_eq!(result["verdict"], json!("TERMINATE_AND_POSTMORTEM"));
    assert_eq!(result["stopped"], json!(true));
    assert_eq!(result["failure_class"], json!("watchdog_terminated"));
    assert_eq!(result["state"], json!("cancelled"));

    let settled = row(&session, &job_id);
    assert_eq!(settled.state, JobState::Cancelled);
    assert!(settled.settled_at_ms.is_some());
    assert_eq!(settled.failure_class.as_deref(), Some("watchdog_terminated"));
    let receipt_path = settled.incident_receipt_path.expect("receipt path on the row");
    let receipt: Value = serde_json::from_slice(
        &std::fs::read(&receipt_path).expect("postmortem receipt readable"),
    )
    .expect("receipt json");
    assert_eq!(receipt["verdict"], json!("TERMINATE_AND_POSTMORTEM"));
    assert_eq!(receipt["failure_class"], json!("watchdog_terminated"));
    assert_eq!(receipt["job_id"], json!(job_id));
    assert!(
        receipt["stages"].as_array().map(|stages| !stages.is_empty()) == Some(true),
        "receipt: {receipt}"
    );
    assert!(
        receipt["active_processes_after"].as_u64() == Some(0),
        "receipt: {receipt}"
    );

    // The stop bumped the token, so the same verdict replayed must be refused.
    let (code, _, _) = error(rpc(
        &session,
        "apply_watchdog_verdict",
        json!({
            "job_id": job_id,
            "expected_fencing_token": stalled.fencing_token,
            "verdict": "TERMINATE_AND_POSTMORTEM",
            "reason": "replay"
        }),
    ));
    assert_eq!(code, -32009);
    session.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn escalate_input_required_persists_the_excerpt_and_the_event() {
    let dir = scratch("input");
    let backend = ScriptedBackend::new(0, false);
    let session = session(&dir, Arc::clone(&backend), 600_000, 15_000);
    let job_id = start_job(&session, &dir);
    let before = row(&session, &job_id);

    let result = ok(rpc(
        &session,
        "apply_watchdog_verdict",
        json!({
            "job_id": job_id,
            "expected_fencing_token": before.fencing_token,
            "verdict": "ESCALATE_INPUT_REQUIRED",
            "prompt_excerpt": "Password:",
            "reason": "console echo disabled while idle"
        }),
    ));
    assert_eq!(result["state"], json!("input_required"));
    let escalated = row(&session, &job_id);
    assert_eq!(escalated.state, JobState::InputRequired);
    assert_eq!(escalated.input_prompt_excerpt.as_deref(), Some("Password:"));
    assert_eq!(escalated.fencing_token, before.fencing_token + 1);
    assert!(event_of_kind(&session, "input_required").is_some());
    session.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

// ----------------------------------------------------------------- §2.1 ----

#[test]
fn write_stdin_reaches_the_pipe_and_returns_the_job_to_working() {
    let dir = scratch("stdin");
    let (read_end, write_end) = win_ffi::pipe::create_pipe(4_096, false).expect("pipe pair");
    let backend = ScriptedBackend::new(0, false);
    backend.set_stdin(write_end);
    let session = session(&dir, Arc::clone(&backend), 600_000, 15_000);
    let job_id = start_job(&session, &dir);
    let before = row(&session, &job_id);
    ok(rpc(
        &session,
        "apply_watchdog_verdict",
        json!({
            "job_id": job_id,
            "expected_fencing_token": before.fencing_token,
            "verdict": "ESCALATE_INPUT_REQUIRED",
            "prompt_excerpt": "Password:",
            "reason": "echo disabled"
        }),
    ));
    let waiting = row(&session, &job_id);

    let result = ok(rpc(
        &session,
        "write_stdin",
        json!({
            "job_id": job_id,
            "data_b64": "aGkK",
            "expected_fencing_token": waiting.fencing_token
        }),
    ));
    assert_eq!(result["bytes_written"], json!(3));
    assert_eq!(result["state"], json!("working"));
    assert_eq!(result["fencing_token"], json!(waiting.fencing_token + 1));

    let mut buffer = [0u8; 8];
    let read = win_ffi::pipe::read(read_end.handle(), &mut buffer, None).expect("read stdin pipe");
    match read {
        win_ffi::pipe::IoStatus::Complete(count) => {
            assert_eq!(&buffer[..count], b"hi\n");
        }
        other => panic!("unexpected pipe read: {other:?}"),
    }

    let answered = row(&session, &job_id);
    assert_eq!(answered.state, JobState::Working);
    assert_eq!(answered.input_prompt_excerpt, None);
    session.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn write_stdin_without_a_stdin_pipe_is_an_invalid_state() {
    let dir = scratch("stdin-missing");
    let backend = ScriptedBackend::new(0, false);
    let session = session(&dir, Arc::clone(&backend), 600_000, 15_000);
    let job_id = start_job(&session, &dir);
    let (code, message, data) = error(rpc(
        &session,
        "write_stdin",
        json!({"job_id": job_id, "data_b64": "aGk="}),
    ));
    assert_eq!(code, -32004);
    assert_eq!(message, "ERR_INVALID_STATE");
    // L9: the refusal names the mode (pipe jobs are spawned with stdin at EOF) instead of claiming
    // a pipe vanished, which is what the pre-fix message said for every default-mode job.
    let detail = data
        .as_ref()
        .and_then(|value| value.get("detail"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    assert!(detail.contains("pipe mode"), "{detail}");
    assert!(detail.contains("ConPTY"), "{detail}");
    session.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn write_stdin_on_a_quota_hit_job_reports_the_output_quota_code() {
    // L3: the cap hit has its own code (contract §3). The log monitor force-stops the job with
    // `failure_class = "quota"`, so this call can only be refused for that reason; reporting it
    // keeps the visible cause from collapsing into a generic ERR_INVALID_STATE.
    let dir = scratch("stdin-quota");
    let backend = ScriptedBackend::new(0, false);
    let session = session(&dir, Arc::clone(&backend), 600_000, 15_000);
    let job_id = start_job(&session, &dir);
    let before = row(&session, &job_id);
    session
        .registry()
        .record_output(
            &job_id,
            before.output_bytes_cap,
            false,
            dsh_win_jobd::unix_ms_now(),
        )
        .expect("record output");
    // What `LogSignal::Quota` does before it signals: the row records the cause.
    session
        .registry()
        .apply(dsh_win_jobd::registry::Transition {
            job_id: job_id.clone(),
            expected_fencing_token: None,
            bump_fencing_token: true,
            state: JobState::Stopping,
            exit_code: None,
            failure_class: Some("quota".to_string()),
            incident_receipt_path: None,
            settle: false,
            event_kind: "stopping".to_string(),
            event_payload_json: "{}".to_string(),
            now_ms: dsh_win_jobd::unix_ms_now(),
            allow_terminal: false,
        })
        .expect("quota stop claim");

    let (code, message, _) = error(rpc(
        &session,
        "write_stdin",
        json!({"job_id": job_id, "data_b64": "aGk="}),
    ));
    assert_eq!(code, -32005, "the cap hit is reported as ERR_OUTPUT_QUOTA");
    assert_eq!(message, "ERR_OUTPUT_QUOTA");
    session.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn write_stdin_on_a_job_that_filled_its_cap_and_finished_is_not_a_quota_hit() {
    // B4: the byte counter is not evidence on its own. A job may write exactly `cap` bytes and
    // exit zero; answering -32005 there invents a quota stop the sidecar never performed.
    let dir = scratch("stdin-cap-exact");
    let backend = ScriptedBackend::new(0, false);
    let session = session(&dir, Arc::clone(&backend), 600_000, 15_000);
    let job_id = start_job(&session, &dir);
    let cap = row(&session, &job_id).output_bytes_cap;
    session
        .registry()
        .record_output(&job_id, cap, false, dsh_win_jobd::unix_ms_now())
        .expect("record output");
    session
        .registry()
        .apply(dsh_win_jobd::registry::Transition {
            job_id: job_id.clone(),
            expected_fencing_token: None,
            bump_fencing_token: true,
            state: JobState::Completed,
            exit_code: Some(0),
            failure_class: None,
            incident_receipt_path: None,
            settle: true,
            event_kind: "settled".to_string(),
            event_payload_json: "{\"state\":\"completed\",\"exit_code\":0}".to_string(),
            now_ms: dsh_win_jobd::unix_ms_now(),
            allow_terminal: false,
        })
        .expect("natural settlement");
    assert_eq!(
        row(&session, &job_id).output_bytes_written,
        cap,
        "the counter really is at the cap"
    );

    let (code, message, _) = error(rpc(
        &session,
        "write_stdin",
        json!({"job_id": job_id, "data_b64": "aGk="}),
    ));
    assert_eq!(code, -32004, "a completed job is an invalid state, not a quota hit");
    assert_eq!(message, "ERR_INVALID_STATE");
    session.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

// ----------------------------------------------------------------- §2.3 ----

#[test]
fn monitor_job_wakes_on_a_pushed_chunk_well_under_150ms() {
    let dir = scratch("monitor");
    let backend = ScriptedBackend::new(0, false);
    let session = session(&dir, Arc::clone(&backend), 600_000, 15_000);
    let job_id = start_job(&session, &dir);
    let sink = backend.log_sender();
    let log_path = dir.join("job.log");

    let (tx, rx) = mpsc::channel::<(Value, Instant)>();
    let monitor_session = Arc::clone(&session);
    let monitor_job_id = job_id.clone();
    let monitor = std::thread::spawn(move || {
        let outcome = ok(rpc(
            &monitor_session,
            "monitor_job",
            json!({
                "job_id": monitor_job_id,
                "regex_pattern": "READY-[0-9]+",
                "timeout_ms": 5_000
            }),
        ));
        let returned_at = Instant::now();
        let _ = tx.send((outcome, returned_at));
    });

    // Let the monitor park on the wake broadcast, then deliver the one line it waits for through
    // the same path the log sink uses.
    std::thread::sleep(Duration::from_millis(300));
    let line = b"READY-4242 engine up\n";
    append_line(&log_path, line);
    let pushed_at = Instant::now();
    sink.send(LogSignal::Bytes(line.len() as u64))
        .expect("log signal");

    let (result, returned_at) = rx.recv_timeout(Duration::from_secs(5)).expect("monitor reply");
    monitor.join().expect("monitor thread");
    assert_eq!(result["matched"], json!(true), "{result}");
    assert_eq!(result["reason"], json!("regex_match"));
    assert_eq!(result["matched_line"], json!("READY-4242 engine up"));
    assert_eq!(result["next_offset"], json!(line.len()));
    let latency = returned_at.saturating_duration_since(pushed_at);
    println!("measured wake latency: {latency:?}");
    assert!(
        latency < Duration::from_millis(150),
        "wake latency {latency:?} must stay well under 150 ms"
    );

    session.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn monitor_job_wakes_on_a_registry_transition() {
    let dir = scratch("monitor-state");
    let backend = ScriptedBackend::new(0, false);
    let session = session(&dir, Arc::clone(&backend), 100, 200);
    let job_id = start_job(&session, &dir);

    let started = Instant::now();
    let result = ok(rpc(
        &session,
        "monitor_job",
        json!({
            "job_id": job_id,
            "wake_states": ["suspected_stall"],
            "timeout_ms": 5_000
        }),
    ));
    assert_eq!(result["matched"], json!(true), "{result}");
    assert_eq!(result["reason"], json!("state_change"));
    assert_eq!(result["state"], json!("suspected_stall"));
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "state change took {:?}",
        started.elapsed()
    );
    session.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn monitor_job_rejects_a_missing_condition_a_bad_pattern_and_an_unknown_job() {
    let dir = scratch("monitor-bad");
    let backend = ScriptedBackend::new(0, false);
    let session = session(&dir, Arc::clone(&backend), 600_000, 15_000);
    let job_id = start_job(&session, &dir);

    let (code, _, _) = error(rpc(
        &session,
        "monitor_job",
        json!({"job_id": job_id, "timeout_ms": 50}),
    ));
    assert_eq!(code, -32600, "neither pattern nor states");

    let (code, _, _) = error(rpc(
        &session,
        "monitor_job",
        json!({"job_id": job_id, "regex_pattern": "[unterminated", "timeout_ms": 50}),
    ));
    assert_eq!(code, -32600, "a malformed pattern");

    let (code, _, _) = error(rpc(
        &session,
        "monitor_job",
        json!({"job_id": job_id, "regex_pattern": "x", "timeout_ms": u64::MAX}),
    ));
    assert_eq!(code, -32600, "a timeout past the 24h cap");

    let (code, _, _) = error(rpc(
        &session,
        "monitor_job",
        json!({"job_id": "no-such-job", "regex_pattern": "x", "timeout_ms": 50}),
    ));
    assert_eq!(code, -32003);
    session.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}
