//! Wave 4 supervision rules (contract §§4-7) driven through the real JSON-RPC dispatcher:
//! startup grace, output-only progress, progress contracts, busy-no-output hint vs
//! `suspected_spin`, the background wait-chain rotation and the optional probes.
//!
//! Scripted backends provide deterministic CPU/I/O/port/echo numbers, so the progress rules are
//! tested on exact windows rather than on whatever a child process happened to burn. The handful
//! of tests that need real kernel state (a new pid in the job tree, WCT threads, working-set
//! memory) spawn a real child inside the session's job and stay short (50-150 ms windows).

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use dsh_win_jobd::backend::{Backend, LogGuard, LogSignal, SpawnedChild, SpawnSpec, WctWalk};
use dsh_win_jobd::dispatch::{decode_response_frame, process_frame, ConnectionState};
use dsh_win_jobd::session::{Session, SessionConfig, TimingConfig};
use dsh_win_jobd::unix_ms_now;
use dsh_win_jobd::JobRow;
use jobd_proto::{HealthSample, IoCounters, JobState};
use win_ffi::job::JobObject;
use win_ffi::process::{self, ProcessIdentity, SpawnOptions};
use win_ffi::sys::{self, Handle, OwnedHandle};

// --------------------------------------------------------------- scaffolding ----

/// A backend whose health numbers are scripted: CPU/I/O deltas per sample, ports from a shared
/// list, and a fixed console echo value. No process is spawned.
struct ScriptBackend {
    cpu_per_sample_ms: AtomicU64,
    io_per_sample_bytes: AtomicU64,
    echo_disabled: AtomicBool,
    samples: AtomicU64,
    walk_calls: AtomicU64,
    ports: Mutex<Vec<u16>>,
    sink: Mutex<Option<mpsc::Sender<LogSignal>>>,
    stdin: Mutex<Option<OwnedHandle>>,
    walk: Mutex<Vec<WctWalk>>,
}

impl ScriptBackend {
    fn new(cpu_per_sample_ms: u64, echo_disabled: bool) -> Arc<Self> {
        Arc::new(Self {
            cpu_per_sample_ms: AtomicU64::new(cpu_per_sample_ms),
            io_per_sample_bytes: AtomicU64::new(0),
            echo_disabled: AtomicBool::new(echo_disabled),
            samples: AtomicU64::new(0),
            walk_calls: AtomicU64::new(0),
            ports: Mutex::new(Vec::new()),
            sink: Mutex::new(None),
            stdin: Mutex::new(None),
            walk: Mutex::new(Vec::new()),
        })
    }

    fn set_ports(&self, ports: Vec<u16>) {
        *self.ports.lock().expect("ports lock") = ports;
    }

    /// Script the wait-chain results in order; each `walk_wct` call consumes one entry and the
    /// last entry repeats for every later call.
    fn set_walks(&self, walks: Vec<WctWalk>) {
        assert!(!walks.is_empty(), "at least one scripted walk is required");
        *self.walk.lock().expect("walk lock") = walks;
    }

    /// Script the wait-chain result every `walk_wct` call returns.
    fn set_walk(&self, walk: WctWalk) {
        self.set_walks(vec![walk]);
    }

    /// Number of wait-chain walks the probe-loop worker requested through the trait.
    fn walk_calls(&self) -> u64 {
        self.walk_calls.load(Ordering::SeqCst)
    }
}

impl Backend for ScriptBackend {
    fn spawn(&self, _spec: SpawnSpec, job: JobObject) -> Result<SpawnedChild, String> {
        let stdin = self.stdin.lock().expect("stdin lock").take();
        Ok(SpawnedChild {
            pid: 0,
            identity: ProcessIdentity {
                pid: 0,
                process_seq: 1,
                creation_time_100ns: 1,
            },
            job,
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
        let cpu_ms = index * self.cpu_per_sample_ms.load(Ordering::SeqCst);
        let io_bytes = index * self.io_per_sample_bytes.load(Ordering::SeqCst);
        HealthSample {
            state: JobState::Working,
            active_processes: 1,
            cpu_time_100ns: cpu_ms.saturating_mul(10_000),
            io: IoCounters {
                read_bytes: io_bytes,
                ..IoCounters::default()
            },
            root_handle_count: Some(12),
            listening_ports: self.ports.lock().expect("ports lock").clone(),
            wct_cycle: None,
            echo_input_disabled: Some(self.echo_disabled.load(Ordering::SeqCst)),
            drain3_novelty: None,
            sampled_at_ms: now_ms,
        }
    }

    fn walk_wct(&self, _job: &JobObject, _root_pid: u32, cursor: usize) -> WctWalk {
        self.walk_calls.fetch_add(1, Ordering::SeqCst);
        let mut scripted = self.walk.lock().expect("walk lock");
        if !scripted.is_empty() {
            return if scripted.len() > 1 {
                scripted.remove(0)
            } else {
                scripted[0].clone()
            };
        }
        drop(scripted);
        WctWalk {
            threads_seen: 0,
            threads_walked: 0,
            threads_failed: 0,
            cycle: None,
            note: format!("wct: skipped (script backend does not sample wait chains); cursor {cursor}"),
            cursor,
            batch: 0,
        }
    }

    fn close_conpty(&self, console: win_ffi::conpty::PseudoConsole) {
        drop(console);
    }
}

/// A backend that spawns the job's real command inside the job (for pid-set, WCT and working-set
/// tests) while its CPU/I/O health numbers stay scripted.
struct RealChildBackend {
    cpu_per_sample_ms: AtomicU64,
    samples: AtomicU64,
    sink: Mutex<Option<mpsc::Sender<LogSignal>>>,
    job_handle: Mutex<Option<Handle>>,
}

impl RealChildBackend {
    fn new(cpu_per_sample_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            cpu_per_sample_ms: AtomicU64::new(cpu_per_sample_ms),
            samples: AtomicU64::new(0),
            sink: Mutex::new(None),
            job_handle: Mutex::new(None),
        })
    }

    fn job_handle(&self) -> Handle {
        self.job_handle
            .lock()
            .expect("job handle lock")
            .expect("the backend spawned a child")
    }
}

impl Backend for RealChildBackend {
    fn spawn(&self, spec: SpawnSpec, job: JobObject) -> Result<SpawnedChild, String> {
        let mut options = SpawnOptions::new(spec.command);
        options.creation_flags = sys::CREATE_NO_WINDOW | sys::CREATE_SUSPENDED;
        let child = process::spawn(&options).map_err(|error| error.to_string())?;
        job.assign(child.process_handle())
            .map_err(|error| format!("assign to job: {error}"))?;
        child.resume().map_err(|error| error.to_string())?;
        let pid = child.pid;
        let identity = child.identity().map_err(|error| error.to_string())?;
        *self.job_handle.lock().expect("job handle lock") = Some(job.handle());
        Ok(SpawnedChild {
            pid,
            identity,
            job,
            process: None,
            stdout: None,
            stderr: None,
            conpty_input: None,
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

    fn sample(&self, job: &JobObject, _root_pid: u32, now_ms: i64) -> HealthSample {
        let index = self.samples.fetch_add(1, Ordering::SeqCst) + 1;
        let cpu_ms = index * self.cpu_per_sample_ms.load(Ordering::SeqCst);
        HealthSample {
            state: JobState::Working,
            active_processes: job.active_processes().unwrap_or(0),
            cpu_time_100ns: cpu_ms.saturating_mul(10_000),
            io: IoCounters::default(),
            root_handle_count: Some(12),
            listening_ports: Vec::new(),
            wct_cycle: None,
            echo_input_disabled: Some(false),
            drain3_novelty: None,
            sampled_at_ms: now_ms,
        }
    }

    fn walk_wct(&self, job: &JobObject, root_pid: u32, cursor: usize) -> WctWalk {
        let walk = win_probes::wct_tree_walk(job, root_pid, cursor);
        WctWalk {
            threads_seen: walk.threads_seen,
            threads_walked: walk.threads_walked,
            threads_failed: walk.threads_failed,
            cycle: walk.cycle,
            note: walk.note,
            cursor: walk.cursor,
            batch: walk.batch,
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

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn scratch(tag: &str) -> PathBuf {
    let unique = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "dsh-sidecar-w4-{tag}-{}-{unique}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("scratch dir");
    dir
}

fn session_with(dir: &Path, backend: Arc<dyn Backend>, timing: TimingConfig) -> Arc<Session> {
    let cfg = SessionConfig {
        state_dir: dir.to_path_buf(),
        pipe_name: "\\\\.\\pipe\\dsh-jobd-test-w4".to_string(),
        token_hex: "ab".repeat(32),
        pid: std::process::id(),
        user_hash: "deadbeef".to_string(),
        stop_budget_ms: 2_000,
    };
    Session::start(cfg, backend, timing).expect("session")
}

fn start_job_with(session: &Arc<Session>, dir: &Path, label: &str, extra: Value) -> String {
    let mut params = json!({
        "session_id": "s1",
        "command": "scripted worker",
        "cwd": dir.to_string_lossy(),
        "mode": "pipe",
        "log_path": dir.join(format!("{label}.log")).to_string_lossy(),
        "output_bytes_cap": 1_048_576u64,
    });
    if let (Some(base), Some(add)) = (params.as_object_mut(), extra.as_object()) {
        for (key, value) in add {
            base.insert(key.clone(), value.clone());
        }
    }
    let result = ok(rpc(session, "start_job", params));
    result["job_id"].as_str().expect("job id").to_string()
}

fn row(session: &Arc<Session>, job_id: &str) -> JobRow {
    session
        .registry()
        .get_job(job_id)
        .expect("select")
        .expect("row")
}

fn health_of(session: &Arc<Session>, job_id: &str) -> Option<Value> {
    row(session, job_id)
        .health_json
        .as_deref()
        .and_then(|text| serde_json::from_str::<Value>(text).ok())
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

/// `(envelope, decoded payload)` of every event of `kind` for `job_id`.
fn events_for(session: &Arc<Session>, job_id: &str, kind: &str) -> Vec<(Value, Value)> {
    events(session)
        .into_iter()
        .filter(|event| event["job_id"] == json!(job_id) && event["kind"] == json!(kind))
        .map(|event| {
            let payload: Value = event["payload_json"]
                .as_str()
                .and_then(|text| serde_json::from_str(text).ok())
                .unwrap_or(Value::Null);
            (event, payload)
        })
        .collect()
}

fn append_line(path: &Path, line: &[u8]) {
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(path)
        .expect("open log");
    file.write_all(line).expect("append log");
    file.flush().expect("flush log");
}

fn timing(probe_interval_ms: u64, lease_ms: u64, startup_grace_ms: u64, sample_memory: bool) -> TimingConfig {
    TimingConfig {
        probe_interval_ms,
        lease_ms,
        startup_grace_ms,
        sample_memory,
    }
}

/// Locate the `wct-child` fixture built by `win-probes` (workspace bin).
fn wct_child_exe() -> PathBuf {
    if let Ok(exe) = std::env::current_exe() {
        for ancestor in exe.ancestors() {
            for candidate in [
                ancestor.join("wct-child.exe"),
                ancestor.join("target").join("debug").join("wct-child.exe"),
                ancestor.join("target").join("release").join("wct-child.exe"),
            ] {
                if candidate.is_file() {
                    return candidate;
                }
            }
        }
    }
    let from_manifest =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/debug/wct-child.exe");
    if from_manifest.is_file() {
        return from_manifest;
    }
    panic!("wct-child.exe fixture not found; build it with `cargo build -p win-probes --bin wct-child --offline`");
}

/// Batch index carried by a `wct: walked ... (batch N, cursor C) ...` note.
fn wct_note_batch(note: &str) -> u64 {
    let start = match note.find("(batch ") {
        Some(index) => index + "(batch ".len(),
        None => panic!("note has no batch index: {note}"),
    };
    note[start..]
        .split(',')
        .next()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or_else(|| panic!("note batch index is not numeric: {note}"))
}

/// Assert that a `wct_is_cycle` escalation holds across several probe windows on a long lease.
///
/// Exactly one `watchdog_escalation` (reason `wct_is_cycle`), no `lease_restored`, no `settled`,
/// no `auto_renewed` after the escalation (and none from `suspected_stall`), no `no_output_hint`,
/// and the row state/lease deadline sampled throughout the wait stay `suspected_stall`/pinned.
fn assert_stall_holds_quietly(session: &Arc<Session>, job_id: &str, wait: Duration) -> usize {
    let first = events_for(session, job_id, "watchdog_escalation");
    assert_eq!(first.len(), 1, "{first:?}");
    assert_eq!(first[0].1["reason"], json!("wct_is_cycle"), "{:?}", first[0].1);
    let escalation_seq = first[0].0["seq"].as_i64().expect("escalation seq");
    let escalated = row(session, job_id);
    assert_eq!(escalated.state, JobState::SuspectedStall);
    let deadline = Instant::now() + wait;
    let mut samples = 0usize;
    while Instant::now() < deadline {
        let current = row(session, job_id);
        assert_eq!(
            current.state,
            JobState::SuspectedStall,
            "row left suspected_stall: lease {} now {}",
            current.lease_expires_at_ms,
            unix_ms_now()
        );
        assert_eq!(
            current.lease_expires_at_ms, escalated.lease_expires_at_ms,
            "a liveness renewal extended the stalled lease"
        );
        samples += 1;
        std::thread::sleep(Duration::from_millis(60));
    }
    assert!(samples >= 4, "expected several probe windows, sampled {samples}");
    let after = events_for(session, job_id, "watchdog_escalation");
    assert_eq!(after.len(), 1, "escalation repeated: {after:?}");
    assert_eq!(after[0].1["reason"], json!("wct_is_cycle"), "{:?}", after[0].1);
    assert!(
        events_for(session, job_id, "lease_restored").is_empty(),
        "a cycle escalation must not be restored by the lease watchdog"
    );
    assert!(
        events_for(session, job_id, "settled").is_empty(),
        "sampling never kills (R8)"
    );
    let renewals_after: Vec<(Value, Value)> = events_for(session, job_id, "auto_renewed")
        .into_iter()
        .filter(|(event, _)| event["seq"].as_i64().unwrap_or(0) > escalation_seq)
        .collect();
    assert!(
        renewals_after.is_empty(),
        "liveness renewal after the stall verdict: {renewals_after:?}"
    );
    let downgrades: Vec<(Value, Value)> = events_for(session, job_id, "auto_renewed")
        .into_iter()
        .filter(|(_, payload)| payload["previous_state"] == json!("suspected_stall"))
        .collect();
    assert!(
        downgrades.is_empty(),
        "an auto_renewed downgraded suspected_stall: {downgrades:?}"
    );
    assert!(
        events_for(session, job_id, "no_output_hint").is_empty(),
        "a stalled row must not emit liveness hints"
    );
    let stable = row(session, job_id);
    assert_eq!(stable.state, JobState::SuspectedStall);
    assert_eq!(stable.lease_expires_at_ms, escalated.lease_expires_at_ms);
    assert!(
        stable.lease_expires_at_ms <= unix_ms_now(),
        "lease deadline must be pinned to now: lease {} now {}",
        stable.lease_expires_at_ms,
        unix_ms_now()
    );
    samples
}

// ------------------------------------------------------------------- grace ----

#[test]
fn startup_grace_renews_quietly_then_one_startup_no_progress_and_no_more_renewals() {
    let dir = scratch("grace");
    let backend = ScriptBackend::new(0, false);
    let session = session_with(&dir, backend, timing(100, 500, 600, false));
    let job_id = start_job_with(&session, &dir, "grace", json!({}));
    let created = row(&session, &job_id);
    assert_eq!(created.startup_grace_ms, 600, "start_job inherits the server grace");
    let grace_deadline = created.created_at_ms + 600;

    assert!(
        wait_until(Duration::from_secs(5), || {
            !events_for(&session, &job_id, "startup_no_progress").is_empty()
        }),
        "startup_no_progress never fired"
    );
    let grace_events = events_for(&session, &job_id, "startup_no_progress");
    assert_eq!(grace_events.len(), 1, "grace must emit exactly one event: {grace_events:?}");
    let (grace_event, payload) = &grace_events[0];
    let grace_seq = grace_event["seq"].as_i64().expect("seq");
    assert_eq!(payload["job_id"], json!(job_id));
    assert_eq!(payload["startup_grace_ms"], json!(600));
    assert!(
        payload["elapsed_ms"].as_u64().unwrap_or(0) >= 600,
        "elapsed must cover the grace: {payload}"
    );
    assert!(payload["fencing_token"].as_u64().unwrap_or(0) >= 1);
    assert!(payload["tail_excerpt"].is_string());
    assert_eq!(payload["health"]["output_progress"], json!(false), "{payload}");
    assert_eq!(payload["health"]["grace_active"], json!(false), "{payload}");
    assert_eq!(payload["health"]["grace_expires_at_ms"], json!(grace_deadline), "{payload}");
    assert_eq!(payload["health"]["has_progress_contract"], json!(false), "{payload}");
    assert!(
        grace_event["ts_ms"].as_i64().unwrap_or(0) >= grace_deadline,
        "event fired before the grace deadline: {grace_event}"
    );

    // Quiet grace renewals happened before the expiry, and nothing else did.
    let before: Vec<Value> = events_for(&session, &job_id, "auto_renewed")
        .into_iter()
        .filter(|(event, _)| event["seq"].as_i64().unwrap_or(0) < grace_seq)
        .map(|(_, payload)| payload)
        .collect();
    let grace_renewals = before
        .iter()
        .filter(|payload| payload["reason"] == json!("startup_grace"))
        .count();
    assert!(
        grace_renewals >= 2,
        "expected quiet grace renewals before expiry, got {grace_renewals}: {before:?}"
    );
    assert_eq!(
        before.len(),
        grace_renewals,
        "grace must observe quietly (no heartbeat/hint/escalation): {before:?}"
    );
    assert!(events_for(&session, &job_id, "lease_expired").is_empty());
    assert!(events_for(&session, &job_id, "watchdog_escalation").is_empty());
    assert!(events_for(&session, &job_id, "no_output_hint").is_empty());

    let stalled = row(&session, &job_id);
    assert_eq!(stalled.state, JobState::SuspectedStall);
    assert!(
        stalled.lease_expires_at_ms <= unix_ms_now(),
        "lease deadline must be now/past so the watchdog does not restore it: {}",
        stalled.lease_expires_at_ms
    );

    // Several more windows: no renewals, no escalations and no second startup_no_progress.
    std::thread::sleep(Duration::from_millis(650));
    assert_eq!(events_for(&session, &job_id, "startup_no_progress").len(), 1);
    let after_renewals: Vec<Value> = events_for(&session, &job_id, "auto_renewed")
        .into_iter()
        .filter(|(event, _)| event["seq"].as_i64().unwrap_or(0) > grace_seq)
        .map(|(_, payload)| payload)
        .collect();
    assert!(
        after_renewals.is_empty(),
        "no auto-renew after startup_no_progress: {after_renewals:?}"
    );
    let after_escalations: Vec<Value> = events_for(&session, &job_id, "watchdog_escalation")
        .into_iter()
        .filter(|(event, _)| event["seq"].as_i64().unwrap_or(0) > grace_seq)
        .map(|(_, payload)| payload)
        .collect();
    assert!(after_escalations.is_empty(), "no escalation after grace: {after_escalations:?}");
    assert!(events_for(&session, &job_id, "no_output_hint").is_empty());
    let after = row(&session, &job_id);
    assert_eq!(
        after.state,
        JobState::SuspectedStall,
        "lease watchdog must not restore the grace-stalled row"
    );
    let health = health_of(&session, &job_id).expect("health_json");
    assert_eq!(health["grace_active"], json!(false), "{health}");
    assert_eq!(health["grace_expires_at_ms"], json!(grace_deadline), "{health}");
    assert_eq!(health["output_progress"], json!(false), "{health}");
    assert_eq!(health["busy_no_output_windows"], json!(0), "{health}");
    assert!(health["silent_windows"].as_u64().unwrap_or(0) >= 1, "{health}");
    assert_eq!(health["has_progress_contract"], json!(false), "{health}");

    session.shutdown();
    drop(session);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn per_job_grace_override_and_zero_disables_grace() {
    let dir = scratch("grace-override");
    let backend = ScriptBackend::new(0, false);
    // Server default grace is long; job A disables it and job B overrides it to 250 ms.
    let session = session_with(&dir, backend, timing(100, 500, 5_000, false));
    let job_off = start_job_with(&session, &dir, "grace-off", json!({"startup_grace_ms": 0}));
    let job_short = start_job_with(&session, &dir, "grace-short", json!({"startup_grace_ms": 250}));
    assert_eq!(row(&session, &job_off).startup_grace_ms, 0);
    assert_eq!(row(&session, &job_short).startup_grace_ms, 250);

    // Job B: quiet grace renewals, then one startup_no_progress carrying its own grace value.
    assert!(wait_until(Duration::from_secs(4), || {
        !events_for(&session, &job_short, "startup_no_progress").is_empty()
    }));
    let short_events = events_for(&session, &job_short, "startup_no_progress");
    assert_eq!(short_events.len(), 1);
    assert_eq!(short_events[0].1["startup_grace_ms"], json!(250));
    assert!(short_events[0].1["elapsed_ms"].as_u64().unwrap_or(0) >= 250);
    assert!(events_for(&session, &job_short, "auto_renewed")
        .iter()
        .any(|(_, payload)| payload["reason"] == json!("startup_grace")));
    assert!(events_for(&session, &job_short, "lease_expired").is_empty());

    // Job A: `0` disables grace, so the quiet supervision rules run unchanged.
    assert!(wait_until(Duration::from_secs(4), || {
        row(&session, &job_off).state == JobState::SuspectedStall
    }), "grace-disabled quiet job never reached suspected_stall");
    assert!(
        wait_until(Duration::from_secs(2), || {
            !events_for(&session, &job_off, "watchdog_escalation").is_empty()
        }),
        "grace-disabled quiet job never emitted its escalation event"
    );
    assert!(events_for(&session, &job_off, "startup_no_progress").is_empty());
    let off_renewals = events_for(&session, &job_off, "auto_renewed");
    assert!(
        off_renewals
            .iter()
            .all(|(_, payload)| payload["reason"] != json!("startup_grace")),
        "grace=0 must not emit startup_grace renewals: {off_renewals:?}"
    );
    assert!(off_renewals
        .iter()
        .any(|(_, payload)| payload["reason"] == json!("liveness_heartbeat")));
    let off_escalations = events_for(&session, &job_off, "watchdog_escalation");
    assert!(
        off_escalations
            .iter()
            .any(|(_, payload)| payload["reason"] == json!("silent_windows_and_lease_expired")),
        "quiet escalation must still work with grace disabled: {off_escalations:?}"
    );
    session.shutdown();
    drop(session);
    let _ = std::fs::remove_dir_all(&dir);
}

// ----------------------------------------------------------------- progress ----

#[test]
fn quiet_escalation_still_works_and_reports_the_wave4_health_keys() {
    let dir = scratch("quiet-escalate");
    let backend = ScriptBackend::new(0, false);
    let session = session_with(&dir, backend, timing(100, 200, 0, false));
    let job_id = start_job_with(&session, &dir, "quiet", json!({}));
    assert!(wait_until(Duration::from_secs(4), || {
        row(&session, &job_id).state == JobState::SuspectedStall
    }));
    assert!(wait_until(Duration::from_secs(2), || {
        !events_for(&session, &job_id, "watchdog_escalation").is_empty()
    }));
    let escalations = events_for(&session, &job_id, "watchdog_escalation");
    assert_eq!(escalations.len(), 1);
    let payload = &escalations[0].1;
    assert_eq!(payload["reason"], json!("silent_windows_and_lease_expired"));
    let health = &payload["health"];
    assert!(health["silent_windows"].as_u64().unwrap_or(0) >= 2, "{payload}");
    assert_eq!(health["output_progress"], json!(false));
    assert_eq!(health["resource_activity"], json!(false));
    assert_eq!(health["busy_no_output_windows"], json!(0));
    assert_eq!(health["grace_active"], json!(false));
    assert_eq!(health["has_progress_contract"], json!(false));
    assert_eq!(health["contract_satisfied"], json!(false));
    assert!(health["wct_scanned_threads"].is_u64(), "{payload}");
    assert!(health["wct_total_threads"].is_u64(), "{payload}");
    assert!(health["wct_cursor"].is_u64(), "{payload}");
    assert!(payload["tail_excerpt"].is_string());
    session.shutdown();
    drop(session);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn new_listening_port_counts_as_output_progress() {
    let dir = scratch("port");
    let backend = ScriptBackend::new(0, false);
    let session = session_with(&dir, backend.clone(), timing(100, 5_000, 0, false));
    let job_id = start_job_with(&session, &dir, "port", json!({}));
    // Baseline windows: a quiet job only heartbeats; no port progress yet.
    std::thread::sleep(Duration::from_millis(260));
    assert!(events_for(&session, &job_id, "auto_renewed")
        .iter()
        .all(|(_, payload)| payload.get("new_port").is_none()));
    assert_eq!(session.probe().expect("probe").output_progress_seen(&job_id), Some(false));

    backend.set_ports(vec![43_123]);
    assert!(
        wait_until(Duration::from_secs(3), || {
            events_for(&session, &job_id, "auto_renewed")
                .iter()
                .any(|(_, payload)| payload["new_port"] == json!(true))
        }),
        "a new listening port did not count as output progress"
    );
    let renew = events_for(&session, &job_id, "auto_renewed")
        .into_iter()
        .find(|(_, payload)| payload["new_port"] == json!(true))
        .expect("port renewal")
        .1;
    assert_eq!(renew["silent_windows_reset"], json!(true), "{renew}");
    assert!(renew.get("reason").is_none(), "port progress is a real AutoRenew: {renew}");
    assert_eq!(
        session.probe().expect("probe").output_progress_seen(&job_id),
        Some(true)
    );
    assert_eq!(row(&session, &job_id).state, JobState::Working);
    session.shutdown();
    drop(session);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn new_process_in_the_job_tree_counts_as_output_progress() {
    let dir = scratch("tree");
    let backend = RealChildBackend::new(0);
    let session = session_with(&dir, backend.clone(), timing(100, 5_000, 0, false));
    let job_id = start_job_with(
        &session,
        &dir,
        "tree",
        json!({"command": "cmd /c ping -n 30 127.0.0.1 >nul"}),
    );
    // First window establishes the pid baseline; it must not count as tree progress.
    assert!(wait_until(Duration::from_secs(3), || {
        health_of(&session, &job_id)
            .map(|health| health["process_tree_advanced"] == json!(false))
            .unwrap_or(false)
    }));
    assert!(events_for(&session, &job_id, "auto_renewed")
        .iter()
        .all(|(_, payload)| payload["process_tree_advanced"] != json!(true)));

    // Add a second live process to the same job: the next window sees a new pid.
    let handle = backend.job_handle();
    let mut options = SpawnOptions::new("cmd /c ping -n 30 127.0.0.1 >nul");
    options.creation_flags = sys::CREATE_NO_WINDOW | sys::CREATE_SUSPENDED;
    let extra = process::spawn(&options).expect("spawn second child");
    win_ffi::job::assign(handle, extra.process_handle()).expect("assign second child to job");
    extra.resume().expect("resume second child");

    assert!(
        wait_until(Duration::from_secs(4), || {
            events_for(&session, &job_id, "auto_renewed")
                .iter()
                .any(|(_, payload)| payload["process_tree_advanced"] == json!(true))
        }),
        "a new pid in the job tree did not count as output progress"
    );
    let renew = events_for(&session, &job_id, "auto_renewed")
        .into_iter()
        .find(|(_, payload)| payload["process_tree_advanced"] == json!(true))
        .expect("tree renewal")
        .1;
    assert_eq!(renew["silent_windows_reset"], json!(true), "{renew}");
    assert!(renew.get("reason").is_none(), "tree progress is a real AutoRenew: {renew}");
    assert_eq!(
        session.probe().expect("probe").output_progress_seen(&job_id),
        Some(true)
    );

    drop(extra);
    session.shutdown();
    drop(session);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn contract_log_pattern_matches_only_bytes_appended_this_window() {
    let dir = scratch("contract-log");
    let backend = ScriptBackend::new(0, false);
    let session = session_with(&dir, backend, timing(100, 5_000, 0, false));
    let job_id = start_job_with(
        &session,
        &dir,
        "contract-log",
        json!({"progress_contract": {"files": [], "log_patterns": ["BUILD_DONE_42"]}}),
    );
    let log_path = dir.join("contract-log.log");
    assert!(wait_until(Duration::from_secs(2), || health_of(&session, &job_id).is_some()));
    assert_eq!(
        row(&session, &job_id).progress_contract.as_ref().map(|c| c.log_patterns.len()),
        Some(1)
    );

    // New bytes without the literal: output progress, but the contract is not satisfied.
    append_line(&log_path, b"hello world\n");
    assert!(wait_until(Duration::from_secs(3), || {
        events_for(&session, &job_id, "auto_renewed")
            .iter()
            .any(|(_, payload)| payload["stdout_delta_bytes"].as_u64().unwrap_or(0) > 0)
    }));
    let first = events_for(&session, &job_id, "auto_renewed")
        .into_iter()
        .find(|(_, payload)| payload["stdout_delta_bytes"].as_u64().unwrap_or(0) > 0)
        .expect("log progress renewal");
    let first_seq = first.0["seq"].as_i64().expect("seq");
    assert_eq!(first.1["contract_satisfied"], json!(false), "{}", first.1);
    assert_eq!(first.1["reason"], Value::Null);

    // The declared literal in appended bytes satisfies the contract.
    append_line(&log_path, b"all done: BUILD_DONE_42 ok\n");
    assert!(
        wait_until(Duration::from_secs(3), || {
            events_for(&session, &job_id, "auto_renewed")
                .iter()
                .any(|(event, payload)| {
                    event["seq"].as_i64().unwrap_or(0) > first_seq
                        && payload["contract_satisfied"] == json!(true)
                })
        }),
        "declared log_pattern did not satisfy the contract"
    );
    let matched = events_for(&session, &job_id, "auto_renewed")
        .into_iter()
        .find(|(event, payload)| {
            event["seq"].as_i64().unwrap_or(0) > first_seq
                && payload["contract_satisfied"] == json!(true)
        })
        .expect("contract renewal")
        .1;
    assert!(matched["stdout_delta_bytes"].as_u64().unwrap_or(0) > 0, "{matched}");
    assert_eq!(matched["silent_windows_reset"], json!(true), "{matched}");
    let health = health_of(&session, &job_id).expect("health");
    assert_eq!(health["has_progress_contract"], json!(true), "{health}");
    session.shutdown();
    drop(session);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn declared_file_change_keeps_a_busy_job_renewing_as_contract_progress() {
    let dir = scratch("contract-file");
    let backend = ScriptBackend::new(20, false);
    let session = session_with(&dir, backend, timing(100, 2_000, 0, false));
    let progress_file = dir.join("progress.dat");
    std::fs::write(&progress_file, b"generation 0").expect("initial file");
    let job_id = start_job_with(
        &session,
        &dir,
        "contract-file",
        json!({"progress_contract": {"files": [progress_file.to_string_lossy()], "log_patterns": []}}),
    );
    assert_eq!(
        row(&session, &job_id).progress_contract.as_ref().map(|c| c.files.len()),
        Some(1)
    );
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let stop = Arc::clone(&stop);
        let progress_file = progress_file.clone();
        std::thread::spawn(move || {
            let mut generation = 1u32;
            while !stop.load(Ordering::SeqCst) {
                std::fs::write(
                    &progress_file,
                    format!("generation {generation} {}", "x".repeat((generation % 7) as usize)),
                )
                .expect("write progress");
                generation += 1;
                std::thread::sleep(Duration::from_millis(60));
            }
        })
    };
    assert!(
        wait_until(Duration::from_secs(4), || {
            events_for(&session, &job_id, "auto_renewed")
                .iter()
                .any(|(_, payload)| payload["contract_satisfied"] == json!(true))
        }),
        "declared file change did not renew as contract progress"
    );
    std::thread::sleep(Duration::from_millis(700));
    stop.store(true, Ordering::SeqCst);
    let _ = writer.join();

    let renew = events_for(&session, &job_id, "auto_renewed")
        .into_iter()
        .find(|(_, payload)| payload["contract_satisfied"] == json!(true))
        .expect("contract renewal")
        .1;
    assert_eq!(renew["silent_windows_reset"], json!(true), "{renew}");
    assert!(renew.get("reason").is_none(), "contract progress is a real AutoRenew: {renew}");
    // Busy CPU never reached suspected_spin while the contract kept being satisfied.
    assert!(
        events_for(&session, &job_id, "watchdog_escalation").is_empty(),
        "contract progress must prevent suspected_spin"
    );
    assert!(events_for(&session, &job_id, "no_output_hint").is_empty());
    assert_eq!(row(&session, &job_id).state, JobState::Working);
    session.shutdown();
    drop(session);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn undeclared_file_changes_do_not_satisfy_the_progress_contract() {
    let dir = scratch("contract-undeclared");
    let backend = ScriptBackend::new(20, false);
    let session = session_with(&dir, backend, timing(100, 5_000, 0, false));
    let declared = dir.join("declared.dat");
    let undeclared = dir.join("undeclared.dat");
    std::fs::write(&declared, b"static").expect("declared file");
    std::fs::write(&undeclared, b"0").expect("undeclared file");
    let job_id = start_job_with(
        &session,
        &dir,
        "contract-undeclared",
        json!({"progress_contract": {"files": [declared.to_string_lossy()], "log_patterns": []}}),
    );
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let stop = Arc::clone(&stop);
        let undeclared = undeclared.clone();
        std::thread::spawn(move || {
            let mut tick = 1u32;
            while !stop.load(Ordering::SeqCst) {
                let _ = std::fs::write(&undeclared, format!("changing {tick} {}", "y".repeat((tick % 5) as usize)));
                tick += 1;
                std::thread::sleep(Duration::from_millis(50));
            }
        })
    };
    assert!(
        wait_until(Duration::from_secs(4), || {
            !events_for(&session, &job_id, "watchdog_escalation").is_empty()
        }),
        "busy job with an unsatisfied contract should escalate suspected_spin"
    );
    stop.store(true, Ordering::SeqCst);
    let _ = writer.join();
    let escalations = events_for(&session, &job_id, "watchdog_escalation");
    assert_eq!(escalations.len(), 1, "{escalations:?}");
    let payload = &escalations[0].1;
    assert_eq!(payload["reason"], json!("suspected_spin"), "{payload}");
    assert!(payload["health"]["busy_no_output_windows"].as_u64().unwrap_or(0) >= 4, "{payload}");
    assert_eq!(payload["health"]["contract_satisfied"], json!(false), "{payload}");
    assert_eq!(payload["health"]["has_progress_contract"], json!(true), "{payload}");
    assert!(events_for(&session, &job_id, "no_output_hint").is_empty());
    assert!(
        events_for(&session, &job_id, "auto_renewed")
            .iter()
            .all(|(_, renew)| renew["contract_satisfied"] != json!(true)),
        "an undeclared file must never satisfy the contract"
    );
    session.shutdown();
    drop(session);
    let _ = std::fs::remove_dir_all(&dir);
}

// -------------------------------------------------------- busy / suspected spin ----

#[test]
fn busy_no_output_without_contract_hints_once_and_stays_working() {
    let dir = scratch("busy-hint");
    let backend = ScriptBackend::new(20, false);
    // Short lease like gate G11: the liveness renewals must keep the busy job owned.
    let session = session_with(&dir, backend, timing(100, 400, 0, false));
    let job_id = start_job_with(&session, &dir, "busy-hint", json!({}));
    assert!(
        wait_until(Duration::from_secs(4), || {
            !events_for(&session, &job_id, "no_output_hint").is_empty()
        }),
        "busy CPU without output did not hint"
    );
    assert!(wait_until(Duration::from_secs(3), || {
        row(&session, &job_id).state == JobState::Working
    }), "liveness renewal must keep/restore the busy job working");
    std::thread::sleep(Duration::from_millis(500));

    let hints = events_for(&session, &job_id, "no_output_hint");
    assert_eq!(hints.len(), 1, "exactly one hint per busy epoch: {hints:?}");
    let payload = &hints[0].1;
    assert_eq!(payload["job_id"], json!(job_id));
    assert_eq!(payload["threshold"], json!(4));
    assert!(payload["busy_no_output_windows"].as_u64().unwrap_or(0) >= 4, "{payload}");
    assert!(payload["fencing_token"].as_u64().unwrap_or(0) >= 1);
    assert!(payload["tail_excerpt"].is_string());
    assert_eq!(payload["health"]["output_progress"], json!(false), "{payload}");
    assert_eq!(payload["health"]["resource_activity"], json!(true), "{payload}");
    assert_eq!(payload["health"]["has_progress_contract"], json!(false), "{payload}");
    assert_eq!(payload["health"]["contract_satisfied"], json!(false), "{payload}");
    assert!(payload["health"]["silent_windows"].as_u64().unwrap_or(0) == 0, "{payload}");

    let renewals = events_for(&session, &job_id, "auto_renewed");
    let liveness: Vec<&Value> = renewals
        .iter()
        .filter(|(_, renew)| renew["reason"] == json!("liveness_busy_no_output"))
        .map(|(_, renew)| renew)
        .collect();
    assert!(liveness.len() >= 2, "busy job must keep liveness-renewing: {liveness:?}");
    assert!(
        renewals
            .iter()
            .all(|(_, renew)| renew.get("silent_windows_reset").is_none()),
        "busy-no-output must not borrow the output-progress AutoRenew: {renewals:?}"
    );
    assert!(
        events_for(&session, &job_id, "watchdog_escalation").is_empty(),
        "without a contract there is no suspected_spin escalation"
    );
    assert_eq!(row(&session, &job_id).state, JobState::Working);
    let health = health_of(&session, &job_id).expect("health");
    assert!(health["busy_no_output_windows"].as_u64().unwrap_or(0) >= 4, "{health}");
    assert_eq!(health["has_progress_contract"], json!(false), "{health}");
    assert_eq!(health["grace_active"], json!(false), "{health}");
    session.shutdown();
    drop(session);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn busy_no_output_with_contract_escalates_suspected_spin_and_then_stays_quiet() {
    let dir = scratch("suspected-spin");
    let backend = ScriptBackend::new(20, false);
    let session = session_with(&dir, backend, timing(100, 2_000, 0, false));
    let job_id = start_job_with(
        &session,
        &dir,
        "spin",
        json!({"progress_contract": {"files": [], "log_patterns": ["NEVER_PRINTED"]}}),
    );
    assert!(
        wait_until(Duration::from_secs(5), || {
            !events_for(&session, &job_id, "watchdog_escalation").is_empty()
        }),
        "busy no-output with a contract did not escalate"
    );
    let escalations = events_for(&session, &job_id, "watchdog_escalation");
    assert_eq!(escalations.len(), 1, "{escalations:?}");
    let (event, payload) = &escalations[0];
    let esc_seq = event["seq"].as_i64().expect("seq");
    assert_eq!(payload["reason"], json!("suspected_spin"), "{payload}");
    assert_eq!(payload["job_id"], json!(job_id));
    assert!(payload["tail_excerpt"].is_string());
    assert_eq!(payload["health"]["output_progress"], json!(false), "{payload}");
    assert_eq!(payload["health"]["resource_activity"], json!(true), "{payload}");
    assert_eq!(payload["health"]["has_progress_contract"], json!(true), "{payload}");
    assert_eq!(payload["health"]["contract_satisfied"], json!(false), "{payload}");
    assert!(payload["health"]["busy_no_output_windows"].as_u64().unwrap_or(0) >= 4, "{payload}");
    let stalled = row(&session, &job_id);
    assert_eq!(stalled.state, JobState::SuspectedStall);
    assert!(
        stalled.lease_expires_at_ms <= unix_ms_now(),
        "suspected_spin sets the lease deadline to now: {}",
        stalled.lease_expires_at_ms
    );

    // Later busy windows are Quiet: no second event, no renewals, and the lease watchdog must
    // not restore the row while the job remains output-quiet.
    std::thread::sleep(Duration::from_millis(700));
    assert_eq!(events_for(&session, &job_id, "watchdog_escalation").len(), 1);
    let later_renewals: Vec<Value> = events_for(&session, &job_id, "auto_renewed")
        .into_iter()
        .filter(|(renew_event, _)| renew_event["seq"].as_i64().unwrap_or(0) > esc_seq)
        .map(|(_, renew)| renew)
        .collect();
    assert!(later_renewals.is_empty(), "no renewals after suspected_spin: {later_renewals:?}");
    assert!(
        events_for(&session, &job_id, "no_output_hint").is_empty(),
        "a declared contract escalates instead of hinting"
    );
    assert_eq!(row(&session, &job_id).state, JobState::SuspectedStall);
    let health = health_of(&session, &job_id).expect("health");
    assert!(health["busy_no_output_windows"].as_u64().unwrap_or(0) >= 4, "{health}");
    session.shutdown();
    drop(session);
    let _ = std::fs::remove_dir_all(&dir);
}

// -------------------------------------------------------------- optional probes ----

#[test]
fn sample_memory_adds_the_memory_probe_to_every_probe_window_only_when_enabled() {
    let dir = scratch("memory");
    let backend = RealChildBackend::new(0);
    let session = session_with(&dir, backend, timing(100, 5_000, 0, true));
    let job_id = start_job_with(
        &session,
        &dir,
        "memory",
        json!({"command": "cmd /c ping -n 20 127.0.0.1 >nul"}),
    );
    assert!(wait_until(Duration::from_secs(4), || {
        health_of(&session, &job_id)
            .map(|health| health.get("memory").is_some())
            .unwrap_or(false)
    }), "--probe-memory session never wrote memory into the health record");
    let first = health_of(&session, &job_id).expect("health");
    let memory = first.get("memory").expect("memory key");
    let total = memory["working_set_bytes"].as_u64().expect("working_set_bytes");
    assert!(total > 0, "live child working set must be positive: {memory}");
    let processes = memory["processes"].as_array().expect("processes array");
    assert!(!processes.is_empty(), "at least the root process: {memory}");
    let mut sum = 0u64;
    let mut pids = std::collections::BTreeSet::new();
    for process in processes {
        let pid = process["pid"].as_u64().expect("pid") as u32;
        let bytes = process["working_set_bytes"].as_u64().expect("working_set_bytes");
        assert!(bytes > 0, "{}", process);
        assert!(pids.insert(pid), "duplicate pid in memory probe: {memory}");
        sum = sum.saturating_add(bytes);
    }
    assert_eq!(sum, total, "working_set_bytes must be the sum: {memory}");
    let memory_keys: Vec<&String> = memory.as_object().expect("object").keys().collect();
    assert_eq!(memory_keys, vec!["processes", "working_set_bytes"]);

    // Every following window keeps carrying `memory` (sampled_at_ms advances).
    let first_sampled = first["sampled_at_ms"].as_i64().expect("sampled_at_ms");
    assert!(wait_until(Duration::from_secs(3), || {
        health_of(&session, &job_id)
            .map(|health| {
                health["sampled_at_ms"].as_i64().unwrap_or(0) > first_sampled
                    && health.get("memory").is_some()
            })
            .unwrap_or(false)
    }), "memory must be present in every probe window when sample_memory is on");

    // On-demand probes: query_health adds memory/files only when requested.
    let marker = dir.join("marker.txt");
    std::fs::write(&marker, b"probe-marker").expect("marker");
    let plain = ok(rpc(&session, "query_health", json!({"job_id": job_id})));
    let plain_health = &plain["health"];
    assert!(plain_health.get("files").is_none(), "{plain}");
    // sample_memory is on for this session, so the periodic health carries memory; the
    // on-demand `files` probe still only appears when requested.
    let probed = ok(rpc(
        &session,
        "query_health",
        json!({
            "job_id": job_id,
            "probes": {"memory": true, "files": [marker.to_string_lossy(), dir.join("absent.txt").to_string_lossy()]}
        }),
    ));
    let probed_health = &probed["health"];
    assert!(probed_health["memory"]["working_set_bytes"].as_u64().unwrap_or(0) > 0, "{probed}");
    let files = probed_health["files"].as_array().expect("files array");
    assert_eq!(files.len(), 2, "{probed}");
    assert_eq!(files[0]["path"], json!(marker.to_string_lossy()));
    assert_eq!(files[0]["exists"], json!(true));
    assert_eq!(files[0]["size_bytes"], json!(12));
    assert!(files[0]["modified_at_ms"].as_i64().unwrap_or(0) > 0);
    assert_eq!(files[1]["exists"], json!(false));
    assert_eq!(files[1]["size_bytes"], json!(0));
    assert!(files[1]["modified_at_ms"].is_null());

    session.shutdown();
    drop(session);
    let _ = std::fs::remove_dir_all(&dir);
}

// --------------------------------------------------------------- WCT rotation ----

#[test]
fn wct_rotation_covers_every_thread_over_rounds_without_escalating() {
    if !wct_child_exe().is_file() {
        panic!("wct-child.exe fixture missing");
    }
    let dir = scratch("wct-rotate");
    let backend = RealChildBackend::new(0);
    let session = session_with(&dir, backend, timing(120, 60_000, 0, false));
    let command = format!("\"{}\" threads 12", wct_child_exe().display());
    let job_id = start_job_with(&session, &dir, "wct-rotate", json!({"command": command}));

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut total_seen = 0usize;
    let mut covered: Vec<bool> = Vec::new();
    let mut observed_batches = 0usize;
    let mut last_cursor = usize::MAX;
    while Instant::now() < deadline {
        if let Some(health) = health_of(&session, &job_id) {
            let total = health["wct_total_threads"].as_u64().unwrap_or(0) as usize;
            let scanned = health["wct_scanned_threads"].as_u64().unwrap_or(0) as usize;
            let cursor = health["wct_cursor"].as_u64().unwrap_or(0) as usize;
            if total > 0 && scanned > 0 {
                if total_seen != total || covered.len() != total {
                    total_seen = total;
                    covered = vec![false; total];
                }
                if cursor != last_cursor {
                    last_cursor = cursor;
                    observed_batches += 1;
                }
                let start = (cursor + total - (scanned % total)) % total;
                for offset in 0..scanned {
                    covered[(start + offset) % total] = true;
                }
            }
        }
        if total_seen > 0 && covered.iter().all(|hit| *hit) {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(
        total_seen > 8,
        "fixture must expose more threads than one batch, saw {total_seen}"
    );
    let visited = covered.iter().filter(|hit| **hit).count();
    assert_eq!(
        visited, total_seen,
        "rotation covered {visited}/{total_seen} threads in {observed_batches} batches"
    );
    assert!(observed_batches >= 2, "a full rotation needs at least two batches");
    let health = health_of(&session, &job_id).expect("health");
    let note = health["wct_note"].as_str().expect("wct_note");
    assert!(note.starts_with("wct: walked"), "{note}");
    assert!(note.contains("thread(s)"), "{note}");
    assert!(note.contains("no cycle"), "{note}");
    assert!(note.contains("(batch "), "{note}");
    assert!(note.contains("cursor "), "{note}");
    assert!(health["wct_scanned_threads"].as_u64().unwrap_or(0) <= 8);
    assert!(events_for(&session, &job_id, "watchdog_escalation").is_empty());

    session.shutdown();
    drop(session);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn wct_cycle_in_a_later_batch_escalates_through_the_background_worker() {
    if !wct_child_exe().is_file() {
        panic!("wct-child.exe fixture missing");
    }
    let dir = scratch("wct-cycle");
    let backend = RealChildBackend::new(0);
    let session = session_with(&dir, backend.clone(), timing(120, 60_000, 0, false));
    let root_command = format!("\"{}\" threads 8", wct_child_exe().display());
    let job_id = start_job_with(&session, &dir, "wct-cycle", json!({"command": root_command}));
    // Second process in the same job: the walk orders member pids root-first, so the root's parked
    // helper threads fill batch 1 and the deadlocked threads can only be seen in a later batch.
    // The exact later batch is not fixed because each fixture's conhost child is a job member too
    // and its pid (and therefore its position after the root) varies between runs.
    let mut options = SpawnOptions::new(format!("\"{}\" deadlock", wct_child_exe().display()));
    options.creation_flags = sys::CREATE_NO_WINDOW | sys::CREATE_SUSPENDED;
    let deadlock = process::spawn(&options).expect("spawn deadlock fixture");
    win_ffi::job::assign(backend.job_handle(), deadlock.process_handle())
        .expect("assign deadlock fixture to job");
    deadlock.resume().expect("resume deadlock fixture");

    assert!(
        wait_until(Duration::from_secs(10), || {
            !events_for(&session, &job_id, "watchdog_escalation").is_empty()
        }),
        "rotation never escalated the later-batch deadlock"
    );
    let escalations = events_for(&session, &job_id, "watchdog_escalation");
    assert_eq!(escalations.len(), 1, "{escalations:?}");
    let (event, payload) = &escalations[0];
    assert!(event["ts_ms"].as_i64().unwrap_or(0) > 0);
    assert_eq!(payload["reason"], json!("wct_is_cycle"), "{payload}");
    assert_eq!(payload["job_id"], json!(job_id));
    let health = &payload["health"];
    assert_eq!(health["wct_is_cycle"], json!(true), "{payload}");
    let note = health["wct_note"].as_str().expect("wct_note");
    assert!(note.starts_with("wct: walked"), "{note}");
    assert!(note.contains("thread(s)"), "{note}");
    assert!(note.contains("cycle found"), "{note}");
    let batch = wct_note_batch(note);
    assert!(batch >= 2, "cycle must be found in a later batch, not batch 1: {note}");
    assert!(health["wct_total_threads"].as_u64().unwrap_or(0) > 8, "{payload}");
    assert!(health["wct_scanned_threads"].as_u64().unwrap_or(0) <= 8, "{payload}");
    assert!(health["wct_cursor"].is_u64(), "{payload}");
    assert_eq!(health["output_progress"], json!(false), "{payload}");
    assert_eq!(health["grace_active"], json!(false), "{payload}");
    assert!(payload["tail_excerpt"].is_string());
    let stalled = row(&session, &job_id);
    assert_eq!(stalled.state, JobState::SuspectedStall);
    assert!(!stalled.state.is_terminal(), "a cycle never kills (R8)");

    // Wave 5 regression: the escalation pins the lease deadline to now and liveness renewals must
    // not overrule the stall verdict across the next probe windows of the 60 s lease.
    assert_stall_holds_quietly(&session, &job_id, Duration::from_millis(1_200));

    drop(deadlock);
    session.shutdown();
    drop(session);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn probe_loop_worker_escalates_a_backend_wct_cycle() {
    let dir = scratch("wct-worker-cycle");
    let backend = ScriptBackend::new(0, false);
    let note = "wct: walked 4/4 thread(s) (batch 1, cursor 0), cycle found".to_string();
    backend.set_walk(WctWalk {
        threads_seen: 4,
        threads_walked: 4,
        threads_failed: 0,
        cycle: Some(true),
        note: note.clone(),
        cursor: 0,
        batch: 1,
    });
    let session = session_with(&dir, backend.clone(), timing(120, 60_000, 0, false));
    let job_id = start_job_with(&session, &dir, "wct-worker-cycle", json!({}));

    assert!(
        wait_until(Duration::from_secs(10), || {
            !events_for(&session, &job_id, "watchdog_escalation").is_empty()
        }),
        "the probe-loop worker never escalated the backend cycle"
    );
    let escalations = events_for(&session, &job_id, "watchdog_escalation");
    assert_eq!(escalations.len(), 1, "{escalations:?}");
    let (event, payload) = &escalations[0];
    assert!(event["ts_ms"].as_i64().unwrap_or(0) > 0);
    assert_eq!(payload["reason"], json!("wct_is_cycle"), "{payload}");
    assert_eq!(payload["job_id"], json!(job_id));
    let health = &payload["health"];
    assert_eq!(health["wct_is_cycle"], json!(true), "{payload}");
    assert_eq!(health["wct_note"], json!(note), "{payload}");
    assert_eq!(health["wct_total_threads"], json!(4), "{payload}");
    assert_eq!(health["wct_scanned_threads"], json!(4), "{payload}");
    assert_eq!(health["wct_cursor"], json!(0), "{payload}");
    assert_eq!(health["output_progress"], json!(false), "{payload}");
    assert_eq!(health["grace_active"], json!(false), "{payload}");
    assert!(payload["tail_excerpt"].is_string());
    let stalled = row(&session, &job_id);
    assert_eq!(stalled.state, JobState::SuspectedStall);
    assert!(!stalled.state.is_terminal(), "a cycle never kills (R8)");
    assert!(
        backend.walk_calls() >= 1,
        "the probe-loop worker must call Backend::walk_wct"
    );

    // Same lease-pinning + liveness-renewal regression as the real-fixture test, on a
    // deterministic scripted walk that keeps reporting the cycle.
    assert_stall_holds_quietly(&session, &job_id, Duration::from_millis(1_200));
    assert!(
        backend.walk_calls() >= 2,
        "the worker must keep walking while the row stays suspected_stall"
    );

    session.shutdown();
    drop(session);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn suspected_stall_is_not_downgraded_by_liveness_renewals() {
    // After the cycle is found, later batches report no cycle while the tree keeps burning CPU
    // without output progress: those windows decide NoOutputHint / BusyNoOutputRenew. A
    // `suspected_stall` row must not be renewed back to `working` (no hint, no lease extension,
    // no `lease_restored`); only output progress or an explicit renew_lease/verdict restores it.
    let dir = scratch("wct-stall-guard");
    let backend = ScriptBackend::new(5, false);
    backend.set_walks(vec![
        WctWalk {
            threads_seen: 4,
            threads_walked: 4,
            threads_failed: 0,
            cycle: Some(true),
            note: "wct: walked 4/4 thread(s) (batch 1, cursor 0), cycle found".to_string(),
            cursor: 0,
            batch: 1,
        },
        WctWalk {
            threads_seen: 4,
            threads_walked: 4,
            threads_failed: 0,
            cycle: Some(false),
            note: "wct: walked 4/4 thread(s) (batch 2, cursor 0), no cycle".to_string(),
            cursor: 0,
            batch: 2,
        },
    ]);
    let session = session_with(&dir, backend.clone(), timing(120, 60_000, 0, false));
    let job_id = start_job_with(&session, &dir, "wct-stall-guard", json!({}));

    assert!(
        wait_until(Duration::from_secs(10), || {
            !events_for(&session, &job_id, "watchdog_escalation").is_empty()
        }),
        "the worker never escalated the scripted cycle"
    );
    let samples =
        assert_stall_holds_quietly(&session, &job_id, Duration::from_millis(1_500));
    assert!(samples >= 4, "expected at least four probe windows, sampled {samples}");
    assert!(
        backend.walk_calls() >= 3,
        "busy-no-output windows must keep requesting walks"
    );

    session.shutdown();
    drop(session);
    let _ = std::fs::remove_dir_all(&dir);
}
