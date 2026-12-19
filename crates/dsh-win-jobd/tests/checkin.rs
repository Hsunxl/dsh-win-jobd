//! Wave 4 check-in timers (`docs/WAVE4_SUPERVISION.md` §1-§2) through the real dispatcher.
//!
//! The backend seam is scripted: these tests exercise timer scheduling, coalescing, fencing CAS,
//! cancellation on terminal transitions and restart durability, so they must not depend on real
//! child processes or timing of the probe loop (`probe_interval_ms` is pinned far above the test
//! duration and `startup_grace_ms` is disabled).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use dsh_win_jobd::backend::{Backend, LogGuard, LogSignal, SpawnedChild, SpawnSpec};
use dsh_win_jobd::dispatch::{decode_response_frame, process_frame, ConnectionState};
use dsh_win_jobd::session::{Session, SessionConfig, TimingConfig};
use dsh_win_jobd::unix_ms_now;
use dsh_win_jobd::MAX_CHECKIN_MS;
use jobd_proto::{HealthSample, IoCounters, JobState};
use win_ffi::job::JobObject;
use win_ffi::process::ProcessIdentity;

// --------------------------------------------------------------- scaffolding ----

/// A backend with no real process: every job keeps a live runtime and an empty log file.
struct ScriptedBackend;

impl Backend for ScriptedBackend {
    fn spawn(&self, _spec: SpawnSpec, job: JobObject) -> Result<SpawnedChild, String> {
        Ok(SpawnedChild {
            // 0 keeps the teardown ladder from signalling a real process group in tests.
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
            conpty_input: None,
            conpty_console: None,
        })
    }

    fn start_log(
        &self,
        _child: &mut SpawnedChild,
        log_path: &Path,
        _cap: u64,
        _signals: mpsc::Sender<LogSignal>,
    ) -> Result<LogGuard, String> {
        std::fs::write(log_path, b"").map_err(|error| error.to_string())?;
        Ok(LogGuard::new(()))
    }

    fn sample(&self, _job: &JobObject, _root_pid: u32, now_ms: i64) -> HealthSample {
        HealthSample {
            state: JobState::Working,
            active_processes: 1,
            cpu_time_100ns: 0,
            io: IoCounters::default(),
            root_handle_count: Some(1),
            listening_ports: Vec::new(),
            wct_cycle: None,
            echo_input_disabled: Some(false),
            drain3_novelty: None,
            sampled_at_ms: now_ms,
        }
    }

    fn close_conpty(&self, console: win_ffi::conpty::PseudoConsole) {
        drop(console);
    }
}

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn scratch(tag: &str) -> PathBuf {
    let unique = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "dsh-jobd-checkin-{tag}-{}-{unique}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("scratch dir");
    dir
}

fn timing() -> TimingConfig {
    TimingConfig {
        probe_interval_ms: 600_000,
        lease_ms: 60_000,
        startup_grace_ms: 0,
        sample_memory: false,
    }
}

fn session_with(dir: &Path, timing: TimingConfig) -> Arc<Session> {
    let cfg = SessionConfig {
        state_dir: dir.to_path_buf(),
        pipe_name: "\\\\.\\pipe\\dsh-jobd-test-checkin".to_string(),
        token_hex: "7c".repeat(32),
        pid: std::process::id(),
        user_hash: "deadbeef".to_string(),
        stop_budget_ms: 2_000,
    };
    Session::start(cfg, Arc::new(ScriptedBackend), timing).expect("session")
}

fn session(dir: &Path) -> Arc<Session> {
    session_with(dir, timing())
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

fn start_params(dir: &Path, extra: Value) -> Value {
    let mut params = json!({
        "session_id": "s1",
        "command": "cmd /c echo hi",
        "cwd": dir.to_string_lossy(),
        "done_condition": "exit_code == 0",
        "mode": "pipe",
        "log_path": dir.join("job.log").to_string_lossy(),
    });
    if let (Some(base), Some(extra)) = (params.as_object_mut(), extra.as_object()) {
        for (key, value) in extra {
            base.insert(key.clone(), value.clone());
        }
    }
    params
}

fn start_job(session: &Arc<Session>, dir: &Path, extra: Value) -> Value {
    ok(rpc(session, "start_job", start_params(dir, extra)))
}

fn job_row(session: &Arc<Session>, job_id: &str) -> Value {
    let listed = ok(rpc(session, "list_jobs", json!({})));
    listed["jobs"]
        .as_array()
        .expect("jobs array")
        .iter()
        .find(|row| row["job_id"] == json!(job_id))
        .cloned()
        .unwrap_or_else(|| panic!("job {job_id} missing from list_jobs"))
}

/// Ordered registry events after `since_seq`, decoded from the wire replay.
fn events_since(session: &Arc<Session>, since_seq: i64) -> Vec<Value> {
    let value = ok(rpc(
        session,
        "attach_events",
        json!({ "since_seq": since_seq, "limit": 1000 }),
    ));
    value["events"].as_array().cloned().unwrap_or_default()
}

/// `(seq, kind, payload)` triples for one job, in append order.
fn job_events(session: &Arc<Session>, job_id: &str, since_seq: i64) -> Vec<(i64, String, Value)> {
    events_since(session, since_seq)
        .into_iter()
        .filter(|event| event["job_id"] == json!(job_id))
        .map(|event| {
            let seq = event["seq"].as_i64().expect("event seq");
            let kind = event["kind"].as_str().unwrap_or_default().to_string();
            let payload: Value = serde_json::from_str(
                event["payload_json"].as_str().unwrap_or("null"),
            )
            .unwrap_or(Value::Null);
            (seq, kind, payload)
        })
        .collect()
}

fn checkin_events(session: &Arc<Session>, job_id: &str, since_seq: i64) -> Vec<(i64, String, Value)> {
    job_events(session, job_id, since_seq)
        .into_iter()
        .filter(|(_, kind, _)| kind.starts_with("checkin_"))
        .collect()
}

fn wait_until<F: FnMut() -> bool>(timeout: Duration, mut predicate: F) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if predicate() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn finish(session: &Arc<Session>, dir: &Path) {
    session.shutdown();
    let _ = std::fs::remove_dir_all(dir);
}

// ------------------------------------------------------------ start_job fields ----

#[test]
fn start_job_validates_timer_fields_and_arms_them() {
    let dir = scratch("validate");
    let session = session(&dir);

    // Invalid values are ERR_INVALID_REQUEST and leave no row behind.
    let too_large = MAX_CHECKIN_MS + 1;
    for extra in [
        json!({ "check_every_ms": too_large }),
        json!({ "expected_max_ms": too_large }),
        json!({ "startup_grace_ms": too_large }),
    ] {
        let (code, message, _) = error(rpc(&session, "start_job", start_params(&dir, extra)));
        assert_eq!(code, -32600, "code for invalid timer: {message}");
        assert_eq!(message, "ERR_INVALID_REQUEST");
    }
    let listed = ok(rpc(&session, "list_jobs", json!({})));
    assert_eq!(listed["jobs"].as_array().map(|jobs| jobs.len()), Some(0));

    // `0` means "not armed" and leaves both timers (and the empty contract) absent.
    let zeroed = start_job(
        &session,
        &dir,
        json!({
            "check_every_ms": 0,
            "expected_max_ms": 0,
            "startup_grace_ms": 0,
            "progress_contract": { "files": [], "log_patterns": [] }
        }),
    );
    assert!(zeroed.get("next_check_due_ms").is_none(), "row: {zeroed}");
    assert!(zeroed.get("deadline_at_ms").is_none(), "row: {zeroed}");
    let zero_row = job_row(&session, zeroed["job_id"].as_str().expect("job id"));
    for field in ["check_every_ms", "expected_max_ms", "next_check_due_ms", "deadline_at_ms", "progress_contract"] {
        assert!(zero_row.get(field).is_none(), "{field} must stay omitted: {zero_row}");
    }
    let stored = session
        .registry()
        .get_job(zeroed["job_id"].as_str().expect("job id"))
        .expect("select")
        .expect("row");
    assert_eq!(stored.startup_grace_ms, 0);
    assert_eq!(stored.progress_contract, None);

    // Armed timers are relative to the start time and returned in StartJobResult.
    let before = unix_ms_now();
    let armed = start_job(
        &session,
        &dir,
        json!({
            "check_every_ms": 3_000,
            "expected_max_ms": 5_000,
            "startup_grace_ms": 7_000,
            "progress_contract": { "files": ["C:/out/report.txt"], "log_patterns": ["DONE"] }
        }),
    );
    let after = unix_ms_now();
    let job_id = armed["job_id"].as_str().expect("job id").to_string();
    let next_due = armed["next_check_due_ms"].as_i64().expect("next_check_due_ms");
    let deadline = armed["deadline_at_ms"].as_i64().expect("deadline_at_ms");
    assert!(next_due >= before + 3_000 && next_due <= after + 3_300, "next_due={next_due} before={before} after={after}");
    assert!(deadline >= before + 5_000 && deadline <= after + 5_300, "deadline={deadline} before={before} after={after}");
    let row = job_row(&session, &job_id);
    assert_eq!(row["check_every_ms"], json!(3_000));
    assert_eq!(row["expected_max_ms"], json!(5_000));
    assert_eq!(row["next_check_due_ms"], json!(next_due));
    assert_eq!(row["deadline_at_ms"], json!(deadline));
    assert_eq!(row["progress_contract"]["files"], json!(["C:/out/report.txt"]));
    assert_eq!(row["progress_contract"]["log_patterns"], json!(["DONE"]));
    assert_eq!(stored_grace(&session, &job_id), 7_000);

    finish(&session, &dir);
}

fn stored_grace(session: &Arc<Session>, job_id: &str) -> u64 {
    session
        .registry()
        .get_job(job_id)
        .expect("select")
        .expect("row")
        .startup_grace_ms
}

#[test]
fn start_job_resolves_startup_grace_from_params_or_session_timing() {
    let dir = scratch("grace");
    let configured = TimingConfig {
        startup_grace_ms: 4_321,
        ..timing()
    };
    let session = session_with(&dir, configured);

    let defaulted = start_job(&session, &dir, json!({}));
    assert_eq!(
        stored_grace(&session, defaulted["job_id"].as_str().expect("job id")),
        4_321
    );
    let disabled = start_job(&session, &dir, json!({ "startup_grace_ms": 0 }));
    assert_eq!(
        stored_grace(&session, disabled["job_id"].as_str().expect("job id")),
        0
    );
    let overridden = start_job(&session, &dir, json!({ "startup_grace_ms": 987 }));
    assert_eq!(
        stored_grace(&session, overridden["job_id"].as_str().expect("job id")),
        987
    );

    finish(&session, &dir);
}

// -------------------------------------------------------- periodic and deadline ----

#[test]
fn periodic_checkin_fires_rolls_forward_and_wakes_waiters() {
    let dir = scratch("periodic");
    let session = session(&dir);
    let started = start_job(&session, &dir, json!({ "check_every_ms": 150 }));
    let job_id = started["job_id"].as_str().expect("job id").to_string();
    let first_due = started["next_check_due_ms"].as_i64().expect("next_check_due_ms");
    assert!(started.get("deadline_at_ms").is_none());
    let generation_before = session.wake().generation();

    let produced = wait_until(Duration::from_secs(4), || {
        checkin_events(&session, &job_id, 0).len() >= 2
    });
    assert!(produced, "expected at least two checkin_due events");
    assert!(
        session.wake().generation() > generation_before,
        "a checkin_due event must signal the wake broadcast"
    );
    let due_events = checkin_events(&session, &job_id, 0);
    let (seq0, kind0, payload0) = &due_events[0];
    let (seq1, kind1, payload1) = &due_events[1];
    assert_eq!(kind0, "checkin_due");
    assert_eq!(kind1, "checkin_due");
    assert!(seq1 > seq0);
    assert_eq!(payload0["job_id"], json!(job_id));
    assert_eq!(payload0["fencing_token"], json!(1));
    assert_eq!(payload0["check_every_ms"], json!(150));
    assert_eq!(payload0["state"], json!("working"));
    assert_eq!(payload0["due_at_ms"], json!(first_due));
    let missed = payload0["missed_periods"].as_u64().expect("missed_periods");
    assert!(missed >= 1);
    let fired0 = payload0["fired_at_ms"].as_i64().expect("fired_at_ms");
    let next0 = payload0["next_check_due_ms"].as_i64().expect("next_check_due_ms");
    assert!(fired0 >= first_due);
    assert!(next0 > fired0, "next_check_due_ms must be strictly after fired_at_ms");
    assert_eq!(next0, first_due + 150 * missed as i64);
    assert!(payload0.get("deadline_at_ms").is_none());

    // The next event accounts for the rolled due time, not the original one.
    assert_eq!(payload1["due_at_ms"], json!(next0));
    let fired1 = payload1["fired_at_ms"].as_i64().expect("fired_at_ms");
    let next1 = payload1["next_check_due_ms"].as_i64().expect("next_check_due_ms");
    assert!(fired1 >= next0);
    assert!(next1 > fired1);

    // Event rows carry the row's fencing token too.
    let wire = events_since(&session, 0);
    for event in wire.iter().filter(|event| event["kind"] == json!("checkin_due")) {
        assert_eq!(event["fencing_token"], json!(1));
    }

    finish(&session, &dir);
}

#[test]
fn deadline_fires_once_and_disarms_without_touching_periodic() {
    let dir = scratch("deadline");
    let session = session(&dir);
    let started = start_job(&session, &dir, json!({ "expected_max_ms": 150 }));
    let job_id = started["job_id"].as_str().expect("job id").to_string();
    let deadline = started["deadline_at_ms"].as_i64().expect("deadline_at_ms");
    assert!(started.get("next_check_due_ms").is_none());

    let fired = wait_until(Duration::from_secs(3), || {
        !checkin_events(&session, &job_id, 0).is_empty()
    });
    assert!(fired, "expected a checkin_deadline event");
    let events = checkin_events(&session, &job_id, 0);
    let (_, kind, payload) = &events[0];
    assert_eq!(kind, "checkin_deadline");
    assert_eq!(payload["job_id"], json!(job_id));
    assert_eq!(payload["fencing_token"], json!(1));
    assert_eq!(payload["deadline_at_ms"], json!(deadline));
    assert_eq!(payload["expected_max_ms"], json!(150));
    assert_eq!(payload["state"], json!("working"));
    assert!(payload.get("check_every_ms").is_none());
    let fired_at = payload["fired_at_ms"].as_i64().expect("fired_at_ms");
    assert!(fired_at >= deadline);

    // The deadline is disarmed in the same transaction: both columns vanish from the row.
    let row = job_row(&session, &job_id);
    assert!(row.get("expected_max_ms").is_none(), "row: {row}");
    assert!(row.get("deadline_at_ms").is_none(), "row: {row}");
    let health = ok(rpc(&session, "query_health", json!({ "job_id": job_id })));
    assert_eq!(
        health["health"]["checkin"],
        json!({
            "check_every_ms": null,
            "expected_max_ms": null,
            "next_check_due_ms": null,
            "deadline_at_ms": null,
        })
    );

    // One-shot: waiting well past two more deadline intervals produces nothing else.
    std::thread::sleep(Duration::from_millis(350));
    assert_eq!(checkin_events(&session, &job_id, 0).len(), 1);

    finish(&session, &dir);
}

#[test]
fn due_and_deadline_in_the_same_tick_emit_due_first_then_disarm() {
    let dir = scratch("both");
    let session = session(&dir);
    let started = start_job(
        &session,
        &dir,
        json!({ "check_every_ms": 150, "expected_max_ms": 150 }),
    );
    let job_id = started["job_id"].as_str().expect("job id").to_string();
    let first_due = started["next_check_due_ms"].as_i64().expect("next_check_due_ms");
    let deadline = started["deadline_at_ms"].as_i64().expect("deadline_at_ms");
    assert_eq!(first_due, deadline, "both timers armed for the same instant");

    let fired = wait_until(Duration::from_secs(3), || {
        let events = checkin_events(&session, &job_id, 0);
        events.iter().any(|(_, kind, _)| kind == "checkin_due")
            && events.iter().any(|(_, kind, _)| kind == "checkin_deadline")
    });
    assert!(fired, "expected both events");
    let events = checkin_events(&session, &job_id, 0);
    let (due_seq, _, due_payload) = events
        .iter()
        .find(|(_, kind, _)| kind == "checkin_due")
        .expect("checkin_due");
    let (deadline_seq, _, deadline_payload) = events
        .iter()
        .find(|(_, kind, _)| kind == "checkin_deadline")
        .expect("checkin_deadline");
    assert_eq!(deadline_seq, &(due_seq + 1), "due first, deadline second, same transaction");
    assert_eq!(due_payload["deadline_at_ms"], json!(deadline), "deadline is still armed when due is emitted");
    assert_eq!(due_payload["due_at_ms"], json!(first_due));
    assert_eq!(deadline_payload["check_every_ms"], json!(150), "periodic stays in force");
    assert_eq!(deadline_payload["expected_max_ms"], json!(150));
    assert_eq!(deadline_payload["deadline_at_ms"], json!(deadline));

    // After the tick the deadline is disarmed but the periodic timer keeps rolling.
    let row = job_row(&session, &job_id);
    assert_eq!(row["check_every_ms"], json!(150));
    assert!(row.get("expected_max_ms").is_none(), "row: {row}");
    assert!(row.get("deadline_at_ms").is_none(), "row: {row}");
    let next_due = row["next_check_due_ms"].as_i64().expect("next_check_due_ms");
    let first_next = due_payload["next_check_due_ms"].as_i64().expect("next_check_due_ms");
    assert!(next_due >= first_next, "next_due={next_due} first_next={first_next}");
    let health = ok(rpc(&session, "query_health", json!({ "job_id": job_id })));
    assert_eq!(health["health"]["checkin"]["check_every_ms"], json!(150));
    assert_eq!(health["health"]["checkin"]["expected_max_ms"], json!(null));
    assert_eq!(health["health"]["checkin"]["deadline_at_ms"], json!(null));
    assert!(health["health"]["checkin"]["next_check_due_ms"].is_i64());

    finish(&session, &dir);
}

#[test]
fn missed_periods_coalesce_into_one_event_with_the_first_overdue_due_time() {
    let dir = scratch("coalesce");
    let session = session(&dir);
    let started = start_job(&session, &dir, json!({}));
    let job_id = started["job_id"].as_str().expect("job id").to_string();
    let now = unix_ms_now();
    // Arm directly in the past through the registry (the scheduler stays the only emitter):
    // `set_checkin` arms at `now_ms + cadence`, so passing `now - 550` leaves the due time
    // 450 ms in the past.
    let arm_now = now - 550;
    let overdue_due = arm_now + 100;
    session
        .registry()
        .set_checkin(&job_id, 1, Some(100), None, false, None, arm_now)
        .expect("arm overdue timer");
    let produced = wait_until(Duration::from_secs(2), || {
        !checkin_events(&session, &job_id, 0).is_empty()
    });
    assert!(produced, "expected one coalesced checkin_due");
    let events = checkin_events(&session, &job_id, 0);
    assert_eq!(events.len(), 1, "overdue periods coalesce into one event: {events:?}");
    let (_, kind, payload) = &events[0];
    assert_eq!(kind, "checkin_due");
    assert_eq!(payload["due_at_ms"], json!(overdue_due));
    let missed = payload["missed_periods"].as_u64().expect("missed_periods");
    assert!(missed >= 5, "450ms over a 100ms cadence is at least 5 missed periods: {missed}");
    let fired_at = payload["fired_at_ms"].as_i64().expect("fired_at_ms");
    let next_due = payload["next_check_due_ms"].as_i64().expect("next_check_due_ms");
    assert_eq!(next_due, overdue_due + 100 * missed as i64);
    assert!(next_due > fired_at);
    let row = job_row(&session, &job_id);
    assert_eq!(row["next_check_due_ms"], json!(next_due));

    finish(&session, &dir);
}

// ------------------------------------------------------------- set_checkin CAS ----

#[test]
fn set_checkin_tri_state_contract_and_cas() {
    let dir = scratch("set-checkin");
    let session = session(&dir);
    let started = start_job(&session, &dir, json!({}));
    let job_id = started["job_id"].as_str().expect("job id").to_string();
    let token = started["fencing_token"].as_u64().expect("token");

    let before = unix_ms_now();
    let armed = ok(rpc(
        &session,
        "set_checkin",
        json!({ "job_id": job_id, "expected_fencing_token": token, "check_every_ms": 3_000 }),
    ));
    let after = unix_ms_now();
    assert_eq!(armed["job_id"], json!(job_id));
    assert_eq!(armed["fencing_token"], json!(token));
    assert_eq!(armed["check_every_ms"], json!(3_000));
    assert!(armed.get("expected_max_ms").is_none());
    let due1 = armed["next_check_due_ms"].as_i64().expect("next_check_due_ms");
    assert!(due1 >= before + 3_000 && due1 <= after + 3_300, "due1={due1}");
    assert!(armed.get("deadline_at_ms").is_none());
    assert!(armed.get("progress_contract").is_none());

    // Absent fields keep the stored timer; only expected_max_ms is armed.
    let kept = ok(rpc(
        &session,
        "set_checkin",
        json!({ "job_id": job_id, "expected_fencing_token": token, "expected_max_ms": 5_000 }),
    ));
    assert_eq!(kept["check_every_ms"], json!(3_000));
    assert_eq!(kept["next_check_due_ms"], json!(due1));
    assert_eq!(kept["expected_max_ms"], json!(5_000));
    let deadline1 = kept["deadline_at_ms"].as_i64().expect("deadline_at_ms");

    // Both present: each is re-armed relative to now.
    let replaced = ok(rpc(
        &session,
        "set_checkin",
        json!({
            "job_id": job_id,
            "expected_fencing_token": token,
            "check_every_ms": 4_000,
            "expected_max_ms": 6_000
        }),
    ));
    assert_eq!(replaced["check_every_ms"], json!(4_000));
    assert_eq!(replaced["expected_max_ms"], json!(6_000));
    let due2 = replaced["next_check_due_ms"].as_i64().expect("next_check_due_ms");
    let deadline2 = replaced["deadline_at_ms"].as_i64().expect("deadline_at_ms");
    assert!(due2 > due1);
    assert!(deadline2 > deadline1);

    // Some(0) removes exactly one timer.
    let no_due = ok(rpc(
        &session,
        "set_checkin",
        json!({ "job_id": job_id, "expected_fencing_token": token, "check_every_ms": 0 }),
    ));
    assert!(no_due.get("check_every_ms").is_none(), "{no_due}");
    assert!(no_due.get("next_check_due_ms").is_none(), "{no_due}");
    assert_eq!(no_due["expected_max_ms"], json!(6_000));
    assert_eq!(no_due["deadline_at_ms"], json!(deadline2));
    let no_deadline = ok(rpc(
        &session,
        "set_checkin",
        json!({ "job_id": job_id, "expected_fencing_token": token, "expected_max_ms": 0 }),
    ));
    assert!(no_deadline.get("expected_max_ms").is_none());
    assert!(no_deadline.get("deadline_at_ms").is_none());

    // progress_contract replaces when present, is kept when absent, and an empty one clears it.
    let contract = ok(rpc(
        &session,
        "set_checkin",
        json!({
            "job_id": job_id,
            "expected_fencing_token": token,
            "progress_contract": { "files": ["C:/out/a.bin"], "log_patterns": [] }
        }),
    ));
    assert_eq!(contract["progress_contract"]["files"], json!(["C:/out/a.bin"]));
    let kept_contract = ok(rpc(
        &session,
        "set_checkin",
        json!({ "job_id": job_id, "expected_fencing_token": token, "check_every_ms": 4_000 }),
    ));
    assert_eq!(kept_contract["progress_contract"]["files"], json!(["C:/out/a.bin"]));
    let cleared_contract = ok(rpc(
        &session,
        "set_checkin",
        json!({
            "job_id": job_id,
            "expected_fencing_token": token,
            "progress_contract": { "files": [], "log_patterns": [] }
        }),
    ));
    assert!(cleared_contract.get("progress_contract").is_none());

    // clear removes both timers and keeps the progress contract when it is absent.
    let _ = ok(rpc(
        &session,
        "set_checkin",
        json!({
            "job_id": job_id,
            "expected_fencing_token": token,
            "progress_contract": { "files": [], "log_patterns": ["OK"] }
        }),
    ));
    let cleared = ok(rpc(
        &session,
        "set_checkin",
        json!({
            "job_id": job_id,
            "expected_fencing_token": token,
            "check_every_ms": 5_000,
            "expected_max_ms": 7_000
        }),
    ));
    assert_eq!(cleared["check_every_ms"], json!(5_000));
    let cleared_both = ok(rpc(
        &session,
        "set_checkin",
        json!({ "job_id": job_id, "expected_fencing_token": token, "clear": true }),
    ));
    assert!(cleared_both.get("check_every_ms").is_none());
    assert!(cleared_both.get("next_check_due_ms").is_none());
    assert!(cleared_both.get("expected_max_ms").is_none());
    assert!(cleared_both.get("deadline_at_ms").is_none());
    assert_eq!(cleared_both["progress_contract"]["log_patterns"], json!(["OK"]));

    // clear with timer fields and out-of-range values are invalid requests and mutate nothing.
    for params in [
        json!({ "job_id": job_id, "expected_fencing_token": token, "clear": true, "check_every_ms": 0 }),
        json!({ "job_id": job_id, "expected_fencing_token": token, "clear": true, "expected_max_ms": 100 }),
        json!({ "job_id": job_id, "expected_fencing_token": token, "check_every_ms": MAX_CHECKIN_MS + 1 }),
        json!({ "job_id": job_id, "expected_fencing_token": token, "expected_max_ms": MAX_CHECKIN_MS + 1 }),
    ] {
        let (code, message, _) = error(rpc(&session, "set_checkin", params.clone()));
        assert_eq!(code, -32600, "params: {params} message: {message}");
        assert_eq!(message, "ERR_INVALID_REQUEST");
    }
    let unchanged = job_row(&session, &job_id);
    assert!(unchanged.get("check_every_ms").is_none());
    assert_eq!(unchanged["progress_contract"]["log_patterns"], json!(["OK"]));

    // A stale token carries the current token and state and changes nothing.
    let stale = token + 7;
    let (code, message, data) = error(rpc(
        &session,
        "set_checkin",
        json!({ "job_id": job_id, "expected_fencing_token": stale, "check_every_ms": 100 }),
    ));
    assert_eq!(code, -32009);
    assert_eq!(message, "ERR_STALE_FENCING_TOKEN");
    let data = data.expect("stale error data");
    assert_eq!(data["current_fencing_token"], json!(token));
    assert_eq!(data["state"], json!("working"));
    assert!(job_row(&session, &job_id).get("check_every_ms").is_none());

    // renew_lease advertises the same stale-token payload (contract §2).
    let (code, message, data) = error(rpc(
        &session,
        "renew_lease",
        json!({ "job_id": job_id, "expected_fencing_token": stale, "lease_ms": 1_000 }),
    ));
    assert_eq!(code, -32009);
    assert_eq!(message, "ERR_STALE_FENCING_TOKEN");
    let data = data.expect("stale renew data");
    assert_eq!(data["current_fencing_token"], json!(token));
    assert_eq!(data["state"], json!("working"));

    // Missing job -> ERR_JOB_NOT_FOUND.
    let (code, message, _) = error(rpc(
        &session,
        "set_checkin",
        json!({ "job_id": "no-such-job", "expected_fencing_token": 1, "check_every_ms": 100 }),
    ));
    assert_eq!(code, -32003);
    assert_eq!(message, "ERR_JOB_NOT_FOUND");

    // Terminal job -> ERR_INVALID_STATE with the current token presented.
    let settled = ok(rpc(
        &session,
        "stop_job",
        json!({ "job_id": job_id, "force_user_stop": true, "reason": "test" }),
    ));
    assert_eq!(settled["state"], json!("cancelled"));
    let terminal_token = job_row(&session, &job_id)["fencing_token"]
        .as_u64()
        .expect("token after stop");
    let (code, message, _) = error(rpc(
        &session,
        "set_checkin",
        json!({ "job_id": job_id, "expected_fencing_token": terminal_token, "check_every_ms": 100 }),
    ));
    assert_eq!(code, -32004);
    assert_eq!(message, "ERR_INVALID_STATE");

    finish(&session, &dir);
}

// ---------------------------------------------------- cancel on settle / remove ----

#[test]
fn non_terminal_transitions_keep_both_timers_armed() {
    let dir = scratch("non-terminal");
    let session = session(&dir);
    let started = start_job(
        &session,
        &dir,
        json!({ "check_every_ms": 60_000, "expected_max_ms": 120_000 }),
    );
    let job_id = started["job_id"].as_str().expect("job id").to_string();
    let armed = job_row(&session, &job_id);
    let due = armed["next_check_due_ms"].as_i64().expect("next_check_due_ms");
    let deadline = armed["deadline_at_ms"].as_i64().expect("deadline_at_ms");

    // stopping, suspected_stall, input_required and uncertain never cancel timers (wave 4 §2).
    for state in [
        JobState::Stopping,
        JobState::SuspectedStall,
        JobState::InputRequired,
        JobState::Uncertain,
    ] {
        let row = session
            .registry()
            .apply(dsh_win_jobd::registry::Transition {
                job_id: job_id.clone(),
                expected_fencing_token: None,
                bump_fencing_token: false,
                state,
                exit_code: None,
                failure_class: None,
                incident_receipt_path: None,
                settle: false,
                event_kind: "test_state".to_string(),
                event_payload_json: "{}".to_string(),
                now_ms: unix_ms_now(),
                allow_terminal: false,
            })
            .expect("non-terminal transition");
        assert_eq!(row.state, state);
        assert_eq!(row.check_every_ms, Some(60_000), "state {state:?}");
        assert_eq!(row.expected_max_ms, Some(120_000), "state {state:?}");
        assert_eq!(row.next_check_due_ms, Some(due), "state {state:?}");
        assert_eq!(row.deadline_at_ms, Some(deadline), "state {state:?}");
    }

    // set_checkin stays available on a non-terminal row even outside working.
    let updated = ok(rpc(
        &session,
        "set_checkin",
        json!({ "job_id": job_id, "expected_fencing_token": 1, "check_every_ms": 50_000 }),
    ));
    assert_eq!(updated["check_every_ms"], json!(50_000));
    assert_eq!(updated["expected_max_ms"], json!(120_000));
    assert_eq!(updated["deadline_at_ms"], json!(deadline));

    finish(&session, &dir);
}

#[test]
fn early_settle_via_stop_cancels_both_timers_and_appends_no_checkins() {
    let dir = scratch("cancel-stop");
    let session = session(&dir);
    let started = start_job(
        &session,
        &dir,
        json!({ "check_every_ms": 100, "expected_max_ms": 200 }),
    );
    let job_id = started["job_id"].as_str().expect("job id").to_string();
    let armed = job_row(&session, &job_id);
    assert_eq!(armed["check_every_ms"], json!(100));
    assert_eq!(armed["expected_max_ms"], json!(200));
    assert!(armed.get("next_check_due_ms").is_some());
    assert!(armed.get("deadline_at_ms").is_some());

    // Early completion through the stop ladder (the real terminal path).
    let stopped = ok(rpc(
        &session,
        "stop_job",
        json!({ "job_id": job_id, "force_user_stop": true, "reason": "done early" }),
    ));
    assert_eq!(stopped["state"], json!("cancelled"));
    let settled_at_seq = events_since(&session, 0)
        .iter()
        .filter(|event| event["job_id"] == json!(job_id))
        .filter_map(|event| event["seq"].as_i64())
        .max()
        .expect("settled event");
    let row = job_row(&session, &job_id);
    for field in ["check_every_ms", "expected_max_ms", "next_check_due_ms", "deadline_at_ms", "progress_contract"] {
        assert!(row.get(field).is_none(), "terminal row must clear {field}: {row}");
    }
    let stored = session
        .registry()
        .get_job(&job_id)
        .expect("select")
        .expect("row");
    assert_eq!(stored.check_every_ms, None);
    assert_eq!(stored.expected_max_ms, None);
    assert_eq!(stored.next_check_due_ms, None);
    assert_eq!(stored.deadline_at_ms, None);

    // Wait past two periodic periods and past the original deadline: nothing may fire.
    std::thread::sleep(Duration::from_millis(450));
    let after = checkin_events(&session, &job_id, settled_at_seq);
    assert!(after.is_empty(), "terminal job must not emit checkin events: {after:?}");

    finish(&session, &dir);
}

#[test]
fn natural_completion_and_remove_job_cancel_both_timers() {
    let dir = scratch("cancel-remove");
    let session = session(&dir);

    // Natural completion through the shared Transition terminal path.
    let completed = start_job(
        &session,
        &dir,
        json!({
            "check_every_ms": 100,
            "expected_max_ms": 200,
            "progress_contract": { "files": ["C:/out/x"], "log_patterns": [] }
        }),
    );
    let completed_id = completed["job_id"].as_str().expect("job id").to_string();
    let settled_row = session
        .registry()
        .apply(dsh_win_jobd::registry::Transition {
            job_id: completed_id.clone(),
            expected_fencing_token: None,
            bump_fencing_token: false,
            state: JobState::Completed,
            exit_code: Some(0),
            failure_class: None,
            incident_receipt_path: None,
            settle: true,
            event_kind: "settled".to_string(),
            event_payload_json: "{\"state\":\"completed\"}".to_string(),
            now_ms: unix_ms_now(),
            allow_terminal: false,
        })
        .expect("settle completed");
    assert_eq!(settled_row.state, JobState::Completed);
    assert_eq!(settled_row.check_every_ms, None);
    assert_eq!(settled_row.expected_max_ms, None);
    assert_eq!(settled_row.next_check_due_ms, None);
    assert_eq!(settled_row.deadline_at_ms, None);
    assert_eq!(settled_row.progress_contract, None);
    let completed_seq = events_since(&session, 0)
        .iter()
        .filter(|event| event["job_id"] == json!(completed_id))
        .filter_map(|event| event["seq"].as_i64())
        .max()
        .expect("settled event");

    // remove_job deletes the row before either timer fires.
    let removed_job = start_job(
        &session,
        &dir,
        json!({ "check_every_ms": 150, "expected_max_ms": 200 }),
    );
    let removed_id = removed_job["job_id"].as_str().expect("job id").to_string();
    let removed_token = removed_job["fencing_token"].as_u64().expect("token");
    let removed = ok(rpc(
        &session,
        "remove_job",
        json!({ "job_id": removed_id, "expected_fencing_token": removed_token }),
    ));
    assert_eq!(removed["removed"], json!(true));
    let removed_seq = events_since(&session, 0)
        .iter()
        .filter(|event| event["job_id"] == json!(removed_id))
        .filter_map(|event| event["seq"].as_i64())
        .max()
        .expect("removed event");

    // Wait past two periods and the deadline: neither job emits anything afterwards.
    std::thread::sleep(Duration::from_millis(450));
    assert!(checkin_events(&session, &completed_id, completed_seq).is_empty());
    assert!(checkin_events(&session, &removed_id, removed_seq).is_empty());
    let listed = ok(rpc(&session, "list_jobs", json!({})));
    assert!(listed["jobs"]
        .as_array()
        .expect("jobs array")
        .iter()
        .all(|row| row["job_id"] != json!(removed_id)));

    finish(&session, &dir);
}

// ------------------------------------------------------------- restart durability ----

#[test]
fn restart_fires_overdue_timer_once_with_coalescing() {
    let dir = scratch("restart");
    let first = session(&dir);
    let started = start_job(&first, &dir, json!({ "check_every_ms": 300, "expected_max_ms": 60_000 }));
    let job_id = started["job_id"].as_str().expect("job id").to_string();
    let first_due = started["next_check_due_ms"].as_i64().expect("next_check_due_ms");
    let deadline = started["deadline_at_ms"].as_i64().expect("deadline_at_ms");
    assert!(checkin_events(&first, &job_id, 0).is_empty());
    first.shutdown();
    drop(first);

    // Let the persisted due time pass while no daemon is running.
    std::thread::sleep(Duration::from_millis(1_000));
    let second = session(&dir);
    let produced = wait_until(Duration::from_secs(3), || {
        !checkin_events(&second, &job_id, 0).is_empty()
    });
    assert!(produced, "overdue timer must fire on the first tick after restart");
    let events = checkin_events(&second, &job_id, 0);
    let due_events: Vec<&(i64, String, Value)> = events
        .iter()
        .filter(|(_, kind, _)| kind == "checkin_due")
        .collect();
    assert_eq!(due_events.len(), 1, "overdue periods coalesce into one event: {due_events:?}");
    let (_, _, payload) = due_events[0];
    assert_eq!(payload["job_id"], json!(job_id));
    assert_eq!(payload["due_at_ms"], json!(first_due));
    let missed = payload["missed_periods"].as_u64().expect("missed_periods");
    assert!(missed >= 3, "~1s over a 300ms cadence is at least 3 periods: {missed}");
    let fired_at = payload["fired_at_ms"].as_i64().expect("fired_at_ms");
    let next_due = payload["next_check_due_ms"].as_i64().expect("next_check_due_ms");
    assert!(fired_at >= first_due);
    assert_eq!(next_due, first_due + 300 * missed as i64);
    assert!(next_due > fired_at);
    // The deadline survived the restart armed and untouched (it is 60s out).
    let row = job_row(&second, &job_id);
    assert_eq!(row["deadline_at_ms"], json!(deadline));
    assert_eq!(row["check_every_ms"], json!(300));
    let current_next = row["next_check_due_ms"].as_i64().expect("next_check_due_ms");
    assert!(current_next >= next_due, "current_next={current_next} next_due={next_due}");
    assert_eq!((current_next - first_due) % 300, 0, "the tick rolled by whole periods");

    finish(&second, &dir);
}

// --------------------------------------------------------- list_jobs and query_health ----

#[test]
fn list_jobs_and_query_health_report_checkin_and_optional_probes() {
    let dir = scratch("health");
    let session = session(&dir);
    let probe_file = dir.join("result.txt");
    std::fs::write(&probe_file, b"hello").expect("write probe file");
    let started = start_job(
        &session,
        &dir,
        json!({
            "check_every_ms": 60_000,
            "expected_max_ms": 90_000,
            "progress_contract": { "files": ["C:/out/x"], "log_patterns": ["DONE"] }
        }),
    );
    let job_id = started["job_id"].as_str().expect("job id").to_string();
    let next_due = started["next_check_due_ms"].as_i64().expect("next_check_due_ms");
    let deadline = started["deadline_at_ms"].as_i64().expect("deadline_at_ms");

    let row = job_row(&session, &job_id);
    assert_eq!(row["check_every_ms"], json!(60_000));
    assert_eq!(row["expected_max_ms"], json!(90_000));
    assert_eq!(row["next_check_due_ms"], json!(next_due));
    assert_eq!(row["deadline_at_ms"], json!(deadline));
    assert_eq!(row["progress_contract"]["files"], json!(["C:/out/x"]));
    assert_eq!(row["progress_contract"]["log_patterns"], json!(["DONE"]));

    // Without probes: checkin is always present, memory/files are absent.
    let plain = ok(rpc(&session, "query_health", json!({ "job_id": job_id })));
    let health = &plain["health"];
    assert_eq!(
        health["checkin"],
        json!({
            "check_every_ms": 60_000,
            "expected_max_ms": 90_000,
            "next_check_due_ms": next_due,
            "deadline_at_ms": deadline,
        })
    );
    assert!(health.get("memory").is_none(), "health: {health}");
    assert!(health.get("files").is_none(), "health: {health}");

    // Requested probes only: memory under `memory`, files under `files`.
    let probed = ok(rpc(
        &session,
        "query_health",
        json!({
            "job_id": job_id,
            "probes": { "memory": true, "files": [probe_file.to_string_lossy()] }
        }),
    ));
    let health = &probed["health"];
    assert_eq!(health["checkin"]["check_every_ms"], json!(60_000));
    assert_eq!(health["memory"]["working_set_bytes"], json!(0));
    assert_eq!(health["memory"]["processes"], json!([]));
    let files = health["files"].as_array().expect("files array");
    assert_eq!(files.len(), 1);
    assert_eq!(files[0]["path"], json!(probe_file.to_string_lossy()));
    assert_eq!(files[0]["exists"], json!(true));
    assert_eq!(files[0]["size_bytes"], json!(5));
    assert!(files[0]["modified_at_ms"].is_i64());

    // A later plain query must not leak the optional probes that were requested earlier.
    let plain_again = ok(rpc(&session, "query_health", json!({ "job_id": job_id })));
    assert!(plain_again["health"].get("memory").is_none());
    assert!(plain_again["health"].get("files").is_none());

    // Explicit empty probe lists behave like an absent probe request.
    let empty = ok(rpc(
        &session,
        "query_health",
        json!({ "job_id": job_id, "probes": { "memory": false, "files": [] } }),
    ));
    assert!(empty["health"].get("memory").is_none());
    assert!(empty["health"].get("files").is_none());

    finish(&session, &dir);
}
