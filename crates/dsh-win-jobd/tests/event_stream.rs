//! Event-stream integrity against a real `--serve` daemon.
//!
//! Wire contract (`docs/CONTRACT_V1.md`, `docs/WAVE2_CONTRACT.md` §2.4, `jobd-proto/types.rs`):
//! `job_events.seq` is append-only and strictly increasing; `attach_events(since_seq, limit)`
//! replays every event with `seq > since_seq` in ascending order, at most `limit` (clamped to
//! 1000, default 100) per call. `attach_events` is a replay tail, not a subscription: a client
//! resumes from the last sequence it applied, and every event committed while it was away must
//! reappear exactly once.
//!
//! Each test boots its own daemon binary with a unique `--pipe` name and its own temporary state
//! directory, drives real jobs so the daemon's probe loop and lease watchdog emit `auto_renewed`,
//! `input_required`, `lease_expired` and `watchdog_escalation`, adds explicit `renew_lease` /
//! `apply_watchdog_verdict` / `stop_job` / `remove_job` events, and tears everything down again.
//! The tests are serialised inside this binary because a real `stop_job` raises a console control
//! event and sibling tests must not trade events with it.

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use dsh_win_jobd::unix_ms_now;
use jobd_proto::{AttachEventsResult, RegistryEvent};
use serde_json::{json, Value};
use win_ffi::pipe::{self, IoStatus};
use win_ffi::sys::OwnedHandle;

/// Process-wide guard: one real daemon and its console events at a time inside this binary.
static SERIAL: Mutex<()> = Mutex::new(());

fn serial_guard() -> std::sync::MutexGuard<'static, ()> {
    match SERIAL.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn unique_name(tag: &str) -> String {
    let nonce = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("dsh-event-stream-{tag}-{}-{nonce}", std::process::id())
}

// --------------------------------------------------------------- temp dirs ---

/// A scratch directory that retries removal: Windows keeps handles briefly after a hard kill.
struct Scratch {
    dir: PathBuf,
}

impl Scratch {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(unique_name(tag));
        std::fs::create_dir_all(&dir).expect("create scratch dir");
        Self { dir }
    }

    fn path(&self) -> &Path {
        &self.dir
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        for _ in 0..40 {
            if !self.dir.exists() {
                return;
            }
            let _ = std::fs::remove_dir_all(&self.dir);
            if !self.dir.exists() {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

// ------------------------------------------------------------------ daemon ---

struct Daemon {
    pipe_name: String,
    token: String,
    child: Option<Child>,
    stderr: Arc<Mutex<String>>,
}

impl Daemon {
    fn boot(state_dir: &Path, tag: &str, lease_ms: u64, probe_interval_ms: u64) -> Self {
        let pipe_name = format!("\\\\.\\pipe\\{}", unique_name(tag));
        let lease = lease_ms.to_string();
        let probe = probe_interval_ms.to_string();
        let mut child = Command::new(env!("CARGO_BIN_EXE_dsh-win-jobd"))
            .args([
                "--serve",
                "--state-dir",
                state_dir.to_str().expect("utf8 state dir"),
                "--pipe",
                &pipe_name,
                "--lease-ms",
                lease.as_str(),
                "--probe-interval-ms",
                probe.as_str(),
                // Wave 4: the 5-minute startup grace would renew the silent sleeper forever; this
                // test measures the pre-grace escalation clock (lease expiry while offline).
                "--startup-grace-ms",
                "0",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn dsh-win-jobd --serve");
        let stderr = Arc::new(Mutex::new(String::new()));
        if let Some(stream) = child.stderr.take() {
            let sink = Arc::clone(&stderr);
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream);
                let mut line = String::new();
                while reader.read_line(&mut line).unwrap_or(0) > 0 {
                    if let Ok(mut guard) = sink.lock() {
                        guard.push_str(&line);
                    }
                    line.clear();
                }
            });
        }
        let stdout = child.stdout.take().expect("piped stdout");
        let (tx, rx): (_, Receiver<String>) = channel();
        std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            let _ = reader.read_line(&mut line);
            let _ = tx.send(line);
        });
        let line = rx.recv_timeout(Duration::from_secs(30)).unwrap_or_else(|_| {
            let detail = stderr.lock().map(|guard| guard.clone()).unwrap_or_default();
            panic!("no startup banner within 30 s; stderr: {detail}");
        });
        let banner: Value = serde_json::from_str(line.trim())
            .unwrap_or_else(|error| panic!("bad startup banner {line:?}: {error}"));
        let token = banner["token"]
            .as_str()
            .expect("banner carries the handshake token")
            .to_string();
        Self {
            pipe_name,
            token,
            child: Some(child),
            stderr,
        }
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    fn diagnostics(&self) -> String {
        self.stderr.lock().map(|guard| guard.clone()).unwrap_or_default()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.stop();
    }
}

// -------------------------------------------------------------- connection ---

#[derive(Debug)]
struct RpcError {
    code: i32,
    message: String,
    data: Option<Value>,
}

struct Connection {
    handle: OwnedHandle,
    next_id: u64,
}

impl Connection {
    fn connect(pipe_name: &str, token: &str, client_name: &str) -> Self {
        let handle = connect_pipe(pipe_name);
        let mut connection = Self { handle, next_id: 1 };
        let hello = connection.ok(
            "hello",
            json!({ "token": token, "client_name": client_name, "proto_version": 1 }),
        );
        assert_eq!(hello["proto_version"], json!(1), "hello must negotiate proto 1");
        connection
    }

    fn call(&mut self, method: &str, params: Value) -> Result<Value, RpcError> {
        let id = self.next_id;
        self.next_id += 1;
        let request = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        write_frame(&mut self.handle, request.to_string().as_bytes());
        let payload = read_frame(&mut self.handle);
        let reply: Value = serde_json::from_slice(&payload)
            .unwrap_or_else(|error| panic!("{method}: reply is not JSON: {error}"));
        assert_eq!(reply["id"], json!(id), "{method}: reply id mismatch: {reply}");
        if let Some(error) = reply.get("error").filter(|value| !value.is_null()) {
            return Err(RpcError {
                code: error["code"].as_i64().unwrap_or(0) as i32,
                message: error["message"].as_str().unwrap_or("").to_string(),
                data: error.get("data").cloned(),
            });
        }
        Ok(reply.get("result").cloned().unwrap_or(Value::Null))
    }

    fn ok(&mut self, method: &str, params: Value) -> Value {
        match self.call(method, params) {
            Ok(value) => value,
            Err(error) => panic!(
                "{method} failed: code {} message {:?} data {:?}",
                error.code, error.message, error.data
            ),
        }
    }
}

fn connect_pipe(pipe_name: &str) -> OwnedHandle {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match pipe::connect_to_named_pipe(pipe_name, false) {
            Ok(handle) => return handle,
            Err(error) => {
                if Instant::now() >= deadline {
                    panic!("could not connect to {pipe_name}: {error}");
                }
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    }
}

fn write_frame(handle: &mut OwnedHandle, payload: &[u8]) {
    let frame = jobd_proto::encode_frame(payload).expect("encode frame");
    let mut written = 0usize;
    while written < frame.len() {
        match pipe::write(handle.handle(), &frame[written..], None).expect("pipe write") {
            IoStatus::Complete(count) => written += count,
            other => panic!("unexpected write status {other:?}"),
        }
    }
}

fn read_frame(handle: &mut OwnedHandle) -> Vec<u8> {
    let mut header = [0u8; 4];
    read_exact(handle, &mut header);
    let declared = u32::from_le_bytes(header) as usize;
    let mut payload = vec![0u8; declared];
    read_exact(handle, &mut payload);
    payload
}

fn read_exact(handle: &mut OwnedHandle, buffer: &mut [u8]) {
    let mut filled = 0usize;
    while filled < buffer.len() {
        match pipe::read(handle.handle(), &mut buffer[filled..], None).expect("pipe read") {
            IoStatus::Complete(0) => panic!("pipe closed during frame"),
            IoStatus::Complete(count) => filled += count,
            other => panic!("unexpected read status {other:?}"),
        }
    }
}

// -------------------------------------------------------------- event log ---

/// A paging reader that enforces the replay contract on every `attach_events` page.
struct EventLog {
    cursor: i64,
    events: Vec<RegistryEvent>,
}

impl EventLog {
    fn new(since_seq: i64) -> Self {
        Self {
            cursor: since_seq,
            events: Vec::new(),
        }
    }

    /// Fetch one page. Every event must be the exact next sequence: no hole, no duplicate,
    /// no reordering inside the page; `payload_json` must decode as JSON.
    fn page(&mut self, connection: &mut Connection, limit: Option<u32>) -> usize {
        let mut params = json!({ "since_seq": self.cursor });
        if let Some(limit) = limit {
            params["limit"] = json!(limit);
        }
        let value = connection.ok("attach_events", params);
        let page: AttachEventsResult = serde_json::from_value(value)
            .expect("attach_events result must match AttachEventsResult");
        if let Some(limit) = limit {
            let bound = limit.max(1) as usize;
            assert!(
                page.events.len() <= bound,
                "attach_events returned {} events for limit {limit}",
                page.events.len()
            );
        }
        let count = page.events.len();
        for event in page.events {
            let expected = if self.cursor < 0 { 1 } else { self.cursor + 1 };
            assert_eq!(
                event.seq, expected,
                "attach_events(since_seq={}) returned seq {} where exactly {} was due",
                self.cursor, event.seq, expected
            );
            assert!(event.ts_ms > 0, "event {} has no timestamp: {event:?}", event.seq);
            assert!(event.fencing_token >= 1, "event {} has no fencing token: {event:?}", event.seq);
            assert!(!event.job_id.is_empty(), "event {} has no job id", event.seq);
            assert!(
                serde_json::from_str::<Value>(&event.payload_json).is_ok(),
                "event {} payload_json is not JSON: {:?}",
                event.seq, event.payload_json
            );
            self.cursor = event.seq;
            self.events.push(event);
        }
        count
    }

    fn drain(&mut self, connection: &mut Connection, limit: Option<u32>) -> usize {
        let started = self.events.len();
        loop {
            if self.page(connection, limit) == 0 {
                break;
            }
        }
        self.events.len() - started
    }

    fn pump_until<F>(
        &mut self,
        connection: &mut Connection,
        limit: Option<u32>,
        deadline: Instant,
        predicate: F,
    ) -> bool
    where
        F: Fn(&[RegistryEvent]) -> bool,
    {
        loop {
            if predicate(&self.events) {
                return true;
            }
            if self.page(connection, limit) > 0 {
                continue;
            }
            if Instant::now() >= deadline {
                return predicate(&self.events);
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

// ---------------------------------------------------------------- helpers ---

fn start_job(connection: &mut Connection, scratch: &Path, tag: &str, command: &str, lease_ms: u64) -> String {
    let log_path = scratch.join(format!("{tag}.log"));
    let result = connection.ok(
        "start_job",
        json!({
            "session_id": "event-stream",
            "command": command,
            "cwd": scratch.to_str().expect("utf8 cwd"),
            "done_condition": "",
            "mode": "pipe",
            "log_path": log_path.to_str().expect("utf8 log path"),
            "lease_ms": lease_ms,
            "output_bytes_cap": 1_048_576_u64,
        }),
    );
    assert_eq!(
        result["state"], json!("working"),
        "start_job must hand back a working job: {result}"
    );
    result["job_id"].as_str().expect("start_job job_id").to_string()
}

fn has_event(events: &[RegistryEvent], kind: &str, job_id: &str) -> bool {
    events.iter().any(|event| event.kind == kind && event.job_id == job_id)
}

fn events_matching<'a>(events: &'a [RegistryEvent], kind: &str, job_id: &str) -> Vec<&'a RegistryEvent> {
    events
        .iter()
        .filter(|event| event.kind == kind && event.job_id == job_id)
        .collect()
}

fn describe(events: &[RegistryEvent]) -> String {
    events
        .iter()
        .map(|event| {
            format!(
                "{}:{}:{}",
                event.seq,
                event.kind,
                &event.job_id[..event.job_id.len().min(8)]
            )
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn assert_same_history(left: &[RegistryEvent], right: &[RegistryEvent]) {
    assert_eq!(left.len(), right.len(), "histories differ in length");
    for (index, (a, b)) in left.iter().zip(right).enumerate() {
        assert_eq!(a.seq, b.seq, "index {index}");
        assert_eq!(a.job_id, b.job_id, "index {index} seq {}", a.seq);
        assert_eq!(a.ts_ms, b.ts_ms, "index {index} seq {}", a.seq);
        assert_eq!(a.fencing_token, b.fencing_token, "index {index} seq {}", a.seq);
        assert_eq!(a.kind, b.kind, "index {index} seq {}", a.seq);
        assert_eq!(a.payload_json, b.payload_json, "index {index} seq {}", a.seq);
    }
}

fn job_row(connection: &mut Connection, job_id: &str) -> Value {
    let list = connection.ok("list_jobs", json!({}));
    list["jobs"]
        .as_array()
        .expect("jobs array")
        .iter()
        .find(|row| row["job_id"] == json!(job_id))
        .cloned()
        .unwrap_or_else(|| panic!("job {job_id} missing from list_jobs"))
}

fn current_token(connection: &mut Connection, job_id: &str) -> u64 {
    job_row(connection, job_id)["fencing_token"]
        .as_u64()
        .expect("fencing_token on the row")
}

/// Drive one fencing-CAS call; a `-32009` carries the current token, which contract §2 says to retry.
fn retry_on_stale<F>(connection: &mut Connection, job_id: &str, mut call: F) -> Value
where
    F: FnMut(&mut Connection, u64) -> Result<Value, RpcError>,
{
    let mut token = current_token(connection, job_id);
    for attempt in 0..5 {
        match call(connection, token) {
            Ok(value) => return value,
            Err(error) if error.code == -32009 => {
                let data = error
                    .data
                    .unwrap_or_else(|| panic!("stale token error without data on attempt {attempt}"));
                token = data["current_fencing_token"]
                    .as_u64()
                    .unwrap_or_else(|| panic!("stale token error without current_fencing_token: {data}"));
            }
            Err(error) => panic!(
                "fencing call failed: code {} message {:?} data {:?}",
                error.code, error.message, error.data
            ),
        }
    }
    panic!("fencing CAS kept refusing a fresh token for job {job_id}");
}

// ------------------------------------------------------------------ tests ---

#[test]
fn real_daemon_event_stream_is_exactly_once_and_resumes_across_disconnect() {
    let _serial = serial_guard();
    let scratch = Scratch::new("events-resume");
    let mut daemon = Daemon::boot(scratch.path(), "resume", 400, 150);
    let mut first = Connection::connect(&daemon.pipe_name, &daemon.token, "event-stream-first");

    // A fresh registry replays nothing at seq 0.
    let mut probe = EventLog::new(0);
    assert_eq!(probe.page(&mut first, Some(10)), 0, "fresh registry must have no events");

    // Prompt job: a quiet tree whose log tail ends in `Password:` makes the probe loop emit
    // `input_required`. Quick job: `cmd /c exit 0` settles on its own and yields `settled`.
    let prompt_id = start_job(
        &mut first,
        scratch.path(),
        "prompt",
        r#"node -e "console.log('Password:'); setTimeout(function () {}, 30000)""#,
        400,
    );
    let quick_id = start_job(&mut first, scratch.path(), "quick", "cmd /c exit 0", 60_000);

    let mut history = EventLog::new(0);
    let deadline = Instant::now() + Duration::from_secs(20);
    let reached = history.pump_until(&mut first, Some(2), deadline, |events| {
        has_event(events, "input_required", &prompt_id)
            && events.iter().any(|event| event.job_id == quick_id && event.kind == "settled")
    });
    assert!(
        reached,
        "prompt job never reached input_required or quick job never settled; events [{}]; daemon stderr: {}",
        describe(&history.events),
        daemon.diagnostics()
    );

    // Client-issued events on a live job: renew_lease bumps the token and writes
    // `lease_renewed`; NUDGE_FOREGROUND writes `foreground_nudge` without moving the state.
    let renewed = retry_on_stale(&mut first, &prompt_id, |connection, token| {
        connection.call(
            "renew_lease",
            json!({ "job_id": prompt_id, "expected_fencing_token": token, "lease_ms": 60_000 }),
        )
    });
    assert!(
        renewed["fencing_token"].as_u64().unwrap_or(0) > 1,
        "renew_lease must bump the token: {renewed}"
    );
    let nudged = retry_on_stale(&mut first, &prompt_id, |connection, token| {
        connection.call(
            "apply_watchdog_verdict",
            json!({
                "job_id": prompt_id,
                "expected_fencing_token": token,
                "verdict": "NUDGE_FOREGROUND",
                "reason": "event stream test",
            }),
        )
    });
    assert_eq!(
        nudged["state"], json!("input_required"),
        "NUDGE_FOREGROUND must not move the state: {nudged}"
    );

    let stopped = first.ok(
        "stop_job",
        json!({ "job_id": prompt_id, "force_user_stop": true, "reason": "event stream test" }),
    );
    assert_eq!(stopped["state"], json!("cancelled"), "stop_job must settle cancelled: {stopped}");
    let removed = first.ok("remove_job", json!({ "job_id": quick_id }));
    assert_eq!(removed["removed"], json!(true), "remove_job must drop the settled job: {removed}");

    let required_before = [
        ("registered", prompt_id.as_str()),
        ("working", prompt_id.as_str()),
        ("auto_renewed", prompt_id.as_str()),
        ("input_required", prompt_id.as_str()),
        ("lease_renewed", prompt_id.as_str()),
        ("foreground_nudge", prompt_id.as_str()),
        ("stopping", prompt_id.as_str()),
        ("settled", prompt_id.as_str()),
        ("registered", quick_id.as_str()),
        ("working", quick_id.as_str()),
        ("settled", quick_id.as_str()),
        ("removed", quick_id.as_str()),
    ];
    let deadline = Instant::now() + Duration::from_secs(15);
    let collected = history.pump_until(&mut first, Some(2), deadline, |events| {
        required_before
            .iter()
            .all(|(kind, job_id)| has_event(events, kind, job_id))
    });
    assert!(
        collected,
        "missing pre-disconnect events; have [{}]; daemon stderr: {}",
        describe(&history.events),
        daemon.diagnostics()
    );
    // Wave 5: a stop owns the settlement before it signals (`claim_stop`), so the settled event
    // payload must say `cancelled` with no exit code instead of racing the log monitor into
    // `failed(exit_code: STATUS_CONTROL_C_EXIT)`.
    let stopped_settled: Vec<&RegistryEvent> = history
        .events
        .iter()
        .filter(|event| event.job_id == prompt_id && event.kind == "settled")
        .collect();
    assert_eq!(stopped_settled.len(), 1, "exactly one settled event for the stopped job");
    let stopped_payload: Value =
        serde_json::from_str(&stopped_settled[0].payload_json).expect("settled payload json");
    assert_eq!(
        stopped_payload["state"],
        json!("cancelled"),
        "stop-settled payload must report cancelled: {stopped_payload}"
    );
    assert!(
        stopped_payload.get("exit_code").is_none() || stopped_payload["exit_code"].is_null(),
        "stop-settled payload must not carry an exit code: {stopped_payload}"
    );
    assert!(
        !stopped_payload
            .get("failure_class")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .starts_with("exit_code:"),
        "stop-settled payload must not carry an exit_code failure class: {stopped_payload}"
    );
    let before_sleeper_len = history.events.len();

    // Start the sleeper and disconnect the only client immediately: the lease watchdog and the
    // probe loop must go on emitting `lease_expired` and `watchdog_escalation` with nobody attached.
    let sleeper_id = start_job(
        &mut first,
        scratch.path(),
        "sleeper",
        r#"node -e "setTimeout(function () {}, 30000)""#,
        400,
    );
    history.drain(&mut first, Some(2));
    let offline_from_seq = history.cursor;
    let before_disconnect = history.events.clone();
    assert_eq!(
        before_disconnect.len(),
        before_sleeper_len + 2,
        "start_job must commit exactly registered + working for the sleeper; have [{}]",
        describe(&before_disconnect[before_sleeper_len..])
    );
    assert_eq!(offline_from_seq, before_disconnect.len() as i64, "history starts at seq 1");
    drop(first);
    let disconnected_at_ms = unix_ms_now();
    std::thread::sleep(Duration::from_millis(3200));
    let reconnected_at_ms = unix_ms_now();

    // Reconnect with a fresh connection and a fresh client name, resuming at the last seq the
    // previous connection applied: the offline window must replay without a hole or a duplicate.
    let mut second = Connection::connect(&daemon.pipe_name, &daemon.token, "event-stream-second");
    let mut resumed = EventLog::new(offline_from_seq);
    let offline_count = resumed.drain(&mut second, Some(2));
    assert!(
        offline_count >= 2,
        "the disconnected window produced {offline_count} events; expected at least lease_expired + watchdog_escalation; events [{}]; daemon stderr: {}",
        describe(&resumed.events),
        daemon.diagnostics()
    );
    assert_eq!(
        resumed.events.first().map(|event| event.seq),
        Some(offline_from_seq + 1),
        "resume must continue at the first unseen seq"
    );
    for kind in ["lease_expired", "watchdog_escalation"] {
        let event = resumed
            .events
            .iter()
            .find(|event| event.kind == kind && event.job_id == sleeper_id)
            .unwrap_or_else(|| {
                panic!(
                    "{kind} was not produced for {sleeper_id} while no client was connected; offline events [{}]; daemon stderr: {}",
                    describe(&resumed.events),
                    daemon.diagnostics()
                )
            });
        assert!(
            event.ts_ms >= disconnected_at_ms && event.ts_ms <= reconnected_at_ms,
            "{kind} ts_ms {} is outside the offline window {disconnected_at_ms}..={reconnected_at_ms}",
            event.ts_ms
        );
        if kind == "watchdog_escalation" {
            let payload: Value = serde_json::from_str(&event.payload_json).expect("escalation payload");
            assert_eq!(payload["job_id"], json!(sleeper_id));
            assert_eq!(payload["fencing_token"], json!(event.fencing_token));
            assert!(
                payload["reason"].as_str().unwrap_or("").contains("silent"),
                "escalation reason must name the silent window: {payload}"
            );
            assert!(payload["health"].is_object(), "escalation carries health: {payload}");
            assert!(payload["tail_excerpt"].is_string(), "escalation carries the tail excerpt: {payload}");
        }
    }

    let mut combined = before_disconnect.clone();
    combined.extend(resumed.events.iter().cloned());
    assert_eq!(
        combined.last().map(|event| event.seq),
        Some(offline_from_seq + offline_count as i64),
        "the merged history must end at the last resumed event"
    );
    for (index, event) in combined.iter().enumerate() {
        assert_eq!(
            event.seq,
            index as i64 + 1,
            "combined history has a hole or duplicate at index {index}"
        );
    }

    // A replay from 0 on the new connection reproduces the merged history byte for byte.
    let mut replay = EventLog::new(0);
    replay.drain(&mut second, Some(3));
    assert_same_history(&replay.events, &combined);

    // `since_seq = -1` is the frozen "from the beginning" spelling (used by gates G3 and G7).
    let mut from_negative = EventLog::new(-1);
    from_negative.drain(&mut second, Some(4));
    assert_same_history(&from_negative.events, &combined);

    // Resuming at the last seq returns nothing; a mid-history cursor starts at the next seq.
    let last_seq = combined.last().map(|event| event.seq).expect("history is not empty");
    let mut at_end = EventLog::new(last_seq);
    assert_eq!(at_end.page(&mut second, Some(10)), 0, "since_seq at the tail must replay nothing");
    let mut middle = EventLog::new(5);
    middle.drain(&mut second, Some(2));
    assert_eq!(middle.events.first().map(|event| event.seq), Some(6));
    assert_same_history(&middle.events, &combined[5..]);

    // Clamps: limit=0 behaves as limit=1, and an omitted limit caps the page at 100.
    let clamped: AttachEventsResult = serde_json::from_value(
        second.ok("attach_events", json!({ "since_seq": 0, "limit": 0 })),
    )
    .expect("attach_events result");
    assert_eq!(clamped.events.len(), 1, "limit=0 is clamped up to one event");
    assert_eq!(clamped.events[0].seq, 1);
    let defaulted: AttachEventsResult =
        serde_json::from_value(second.ok("attach_events", json!({ "since_seq": 0 })))
            .expect("attach_events result");
    assert_eq!(
        defaulted.events.len(),
        combined.len().min(100),
        "an omitted limit defaults to a 100-event page"
    );

    let stopped = second.ok(
        "stop_job",
        json!({ "job_id": sleeper_id, "force_user_stop": true, "reason": "event stream cleanup" }),
    );
    assert_eq!(stopped["state"], json!("cancelled"));
    drop(second);
    daemon.stop();
}

#[test]
fn concurrent_appends_keep_seq_ordered_and_the_log_survives_a_restart() {
    let _serial = serial_guard();
    let scratch = Scratch::new("events-concurrent");
    let mut daemon = Daemon::boot(scratch.path(), "concurrent", 400, 150);
    let writers = 4usize;
    let per_writer = 3usize;
    let stop_reader = Arc::new(AtomicBool::new(false));

    // One reader pages `attach_events` with a tiny limit while four client connections append.
    // Every page must stay contiguous, ordered and duplicate-free while the log is growing.
    let reader = {
        let pipe_name = daemon.pipe_name.clone();
        let token = daemon.token.clone();
        let stop = Arc::clone(&stop_reader);
        std::thread::spawn(move || {
            let mut connection = Connection::connect(&pipe_name, &token, "event-stream-reader");
            let mut log = EventLog::new(0);
            while !stop.load(Ordering::SeqCst) {
                if log.page(&mut connection, Some(2)) == 0 {
                    std::thread::sleep(Duration::from_millis(2));
                }
            }
            log.drain(&mut connection, Some(2));
            (log.events, log.cursor)
        })
    };

    let mut writer_join = Vec::new();
    for writer in 0..writers {
        let pipe_name = daemon.pipe_name.clone();
        let token = daemon.token.clone();
        let directory = scratch.path().to_path_buf();
        writer_join.push(std::thread::spawn(move || {
            let mut connection =
                Connection::connect(&pipe_name, &token, &format!("event-stream-writer-{writer}"));
            let mut ids = Vec::new();
            for index in 0..per_writer {
                let tag = format!("c{writer}-{index}");
                ids.push(start_job(&mut connection, &directory, &tag, "cmd /c exit 0", 60_000));
            }
            ids
        }));
    }
    let mut job_ids = Vec::new();
    for handle in writer_join {
        job_ids.extend(handle.join().expect("writer thread must not panic"));
    }
    assert_eq!(job_ids.len(), writers * per_writer);

    let mut observer = Connection::connect(&daemon.pipe_name, &daemon.token, "event-stream-observer");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let list = observer.ok("list_jobs", json!({}));
        let rows = list["jobs"].as_array().expect("jobs array");
        let all_terminal = job_ids.iter().all(|job_id| {
            rows.iter().any(|row| {
                row["job_id"] == json!(job_id)
                    && matches!(row["state"].as_str(), Some("completed" | "failed" | "cancelled"))
            })
        });
        if all_terminal {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "concurrent jobs did not settle; daemon stderr: {}",
            daemon.diagnostics()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    // Terminal rows are never probed again, so the event log is quiescent now.
    std::thread::sleep(Duration::from_millis(100));
    stop_reader.store(true, Ordering::SeqCst);
    let (reader_events, reader_cursor) = reader.join().expect("reader thread must not panic");

    let mut full = EventLog::new(0);
    full.drain(&mut observer, Some(5));
    assert_same_history(&reader_events, &full.events);
    assert_eq!(reader_cursor, full.cursor);
    assert_eq!(full.cursor, full.events.len() as i64, "a fresh registry hands out 1..=N");
    assert!(
        full.events.len() >= writers * per_writer * 3,
        "every job contributes at least registered + working + settled; saw {}",
        full.events.len()
    );

    for job_id in &job_ids {
        let registered = events_matching(&full.events, "registered", job_id);
        let working = events_matching(&full.events, "working", job_id);
        let settled = events_matching(&full.events, "settled", job_id);
        assert_eq!(registered.len(), 1, "job {job_id} must register exactly once");
        assert_eq!(working.len(), 1, "job {job_id} must become working exactly once");
        assert_eq!(settled.len(), 1, "job {job_id} must settle exactly once");
        assert!(
            registered[0].seq < working[0].seq && working[0].seq < settled[0].seq,
            "job {job_id} events are out of causal order: registered={} working={} settled={}",
            registered[0].seq,
            working[0].seq,
            settled[0].seq
        );
        let payload: Value = serde_json::from_str(&settled[0].payload_json).expect("settled payload");
        assert_eq!(payload["state"], json!("completed"), "job {job_id} settled: {payload}");
        assert_eq!(payload["exit_code"], json!(0), "job {job_id} exit code: {payload}");
    }

    // Hard stop: the writer thread never reaches its WAL checkpoint. Committed events live in
    // the WAL, so reopening the same state directory must replay the same history and continue
    // at a higher seq instead of restarting or reusing numbers.
    drop(observer);
    daemon.stop();
    let mut restarted = Daemon::boot(scratch.path(), "restart", 400, 150);
    let mut third = Connection::connect(&restarted.pipe_name, &restarted.token, "event-stream-restarted");
    let mut replayed = EventLog::new(0);
    replayed.drain(&mut third, Some(7));
    assert_same_history(&replayed.events, &full.events);
    assert_eq!(replayed.cursor, full.cursor);

    let after_restart = start_job(&mut third, scratch.path(), "after-restart", "cmd /c exit 0", 60_000);
    let mut continued = EventLog::new(full.cursor);
    let deadline = Instant::now() + Duration::from_secs(20);
    let settled = continued.pump_until(&mut third, Some(2), deadline, |events| {
        has_event(events, "settled", &after_restart)
    });
    assert!(
        settled,
        "post-restart job never settled; events [{}]; daemon stderr: {}",
        describe(&continued.events),
        restarted.diagnostics()
    );
    assert_eq!(continued.events[0].seq, full.cursor + 1, "seq must continue after a restart");
    assert_eq!(continued.events[0].kind, "registered");
    drop(third);
    restarted.stop();
}
