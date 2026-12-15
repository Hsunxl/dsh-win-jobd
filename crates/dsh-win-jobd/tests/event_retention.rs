//! `job_events` retention against a real `--serve` daemon (wave 5 §1.1-§1.3).
//!
//! Boots the binary with `--event-retention-max 12`, checks the additive banner field and the
//! boot stderr fingerprint, generates more than 12 events across `start_job` / `stop_job` /
//! `remove_job`, then verifies the `attach_events` retention contract: the log keeps the newest
//! 12 rows, `seq` starts above 1, the page reports `earliest_seq` / `latest_seq` and
//! `truncated: true`, every returned `seq` is strictly increasing, and replaying from
//! `latest_seq - 2` is not truncated and returns the tail. A job row that was never removed must
//! survive pruning.

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use jobd_proto::{AttachEventsResult, RegistryEvent};
use serde_json::{json, Value};
use win_ffi::pipe::{self, IoStatus};
use win_ffi::sys::OwnedHandle;

/// Cap passed to the daemon; also the exact number of rows the log must retain.
const RETENTION_MAX: u64 = 12;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn unique_name(tag: &str) -> String {
    let nonce = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("dsh-event-retention-{tag}-{}-{nonce}", std::process::id())
}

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
    banner: Value,
    child: Option<Child>,
    stderr: Arc<Mutex<String>>,
}

impl Daemon {
    fn boot(state_dir: &Path, tag: &str) -> Self {
        let pipe_name = format!("\\\\.\\pipe\\{}", unique_name(tag));
        let retention = RETENTION_MAX.to_string();
        let mut child = Command::new(env!("CARGO_BIN_EXE_dsh-win-jobd"))
            .args([
                "--serve",
                "--state-dir",
                state_dir.to_str().expect("utf8 state dir"),
                "--pipe",
                &pipe_name,
                "--event-retention-max",
                retention.as_str(),
                // Keep the probe loop from renewing leases behind the event assertions.
                "--probe-interval-ms",
                "600000",
                "--lease-ms",
                "60000",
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
            banner,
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

    /// Wait until the stderr reader delivered a line containing `needle`.
    fn wait_for_stderr(&self, needle: &str, budget: Duration) -> String {
        let deadline = Instant::now() + budget;
        loop {
            let text = self.diagnostics();
            if text.contains(needle) || Instant::now() >= deadline {
                return text;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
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

    fn attach_events(&mut self, since_seq: i64, limit: Option<u32>) -> AttachEventsResult {
        let mut params = json!({ "since_seq": since_seq });
        if let Some(limit) = limit {
            params["limit"] = json!(limit);
        }
        let value = self.ok("attach_events", params);
        serde_json::from_value(value)
            .expect("attach_events result must match AttachEventsResult")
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

// ---------------------------------------------------------------- helpers ---

fn start_job(connection: &mut Connection, scratch: &Path, tag: &str, command: &str) -> String {
    let log_path = scratch.join(format!("{tag}.log"));
    let result = connection.ok(
        "start_job",
        json!({
            "session_id": "event-retention",
            "command": command,
            "cwd": scratch.to_str().expect("utf8 cwd"),
            "done_condition": "",
            "mode": "pipe",
            "log_path": log_path.to_str().expect("utf8 log path"),
            "lease_ms": 60_000,
            "output_bytes_cap": 1_048_576_u64,
        }),
    );
    assert_eq!(
        result["state"],
        json!("working"),
        "start_job must hand back a working job: {result}"
    );
    result["job_id"]
        .as_str()
        .expect("start_job job_id")
        .to_string()
}

/// Start a long-running job, stop it (forced) and drop its row: 5 events per cycle.
fn start_stop_remove(connection: &mut Connection, scratch: &Path, tag: &str) {
    let job_id = start_job(connection, scratch, tag, "cmd /c ping -n 30 127.0.0.1 >nul");
    let stopped = connection.ok(
        "stop_job",
        json!({
            "job_id": job_id,
            "force_user_stop": true,
            "reason": "retention_test",
        }),
    );
    assert_eq!(stopped["state"], json!("cancelled"), "stop_job result: {stopped}");
    let removed = connection.ok("remove_job", json!({ "job_id": job_id }));
    assert_eq!(removed["removed"], json!(true), "remove_job result: {removed}");
}

fn seqs(events: &[RegistryEvent]) -> Vec<i64> {
    events.iter().map(|event| event.seq).collect()
}

fn assert_strictly_increasing(events: &[RegistryEvent]) {
    assert!(
        events.windows(2).all(|pair| pair[0].seq < pair[1].seq),
        "seqs must be strictly increasing: {:?}",
        seqs(events)
    );
}

// ------------------------------------------------------------------- test ---

#[test]
fn daemon_prunes_old_events_and_reports_retention_bounds() {
    let scratch = Scratch::new("daemon");
    let mut daemon = Daemon::boot(scratch.path(), "daemon");

    // Wave 5 §1.1: banner and boot stderr carry the resolved retention cap.
    assert_eq!(
        daemon.banner["event_retention_max"],
        json!(RETENTION_MAX),
        "banner: {}",
        daemon.banner
    );
    let stderr = daemon.wait_for_stderr("event_retention_max=12", Duration::from_secs(10));
    assert!(
        stderr.contains("event_retention_max=12"),
        "boot fingerprint must carry event_retention_max: {stderr:?}"
    );

    let mut client = Connection::connect(&daemon.pipe_name, &daemon.token, "event-retention");

    // Three full cycles (5 events each) plus one started-and-stopped job (4 events): 19 events,
    // well above the cap of 12; the last job row is kept so pruning can be shown to spare jobs.
    for index in 0..3 {
        start_stop_remove(&mut client, scratch.path(), &format!("cycle{index}"));
    }
    let kept_job = start_job(&mut client, scratch.path(), "kept", "cmd /c ping -n 30 127.0.0.1 >nul");
    let stopped = client.ok(
        "stop_job",
        json!({ "job_id": kept_job, "force_user_stop": true, "reason": "retention_keep" }),
    );
    assert_eq!(stopped["state"], json!("cancelled"), "stop_job result: {stopped}");

    // Page the full retained log from cursor 0.
    let page = client.attach_events(0, Some(1_000));
    let earliest = page.earliest_seq.expect("non-empty log reports earliest_seq");
    let latest = page.latest_seq.expect("non-empty log reports latest_seq");
    assert!(earliest > 1, "oldest events must be pruned, earliest_seq was {earliest}");
    assert_eq!(
        page.events.len(),
        RETENTION_MAX as usize,
        "retained page: {:?}",
        seqs(&page.events)
    );
    assert_eq!(page.events.first().map(|event| event.seq), Some(earliest));
    assert_eq!(page.events.last().map(|event| event.seq), Some(latest));
    assert_eq!(
        earliest,
        latest - (RETENTION_MAX as i64) + 1,
        "the retained window is the newest {RETENTION_MAX} rows"
    );
    assert!(page.truncated, "cursor 0 lost events: earliest_seq={earliest}");
    assert_strictly_increasing(&page.events);
    assert_eq!(seqs(&page.events), (earliest..=latest).collect::<Vec<_>>());
    assert!(latest >= 19, "at least 19 events were generated, latest_seq was {latest}");
    assert!(
        page.events.iter().any(|event| event.kind == "removed"),
        "removed events are part of the retained tail: {:?}",
        page.events.iter().map(|event| event.kind.as_str()).collect::<Vec<_>>()
    );

    // A smaller page clamps the page, not the bounds or the gap flag.
    let small = client.attach_events(0, Some(5));
    assert_eq!(small.events.len(), 5);
    assert_eq!(small.events.first().map(|event| event.seq), Some(earliest));
    assert_eq!(small.earliest_seq, Some(earliest));
    assert_eq!(small.latest_seq, Some(latest));
    assert!(small.truncated);
    assert_strictly_increasing(&small.events);

    // Cursor at earliest - 1: the gap is empty, so the page is not truncated.
    let edge = client.attach_events(earliest - 1, Some(1_000));
    assert!(!edge.truncated, "cursor at earliest - 1 must not be truncated");
    assert_eq!(seqs(&edge.events), (earliest..=latest).collect::<Vec<_>>());

    // Replay from latest_seq - 2: not truncated, returns the tail.
    let tail = client.attach_events(latest - 2, Some(1_000));
    assert!(!tail.truncated, "cursor inside the retained range must not be truncated");
    assert_eq!(seqs(&tail.events), vec![latest - 1, latest]);
    assert_eq!(tail.earliest_seq, Some(earliest));
    assert_eq!(tail.latest_seq, Some(latest));

    // Cursor at latest: empty page, bounds still reported.
    let done = client.attach_events(latest, Some(1_000));
    assert!(done.events.is_empty());
    assert_eq!(done.earliest_seq, Some(earliest));
    assert_eq!(done.latest_seq, Some(latest));
    assert!(!done.truncated);

    // Pruning never touches the jobs table: the kept job row is still listed.
    let jobs = client.ok("list_jobs", json!({}));
    let listed: Vec<&str> = jobs["jobs"]
        .as_array()
        .expect("jobs array")
        .iter()
        .filter_map(|job| job["job_id"].as_str())
        .collect();
    assert_eq!(listed, vec![kept_job.as_str()], "jobs table after pruning: {listed:?}");

    drop(client);
    daemon.stop();
}
