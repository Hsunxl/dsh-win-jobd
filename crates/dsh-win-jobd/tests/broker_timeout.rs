//! End-to-end daemon proof for the broker reply budget: a really wedged helper must fail one
//! `start_job` in bounded time and be replaced so the next `start_job` succeeds.
//!
//! The daemon spawns its helper as `current_exe() --broker-worker --control <pipe>`, so a test
//! cannot substitute the fixture binary without adding a test switch to production code. Instead
//! this test freezes the *real* helper child from outside with `NtSuspendProcess` (resolved at run
//! time from the system ntdll through win-ffi's `LoadLibraryExW` + `GetProcAddress`), which is
//! exactly the failure a wedged helper represents: alive, connected, and unable to answer.
//!
//! Flow:
//! 1. boot a real `--serve` daemon on a unique pipe with a temp state dir;
//! 2. `start_job` #1 works, proving the helper is healthy; find the helper as the daemon's child;
//! 3. freeze the helper; `start_job` #2 must return `ERR_SPAWN_FAILED` within the 5 s reply budget
//!    (not hang), the daemon must stop the frozen helper, and the job row must settle `failed`;
//! 4. `start_job` #3 must succeed with a *new* helper pid and the job must complete.

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver};
use std::time::{Duration, Instant};

use win_ffi::pipe::{self, IoStatus};
use win_ffi::sys::{self, Handle, OwnedHandle, WaitOutcome};

/// `REPLY_BUDGET_MS` in win-broker's broker module, as the externally observed contract.
const REPLY_BUDGET: Duration = Duration::from_millis(5_000);
/// Lower bound: the frozen helper must hold the request for the whole budget, which also proves
/// the helper really was frozen instead of merely dying.
const EARLY_SLACK: Duration = Duration::from_millis(500);
/// Upper bound: budget plus scheduling and teardown slack.
const LATE_SLACK: Duration = Duration::from_millis(5_000);

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn unique_name(tag: &str) -> String {
    let nonce = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("dsh-sidecar-bt-{tag}-{}-{nonce}", std::process::id())
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(unique_name(tag));
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir
}

fn binary() -> &'static str {
    env!("CARGO_BIN_EXE_dsh-win-jobd")
}

/// Boot a sidecar and return it with its parsed banner.
struct Sidecar {
    child: Child,
    banner: serde_json::Value,
    dir: PathBuf,
    pid: u32,
}

impl Drop for Sidecar {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        // The helper watches the daemon's process object, but give it a bounded moment and then
        // reap a leftover so a failed assertion cannot leave a real helper behind.
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let children = direct_children(self.pid);
            if children.is_empty() {
                break;
            }
            if Instant::now() >= deadline {
                for pid in children {
                    if let Ok(handle) = win_ffi::process::open_process(
                        sys::PROCESS_TERMINATE | sys::SYNCHRONIZE,
                        pid,
                    ) {
                        let _ = win_ffi::process::terminate_process(handle.handle(), 1);
                        let _ = sys::wait_for_single(handle.handle(), 1_000);
                    }
                }
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn read_banner(child: &mut Child) -> serde_json::Value {
    let stdout = child.stdout.take().expect("piped stdout");
    let (tx, rx): (_, Receiver<String>) = channel();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let _ = reader.read_line(&mut line);
        let _ = tx.send(line);
    });
    let line = rx
        .recv_timeout(Duration::from_secs(30))
        .expect("no banner on stdout within 30 s");
    serde_json::from_str(line.trim()).unwrap_or_else(|error| panic!("bad banner {line:?}: {error}"))
}

fn boot(pipe_name: &str, token_file: Option<&Path>) -> Sidecar {
    let dir = temp_dir("state");
    let mut command = Command::new(binary());
    command
        .args(["--serve", "--state-dir", dir.to_str().expect("utf8"), "--pipe", pipe_name])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(token_file) = token_file {
        command.arg("--token-file").arg(token_file);
    }
    let mut child = command.spawn().expect("spawn sidecar");
    let banner = read_banner(&mut child);
    let pid = banner["pid"].as_u64().expect("banner pid") as u32;
    Sidecar {
        child,
        banner,
        dir,
        pid,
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

fn connect(pipe_name: &str) -> OwnedHandle {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match pipe::connect_to_named_pipe(pipe_name, false) {
            Ok(handle) => return handle,
            Err(_) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(25)),
            Err(error) => panic!("could not connect to {pipe_name}: {error}"),
        }
    }
}

/// Send one JSON-RPC request and return the whole reply object.
fn rpc(client: &mut OwnedHandle, id: u64, method: &str, params: serde_json::Value) -> serde_json::Value {
    let request = serde_json::json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params,
    });
    write_frame(client, request.to_string().as_bytes());
    let reply = read_frame(client);
    serde_json::from_slice(&reply).unwrap_or_else(|error| {
        panic!("bad reply json {error}: {}", String::from_utf8_lossy(&reply))
    })
}

/// Direct children of `parent` from the system process table.
fn direct_children(parent: u32) -> Vec<u32> {
    win_ffi::snapshot::processes()
        .into_iter()
        .filter(|row| row.parent_pid == parent && row.pid != parent)
        .map(|row| row.pid)
        .collect()
}

/// Wait until `parent` has at least `minimum` direct children and return them.
fn wait_for_children(parent: u32, minimum: usize, timeout: Duration) -> Vec<u32> {
    let deadline = Instant::now() + timeout;
    loop {
        let children = direct_children(parent);
        if children.len() >= minimum || Instant::now() >= deadline {
            return children;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Wait until `pid` is no longer in the process table.
fn wait_process_gone(pid: u32, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        let listed = win_ffi::snapshot::processes()
            .into_iter()
            .any(|row| row.pid == pid);
        if !listed {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn base64_decode(text: &str) -> Vec<u8> {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = Vec::new();
    let mut buffer = 0u32;
    let mut bits = 0u32;
    for byte in text.bytes() {
        if byte == b'=' {
            break;
        }
        let Some(index) = TABLE.iter().position(|candidate| *candidate == byte) else {
            continue;
        };
        buffer = (buffer << 6) | index as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buffer >> bits) as u8);
        }
    }
    out
}

/// Collect `read_output` until the job settles; returns `(state, log bytes)`.
fn wait_settled(client: &mut OwnedHandle, next_id: &mut u64, job_id: &str) -> (String, String) {
    let mut offset = 0u64;
    let mut collected = String::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        *next_id += 1;
        let reply = rpc(
            client,
            *next_id,
            "read_output",
            serde_json::json!({ "job_id": job_id, "offset_bytes": offset, "max_bytes": 65536 }),
        );
        assert!(reply.get("error").is_none(), "read_output error: {reply}");
        let result = &reply["result"];
        offset = result["next_offset"].as_u64().unwrap_or(offset);
        if let Some(data) = result["data_b64"].as_str() {
            collected.push_str(&String::from_utf8_lossy(&base64_decode(data)));
        }
        let state = result["state"].as_str().unwrap_or_default().to_string();
        if matches!(state.as_str(), "completed" | "failed" | "cancelled") {
            return (state, collected);
        }
        assert!(Instant::now() < deadline, "job {job_id} never settled; log so far: {collected:?}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn start_job_params(cwd: &Path, command: &str, log_name: &str, marker: &str) -> serde_json::Value {
    serde_json::json!({
        "session_id": "broker-timeout",
        "command": command,
        "cwd": cwd.to_string_lossy(),
        "done_condition": format!("log contains {marker}"),
        "mode": "pipe",
        "log_path": cwd.join(log_name).to_string_lossy(),
        "output_bytes_cap": 1048576u64,
    })
}

/// One opened helper process: synchronizable, suspendable, and reaped on failure drop.
struct HelperProcess {
    handle: OwnedHandle,
}

impl HelperProcess {
    fn open(pid: u32) -> Self {
        let handle = win_ffi::process::open_process(
            sys::PROCESS_SUSPEND_RESUME | sys::PROCESS_TERMINATE | sys::SYNCHRONIZE,
            pid,
        )
        .unwrap_or_else(|error| panic!("open helper {pid}: {error}"));
        Self { handle }
    }

    fn is_alive(&self) -> bool {
        matches!(sys::wait_for_single(self.handle.handle(), 0), Ok(WaitOutcome::Timeout))
    }

    fn wait_signaled(&self, timeout_ms: u32) -> bool {
        matches!(
            sys::wait_for_single(self.handle.handle(), timeout_ms),
            Ok(WaitOutcome::Signaled(_))
        )
    }

    fn suspend(&self, control: &NtProcessControl) -> i32 {
        control.suspend(self.handle.handle())
    }
}

impl Drop for HelperProcess {
    fn drop(&mut self) {
        // A frozen helper cannot run its parent watchdog; if the test fails mid-flight, stop it
        // here so a suspended process is never left behind.
        if self.is_alive() {
            let _ = win_ffi::process::terminate_process(self.handle.handle(), 1);
            let _ = sys::wait_for_single(self.handle.handle(), 2_000);
        }
    }
}

/// `NtSuspendProcess` resolved from the system ntdll at run time.
///
/// The daemon's helper is its own executable, so the only way to wedge it without adding a test
/// switch to production code is to freeze the real process from outside. Resolution goes through
/// win-ffi's `LoadLibraryExW`/`GetProcAddress`, so no win-ffi export is added for a test.
struct NtProcessControl {
    module: Handle,
    suspend: unsafe extern "system" fn(Handle) -> i32,
}

impl NtProcessControl {
    fn load() -> Self {
        let mut wide: Vec<u16> = "ntdll.dll".encode_utf16().collect();
        wide.push(0);
        let module = unsafe {
            sys::kernel32::LoadLibraryExW(wide.as_ptr(), Handle::NULL, sys::LOAD_LIBRARY_SEARCH_SYSTEM32)
        };
        assert!(module.is_valid(), "ntdll.dll must load from System32");
        Self {
            module,
            suspend: resolve_export(module, "NtSuspendProcess"),
        }
    }

    fn suspend(&self, process: Handle) -> i32 {
        unsafe { (self.suspend)(process) }
    }
}

impl Drop for NtProcessControl {
    fn drop(&mut self) {
        let _ = unsafe { sys::kernel32::FreeLibrary(self.module) };
    }
}

fn resolve_export(module: Handle, name: &str) -> unsafe extern "system" fn(Handle) -> i32 {
    let mut ansi: Vec<u8> = name.as_bytes().to_vec();
    ansi.push(0);
    let pointer = unsafe { sys::kernel32::GetProcAddress(module, ansi.as_ptr()) };
    assert!(!pointer.is_null(), "ntdll.dll must export {name}");
    unsafe { std::mem::transmute_copy(&pointer) }
}

#[test]
fn a_wedged_helper_fails_start_job_in_bounded_time_and_the_next_start_job_rebuilds_it() {
    let dir = temp_dir("token");
    let token_hex = "7f".repeat(32);
    let token_file = dir.join("token.txt");
    std::fs::write(&token_file, token_hex.as_bytes()).expect("write token file");
    let pipe_name = format!("\\\\.\\pipe\\{}", unique_name("roundtrip"));
    let sidecar = boot(&pipe_name, Some(&token_file));
    assert_eq!(sidecar.banner["pipe"], serde_json::json!(pipe_name));

    let mut client = connect(&pipe_name);
    let mut next_id = 0u64;
    next_id += 1;
    let hello = rpc(
        &mut client,
        next_id,
        "hello",
        serde_json::json!({
            "token": token_hex,
            "client_name": "broker-timeout",
            "proto_version": 1,
        }),
    );
    assert!(hello.get("error").is_none(), "hello error: {hello}");

    // The helper is started lazily by the first pipe-mode spawn: no child before, one after.
    assert!(
        direct_children(sidecar.pid).is_empty(),
        "the daemon must not have child processes before the first pipe-mode spawn"
    );

    // (1) A healthy helper: the first job must work end to end.
    next_id += 1;
    let first = rpc(
        &mut client,
        next_id,
        "start_job",
        start_job_params(&dir, "cmd /c echo FIRST", "job1.log", "FIRST"),
    );
    assert!(first.get("error").is_none(), "first start_job error: {first}");
    assert_eq!(first["result"]["state"], serde_json::json!("working"));
    let first_job_id = first["result"]["job_id"].as_str().expect("job id").to_string();
    let first_root_pid = first["result"]["root_pid"].as_u64().expect("root pid") as u32;
    let (state, log) = wait_settled(&mut client, &mut next_id, &first_job_id);
    assert_eq!(state, "completed", "first job must complete; log: {log:?}");
    assert!(log.contains("FIRST"), "first job log: {log:?}");

    let children = wait_for_children(sidecar.pid, 1, Duration::from_secs(2));
    assert_eq!(
        children.len(),
        1,
        "the daemon must have exactly the helper child after the first spawn, saw {children:?}"
    );
    let old_helper_pid = children[0];
    assert_ne!(old_helper_pid, first_root_pid, "the job child must not be the helper");

    // (2) Freeze the real helper, then ask for another job.
    let control = NtProcessControl::load();
    let helper = HelperProcess::open(old_helper_pid);
    assert!(helper.is_alive(), "the helper must be alive before it is frozen");
    let status = helper.suspend(&control);
    assert_eq!(status, 0, "NtSuspendProcess failed with NTSTATUS {status:#x}");
    assert!(helper.is_alive(), "a frozen helper is still a live process");

    next_id += 1;
    let started = Instant::now();
    let wedged = rpc(
        &mut client,
        next_id,
        "start_job",
        start_job_params(&dir, "cmd /c echo NEVER", "job2.log", "NEVER"),
    );
    let elapsed = started.elapsed();
    eprintln!("daemon start_job against a frozen helper returned after {elapsed:?}: {wedged}");
    assert!(
        wedged.get("error").is_some(),
        "a frozen helper must fail start_job, got {wedged}"
    );
    assert_eq!(wedged["error"]["code"], serde_json::json!(-32006));
    assert_eq!(wedged["error"]["message"], serde_json::json!("ERR_SPAWN_FAILED"));
    let detail = wedged["error"]["data"]["detail"]
        .as_str()
        .unwrap_or_default();
    assert!(
        detail.contains("did not answer within the reply budget"),
        "the failure must name the broker budget, got {detail:?}"
    );
    assert!(
        elapsed >= REPLY_BUDGET - EARLY_SLACK,
        "the frozen helper must hold the request for the budget, took {elapsed:?}"
    );
    assert!(
        elapsed < REPLY_BUDGET + LATE_SLACK,
        "start_job must be bounded by the reply budget, took {elapsed:?}"
    );

    // The daemon, not the test, must stop the frozen helper on timeout.
    assert!(
        helper.wait_signaled(2_000),
        "the daemon must terminate the frozen helper after the missed budget"
    );
    drop(helper); // close our handle so the terminated process object can disappear
    assert!(
        wait_process_gone(old_helper_pid, Duration::from_secs(2)),
        "the old helper {old_helper_pid} must be gone after the timeout"
    );

    // The failed attempt must be durable state, not a silently dropped request.
    next_id += 1;
    let listed = rpc(&mut client, next_id, "list_jobs", serde_json::json!({}));
    assert!(listed.get("error").is_none(), "list_jobs error: {listed}");
    let jobs = listed["result"]["jobs"].as_array().expect("jobs array");
    let failed = jobs
        .iter()
        .find(|job| job["command"] == serde_json::json!("cmd /c echo NEVER"))
        .unwrap_or_else(|| panic!("the failed job is missing from list_jobs: {jobs:?}"));
    assert_eq!(failed["state"], serde_json::json!("failed"));

    // (3) The next start_job must rebuild the helper and succeed.
    next_id += 1;
    let started = Instant::now();
    let second = rpc(
        &mut client,
        next_id,
        "start_job",
        start_job_params(&dir, "cmd /c echo SECOND", "job3.log", "SECOND"),
    );
    let elapsed = started.elapsed();
    eprintln!("daemon start_job after the helper was replaced returned after {elapsed:?}: {second}");
    assert!(second.get("error").is_none(), "second start_job error: {second}");
    assert_eq!(second["result"]["state"], serde_json::json!("working"));
    let second_root_pid = second["result"]["root_pid"].as_u64().expect("root pid") as u32;
    assert!(second_root_pid > 0, "the rebuilt helper must return a root pid");
    assert!(
        elapsed < Duration::from_secs(3),
        "a healthy rebuilt helper must start a job quickly, took {elapsed:?}"
    );
    let second_job_id = second["result"]["job_id"].as_str().expect("job id").to_string();

    let children = wait_for_children(sidecar.pid, 1, Duration::from_secs(2));
    assert_eq!(
        children.len(),
        1,
        "the daemon must have exactly one fresh helper after the rebuild, saw {children:?}"
    );
    let new_helper_pid = children[0];
    assert_ne!(
        new_helper_pid, old_helper_pid,
        "the rebuilt helper must be a new process"
    );
    assert!(
        win_ffi::process::process_identity(new_helper_pid).is_ok(),
        "the rebuilt helper {new_helper_pid} must be alive"
    );

    let (state, log) = wait_settled(&mut client, &mut next_id, &second_job_id);
    assert_eq!(state, "completed", "second job must complete; log: {log:?}");
    assert!(log.contains("SECOND"), "second job log: {log:?}");

    drop(client);
    drop(sidecar);
    let _ = std::fs::remove_dir_all(&dir);
}