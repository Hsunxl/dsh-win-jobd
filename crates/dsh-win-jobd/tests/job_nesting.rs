//! Real-process evidence for the startup Job-nesting diagnostic (`docs/JOB_NESTING.md`).
//!
//! Two launches of the real `dsh-win-jobd --serve` binary:
//!
//! 1. inside a Job this test creates and names in `PROC_THREAD_ATTRIBUTE_JOB_LIST`, so membership is
//!    fixed at process creation (no assign-after-spawn window);
//! 2. through a plain spawn, to check the inherited / normal path.
//!
//! The nested launch must print the structured stderr warning, carry `job_nesting.in_job = true` in
//! the additive banner field, and keep serving (`hello` + `list_jobs` over the real pipe). The plain
//! launch on a job-free host must report `in_job = false` and print no warning; on a host that
//! already runs its tests inside a Job the daemon inherits that Job, so the test asserts the
//! inherited-membership branch instead (a job-bound process cannot create a job-free child). The
//! job-free branch of the report itself is pinned by the unit tests in `job_nesting.rs`.

use std::io::{BufRead, BufReader, Read};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver};
use std::time::{Duration, Instant};

use serde_json::Value;

use win_ffi::job::{is_in_job, JobLimits, JobObject};
use win_ffi::pipe::{self, IoStatus};
use win_ffi::snapshot;
use win_ffi::process::{self, ChildProcess, SpawnOptions, StdHandles};
use win_ffi::sys::{self, Handle, OwnedHandle};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn unique(tag: &str) -> String {
    let nonce = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("dsh-jobd-{tag}-{}-{nonce}", std::process::id())
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(unique(tag));
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir
}

fn binary() -> &'static str {
    env!("CARGO_BIN_EXE_dsh-win-jobd")
}

fn token_hex() -> String {
    "5a".repeat(32)
}

// ------------------------------------------------------------- line readers ----

/// A win-ffi anonymous pipe end exposed as `std::io::Read` for `BufReader::lines`.
struct PipeStream(OwnedHandle);

impl Read for PipeStream {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        match pipe::read(self.0.handle(), buffer, None) {
            Ok(IoStatus::Complete(0)) | Ok(IoStatus::Eof) => Ok(0),
            Ok(IoStatus::Complete(read)) => Ok(read),
            Ok(IoStatus::Pending) | Ok(IoStatus::Aborted) => Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "pipe read did not complete",
            )),
            Err(error) => Err(std::io::Error::new(
                std::io::ErrorKind::Other,
                error.to_string(),
            )),
        }
    }
}

/// One line-oriented reader thread; blocking reads stay off the test thread so every wait can time
/// out, and `finish` joins only after the daemon (the last writer of the pipe end) is gone.
struct LineReader {
    lines: Receiver<String>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl LineReader {
    fn from_read<R: Read + Send + 'static>(reader: R) -> Self {
        let (sender, lines) = channel();
        let thread = std::thread::Builder::new()
            .name("job-nesting-reader".to_string())
            .spawn(move || {
                for line in BufReader::new(reader).lines() {
                    let Ok(line) = line else {
                        break;
                    };
                    if sender.send(line).is_err() {
                        break;
                    }
                }
            })
            .expect("spawn reader thread");
        Self {
            lines,
            thread: Some(thread),
        }
    }

    fn next_line(&self, timeout: Duration) -> Option<String> {
        self.lines.recv_timeout(timeout).ok()
    }

    /// Collect lines until `predicate` matches (inclusive) or the timeout expires.
    fn collect_until(
        &self,
        mut predicate: impl FnMut(&str) -> bool,
        timeout: Duration,
    ) -> Vec<String> {
        let deadline = Instant::now() + timeout;
        let mut collected = Vec::new();
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            match self.lines.recv_timeout(remaining) {
                Ok(line) => {
                    let matched = predicate(&line);
                    collected.push(line);
                    if matched {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        collected
    }

    /// Collect whatever else arrives within `timeout`; ends early when the pipe reaches EOF.
    fn drain_for(&self, timeout: Duration) -> Vec<String> {
        let deadline = Instant::now() + timeout;
        let mut collected = Vec::new();
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            match self.lines.recv_timeout(remaining) {
                Ok(line) => collected.push(line),
                Err(_) => break,
            }
        }
        collected
    }

    fn finish(mut self) {
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

// ------------------------------------------------------------- daemon guards ----

struct NestedDaemon {
    job: Option<JobObject>,
    child: ChildProcess,
    stdout: Option<LineReader>,
    stderr: Option<LineReader>,
    dir: PathBuf,
}

impl NestedDaemon {
    fn stop(&mut self) {
        if let Some(job) = self.job.take() {
            let _ = job.terminate(0);
            let _ = self.child.wait(5_000);
            drop(job);
        }
        // Fallback so a failed job termination can never leave `finish` blocked on an open pipe.
        let _ = self.child.terminate(0);
        let _ = self.child.wait(5_000);
        if let Some(reader) = self.stdout.take() {
            reader.finish();
        }
        if let Some(reader) = self.stderr.take() {
            reader.finish();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Drop for NestedDaemon {
    fn drop(&mut self) {
        self.stop();
    }
}

fn spawn_nested_daemon(pipe_name: &str, token_hex: &str) -> NestedDaemon {
    let dir = temp_dir(&unique("nested-state"));
    let token_file = dir.join("token.txt");
    std::fs::write(&token_file, token_hex.as_bytes()).expect("write token file");

    let job = JobObject::anonymous().expect("create test job");
    job.apply_limits(&JobLimits::kill_on_close())
        .expect("apply kill-on-close so a failed test cannot leak the daemon");

    let (stdin_read, stdin_write) = pipe::create_pipe(0, true).expect("stdin pipe");
    let (stdout_read, stdout_write) = pipe::create_pipe(0, true).expect("stdout pipe");
    let (stderr_read, stderr_write) = pipe::create_pipe(0, true).expect("stderr pipe");

    let command_line = format!(
        "\"{}\" --serve --state-dir \"{}\" --pipe \"{}\" --token-file \"{}\"",
        binary(),
        dir.to_string_lossy(),
        pipe_name,
        token_file.to_string_lossy(),
    );
    let options = SpawnOptions {
        application_name: Some(binary().to_string()),
        command_line,
        // Same hidden-console launch the gates use (`windowsHide`), so no window appears.
        creation_flags: sys::CREATE_NO_WINDOW,
        inherit_handles: true,
        std_handles: Some(StdHandles {
            input: stdin_read.handle(),
            output: stdout_write.handle(),
            error: stderr_write.handle(),
        }),
        job_list: vec![job.handle()],
        handle_list: vec![
            stdin_read.handle(),
            stdout_write.handle(),
            stderr_write.handle(),
        ],
        ..SpawnOptions::default()
    };
    let child = process::spawn_with_attributes(&options)
        .expect("spawn the daemon inside the test-created job");

    // The child owns its three ends now; the parent keeps only the read ends, so EOF waits for the
    // daemon to exit.
    drop(stdin_read);
    drop(stdin_write);
    drop(stdout_write);
    drop(stderr_write);

    let stdout = LineReader::from_read(PipeStream(stdout_read));
    let stderr = LineReader::from_read(PipeStream(stderr_read));
    NestedDaemon {
        job: Some(job),
        child,
        stdout: Some(stdout),
        stderr: Some(stderr),
        dir,
    }
}

struct PlainDaemon {
    child: Option<Child>,
    stdout: Option<LineReader>,
    stderr: Option<LineReader>,
    dir: PathBuf,
}

impl PlainDaemon {
    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if let Some(reader) = self.stdout.take() {
            reader.finish();
        }
        if let Some(reader) = self.stderr.take() {
            reader.finish();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Drop for PlainDaemon {
    fn drop(&mut self) {
        self.stop();
    }
}

fn spawn_plain_daemon(pipe_name: &str, token_hex: &str) -> PlainDaemon {
    let dir = temp_dir(&unique("plain-state"));
    let token_file = dir.join("token.txt");
    std::fs::write(&token_file, token_hex.as_bytes()).expect("write token file");
    let mut child = Command::new(binary())
        .args([
            "--serve",
            "--state-dir",
            dir.to_str().expect("utf8 state dir"),
            "--pipe",
            pipe_name,
            "--token-file",
            token_file.to_str().expect("utf8 token path"),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn plain daemon");
    let stdout = LineReader::from_read(child.stdout.take().expect("piped stdout"));
    let stderr = LineReader::from_read(child.stderr.take().expect("piped stderr"));
    PlainDaemon {
        child: Some(child),
        stdout: Some(stdout),
        stderr: Some(stderr),
        dir,
    }
}

// ------------------------------------------------------------- pipe client ----

fn connect(pipe_name: &str) -> OwnedHandle {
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

/// Handshake + `list_jobs` over the real pipe: the daemon is serving, not merely alive.
fn assert_serves(pipe_name: &str, token_hex: &str) {
    let mut client = connect(pipe_name);
    let hello = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "hello",
        "params": { "token": token_hex, "client_name": "job-nesting-test", "proto_version": 1 }
    });
    write_frame(&mut client, hello.to_string().as_bytes());
    let reply: Value = serde_json::from_slice(&read_frame(&mut client)).expect("hello reply json");
    assert!(reply.get("error").is_none(), "hello refused: {reply}");
    assert_eq!(reply["result"]["proto_version"], serde_json::json!(1));

    let list = serde_json::json!({"jsonrpc": "2.0", "id": 2, "method": "list_jobs", "params": {}});
    write_frame(&mut client, list.to_string().as_bytes());
    let reply: Value = serde_json::from_slice(&read_frame(&mut client)).expect("list_jobs reply json");
    assert!(reply.get("error").is_none(), "list_jobs refused: {reply}");
    assert_eq!(reply["result"]["jobs"], serde_json::json!([]));
}

// ------------------------------------------------------------- tests ----

#[test]
fn a_nested_daemon_warns_in_stderr_and_banner_and_keeps_serving() {
    let pipe_name = format!("\\\\.\\pipe\\{}", unique("nested"));
    let token = token_hex();
    let mut daemon = spawn_nested_daemon(&pipe_name, &token);

    let banner_line = daemon
        .stdout
        .as_ref()
        .expect("stdout reader")
        .next_line(Duration::from_secs(30))
        .expect("no startup banner on stdout within 30 s");
    let banner: Value = serde_json::from_str(&banner_line)
        .unwrap_or_else(|error| panic!("bad banner {banner_line:?}: {error}"));

    // The Job was named in PROC_THREAD_ATTRIBUTE_JOB_LIST at creation, so the daemon was born
    // inside it; check the kernel agrees before trusting the diagnostic.
    let job = daemon.job.as_ref().expect("test job");
    assert!(
        job.is_in_job(daemon.child.process_handle()).expect("membership query"),
        "the daemon is not a member of the test-created job"
    );
    assert!(
        is_in_job(Handle::NULL, daemon.child.process_handle()).expect("any-job query"),
        "the daemon must report as being inside a job"
    );

    // Frozen banner keys stay as they were; the additive field reports the nesting.
    assert_eq!(banner["pipe"], serde_json::json!(pipe_name));
    assert_eq!(banner["token"], serde_json::json!(token));
    assert_eq!(banner["proto_version"], serde_json::json!(1));
    assert!(banner["pid"].as_u64().unwrap_or(0) > 0);
    assert!(banner["lock"]
        .as_str()
        .unwrap_or_default()
        .ends_with("jobd.lock.json"));
    assert_eq!(
        banner["job_nesting"],
        serde_json::json!({"in_job": true, "policy": "warn_continue"})
    );

    // One structured warning line on stderr, followed by the unchanged boot fingerprint; a short
    // drain afterwards catches any late duplicate before asserting the count.
    let stderr_reader = daemon.stderr.as_ref().expect("stderr reader");
    let mut stderr_lines = stderr_reader.collect_until(
        |line| line.starts_with("dsh-win-jobd: sqlite="),
        Duration::from_secs(30),
    );
    stderr_lines.extend(stderr_reader.drain_for(Duration::from_millis(250)));
    let warnings: Vec<Value> = stderr_lines
        .iter()
        .filter_map(|line| {
            serde_json::from_str::<Value>(line)
                .ok()
                .filter(|value| value["event"] == serde_json::json!("job_nesting"))
        })
        .collect();
    assert_eq!(
        warnings.len(),
        1,
        "expected exactly one job_nesting warning, stderr was {stderr_lines:?}"
    );
    let warning = &warnings[0];
    assert_eq!(warning["level"], serde_json::json!("warn"));
    assert_eq!(warning["policy"], serde_json::json!("warn_continue"));
    assert_eq!(warning["in_job"], serde_json::json!(true));
    assert!(
        warning["message"]
            .as_str()
            .unwrap_or_default()
            .contains("Job"),
        "warning must name the condition: {warning}"
    );
    assert!(
        stderr_lines
            .iter()
            .any(|line| line.starts_with("dsh-win-jobd: sqlite=")),
        "boot fingerprint missing: {stderr_lines:?}"
    );

    // Warn-and-continue: the daemon did not exit and answers a real handshake.
    assert_eq!(
        daemon.child.exit_code().expect("exit code"),
        sys::STILL_ACTIVE,
        "the daemon exited instead of serving while nested"
    );
    assert_serves(&pipe_name, &token);
    daemon.stop();
}

#[test]
fn a_plain_daemon_reports_whether_the_host_already_puts_it_in_a_job() {
    let host_in_job = is_in_job(Handle::NULL, sys::current_process()).expect("host job membership");
    let pipe_name = format!("\\\\.\\pipe\\{}", unique("plain"));
    let token = token_hex();
    let mut daemon = spawn_plain_daemon(&pipe_name, &token);

    let banner_line = daemon
        .stdout
        .as_ref()
        .expect("stdout reader")
        .next_line(Duration::from_secs(30))
        .expect("no startup banner on stdout within 30 s");
    let banner: Value = serde_json::from_str(&banner_line)
        .unwrap_or_else(|error| panic!("bad banner {banner_line:?}: {error}"));
    assert_eq!(banner["pipe"], serde_json::json!(pipe_name));
    assert_eq!(banner["token"], serde_json::json!(token));
    assert_eq!(banner["proto_version"], serde_json::json!(1));
    assert_eq!(
        banner["job_nesting"]["policy"],
        serde_json::json!("warn_continue")
    );

    // The warning is printed before the boot fingerprint, so seeing the boot line means every
    // startup diagnostic line has already arrived; the short drain guards against a late line
    // moving after the boot fingerprint in a future change.
    let stderr_reader = daemon.stderr.as_ref().expect("stderr reader");
    let mut stderr_lines = stderr_reader.collect_until(
        |line| line.starts_with("dsh-win-jobd: sqlite="),
        Duration::from_secs(30),
    );
    stderr_lines.extend(stderr_reader.drain_for(Duration::from_millis(250)));
    assert!(
        stderr_lines
            .iter()
            .any(|line| line.starts_with("dsh-win-jobd: sqlite=")),
        "boot fingerprint missing: {stderr_lines:?}"
    );
    let nesting_lines: Vec<&String> = stderr_lines
        .iter()
        .filter(|line| line.contains("\"job_nesting\""))
        .collect();

    if host_in_job {
        // Agent harnesses and CI runners often wrap every tool in a Job. A process that is already
        // in a Job cannot create a job-free child, so the plain spawn inherits the host's Job;
        // assert that inherited-membership branch here. The no-Job branch is pinned by
        // `job_nesting::tests::job_free_banner_is_false_and_emits_no_diagnostic` and exercised by
        // this same test when the host is job-free.
        eprintln!("note: the test host is inside a Job; asserting the inherited-nesting branch");
        assert_eq!(banner["job_nesting"]["in_job"], serde_json::json!(true));
        assert_eq!(
            nesting_lines.len(),
            1,
            "expected one inherited job_nesting warning, stderr was {stderr_lines:?}"
        );
        let warning: Value = serde_json::from_str(nesting_lines[0]).expect("warning json");
        assert_eq!(warning["in_job"], serde_json::json!(true));
        assert_eq!(warning["event"], serde_json::json!("job_nesting"));
    } else {
        // The normal path: no explicit Job and no inherited Job, so the banner field is false and
        // no nesting diagnostic is printed at all.
        assert_eq!(
            banner["job_nesting"],
            serde_json::json!({"in_job": false, "policy": "warn_continue"})
        );
        assert!(
            nesting_lines.is_empty(),
            "a job-free daemon must not print a nesting diagnostic: {stderr_lines:?}"
        );
    }

    assert!(
        daemon
            .child
            .as_mut()
            .expect("child handle")
            .try_wait()
            .expect("probe child")
            .is_none(),
        "the daemon exited during startup"
    );
    assert_serves(&pipe_name, &token);
    daemon.stop();
}

/// The helper broker is created by the daemon without breakaway and receives no Job of its own, so
/// its Job membership must equal the daemon's. `broker_is_job_free()` stays a library self-check;
/// this pins the inheritance assumption that makes the daemon's startup probe sufficient
/// (`docs/JOB_NESTING.md`, wave 5).
#[test]
fn helper_broker_inherits_the_daemons_job_membership() {
    let pipe_name = format!("\\\\.\\pipe\\{}", unique("broker-job"));
    let token = token_hex();
    let mut daemon = spawn_nested_daemon(&pipe_name, &token);
    let banner_line = daemon
        .stdout
        .as_ref()
        .expect("stdout reader")
        .next_line(Duration::from_secs(30))
        .expect("no startup banner on stdout within 30 s");
    let banner: Value = serde_json::from_str(&banner_line)
        .unwrap_or_else(|error| panic!("bad banner {banner_line:?}: {error}"));
    let daemon_pid = banner["pid"].as_u64().expect("banner pid") as u32;
    assert_eq!(
        banner["job_nesting"],
        serde_json::json!({"in_job": true, "policy": "warn_continue"})
    );

    // One pipe-mode start_job: the first one lazily starts the helper broker child.
    let mut client = connect(&pipe_name);
    let hello = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "hello",
        "params": { "token": token, "client_name": "broker-job-test", "proto_version": 1 }
    });
    write_frame(&mut client, hello.to_string().as_bytes());
    let reply: Value = serde_json::from_slice(&read_frame(&mut client)).expect("hello reply json");
    assert!(reply.get("error").is_none(), "hello refused: {reply}");
    let start = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "start_job",
        "params": {
            "session_id": "broker-job-test",
            "command": "cmd /c exit 0",
            "cwd": daemon.dir.to_string_lossy(),
            "done_condition": "manual",
            "mode": "pipe",
            "log_path": daemon.dir.join("broker-job.log").to_string_lossy(),
            "output_bytes_cap": 1048576u64,
            "startup_grace_ms": 0u64
        }
    });
    write_frame(&mut client, start.to_string().as_bytes());
    let reply: Value = serde_json::from_slice(&read_frame(&mut client)).expect("start_job reply json");
    assert!(reply.get("error").is_none(), "start_job refused: {reply}");

    let deadline = Instant::now() + Duration::from_secs(10);
    let broker_pid = loop {
        let child = snapshot::processes()
            .into_iter()
            .find(|row| row.parent_pid == daemon_pid && row.pid != daemon_pid)
            .map(|row| row.pid);
        if let Some(pid) = child {
            break pid;
        }
        assert!(
            Instant::now() < deadline,
            "the daemon never spawned its helper broker"
        );
        std::thread::sleep(Duration::from_millis(25));
    };
    let broker = process::open_process(sys::PROCESS_QUERY_LIMITED_INFORMATION, broker_pid)
        .unwrap_or_else(|error| panic!("open helper broker {broker_pid}: {error}"));
    assert!(
        is_in_job(Handle::NULL, broker.handle()).expect("helper broker membership"),
        "the helper broker must report as being inside a job"
    );
    let job = daemon.job.as_ref().expect("test job");
    assert!(
        job.is_in_job(broker.handle()).expect("helper broker outer job membership"),
        "the helper broker must inherit the daemon's outer job"
    );
    daemon.stop();
}
