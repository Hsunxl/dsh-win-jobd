//! End-to-end proof of the broker reply timeout against a real helper that really stops serving.
//!
//! The fixture `src/bin/broker-wedged.rs` accepts the control pipe and then either never answers,
//! stops reading before answering, or answers the first `ping` and stops. Unlike the in-module
//! silent-peer unit test, these tests drive
//! `BrokerClient::start`, `BrokerClient::spawn_pipe` and the helper's real process handle, so they
//! prove that (1) a wedged helper cannot hang a request past the 5 s reply budget and (2) the timeout
//! stops the helper instead of leaving a corpse behind.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use jobd_proto::JobMode;
use win_broker::broker::{BrokerClient, BrokerWorkerSpec, ControlChannel, PipeSpawn};
use win_broker::{default_creation_flags, managed_job};
use win_ffi::pipe::create_pipe;

/// `REPLY_BUDGET_MS` in `src/broker.rs`, spelled out as the externally observed contract.
const REPLY_BUDGET: Duration = Duration::from_millis(5_000);
/// How far below the budget a return may land: enough slack for clock granularity, not enough to
/// accept a request that failed before the deadline was reached.
const EARLY_SLACK: Duration = Duration::from_millis(500);
/// How far above the budget a return may land: scheduling jitter plus bounded teardown.
const LATE_SLACK: Duration = Duration::from_millis(2_500);

static NONCE: AtomicU64 = AtomicU64::new(0);

#[test]
fn a_helper_that_never_answers_fails_start_within_the_reply_budget_and_is_stopped() {
    let pid_file = PidFile::new("never");
    let spec = wedged_spec("never", pid_file.path());
    let started = Instant::now();
    let error = match BrokerClient::start(spec) {
        Ok(client) => {
            let pid = client.pid();
            drop(client);
            panic!("a helper that never answers must not start (helper pid {pid})");
        }
        Err(error) => error,
    };
    let elapsed = started.elapsed();
    let text = error.to_string();
    eprintln!("broker-wedged(never): BrokerClient::start returned after {elapsed:?}: {text}");

    assert!(
        text.contains("did not answer within the reply budget"),
        "start must fail on the reply budget, not earlier: {text}"
    );
    assert!(
        elapsed >= REPLY_BUDGET - EARLY_SLACK,
        "start returned before the reply budget was spent: {elapsed:?}"
    );
    assert!(
        elapsed < REPLY_BUDGET + LATE_SLACK,
        "start must be bounded by the reply budget: took {elapsed:?}"
    );

    let pid = pid_file.read_within(Duration::from_secs(2));
    assert!(pid > 0, "the fixture must have published its pid");
    assert!(
        wait_process_gone(pid, Duration::from_secs(2)),
        "the wedged helper {pid} must be stopped after the timeout"
    );
}

#[test]
fn a_helper_that_stops_reading_fails_start_within_the_reply_budget_and_is_stopped() {
    // The control pipe has no buffer of its own: a helper that accepted it and then stopped reading
    // blocks `WriteFile` too, so the budget must cover the request write and not only the reply.
    let pid_file = PidFile::new("never-reads");
    let spec = wedged_spec("never-reads", pid_file.path());
    let started = Instant::now();
    let error = match BrokerClient::start(spec) {
        Ok(client) => {
            let pid = client.pid();
            drop(client);
            panic!("a helper that never reads must not start (helper pid {pid})");
        }
        Err(error) => error,
    };
    let elapsed = started.elapsed();
    let text = error.to_string();
    eprintln!("broker-wedged(never-reads): BrokerClient::start returned after {elapsed:?}: {text}");

    assert!(
        text.contains("did not answer within the reply budget"),
        "the blocked request write must end on the reply budget: {text}"
    );
    assert!(
        elapsed >= REPLY_BUDGET - EARLY_SLACK,
        "start returned before the reply budget was spent: {elapsed:?}"
    );
    assert!(
        elapsed < REPLY_BUDGET + LATE_SLACK,
        "start must be bounded by the reply budget: took {elapsed:?}"
    );

    let pid = pid_file.read_within(Duration::from_secs(2));
    assert!(pid > 0, "the fixture must have published its pid");
    assert!(
        wait_process_gone(pid, Duration::from_secs(2)),
        "the stalled helper {pid} must be stopped after the timeout"
    );
}

#[test]
fn a_helper_that_wedges_after_the_first_ping_fails_spawn_pipe_and_is_stopped() {
    let pid_file = PidFile::new("after-ping");
    let spec = wedged_spec("after-ping", pid_file.path());
    let mut client = BrokerClient::start(spec).expect("the first ping must be answered");
    assert!(client.is_alive(), "the helper must be running after its first ping");
    let helper_pid = pid_file.read_within(Duration::from_secs(2));
    assert_eq!(helper_pid, client.pid(), "the pid file must name the helper that was started");
    assert!(
        win_ffi::process::process_identity(helper_pid).is_ok(),
        "the helper {helper_pid} must be a live process after start"
    );

    let job = managed_job().expect("managed job");
    let cwd = std::env::temp_dir();
    let (stdin_read, stdin_write) = create_pipe(0, false).expect("stdin pipe");
    let (stdout_read, stdout_write) = create_pipe(0, false).expect("stdout pipe");
    let (stderr_read, stderr_write) = create_pipe(0, false).expect("stderr pipe");

    let started = Instant::now();
    let error = client
        .spawn_pipe(PipeSpawn {
            command: "cmd.exe /c exit 0",
            cwd: &cwd,
            env: &[],
            job: job.handle(),
            stdio: [
                stdin_read.handle(),
                stdout_write.handle(),
                stderr_write.handle(),
            ],
            flags: default_creation_flags(JobMode::Pipe),
        })
        .expect_err("a helper that stopped serving must not report a successful spawn");
    let elapsed = started.elapsed();
    let text = error.to_string();
    eprintln!("broker-wedged(after-ping): spawn_pipe returned after {elapsed:?}: {text}");

    assert!(
        text.contains("did not answer within the reply budget"),
        "spawn_pipe must fail on the reply budget: {text}"
    );
    assert!(
        elapsed >= REPLY_BUDGET - EARLY_SLACK,
        "spawn_pipe returned before the reply budget was spent: {elapsed:?}"
    );
    assert!(
        elapsed < REPLY_BUDGET + LATE_SLACK,
        "spawn_pipe must be bounded by the reply budget: took {elapsed:?}"
    );

    assert!(
        wait_not_alive(&mut client, Duration::from_secs(2)),
        "the timed-out helper must be terminated, not left running"
    );
    assert!(
        wait_process_gone(helper_pid, Duration::from_secs(2)),
        "the timed-out helper {helper_pid} must be gone"
    );

    // Cleanup must not wait out another grace period against a helper that is already dead.
    let dropped_at = Instant::now();
    drop(client);
    let drop_elapsed = dropped_at.elapsed();
    eprintln!("broker-wedged(after-ping): dropping the client took {drop_elapsed:?}");
    assert!(
        drop_elapsed < Duration::from_secs(2),
        "dropping a client whose helper is dead must be quick: {drop_elapsed:?}"
    );

    drop((stdin_read, stdin_write, stdout_read, stdout_write, stderr_read, stderr_write));
    drop(job);
}

/// Worker spec that starts the fixture with the requested wedge mode.
fn wedged_spec(mode: &str, pid_file: &Path) -> BrokerWorkerSpec {
    BrokerWorkerSpec {
        program: PathBuf::from(env!("CARGO_BIN_EXE_broker-wedged")),
        args: Vec::new(),
        env: vec![
            ("DSH_BROKER_WEDGE".to_string(), mode.to_string()),
            (
                "DSH_BROKER_WEDGE_PID_FILE".to_string(),
                pid_file.to_string_lossy().into_owned(),
            ),
        ],
        control: ControlChannel::CliArgument("--control"),
    }
}

/// Temp file the fixture writes its pid into; removed on drop.
struct PidFile {
    path: PathBuf,
}

impl PidFile {
    fn new(tag: &str) -> Self {
        let nonce = NONCE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "dsh-broker-wedged-{tag}-{}-{nonce}.pid",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    /// Wait for the fixture to publish its pid, then parse it.
    fn read_within(&self, timeout: Duration) -> u32 {
        let deadline = Instant::now() + timeout;
        loop {
            if let Ok(text) = std::fs::read_to_string(&self.path) {
                if let Ok(pid) = text.trim().parse::<u32>() {
                    return pid;
                }
            }
            assert!(
                Instant::now() < deadline,
                "the fixture did not publish its pid to {:?}",
                self.path
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for PidFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Poll until the helper reports it is no longer running.
fn wait_not_alive(client: &mut BrokerClient, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if !client.is_alive() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Poll until the pid disappears from the system process table.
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
