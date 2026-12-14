//! Integration: one pipe-mode job spawned through the helper broker.
//!
//! Asserts the four properties the sidecar depends on for pipe mode (contract R5):
//!
//! 1. the child is born *inside* the requested Job (`ActiveProcesses >= 1` while it runs and the root
//!    pid is in the member list),
//! 2. its stdout and stderr reach the caller through the pipes the caller created,
//! 3. it exits 0, and
//! 4. the Job empties afterwards (nothing escaped containment).

mod common;

use std::time::{Duration, Instant};

use sidecar_proto::JobMode;
use win_broker::broker::{BrokerClient, PipeSpawn};
use win_broker::{default_creation_flags, managed_job};
use win_ffi::job::JobObject;
use win_ffi::pipe::{create_pipe, read, IoStatus};
use win_ffi::process::{exit_code, open_process};
use win_ffi::sys::{self, OwnedHandle};

/// How long the helper child sleeps before exiting, long enough to be observed.
const SLEEPER_MS: u64 = 600;

#[test]
fn worker_child() {
    common::serve_if_child();
}

#[test]
fn a_pipe_job_through_the_broker_joins_its_job_and_reaches_the_caller() {
    let mut client = BrokerClient::start(common::worker_spec()).expect("start the helper broker");
    assert!(client.is_alive());
    assert!(client.pid() > 0);
    let job = managed_job().expect("managed job");
    let cwd = std::env::temp_dir();

    let (stdin_read, stdin_write) = create_pipe(0, false).expect("stdin pipe");
    let (stdout_read, stdout_write) = create_pipe(0, false).expect("stdout pipe");
    let (stderr_read, stderr_write) = create_pipe(0, false).expect("stderr pipe");
    let command = sleeper_command();
    let reply = client
        .spawn_pipe(PipeSpawn {
            command: &command,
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
        .expect("spawn through the broker");
    assert!(reply.ok, "the helper refused the spawn: {reply:?}");
    assert!(reply.pid > 0);
    assert_eq!(reply.last_error, 0);
    assert!(reply.process_seq.unwrap_or(0) > 0, "the identity triple is read eagerly");
    assert!(reply.creation_time_100ns.unwrap_or(0) > 0);

    // (1) Job membership while the child runs.
    let active = wait_for_active(&job, 1, Duration::from_millis(2_000));
    assert!(active >= 1, "the job reported no live process");
    let members = job.process_ids().expect("member pids");
    assert!(
        members.contains(&reply.pid),
        "root pid {} missing from the job members {members:?}",
        reply.pid
    );

    // Keep a query handle on the root: after it exits the pid is gone, this handle is not.
    let process =
        open_process(sys::PROCESS_QUERY_LIMITED_INFORMATION, reply.pid).expect("open the child");
    assert!(
        job.is_in_job(process.handle()).expect("membership"),
        "the child must be a Job member"
    );

    // The caller's copies of the child ends have to go, or the reader ends never see EOF.
    drop(stdin_read);
    drop(stdin_write);
    drop(stdout_write);
    drop(stderr_write);

    // (2) stdout and stderr reach this process.
    let stdout = drain(&stdout_read);
    let stderr = drain(&stderr_read);
    assert!(stdout.contains("broker-sleeper pid="), "stdout was {stdout:?}");
    assert!(
        stderr.contains("broker-sleeper-stderr pid="),
        "stderr was {stderr:?}"
    );

    // (3) the child exits 0.
    let code = wait_for_exit(process.handle(), Duration::from_millis(5_000));
    assert_eq!(code, 0, "child exit code");

    // (4) the tree empties: no orphan escaped the Job.
    let remaining = wait_until_empty(&job, Duration::from_millis(5_000));
    assert_eq!(remaining, 0, "the job did not empty after the root exited");
}

/// Command line of the sleeping test child.
fn sleeper_command() -> String {
    format!("\"{}\" {SLEEPER_MS}", env!("CARGO_BIN_EXE_broker-sleeper"))
}

/// Poll the Job until it reports at least `minimum` live processes. Returns the last count.
fn wait_for_active(job: &JobObject, minimum: u32, timeout: Duration) -> u32 {
    let deadline = Instant::now() + timeout;
    loop {
        let active = job.active_processes().unwrap_or(0);
        if active >= minimum || Instant::now() >= deadline {
            return active;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Poll the Job until it reports no live process; returns the last count seen.
fn wait_until_empty(job: &JobObject, timeout: Duration) -> u32 {
    let deadline = Instant::now() + timeout;
    loop {
        let active = job.active_processes().unwrap_or(0);
        if active == 0 || Instant::now() >= deadline {
            return active;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Poll the exit code until the process object reports one.
fn wait_for_exit(process: sys::Handle, timeout: Duration) -> u32 {
    let deadline = Instant::now() + timeout;
    loop {
        match exit_code(process) {
            Ok(code) if code != sys::STILL_ACTIVE => return code,
            _ => {}
        }
        if Instant::now() >= deadline {
            panic!("the child did not exit in time");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Drain one pipe to EOF.
fn drain(handle: &OwnedHandle) -> String {
    let mut bytes: Vec<u8> = Vec::new();
    let mut buffer = [0u8; 4096];
    loop {
        match read(handle.handle(), &mut buffer, None) {
            Ok(IoStatus::Complete(0)) | Ok(IoStatus::Eof) => break,
            Ok(IoStatus::Complete(read)) => bytes.extend_from_slice(&buffer[..read]),
            Ok(_) | Err(_) => break,
        }
    }
    String::from_utf8_lossy(&bytes).into_owned()
}
