//! Real-process tests for the atomic spawn path.
//!
//! These start `broker-sleeper` (this package's test child) and assert the two properties that make
//! the path atomic: the child is in the Job the moment `spawn_atomic` returns, and the Job reaches
//! `ActiveProcesses == 0` after the tree is gone.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use sidecar_proto::JobMode;
use win_broker::error::BrokerError;
use win_broker::spawn::{default_creation_flags, managed_job, spawn_atomic, spawn_with_flags, SpawnRequest};
use win_ffi::job::JobObject;
use win_ffi::pipe::{self, IoStatus};
use win_ffi::sys::{self, OwnedHandle};

/// Test child shipped with this package.
fn sleeper(millis: u64) -> String {
    format!("\"{}\" {millis}", env!("CARGO_BIN_EXE_broker-sleeper"))
}

fn workdir() -> PathBuf {
    std::env::temp_dir()
}

fn request(command: String, mode: JobMode) -> SpawnRequest {
    SpawnRequest {
        command,
        cwd: workdir(),
        env: vec![("WIN_BROKER_TEST".to_string(), "1".to_string())],
        job: managed_job().expect("managed job"),
        mode,
    }
}

/// Poll `ActiveProcesses` until it reaches zero, or return the last non-zero count.
fn wait_for_zero(job: &JobObject, budget: Duration) -> u32 {
    let deadline = Instant::now() + budget;
    loop {
        let active = job.active_processes().expect("active processes");
        if active == 0 {
            return 0;
        }
        if Instant::now() >= deadline {
            return active;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

/// Drain a pipe to EOF.
fn read_to_eof(handle: &OwnedHandle) -> String {
    let mut collected: Vec<u8> = Vec::new();
    let mut buffer = [0u8; 4096];
    loop {
        match pipe::read(handle.handle(), &mut buffer, None) {
            Ok(IoStatus::Complete(0)) | Ok(IoStatus::Eof) => break,
            Ok(IoStatus::Complete(read)) => collected.extend_from_slice(&buffer[..read]),
            Ok(IoStatus::Pending) | Ok(IoStatus::Aborted) | Err(_) => break,
        }
    }
    String::from_utf8_lossy(&collected).into_owned()
}

#[test]
fn the_child_is_a_job_member_the_moment_the_spawn_returns() {
    let spawned = spawn_atomic(request(sleeper(1_500), JobMode::Pipe)).expect("spawn");

    assert_eq!(spawned.pid, spawned.identity.pid, "identity pid must match");
    assert!(spawned.identity.process_seq > 0, "process sequence number");
    assert!(
        spawned.identity.creation_time_100ns > 0,
        "creation time in 100ns units"
    );
    assert!(
        spawned.is_in_job().expect("job membership"),
        "a child spawned with JOB_LIST must already be in the job"
    );
    assert!(
        spawned.job.active_processes().expect("active processes") >= 1,
        "the job must report at least the root process"
    );

    // Pipe mode keeps a console so it can signal the process group; the console host is a job
    // member too, so zero arrives a little after the root exits (see CONHOST_IN_JOB_NOTE).
    assert_eq!(
        wait_for_zero(&spawned.job, Duration::from_secs(30)),
        0,
        "ActiveProcesses must reach zero in pipe mode as well"
    );
}

#[test]
fn a_detached_child_reaches_zero_without_a_console_host() {
    let spawned = spawn_with_flags(
        request(sleeper(400), JobMode::Pipe),
        sys::DETACHED_PROCESS,
    )
    .expect("spawn");

    assert!(spawned.is_in_job().expect("job membership"));
    assert_eq!(
        wait_for_zero(&spawned.job, Duration::from_secs(15)),
        0,
        "without conhost the job empties as soon as the root exits"
    );
}

#[test]
fn both_output_streams_reach_the_parent() {
    let spawned = spawn_atomic(request(sleeper(200), JobMode::Pipe)).expect("spawn");
    let stdout = read_to_eof(&spawned.stdout);
    let stderr = read_to_eof(&spawned.stderr);

    assert!(stdout.contains("broker-sleeper pid="), "stdout was {stdout:?}");
    assert!(
        stderr.contains("broker-sleeper-stderr pid="),
        "stderr was {stderr:?}"
    );
}

#[test]
fn create_suspended_is_refused_by_the_atomic_path() {
    let error = spawn_with_flags(
        request(sleeper(10), JobMode::Pipe),
        sys::CREATE_SUSPENDED,
    )
    .expect_err("CREATE_SUSPENDED must not be accepted");
    assert!(matches!(error, BrokerError::InvalidRequest(_)), "{error}");
}

#[test]
fn a_missing_working_directory_fails_with_a_win32_code() {
    let mut broken = request(sleeper(10), JobMode::Pipe);
    broken.cwd = workdir().join("win-broker-no-such-directory-9d3f");
    let error = spawn_atomic(broken).expect_err("missing cwd");
    assert!(!error.is_invalid_request(), "{error}");
    assert!(error.win32_code().is_some(), "{error}");
}

#[test]
fn conpty_requests_are_refused_by_the_pipe_mode_entry_point() {
    let error = spawn_atomic(request(sleeper(10), JobMode::Conpty))
        .expect_err("conpty needs spawn_conpty");
    assert!(matches!(error, BrokerError::InvalidRequest(_)), "{error}");
}

#[test]
fn managed_jobs_kill_their_tree_when_the_last_handle_closes() {
    // R3: kill-on-close is the only reason a sidecar crash cannot orphan a process tree.
    let job = managed_job().expect("managed job");
    let extended = job.extended_limit().expect("query class 9");
    let flags = extended.BasicLimitInformation.LimitFlags;
    assert_eq!(
        flags & sys::JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        sys::JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
    );
    assert_eq!(
        flags & sys::JOB_OBJECT_LIMIT_JOB_MEMORY,
        0,
        "a memory cap is only set when the caller asks for one"
    );
}

#[test]
fn pipe_mode_defaults_are_the_documented_flag_set() {
    let flags = default_creation_flags(JobMode::Pipe);
    // The console is shared with the sidecar on purpose: a private console would make the
    // polite stop path a no-op. See `default_creation_flags`.
    assert_eq!(flags & sys::CREATE_NO_WINDOW, 0);
    assert_eq!(
        flags & sys::CREATE_NEW_PROCESS_GROUP,
        sys::CREATE_NEW_PROCESS_GROUP
    );
    assert_eq!(
        flags & sys::CREATE_UNICODE_ENVIRONMENT,
        sys::CREATE_UNICODE_ENVIRONMENT
    );
    assert_eq!(
        default_creation_flags(JobMode::Conpty) & sys::CREATE_NEW_PROCESS_GROUP,
        0,
        "ConPTY mode must not create a process group"
    );
}
