//! Broker protocol tests: no process is created, the loop is exercised with a fake spawner.
//!
//! `run_worker_with` is the same loop `run_broker_worker` uses; only the spawner is replaced, so these
//! tests cover the wire shape, error replies and handle filtering without spawning anything.

use std::sync::mpsc::Sender;

use win_broker::broker::{
    filter_stdio, job_list_for, plan_request, run_broker_worker, run_worker_with, BrokerReply,
    BrokerRequest,
};
use win_broker::error::BrokerError;
use win_broker::logsink::{LogEvent, LogSink};
use win_ffi::sys::{self, Handle};

fn fake_reply() -> BrokerReply {
    BrokerReply {
        ok: true,
        pid: 4242,
        last_error: 0,
        error: None,
        process_seq: Some(7),
        creation_time_100ns: Some(11),
        process_handle: None,
    }
}

fn run(input: &str) -> Vec<BrokerReply> {
    let mut out: Vec<u8> = Vec::new();
    run_worker_with(std::io::Cursor::new(input.to_string()), &mut out, |_request| {
        fake_reply()
    })
    .expect("worker loop");
    let text = String::from_utf8(out).expect("utf8 replies");
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("reply json"))
        .collect()
}

#[test]
fn one_request_line_produces_one_reply_line() {
    let input = "{\"command\":\"cmd.exe /c exit 0\",\"cwd\":\"C:/temp\",\"env\":{\"A\":\"1\"},\"job_handle\":0,\"stdio\":[4,5,6],\"flags\":0}\n";
    let replies = run(input);
    assert_eq!(replies.len(), 1);
    assert!(replies[0].ok);
    assert_eq!(replies[0].pid, 4242);
    assert_eq!(replies[0].process_seq, Some(7));
}

#[test]
fn the_wire_shape_carries_command_cwd_env_job_and_flags() {
    let line = "{\"command\":\"cmd.exe /c echo hi\",\"cwd\":\"C:/temp\",\"env\":{\"A\":\"1\"},\"job_handle\":1234,\"stdio\":[4,5,6],\"flags\":512}";
    let request: BrokerRequest = serde_json::from_str(line).expect("parse request");
    assert_eq!(request.command, "cmd.exe /c echo hi");
    assert_eq!(request.cwd.as_deref(), Some("C:/temp"));
    assert_eq!(request.env.as_ref().expect("env").get("A"), Some(&"1".to_string()));
    assert_eq!(request.job_handle, 1234);
    assert_eq!(request.stdio, [4, 5, 6]);
    assert_eq!(request.flags, sys::CREATE_NEW_PROCESS_GROUP);

    // Omitted optional fields keep the documented defaults: no job, no cwd, closed stdio.
    let minimal: BrokerRequest = serde_json::from_str("{\"command\":\"cmd.exe\"}").expect("minimal");
    assert_eq!(minimal.job_handle, 0);
    assert_eq!(minimal.stdio, [-1, -1, -1]);
    assert!(minimal.cwd.is_none());
    assert!(minimal.env.is_none());
}

#[test]
fn garbage_lines_are_answered_and_the_loop_continues() {
    let replies = run("not json\n{\"command\":\"cmd.exe /c exit 0\",\"stdio\":[4,5,6]}\n");
    assert_eq!(replies.len(), 2);
    assert!(!replies[0].ok);
    assert_eq!(replies[0].pid, 0);
    assert_eq!(replies[0].last_error, sys::ERROR_INVALID_PARAMETER);
    assert!(replies[0].error.as_deref().unwrap_or("").contains("invalid request line"));
    assert!(replies[1].ok, "the loop must keep serving after a bad line");
}

#[test]
fn blank_lines_are_skipped_silently() {
    assert!(run("\n\n   \n").is_empty());
}

#[test]
fn a_suspended_request_is_refused_before_any_handle_is_touched() {
    let request = BrokerRequest {
        command: "cmd.exe /c exit 0".to_string(),
        cwd: None,
        env: None,
        job_handle: 0,
        stdio: [4, 5, 6],
        flags: sys::CREATE_SUSPENDED,
    };
    let error: BrokerError = plan_request(&request).expect_err("suspended");
    assert!(error.is_invalid_request(), "{error}");
}

#[test]
fn dead_duplicate_and_pseudo_handles_never_reach_the_handle_list() {
    assert_eq!(filter_stdio(&[0, 5, 5]), vec![Handle::new(5)]);
    assert!(filter_stdio(&[-1, -2, -10]).is_empty());
    assert!(filter_stdio(&[0, 0, 0]).is_empty());
    assert_eq!(
        filter_stdio(&[7, 8, 9]),
        vec![Handle::new(7), Handle::new(8), Handle::new(9)]
    );

    let request = BrokerRequest {
        command: "cmd.exe /c exit 0".to_string(),
        cwd: None,
        env: None,
        job_handle: 0,
        stdio: [0, -1, 0],
        flags: 0,
    };
    assert!(plan_request(&request).is_err(), "three dead handles must not spawn");
}

#[test]
fn job_handles_are_used_as_given_or_refused() {
    assert!(job_list_for(0).expect("no job").is_empty());
    assert!(job_list_for(-1).is_err(), "a pseudo handle is not a Job object");
    assert_eq!(job_list_for(4321).expect("job"), vec![Handle::new(4321)]);

    let planned = plan_request(&BrokerRequest {
        command: "cmd.exe /c exit 0".to_string(),
        cwd: None,
        env: None,
        job_handle: 4321,
        stdio: [4, 5, 6],
        flags: 0,
    })
    .expect("plan");
    assert_eq!(planned.job_list, vec![Handle::new(4321)]);
    assert_eq!(
        planned.flags & sys::EXTENDED_STARTUPINFO_PRESENT,
        sys::EXTENDED_STARTUPINFO_PRESENT,
        "the attribute path is mandatory"
    );
}

#[test]
fn the_broker_can_report_whether_it_lives_in_a_job() {
    // A broker inside a Job would nest every child it creates into that Job, so the sidecar calls
    // this before serving. Either answer is fine here; only the call must work.
    let job_free = win_broker::broker_is_job_free().expect("job membership of this process");
    eprintln!("note: this test process is job-free = {job_free}");
}

#[test]
fn the_real_entry_point_accepts_the_documented_signature_and_an_empty_stream() {
    let mut replies: Vec<u8> = Vec::new();
    run_broker_worker(std::io::Cursor::new(Vec::new()), &mut replies).expect("empty stream");
    assert!(replies.is_empty(), "no request, no reply");
}

#[test]
fn the_frozen_log_sink_signature_still_compiles() {
    // Compile-time shape check for `docs/INTERFACES.md`.
    let _start: fn(
        win_ffi::sys::OwnedHandle,
        &std::path::Path,
        u64,
        Sender<LogEvent>,
    ) -> Result<LogSink, BrokerError> = LogSink::start;
    assert_eq!(LogEvent::Quota, LogEvent::Quota);
}

#[test]
fn the_real_worker_spawns_a_child_through_duplicated_handles() {
    // The only test that runs the real R5 path: duplicate, create with PARENT_PROCESS, close.
    let (stdin_read, stdin_write) = win_ffi::pipe::create_pipe(0, false).expect("stdin pipe");
    let (stdout_read, stdout_write) = win_ffi::pipe::create_pipe(0, false).expect("stdout pipe");
    let (stderr_read, stderr_write) = win_ffi::pipe::create_pipe(0, false).expect("stderr pipe");

    let command = format!("\"{}\" 300", env!("CARGO_BIN_EXE_broker-sleeper"));
    let request = serde_json::json!({
        "command": command,
        "cwd": std::env::temp_dir().to_string_lossy(),
        "job_handle": 0,
        "stdio": [stdin_read.raw(), stdout_write.raw(), stderr_write.raw()],
        "flags": sys::DETACHED_PROCESS,
    });
    let input = format!("{request}\n");
    let mut replies: Vec<u8> = Vec::new();
    run_broker_worker(std::io::Cursor::new(input.into_bytes()), &mut replies).expect("worker");

    let text = String::from_utf8(replies).expect("reply utf8");
    let reply: BrokerReply = serde_json::from_str(text.trim()).expect("reply json");
    assert!(reply.ok, "the real broker path must succeed: {reply:?}");
    assert!(reply.pid > 0);
    assert_eq!(reply.last_error, 0);
    assert!(reply.process_seq.unwrap_or(0) > 0, "the identity triple is read eagerly");
    // R5: the child's parent is the broker, not whoever asked for the spawn. The child is the
    // sleeper (300 ms), so this is read while it is still in the process table.
    assert_eq!(
        win_ffi::process::parent_pid(reply.pid).expect("parent of the spawned child"),
        sys::current_process_id(),
        "R5: PARENT_PROCESS must make the broker the parent"
    );

    // Our copies of the child ends must go away, otherwise the read ends never see EOF.
    drop(stdin_write);
    drop(stdout_write);
    drop(stderr_write);

    let stdout = drain(&stdout_read);
    let stderr = drain(&stderr_read);
    assert!(stdout.contains("broker-sleeper pid="), "stdout was {stdout:?}");
    assert!(stderr.contains("broker-sleeper-stderr pid="), "stderr was {stderr:?}");
}

/// Drain one pipe to EOF.
fn drain(handle: &win_ffi::sys::OwnedHandle) -> String {
    let mut bytes: Vec<u8> = Vec::new();
    let mut buffer = [0u8; 4096];
    loop {
        match win_ffi::pipe::read(handle.handle(), &mut buffer, None) {
            Ok(win_ffi::pipe::IoStatus::Complete(0)) | Ok(win_ffi::pipe::IoStatus::Eof) => break,
            Ok(win_ffi::pipe::IoStatus::Complete(read)) => bytes.extend_from_slice(&buffer[..read]),
            Ok(_) | Err(_) => break,
        }
    }
    String::from_utf8_lossy(&bytes).into_owned()
}
