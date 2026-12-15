//! Integration: 20 spawn/stop cycles must not leak a handle in either process.
//!
//! The two processes in play are the caller (this test binary, standing in for the sidecar) and the
//! helper broker child. Per cycle the caller creates three pipes, asks the helper to spawn a child
//! into a fresh Job, drains the pipes to EOF, and releases the Job. Nothing is cached between cycles,
//! so a stable handle count is the proof that the handoff has no leak path: every duplicate made in
//! the helper (three stdio + the Job) must be released, and the helper must not accumulate one
//! handle per spawn.
//!
//! `G1` allows a delta of 8; this test asserts the same bound over 20 cycles so the leak would have
//! to be smaller than 0.4 handles per cycle to slip through.

mod common;

use std::path::Path;
use std::time::{Duration, Instant};

use jobd_proto::JobMode;
use win_broker::broker::{BrokerClient, PipeSpawn};
use win_broker::{default_creation_flags, managed_job};
use win_ffi::pipe::{create_pipe, read, IoStatus};
use win_ffi::process::handle_count;
use win_ffi::sys::{self, Handle, OwnedHandle};

/// Spawn/stop cycles measured after the warm-up cycle.
const CYCLES: usize = 20;
/// Largest tolerated growth of either handle count (`G1` bound).
const MAX_DELTA: i64 = 8;

#[test]
fn worker_child() {
    common::serve_if_child();
}

#[test]
fn twenty_spawn_stop_cycles_keep_both_handle_counts_stable() {
    let mut client = BrokerClient::start(common::worker_spec()).expect("start the helper broker");
    let broker = client.process_handle();
    let cwd = std::env::temp_dir();

    // Warm-up: the first cycle legitimately allocates (pipe instances, loader state).
    run_cycle(&mut client, &cwd);

    let caller_before = count_of(sys::current_process());
    let broker_before = count_of(broker);
    for _ in 0..CYCLES {
        run_cycle(&mut client, &cwd);
    }
    let caller_after = count_of(sys::current_process());
    let broker_after = count_of(broker);

    let caller_delta = caller_after as i64 - caller_before as i64;
    let broker_delta = broker_after as i64 - broker_before as i64;
    println!(
        "handle counts: caller {caller_before} -> {caller_after} (delta {caller_delta}), \
         broker {broker_before} -> {broker_after} (delta {broker_delta})"
    );

    assert!(
        caller_delta <= MAX_DELTA,
        "the caller leaked handles: {caller_before} -> {caller_after}"
    );
    assert!(
        broker_delta <= MAX_DELTA,
        "the helper leaked handles: {broker_before} -> {broker_after}"
    );
}

/// One spawn/stop cycle: fresh Job, fresh pipes, spawn through the helper, drain, release.
fn run_cycle(client: &mut BrokerClient, cwd: &Path) {
    let job = managed_job().expect("managed job");
    let (stdin_read, stdin_write) = create_pipe(0, false).expect("stdin pipe");
    let (stdout_read, stdout_write) = create_pipe(0, false).expect("stdout pipe");
    let (stderr_read, stderr_write) = create_pipe(0, false).expect("stderr pipe");

    let spawned = client
        .spawn_pipe(PipeSpawn {
            command: "cmd.exe /c exit 0",
            cwd,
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
    assert!(
        spawned.reply.ok,
        "the helper refused the spawn: {:?}",
        spawned.reply
    );
    // Dropped with the cycle: the handle count assertions below must stay net zero.
    let handed = spawned.process;
    assert!(handed.is_some(), "the helper must hand the process handle back");
    drop(handed);

    // The child owns its ends; the caller must not keep one, or the readers never see EOF.
    drop(stdin_read);
    drop(stdin_write);
    drop(stdout_write);
    drop(stderr_write);
    let _ = drain(&stdout_read);
    let _ = drain(&stderr_read);

    // Release the Job only after the kernel reports the tree empty.
    let deadline = Instant::now() + Duration::from_millis(10_000);
    loop {
        let active = job.active_processes().expect("active process count");
        if active == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the job did not empty inside the cycle budget"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// Handle count of a process, or 0 when it cannot be read.
fn count_of(process: Handle) -> u32 {
    handle_count(process).expect("handle count: a failed read must not look like a stable one")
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
