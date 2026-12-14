//! End-to-end smoke tests for the wrappers that need a real child process.
//!
//! These run against real Windows processes and a real job object; nothing is mocked.

use std::time::{Duration, Instant};

use win_ffi::iocp::CompletionPort;
use win_ffi::job::{JobLimits, JobObject};
use win_ffi::process::{self, SpawnOptions};
use win_ffi::sys;

const SLEEPER: &str = env!("CARGO_BIN_EXE_ffi-sleeper");

fn sleeper_options() -> SpawnOptions {
    SpawnOptions {
        application_name: Some(SLEEPER.to_string()),
        command_line: format!("\"{SLEEPER}\" 20000"),
        // DETACHED_PROCESS keeps conhost out of the job, so active-process counts are exact.
        creation_flags: sys::CREATE_SUSPENDED | sys::DETACHED_PROCESS,
        ..SpawnOptions::default()
    }
}

fn wait_until(mut predicate: impl FnMut() -> bool, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if predicate() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    predicate()
}

#[test]
fn identity_triple_distinguishes_processes() {
    let first = process::spawn(&sleeper_options()).expect("first spawn");
    let second = process::spawn(&sleeper_options()).expect("second spawn");
    let me = std::process::id();

    assert_eq!(process::parent_pid(first.pid).expect("parent"), me);
    assert_eq!(process::parent_pid(second.pid).expect("parent"), me);

    let first_identity = first.identity().expect("first identity");
    let second_identity = second.identity().expect("second identity");
    assert_ne!(first_identity.pid, second_identity.pid);
    assert!(
        second_identity.process_seq > first_identity.process_seq,
        "sequence numbers must increase: {:?} then {:?}",
        first_identity,
        second_identity
    );
    assert_ne!(
        first_identity.creation_time_100ns,
        second_identity.creation_time_100ns
    );
    assert!(first_identity.process_seq > 0);

    first.terminate(0).expect("terminate first");
    second.terminate(0).expect("terminate second");
    first.wait(5_000).expect("wait first");
    second.wait(5_000).expect("wait second");
}

#[test]
fn job_list_membership_survives_resume_and_active_count_tracks_exit() {
    let job = JobObject::anonymous().expect("job");
    job.apply_limits(&JobLimits::kill_on_close()).expect("limits");

    let child = process::spawn_with_attributes(&SpawnOptions {
        job_list: vec![job.handle()],
        ..sleeper_options()
    })
    .expect("spawn in job");

    assert!(job.is_in_job(child.process_handle()).expect("membership"));
    assert_eq!(job.active_processes().expect("active"), 1);
    child.resume().expect("resume");
    assert_eq!(job.active_processes().expect("active"), 1);

    child.terminate(3).expect("terminate child");
    child.wait(5_000).expect("wait child");
    assert_eq!(child.exit_code().expect("exit code"), 3);
    assert!(
        wait_until(
            || job.active_processes().map(|value| value == 0).unwrap_or(false),
            Duration::from_secs(5)
        ),
        "active process count never reached zero"
    );
}

#[test]
fn active_process_zero_is_delivered_to_the_completion_port() {
    let job = JobObject::anonymous().expect("job");
    job.apply_limits(&JobLimits::kill_on_close()).expect("limits");
    let port = CompletionPort::new(1).expect("port");
    job.associate_completion_port(port.handle(), 0x5EED)
        .expect("associate job");

    let mut children = Vec::new();
    for _ in 0..2 {
        let child = process::spawn_with_attributes(&SpawnOptions {
            job_list: vec![job.handle()],
            ..sleeper_options()
        })
        .expect("spawn");
        child.resume().expect("resume");
        children.push(child);
    }
    assert_eq!(job.active_processes().expect("active"), 2);

    job.terminate(9).expect("terminate job");

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut saw_zero = false;
    while Instant::now() < deadline {
        let packet = port.get(250).expect("completion port");
        let Some(packet) = packet else {
            continue;
        };
        assert_eq!(packet.key, 0x5EED, "job messages carry the association key");
        let notification = packet.job_notification();
        println!(
            "job message {} pid={:?}",
            notification.message, notification.process_id
        );
        if notification.is_active_process_zero() {
            saw_zero = true;
            break;
        }
    }
    assert!(
        saw_zero,
        "JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO was not delivered within 10s"
    );
    assert_eq!(job.active_processes().expect("active"), 0);

    for child in &children {
        child.wait(5_000).expect("wait");
        assert_eq!(child.exit_code().expect("exit code"), 9);
    }
}

#[test]
fn parent_process_attribute_repoints_the_parent_pid() {
    let mut parent = std::process::Command::new(SLEEPER)
        .arg("20000")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("start parent");
    let parent_pid = parent.id();
    let parent_handle = process::open_process(sys::PROCESS_ALL_ACCESS, parent_pid)
        .expect("open parent");

    let child = process::spawn_with_attributes(&SpawnOptions {
        parent_process: Some(parent_handle.handle()),
        ..sleeper_options()
    })
    .expect("spawn with parent");

    assert_eq!(
        process::parent_pid(child.pid).expect("child parent"),
        parent_pid
    );
    child.terminate(0).expect("terminate child");
    child.wait(5_000).expect("wait child");
    let _ = parent.kill();
    let _ = parent.wait();
}

#[test]
fn duplicated_handle_is_closable_and_carries_flags() {
    let event = unsafe {
        sys::kernel32::CreateEventW(core::ptr::null(), sys::TRUE, sys::FALSE, core::ptr::null())
    };
    let event = sys::OwnedHandle::adopt(event);
    assert!(event.handle().is_valid());

    let duplicate = process::duplicate_handle(
        event.handle(),
        0,
        sys::DUPLICATE_SAME_ACCESS,
    )
    .expect("duplicate");
    assert!(duplicate.handle().is_valid());
    process::set_handle_information(duplicate.handle(), sys::HANDLE_FLAG_INHERIT, 0)
        .expect("clear inherit");
    unsafe {
        sys::kernel32::SetEvent(duplicate.handle());
    }
    assert_eq!(
        sys::wait_for_single(event.handle(), 0).expect("wait"),
        sys::WaitOutcome::Signaled(0)
    );
}
