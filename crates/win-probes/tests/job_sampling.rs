//! End-to-end sampling of one real job tree (contract R7/R8: sampling only, no signals).

use std::net::TcpListener;
use std::time::{Duration, Instant};

use sidecar_proto::{HealthSample, JobState};
use win_ffi::job::{JobLimits, JobObject};
use win_ffi::process::{self, SpawnOptions};
use win_ffi::sys;
use win_probes::{sample_tree, sample_tree_with_notes, MAX_LISTENING_PORTS};

const SAMPLED_AT_MS: i64 = 1_700_000_000_000;

/// Start `cmd /c ping -n 3 127.0.0.1 >nul` inside a fresh job object.
///
/// The job carries `KILL_ON_JOB_CLOSE` so the kernel reaps the tree if this test ever panics; it
/// is a job limit, not a kill call, and the probe code under test contains neither.
fn job_with_ping() -> (JobObject, process::ChildProcess) {
    let job = JobObject::anonymous().expect("job object");
    job.apply_limits(&JobLimits::kill_on_close())
        .expect("apply limits");
    let mut options = SpawnOptions::new("cmd /c ping -n 3 127.0.0.1 >nul");
    options.creation_flags = sys::CREATE_NO_WINDOW | sys::CREATE_SUSPENDED;
    let child = process::spawn(&options).expect("spawn ping shell");
    job.assign(child.process_handle()).expect("assign to job");
    child.resume().expect("resume");
    (job, child)
}

/// Poll until the job reports a live process, or the budget runs out.
///
/// The loop samples `ActiveProcesses` through the job object; it never waits on the job handle,
/// which contract R2 reserves for the completion-port listener.
fn wait_for_active(job: &JobObject, root_pid: u32, budget: Duration) -> HealthSample {
    let deadline = Instant::now() + budget;
    let mut sample = sample_tree(job, root_pid, SAMPLED_AT_MS);
    while sample.active_processes == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
        sample = sample_tree(job, root_pid, SAMPLED_AT_MS);
    }
    sample
}

fn wait_for_zero(job: &JobObject, root_pid: u32, budget: Duration) -> HealthSample {
    let deadline = Instant::now() + budget;
    let mut sample = sample_tree(job, root_pid, SAMPLED_AT_MS);
    while sample.active_processes > 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
        sample = sample_tree(job, root_pid, SAMPLED_AT_MS);
    }
    sample
}

#[test]
fn live_job_reports_processes_cpu_and_handles_then_settles_to_zero() {
    let (job, child) = job_with_ping();
    let root_pid = child.pid;

    let first = wait_for_active(&job, root_pid, Duration::from_secs(3));
    assert!(
        first.active_processes >= 1,
        "no live process sampled, notes: {:?}",
        sample_tree_with_notes(&job, root_pid, SAMPLED_AT_MS).notes
    );
    assert_eq!(first.state, JobState::Working);
    assert_eq!(first.sampled_at_ms, SAMPLED_AT_MS);

    // A process created `CREATE_SUSPENDED` reports 0 handles until its loader starts running
    // (measured on this build), so poll until the count becomes visible.
    let mut counted = first.clone();
    let handle_deadline = Instant::now() + Duration::from_secs(5);
    while counted.root_handle_count.unwrap_or(0) == 0 && Instant::now() < handle_deadline {
        std::thread::sleep(Duration::from_millis(20));
        counted = sample_tree(&job, root_pid, SAMPLED_AT_MS);
    }
    let handles = counted.root_handle_count.expect("root handle count");
    assert!(handles > 0, "root must own handles once it runs, got {handles}");
    eprintln!(
        "measured: active={} handles={} cpu_100ns={} ports={:?}",
        counted.active_processes, handles, counted.cpu_time_100ns, counted.listening_ports
    );

    let mut latest = first.clone();
    let deadline = Instant::now() + Duration::from_secs(5);
    while latest.cpu_time_100ns <= first.cpu_time_100ns && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
        latest = sample_tree(&job, root_pid, SAMPLED_AT_MS);
    }
    assert!(
        latest.cpu_time_100ns > first.cpu_time_100ns,
        "job cpu time did not grow: first={} latest={}",
        first.cpu_time_100ns,
        latest.cpu_time_100ns
    );
    assert!(
        latest.io.read_operations > 0 || latest.io.write_operations > 0,
        "job io counters must move for a live tree, got {:?}",
        latest.io
    );

    let settled = wait_for_zero(&job, root_pid, Duration::from_secs(15));
    assert_eq!(settled.active_processes, 0, "tree must settle to zero processes");
    assert_eq!(settled.state, JobState::Completed);
    assert!(
        settled.cpu_time_100ns >= latest.cpu_time_100ns,
        "job cpu totals are cumulative: settled={} latest={}",
        settled.cpu_time_100ns,
        latest.cpu_time_100ns
    );
    eprintln!(
        "measured: settled active={} state={} cpu_100ns={} io_read_ops={} io_write_bytes={}",
        settled.active_processes,
        settled.state.as_str(),
        settled.cpu_time_100ns,
        settled.io.read_operations,
        settled.io.write_bytes
    );

    match child.wait(5_000).expect("wait for child") {
        sys::WaitOutcome::Signaled(_) => {}
        other => panic!("ping shell must have exited, got {other:?}"),
    }
}

#[test]
fn listening_ports_of_the_sampler_are_reported_and_capped() {
    let job = JobObject::anonymous().expect("job object");
    let mut listeners = Vec::new();
    let mut bound = Vec::new();
    for _ in 0..(MAX_LISTENING_PORTS + 4) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        bound.push(listener.local_addr().expect("local addr").port());
        listeners.push(listener);
    }

    let outcome = sample_tree_with_notes(&job, std::process::id(), SAMPLED_AT_MS);
    let ports = &outcome.sample.listening_ports;
    assert!(!ports.is_empty(), "no listening port sampled for this process");
    assert!(
        ports.len() <= MAX_LISTENING_PORTS,
        "cap violated: {} ports",
        ports.len()
    );
    assert!(
        bound.iter().any(|port| ports.contains(port)),
        "no bound port among sampled ports: bound={bound:?} sampled={ports:?}"
    );
    for port in ports {
        assert!(bound.contains(port), "unexpected port {port} in {ports:?}");
    }
    assert!(
        outcome.notes.iter().any(|note| note.starts_with("ports:")),
        "truncation must be reported, notes: {:?}",
        outcome.notes
    );
    eprintln!(
        "measured: bound={} sampled={:?} notes={:?}",
        bound.len(),
        ports,
        outcome.notes
    );

    drop(listeners);
}
