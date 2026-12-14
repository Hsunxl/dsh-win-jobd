//! Degradation behaviour: one failed dimension must never fail the whole sample.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use sidecar_proto::JobState;
use win_ffi::job::JobObject;
use win_ffi::sys;
use win_probes::{sample_tree_detailed, sample_tree_with_notes, wct_cycle_for_thread};

const SAMPLED_AT_MS: i64 = 4242;

#[test]
fn unopenable_root_pid_degrades_to_none_and_notes() {
    let job = JobObject::anonymous().expect("job object");
    let outcome = sample_tree_with_notes(&job, 0, SAMPLED_AT_MS);

    assert_eq!(outcome.sample.sampled_at_ms, SAMPLED_AT_MS);
    assert_eq!(outcome.sample.active_processes, 0);
    assert_eq!(outcome.sample.state, JobState::Completed);
    assert_eq!(outcome.sample.cpu_time_100ns, 0);
    assert_eq!(outcome.sample.io.read_bytes, 0);
    assert_eq!(outcome.sample.io.write_bytes, 0);
    assert_eq!(outcome.sample.io.read_operations, 0);
    assert!(outcome.sample.root_handle_count.is_none());
    assert!(outcome.sample.listening_ports.is_empty());
    assert!(
        outcome.notes.iter().any(|note| note.starts_with("root:")),
        "root degradation must be reported: {:?}",
        outcome.notes
    );
    assert!(
        outcome.notes.iter().any(|note| note.starts_with("wct:")),
        "missing thread id must be reported: {:?}",
        outcome.notes
    );
    assert_eq!(outcome.sample.wct_cycle, None);
    assert!(outcome.sample.drain3_novelty.is_none());
}

#[test]
fn spinning_thread_reports_no_cycle() {
    let stop = Arc::new(AtomicBool::new(false));
    let (tid_tx, tid_rx) = mpsc::channel();
    let flag = Arc::clone(&stop);
    let spinner = std::thread::spawn(move || {
        tid_tx.send(sys::current_thread_id()).expect("send tid");
        while !flag.load(Ordering::Relaxed) {
            std::hint::spin_loop();
        }
    });
    let thread_id = tid_rx.recv_timeout(Duration::from_secs(5)).expect("thread id");

    let cycle = wct_cycle_for_thread(thread_id);
    eprintln!("measured: wct_cycle_for_thread(spinning thread) = {cycle:?}");
    assert!(
        matches!(cycle, None | Some(false)),
        "a spinning thread must not report a cycle, got {cycle:?}"
    );

    let job = JobObject::anonymous().expect("job object");
    let outcome = sample_tree_detailed(&job, 0, SAMPLED_AT_MS, Some(thread_id));
    assert_eq!(outcome.sample.wct_cycle, cycle);
    assert!(
        !outcome.notes.iter().any(|note| note.starts_with("wct:")),
        "an explicit thread id must not degrade: {:?}",
        outcome.notes
    );

    stop.store(true, Ordering::Relaxed);
    spinner.join().expect("spinner joins");
}
