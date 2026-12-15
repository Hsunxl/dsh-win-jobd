//! Wait-chain tree walk: real cycles, a bounded subset, serialization and degradation.
//!
//! Every process test spawns the package fixture `wct-child` inside an anonymous Job with
//! `KILL_ON_JOB_CLOSE`, so dropping the job reaps the tree even if an assertion fails. The probe
//! code under test contains no signal or terminate call (contract R7/R8).

use std::ptr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use win_ffi::job::{JobLimits, JobObject};
use win_ffi::process::{self, SpawnOptions};
use win_ffi::sys;
use win_probes::{wct_cycle_for_thread, wct_tree_walk, WctTreeWalk, MAX_WCT_THREADS};

const CHILD_EXE: &str = env!("CARGO_BIN_EXE_wct-child");
static NAME_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Start `wct-child` with `args` suspended, put it in `job`, then resume it.
fn spawn_in_job(job: &JobObject, args: &str) -> process::ChildProcess {
    let mut options = SpawnOptions::new(format!("\"{CHILD_EXE}\" {args}"));
    // DETACHED_PROCESS keeps a console host out of the job, so the tree is exactly the fixture.
    options.creation_flags = sys::DETACHED_PROCESS | sys::CREATE_SUSPENDED;
    let child = process::spawn(&options).expect("spawn wct-child");
    job.assign(child.process_handle()).expect("assign to job");
    child.resume().expect("resume");
    child
}

/// A fresh kill-on-close job holding one `wct-child`.
fn spawn_child_in_job(args: &str) -> (JobObject, process::ChildProcess) {
    let job = JobObject::anonymous().expect("job object");
    job.apply_limits(&JobLimits::kill_on_close())
        .expect("apply kill-on-close limits");
    let child = spawn_in_job(&job, args);
    (job, child)
}

/// Poll the tree walk until `ready` accepts it or `budget` runs out.
fn walk_until(
    job: &JobObject,
    root_pid: u32,
    cursor: usize,
    budget: Duration,
    ready: impl Fn(&WctTreeWalk) -> bool,
) -> WctTreeWalk {
    let deadline = Instant::now() + budget;
    let mut walk = wct_tree_walk(job, root_pid, cursor);
    while !ready(&walk) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
        walk = wct_tree_walk(job, root_pid, cursor);
    }
    walk
}

fn wide(name: &str) -> Vec<u16> {
    name.encode_utf16().chain(std::iter::once(0)).collect()
}

fn owned_mutex() -> sys::Handle {
    let no_attrs = ptr::null::<sys::SECURITY_ATTRIBUTES>();
    let no_name = ptr::null::<u16>();
    unsafe { sys::kernel32::CreateMutexW(no_attrs, sys::TRUE, no_name) }
}

#[test]
fn a_real_deadlock_between_two_threads_reports_a_cycle() {
    let (a_tx, a_rx) = std::sync::mpsc::channel::<(u32, sys::Handle)>();
    let (b_tx, b_rx) = std::sync::mpsc::channel::<(u32, sys::Handle)>();
    let (to_a_tx, to_a_rx) = std::sync::mpsc::channel::<sys::Handle>();
    let (to_b_tx, to_b_rx) = std::sync::mpsc::channel::<sys::Handle>();
    let thread_a = std::thread::spawn(move || {
        let tid = sys::current_thread_id();
        let held = owned_mutex();
        assert!(held.is_valid(), "mutex a");
        a_tx.send((tid, held)).expect("announce a");
        let other = to_a_rx.recv().expect("mutex of b");
        unsafe { sys::kernel32::WaitForSingleObject(other, sys::INFINITE) };
    });
    let thread_b = std::thread::spawn(move || {
        let tid = sys::current_thread_id();
        let held = owned_mutex();
        assert!(held.is_valid(), "mutex b");
        b_tx.send((tid, held)).expect("announce b");
        let other = to_b_rx.recv().expect("mutex of a");
        unsafe { sys::kernel32::WaitForSingleObject(other, sys::INFINITE) };
    });
    let (tid_a, held_a) = a_rx.recv_timeout(Duration::from_secs(5)).expect("a ready");
    let (tid_b, held_b) = b_rx.recv_timeout(Duration::from_secs(5)).expect("b ready");
    to_a_tx.send(held_b).expect("give b mutex to a");
    to_b_tx.send(held_a).expect("give a mutex to b");

    let deadline = Instant::now() + Duration::from_secs(3);
    let mut seen = (None, None);
    while Instant::now() < deadline {
        seen = (wct_cycle_for_thread(tid_a), wct_cycle_for_thread(tid_b));
        if seen == (Some(true), Some(true)) {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(seen, (Some(true), Some(true)), "deadlock not reported: {seen:?}");
    // The two threads stay deadlocked until this test process exits; detach their handles.
    drop(thread_a);
    drop(thread_b);
}

#[test]
fn tree_walk_of_a_live_child_walks_threads_and_reports_no_cycle() {
    let (job, child) = spawn_child_in_job("sleep 8000");
    let walk = walk_until(&job, child.pid, 0, Duration::from_secs(3), |walk| {
        walk.threads_walked > 0
    });
    eprintln!("measured: {walk:?}");
    assert!(walk.threads_seen >= 1, "no live thread found: {walk:?}");
    assert!(walk.threads_walked >= 1, "no thread walked: {walk:?}");
    assert!(walk.threads_walked <= MAX_WCT_THREADS, "cap violated: {walk:?}");
    assert_eq!(walk.cycle, Some(false), "note: {}", walk.note);
    assert!(walk.note.starts_with("wct: walked"), "note: {}", walk.note);
    assert!(walk.note.contains("no cycle"), "note: {}", walk.note);
    assert!(walk.note.contains("thread(s)"), "note: {}", walk.note);
    assert!(walk.note.contains("(batch 1, cursor "), "note: {}", walk.note);
    assert_eq!(walk.batch, 1, "note: {}", walk.note);
    assert_eq!(walk.walked_thread_ids.len(), walk.threads_walked);
    assert!(!walk.note.contains("no thread id"), "note: {}", walk.note);
    drop(child);
    drop(job);
}

#[test]
fn tree_walk_finds_a_deadlock_cycle_in_the_job_tree() {
    let (job, child) = spawn_child_in_job("deadlock");
    let walk = walk_until(&job, child.pid, 0, Duration::from_secs(5), |walk| {
        walk.cycle == Some(true)
    });
    eprintln!("measured: {walk:?}");
    assert_eq!(walk.cycle, Some(true), "deadlock not detected: {walk:?}");
    assert!(walk.threads_walked >= 1 && walk.threads_walked <= MAX_WCT_THREADS);
    assert!(walk.note.contains("cycle found"), "note: {}", walk.note);
    drop(child);
    drop(job);
}

#[test]
fn tree_walk_finds_a_cross_process_deadlock_cycle() {
    let tag = format!("{}-{}", std::process::id(), NAME_COUNTER.fetch_add(1, Ordering::SeqCst));
    let own_a = format!("dsh-wct-{tag}-a");
    let own_b = format!("dsh-wct-{tag}-b");
    let ready_name = format!("dsh-wct-{tag}-ready");
    let go_name = format!("dsh-wct-{tag}-go");
    let attrs = ptr::null::<sys::SECURITY_ATTRIBUTES>();
    let ready_wide = wide(&ready_name);
    let go_wide = wide(&go_name);
    // Auto-reset ready event: two signals wake the two parent waits. Manual-reset go event:
    // one SetEvent releases both children once each holds its own named mutex.
    let ready = sys::OwnedHandle::adopt(unsafe {
        sys::kernel32::CreateEventW(attrs, sys::FALSE, sys::FALSE, ready_wide.as_ptr())
    });
    let go = sys::OwnedHandle::adopt(unsafe {
        sys::kernel32::CreateEventW(attrs, sys::TRUE, sys::FALSE, go_wide.as_ptr())
    });
    assert!(ready.is_valid() && go.is_valid(), "create cross-lock events");

    let job = JobObject::anonymous().expect("job object");
    job.apply_limits(&JobLimits::kill_on_close())
        .expect("apply kill-on-close limits");
    let a = spawn_in_job(&job, &format!("cross {own_a} {own_b} {ready_name} {go_name}"));
    let b = spawn_in_job(&job, &format!("cross {own_b} {own_a} {ready_name} {go_name}"));
    for _ in 0..2 {
        let outcome = sys::wait_for_single(ready.handle(), 5_000).expect("wait for ready");
        assert!(
            matches!(outcome, sys::WaitOutcome::Signaled(_)),
            "a child did not reach the cross-lock barrier: {outcome:?}"
        );
    }
    unsafe {
        sys::kernel32::SetEvent(go.handle());
    }

    let walk = walk_until(&job, a.pid, 0, Duration::from_secs(5), |walk| {
        walk.cycle == Some(true)
    });
    eprintln!("measured: {walk:?}");
    assert_eq!(walk.cycle, Some(true), "cross-process deadlock not detected: {walk:?}");
    assert!(walk.threads_walked >= 1 && walk.threads_walked <= MAX_WCT_THREADS);
    assert!(walk.note.contains("cycle found"), "note: {}", walk.note);
    drop(a);
    drop(b);
    drop(job);
    drop(ready);
    drop(go);
}

#[test]
fn rotation_visits_every_thread_and_reports_batch_and_cursor() {
    let extra = MAX_WCT_THREADS + 4;
    let (job, child) = spawn_child_in_job(&format!("threads {extra}"));
    let walk = walk_until(&job, child.pid, 0, Duration::from_secs(5), |walk| {
        walk.threads_seen >= extra + 1
    });
    eprintln!("measured: {walk:?}");
    assert!(
        walk.threads_seen >= extra + 1,
        "all helper threads must be visible: {walk:?}"
    );
    assert!(
        walk.threads_seen > MAX_WCT_THREADS,
        "the rotation test needs more threads than one batch: {walk:?}"
    );
    assert_eq!(walk.threads_walked, MAX_WCT_THREADS, "batch cap violated: {walk:?}");
    assert!(walk.note.starts_with("wct: walked"), "note: {}", walk.note);
    assert!(
        walk.note.contains(&format!("wct: walked {MAX_WCT_THREADS}/{}", walk.threads_seen)),
        "note: {}",
        walk.note
    );
    assert!(walk.note.contains("thread(s)"), "note: {}", walk.note);
    assert!(walk.note.contains("(batch 1, cursor "), "note: {}", walk.note);
    assert_eq!(walk.cycle, Some(false), "note: {}", walk.note);

    // Walk consecutive batches until the cursor wraps back to 0. Over that rotation every live
    // thread id of the snapshot must have been scanned at least once, and the reported cursor must
    // match the next walk's starting point.
    let job_pids = job.process_ids().expect("member pids");
    let live_threads: std::collections::BTreeSet<u32> =
        win_ffi::snapshot::thread_ids_for_processes(&job_pids).into_iter().collect();
    let mut walked: std::collections::BTreeSet<u32> = walk.walked_thread_ids.iter().copied().collect();
    let mut cursor = walk.cursor;
    let mut batches = 1usize;
    let mut last_batch = walk.batch;
    while cursor != 0 {
        let next = walk_until(&job, child.pid, cursor, Duration::from_secs(3), |walk| {
            walk.threads_walked > 0
        });
        eprintln!("round {batches}: {next:?}");
        assert!(next.threads_walked <= MAX_WCT_THREADS, "cap violated: {next:?}");
        assert!(next.batch > last_batch, "batch must advance: {next:?}");
        assert!(next.note.contains(&format!("(batch {}, cursor {})", next.batch, next.cursor)), "note: {}", next.note);
        walked.extend(next.walked_thread_ids.iter().copied());
        last_batch = next.batch;
        cursor = next.cursor;
        batches += 1;
        assert!(batches <= 32, "rotation did not close: cursor={cursor} total={}", next.threads_seen);
    }
    eprintln!("rotation: batches={batches} walked={} live={}", walked.len(), live_threads.len());
    assert!(
        walked.len() >= walk.threads_seen,
        "rotation visited {} of {} threads in {batches} batches",
        walked.len(),
        walk.threads_seen
    );
    assert!(
        live_threads.is_subset(&walked),
        "rotation missed live threads: {:?}",
        live_threads.difference(&walked).collect::<Vec<_>>()
    );
    drop(child);
    drop(job);
}

#[test]
fn rotation_finds_a_deadlock_that_only_lives_in_a_later_batch() {
    // Two processes in one job: the root helper process (`threads 8`, many parked threads) sorts
    // before the second deadlocked process regardless of thread-id allocation, because the walk
    // orders member pids root-first and only then threads per pid. Batch 1 (first 8 threads) can
    // therefore only see parked helper threads; the deadlock process is reached in batch 2.
    let job = JobObject::anonymous().expect("job object");
    job.apply_limits(&JobLimits::kill_on_close())
        .expect("apply kill-on-close limits");
    let helper = spawn_in_job(&job, "threads 8");
    let deadlock = spawn_in_job(&job, "deadlock");
    let root_pid = helper.pid;
    let first = walk_until(&job, root_pid, 0, Duration::from_secs(5), |walk| {
        walk.threads_seen > MAX_WCT_THREADS
    });
    eprintln!("first batch: {first:?}");
    assert!(
        first.threads_seen > MAX_WCT_THREADS,
        "the cycle must not fit in one batch: {first:?}"
    );
    assert_eq!(
        first.cycle,
        Some(false),
        "batch 1 must not see the later deadlock: {first:?}"
    );
    assert_eq!(first.batch, 1, "note: {}", first.note);
    assert!(first.note.contains(", no cycle"), "note: {}", first.note);

    let cursor = first.cursor;
    assert_eq!(cursor, MAX_WCT_THREADS % first.threads_seen, "next cursor: {first:?}");
    let deadline = Instant::now() + Duration::from_secs(6);
    let mut found: Option<WctTreeWalk> = None;
    while Instant::now() < deadline {
        let walk = wct_tree_walk(&job, root_pid, cursor);
        if walk.cycle == Some(true) {
            found = Some(walk);
            break;
        }
        std::thread::sleep(Duration::from_millis(30));
    }
    let walk = found.expect("rotation never found the later-batch cycle");
    eprintln!("later batch: {walk:?}");
    assert_eq!(walk.batch, 2, "cycle must be found in batch 2: {walk:?}");
    assert!(walk.threads_seen > MAX_WCT_THREADS, "{walk:?}");
    assert!(walk.note.contains("cycle found"), "note: {}", walk.note);
    assert!(walk.note.starts_with("wct: walked"), "note: {}", walk.note);
    assert!(walk.note.contains("thread(s)"), "note: {}", walk.note);
    drop(deadlock);
    drop(helper);
    drop(job);
}

#[test]
fn concurrent_tree_walks_are_serialized_and_agree() {
    let (job, child) = spawn_child_in_job("sleep 8000");
    let walk = walk_until(&job, child.pid, 0, Duration::from_secs(3), |walk| {
        walk.threads_walked > 0
    });
    assert_eq!(walk.cycle, Some(false), "note: {}", walk.note);
    let root_pid = child.pid;
    // Four callers walk the same tree at once. The process-wide WCT gate serializes every batch,
    // so all walks must answer with the same verdict instead of tripping the concurrent-call bug.
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    for _ in 0..4 {
                        let walk = wct_tree_walk(&job, root_pid, 0);
                        assert_eq!(walk.cycle, Some(false), "note: {}", walk.note);
                        assert!(walk.threads_walked >= 1 && walk.threads_walked <= MAX_WCT_THREADS);
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().expect("walk worker joins");
        }
    });
    drop(child);
    drop(job);
}

#[test]
fn an_empty_job_degrades_to_a_note_without_a_verdict() {
    let job = JobObject::anonymous().expect("job object");
    let walk = wct_tree_walk(&job, 0, 0);
    eprintln!("measured: {walk:?}");
    assert_eq!(walk.cycle, None);
    assert_eq!(walk.threads_walked, 0);
    assert_eq!(walk.threads_seen, 0);
    assert_eq!(walk.cursor, 0);
    assert_eq!(walk.batch, 0);
    assert!(walk.note.starts_with("wct:"), "note: {}", walk.note);
    assert!(walk.note.contains("no live processes"), "note: {}", walk.note);
    assert!(!walk.note.contains("no thread id"), "note: {}", walk.note);
}
