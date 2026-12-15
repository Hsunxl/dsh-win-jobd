//! Multi-signal, read-only health sampling for one job (P1-A).
//!
//! Every dimension is sampled independently: a failing kernel query degrades exactly that field
//! to `None`/`0` and appends one note; it never fails the whole sample. The frozen
//! [`sample_tree`] signature returns only [`HealthSample`], which has no notes field, so
//! [`sample_tree_with_notes`] and [`sample_tree_detailed`] return a [`SampleOutcome`] carrying
//! the notes next to the sample.
//!
//! Note prefixes are stable diagnostics, not protocol:
//! - `accounting:` job information class 8 (`BasicAndIoAccounting`) unavailable;
//! - `active:` job information class 1 (`BasicAccounting`) unavailable;
//! - `root:` the root pid could not be opened, or its handle count is unreadable;
//! - `ports:` the TCP owner table was unreadable, or the port list was truncated;
//! - `wct:` the wait-chain probe was skipped (no explicit thread id, no live tree thread, no
//!   session), or one per-thread query failed;
//! - `echo:` the sampling process has no console attached to stdin.
//!
//! Contract R7/R8: this module only reads kernel state. It never signals, suspends or terminates
//! anything, and it has no `TerminateProcess`/`TerminateJobObject` call site; a silent log alone
//! can never make the probes kill a tree.

use jobd_proto::{HealthSample, IoCounters, JobState};
use win_ffi::job::{self, JobObject};
use win_ffi::process;
use win_ffi::snapshot;
use win_ffi::sys;
use win_ffi::tcp;
use win_ffi::wct;

/// Hard cap on the listening ports reported in one sample.
///
/// Ports are deduplicated and sorted ascending by `win_ffi::tcp`, so truncation deterministically
/// keeps the lowest-numbered endpoints instead of a random subset.
pub const MAX_LISTENING_PORTS: usize = 32;

/// One sample plus the degradations observed while taking it.
#[derive(Clone, Debug)]
pub struct SampleOutcome {
    /// The sampled health record; fields that could not be read are `None`/zero.
    pub sample: HealthSample,
    /// Human-readable degradation notes; empty when every dimension was readable.
    pub notes: Vec<String>,
}

/// Sample one job tree (the frozen wave-1 signature).
///
/// Degradations are dropped here because [`HealthSample`] has no notes field; use
/// [`sample_tree_with_notes`] when the notes matter.
pub fn sample_tree(job: &JobObject, root_pid: u32, now_ms: i64) -> HealthSample {
    sample_tree_with_notes(job, root_pid, now_ms).sample
}

/// Sample one job tree and keep the degradation notes.
///
/// No explicit thread id is supplied here, so the wait-chain probe reports `None` plus a `wct:`
/// note; a caller that wants a cycle verdict for the tree uses [`wct_tree_walk`] (the probe loop
/// does, after a lost window).
pub fn sample_tree_with_notes(job: &JobObject, root_pid: u32, now_ms: i64) -> SampleOutcome {
    sample_tree_detailed(job, root_pid, now_ms, None)
}

/// Sample one job tree, walking the wait chain of `root_thread_id` when the caller knows it.
///
/// The initial thread id comes from the spawn result (`win_ffi::process::ChildProcess::tid`);
/// this crate has no thread-enumeration path of its own, so it never guesses one.
pub fn sample_tree_detailed(
    job: &JobObject,
    root_pid: u32,
    now_ms: i64,
    root_thread_id: Option<u32>,
) -> SampleOutcome {
    let mut notes: Vec<String> = Vec::new();
    let (cpu_time_100ns, io) = sample_accounting(job, &mut notes);
    let active_processes = sample_active_processes(job, &mut notes);
    let root_handle_count = sample_root_handles(root_pid, &mut notes);
    let listening_ports = sample_listening_ports(root_pid, &mut notes);
    let wct_cycle = sample_wct(root_thread_id, &mut notes);
    let echo_input_disabled = sample_echo(&mut notes);

    SampleOutcome {
        sample: HealthSample {
            state: provisional_state(active_processes),
            active_processes,
            cpu_time_100ns,
            io,
            root_handle_count,
            listening_ports,
            wct_cycle,
            echo_input_disabled,
            drain3_novelty: None,
            sampled_at_ms: now_ms,
        },
        notes,
    }
}

/// Job information class 8: total CPU time (user + kernel) and the six I/O counters.
fn sample_accounting(target: &JobObject, notes: &mut Vec<String>) -> (u64, IoCounters) {
    match job::query_basic_and_io(target.handle()) {
        Ok(info) => {
            let cpu_time_100ns = i64_to_u64(info.BasicInfo.TotalUserTime)
                .saturating_add(i64_to_u64(info.BasicInfo.TotalKernelTime));
            let io = IoCounters {
                read_operations: info.IoInfo.ReadOperationCount,
                write_operations: info.IoInfo.WriteOperationCount,
                other_operations: info.IoInfo.OtherOperationCount,
                read_bytes: info.IoInfo.ReadTransferCount,
                write_bytes: info.IoInfo.WriteTransferCount,
                other_bytes: info.IoInfo.OtherTransferCount,
            };
            (cpu_time_100ns, io)
        }
        Err(error) => {
            notes.push(format!(
                "accounting: job information class 8 unavailable: {error}"
            ));
            (0, IoCounters::default())
        }
    }
}

/// Job information class 1: `ActiveProcesses`.
fn sample_active_processes(target: &JobObject, notes: &mut Vec<String>) -> u32 {
    match job::query_basic_accounting(target.handle()) {
        Ok(info) => info.ActiveProcesses,
        Err(error) => {
            notes.push(format!(
                "active: job information class 1 unavailable: {error}"
            ));
            0
        }
    }
}

/// `GetProcessHandleCount` of the root process.
///
/// Measured on Windows 11 26300: a process created with `CREATE_SUSPENDED` reports `0` handles
/// until its loader has run, so a sample taken in that window legitimately carries `Some(0)`.
fn sample_root_handles(root_pid: u32, notes: &mut Vec<String>) -> Option<u32> {
    let root = match process::open_process(sys::PROCESS_QUERY_LIMITED_INFORMATION, root_pid) {
        Ok(handle) => handle,
        Err(error) => {
            notes.push(format!("root: pid {root_pid} is not openable: {error}"));
            return None;
        }
    };
    match process::handle_count(root.handle()) {
        Ok(count) => Some(count),
        Err(error) => {
            notes.push(format!("root: handle count of pid {root_pid} unreadable: {error}"));
            None
        }
    }
}

/// Listening IPv4 ports owned by the root process, capped at [`MAX_LISTENING_PORTS`].
fn sample_listening_ports(root_pid: u32, notes: &mut Vec<String>) -> Vec<u16> {
    match tcp::listening_ports_for_pid(root_pid) {
        Ok(mut ports) => {
            let found = ports.len();
            if found > MAX_LISTENING_PORTS {
                ports.truncate(MAX_LISTENING_PORTS);
                notes.push(format!(
                    "ports: {found} listening ports truncated to {MAX_LISTENING_PORTS}"
                ));
            }
            ports
        }
        Err(error) => {
            notes.push(format!("ports: TCP owner table unavailable: {error}"));
            Vec::new()
        }
    }
}

/// Wait-chain cycle flag for one thread, or `None` when the walk fails.
///
/// `win_ffi::wct` serializes every WCT entry point behind one process-wide mutex: on this
/// Windows build concurrent `GetThreadWaitChain` calls corrupt each other (`ERROR_INVALID_PARAMETER`,
/// then an access violation), so a caller must never bypass the wrapper.
pub fn wct_cycle_for_thread(thread_id: u32) -> Option<bool> {
    wct_cycle_result(thread_id).ok()
}

fn wct_cycle_result(thread_id: u32) -> Result<bool, win_ffi::Win32Error> {
    wct::thread_wait_chain(thread_id).map(|chain| chain.has_cycle())
}

fn sample_wct(root_thread_id: Option<u32>, notes: &mut Vec<String>) -> Option<bool> {
    let thread_id = match root_thread_id {
        Some(thread_id) => thread_id,
        None => {
            notes.push(
                "wct: no thread id known for the sampled tree; cycle probe skipped".to_string(),
            );
            return None;
        }
    };
    match wct_cycle_result(thread_id) {
        Ok(has_cycle) => Some(has_cycle),
        Err(error) => {
            notes.push(format!("wct: wait-chain walk for thread {thread_id} failed: {error}"));
            None
        }
    }
}

/// Hard cap on threads queried by one wait-chain tree walk.
///
/// A probe window is a fixed budget and every WCT query is serialized process-wide. On this host
/// one `GetThreadWaitChain` call measures ~16 ms, so eight threads bound one walk at roughly
/// 130 ms even for a tree with hundreds of threads. Member pids are ordered with the root first
/// and thread ids ascending inside a process, so the root's first thread is always walked.
pub const MAX_WCT_THREADS: usize = 8;

/// Wait-chain flags for the tree walk.
///
/// `WCT_OUT_OF_PROC_FLAG` lets the walk follow a wait edge into another process (for example a
/// sibling in the job tree). For a chain that stays inside one process the measured node list is
/// identical with and without it.
const WCT_TREE_FLAGS: u32 = wct::WCT_OUT_OF_PROC_FLAG;

/// Result of one bounded wait-chain walk over a job tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WctTreeWalk {
    /// Live threads found for the job's member pids in this snapshot (`total`), before the cap.
    pub threads_seen: usize,
    /// Threads handed to the wait-chain session in this batch (`scanned`, `<= MAX_WCT_THREADS`).
    pub threads_walked: usize,
    /// Thread ids handed to the wait-chain session in this batch, in walk order.
    pub walked_thread_ids: Vec<u32>,
    /// Queries that returned an error (thread exited mid-walk, access denied).
    pub threads_failed: usize,
    /// `Some(true)` when any queried thread reported a cycle; `Some(false)` when at least one
    /// answered without a cycle; `None` when nothing was walked or no query answered.
    pub cycle: Option<bool>,
    /// One-line diagnostic persisted as the health record's `wct_note`; always starts with `wct:`.
    pub note: String,
    /// Per-job cursor for the next walk: the start index into the next live-thread snapshot.
    /// It advances by the batch size (wrapping at `threads_seen`) so every thread is visited over
    /// consecutive rounds; a failed walk leaves it unchanged so the same batch is retried.
    pub cursor: usize,
    /// 1-based index of this batch in the rotation (`start_cursor / MAX_WCT_THREADS + 1`).
    pub batch: usize,
}

impl WctTreeWalk {
    /// Nothing was walked; `threads_seen` still reports what enumeration found and `cursor`
    /// stays at the batch start so the next window retries the same slice.
    fn not_walked(threads_seen: usize, cursor: usize, note: String) -> Self {
        let batch = if threads_seen > 0 {
            cursor / MAX_WCT_THREADS + 1
        } else {
            0
        };
        Self {
            threads_seen,
            threads_walked: 0,
            walked_thread_ids: Vec::new(),
            threads_failed: 0,
            cycle: None,
            note,
            cursor,
            batch,
        }
    }
}

/// Walk the wait chains of the next bounded batch of live threads in `job`'s tree.
///
/// - Member pids come from `JobObjectBasicProcessIdList` (class 3); the root pid is placed first
///   when it is still a member, the remaining pids follow ascending.
/// - Thread ids come from one Toolhelp thread snapshot filtered to those pids; no thread handle is
///   opened and only read-only WCT queries run (contract R7/R8: sampling never signals).
/// - Rotation (wave 4): the walk starts at `cursor` (reduced modulo the live thread count), takes
///   up to [`MAX_WCT_THREADS`] threads with wrap-around, and returns the advanced `cursor`
///   (`(start + walked) % total`). Over consecutive rounds every live thread is visited even when
///   the tree has more threads than one batch. `total` is the live thread count of this snapshot
///   and `scanned` is the number of threads handed to the wait-chain session in this batch.
/// - At most [`MAX_WCT_THREADS`] threads are queried in one
///   [`wct::WaitChainSession::walk_threads`] batch, so the process-wide WCT gate is held for the
///   whole walk and no other WCT caller can interleave (the wrapper is not concurrency-safe on
///   this build, see `win-ffi/PROBES.md`).
/// - Every failure degrades to `None` plus a `wct:` note; the function never panics and never
///   hides why no result was produced.
pub fn wct_tree_walk(job: &JobObject, root_pid: u32, cursor: usize) -> WctTreeWalk {
    let members = match job.process_ids() {
        Ok(pids) => pids,
        Err(error) => {
            return WctTreeWalk::not_walked(
                0,
                0,
                format!("wct: job member list unavailable: {error}; wait-chain walk skipped"),
            );
        }
    };
    if members.is_empty() {
        return WctTreeWalk::not_walked(
            0,
            0,
            "wct: no live processes in the job tree; wait-chain walk skipped".to_string(),
        );
    }
    let ordered = order_member_pids(root_pid, &members);
    let threads = snapshot::thread_ids_for_processes(&ordered);
    if threads.is_empty() {
        return WctTreeWalk::not_walked(
            0,
            0,
            format!(
                "wct: no live threads found for {} job process(es); wait-chain walk skipped",
                ordered.len()
            ),
        );
    }
    let threads_seen = threads.len();
    let (started_at, batch, batch_len) = rotation_window(threads_seen, cursor);
    let walked_ids: Vec<u32> = (0..batch_len)
        .map(|offset| threads[(started_at + offset) % threads_seen])
        .collect();
    let next_cursor = (started_at + batch_len) % threads_seen;
    let session = match wct::WaitChainSession::open(0) {
        Ok(session) => session,
        Err(error) => {
            return WctTreeWalk::not_walked(
                threads_seen,
                started_at,
                format!(
                    "wct: wait-chain session unavailable: {error}; 0/{threads_seen} thread(s) walked in batch {batch}"
                ),
            );
        }
    };
    let results = session.walk_threads(&walked_ids, WCT_TREE_FLAGS);
    let mut answered = 0usize;
    let mut failed = 0usize;
    let mut last_error = None;
    let mut found_cycle = false;
    for (_, result) in &results {
        match result {
            Ok(chain) => {
                answered += 1;
                found_cycle |= chain.has_cycle();
            }
            Err(error) => {
                failed += 1;
                last_error = Some(*error);
            }
        }
    }
    let threads_walked = results.len();
    let cycle = if found_cycle {
        Some(true)
    } else if answered > 0 {
        Some(false)
    } else {
        None
    };
    let note = format_walk_note(
        threads_seen,
        threads_walked,
        failed,
        last_error,
        cycle,
        batch,
        next_cursor,
    );
    WctTreeWalk {
        threads_seen,
        threads_walked,
        walked_thread_ids: walked_ids,
        threads_failed: failed,
        cycle,
        note,
        cursor: next_cursor,
        batch,
    }
}

/// Order member pids deterministically: the root first when present, then ascending pid.
fn order_member_pids(root_pid: u32, members: &[u32]) -> Vec<u32> {
    let mut ordered: Vec<u32> = members.to_vec();
    ordered.sort_unstable();
    ordered.dedup();
    if let Some(index) = ordered.iter().position(|pid| *pid == root_pid) {
        let root = ordered.remove(index);
        ordered.insert(0, root);
    }
    ordered
}

/// Rotation window for a snapshot of `total` live threads: `(start, batch, batch_len)`.
///
/// `cursor` is reduced modulo `total`, so a stale cursor from a larger snapshot still lands on a
/// valid thread. `batch` is the 1-based `start / MAX_WCT_THREADS + 1`; `batch_len` is at most
/// [`MAX_WCT_THREADS`] and wraps around the end of the snapshot inside `wct_tree_walk`.
fn rotation_window(total: usize, cursor: usize) -> (usize, usize, usize) {
    let start = cursor % total;
    let batch = start / MAX_WCT_THREADS + 1;
    let batch_len = total.min(MAX_WCT_THREADS);
    (start, batch, batch_len)
}

/// One-line `wct_note` for a completed walk: scanned/total, rotation batch/cursor, failures and
/// the cycle verdict. The stable substrings `wct: walked`, `thread(s)` and `no cycle` stay in
/// every verdict line (a cycle line carries `cycle found`).
fn format_walk_note(
    threads_seen: usize,
    threads_walked: usize,
    threads_failed: usize,
    last_error: Option<win_ffi::Win32Error>,
    cycle: Option<bool>,
    batch: usize,
    cursor: usize,
) -> String {
    let mut note = format!(
        "wct: walked {threads_walked}/{threads_seen} thread(s) (batch {batch}, cursor {cursor})"
    );
    if threads_failed > 0 {
        note.push_str(&format!("; {threads_failed} failed"));
        if let Some(error) = last_error {
            note.push_str(&format!(" (last error: {error})"));
        }
    }
    match cycle {
        Some(true) => note.push_str(", cycle found"),
        Some(false) => note.push_str(", no cycle"),
        None => note.push_str(", no wait-chain result"),
    }
    note
}

/// True when stdin echo is disabled (a likely password prompt).
///
/// Best effort and explicitly scoped: the console input mode is a property of a process's own
/// console, and a child in pipe mode owns none, so this reads the *sampler's* stdin console and
/// returns `None` when the sampler has no console attached.
pub fn echo_input_disabled() -> Option<bool> {
    // SAFETY: `GetStdHandle` takes one constant and returns a handle value; it cannot fail on
    // arguments and never dereferences caller memory.
    let stdin = unsafe { sys::kernel32::GetStdHandle(sys::STD_INPUT_HANDLE) };
    if stdin.is_invalid() {
        return None;
    }
    let mut mode: u32 = 0;
    // SAFETY: `mode` is a live `u32` the call writes only when it returns TRUE, and a console
    // handle from `GetStdHandle` is exactly what `GetConsoleMode` expects.
    let ok = unsafe { sys::kernel32::GetConsoleMode(stdin, &mut mode) };
    if ok == sys::FALSE {
        return None;
    }
    Some(mode & sys::ENABLE_ECHO_INPUT == 0)
}

fn sample_echo(notes: &mut Vec<String>) -> Option<bool> {
    match echo_input_disabled() {
        Some(disabled) => Some(disabled),
        None => {
            notes.push("echo: the sampling process has no console on stdin".to_string());
            None
        }
    }
}

/// Provisional lifecycle view: the probes count live processes, they cannot see registry state.
///
/// The registry stays authoritative and overrides this field in `query_health`; the probe only
/// distinguishes "the tree has live processes" from "the tree has none left".
fn provisional_state(active_processes: u32) -> JobState {
    if active_processes == 0 {
        JobState::Completed
    } else {
        JobState::Working
    }
}

fn i64_to_u64(value: i64) -> u64 {
    u64::try_from(value).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provisional_state_follows_the_process_count() {
        assert_eq!(provisional_state(0), JobState::Completed);
        assert_eq!(provisional_state(1), JobState::Working);
        assert_eq!(provisional_state(7), JobState::Working);
    }

    #[test]
    fn negative_times_are_clamped_not_wrapped() {
        assert_eq!(i64_to_u64(-1), 0);
        assert_eq!(i64_to_u64(0), 0);
        assert_eq!(i64_to_u64(2_000_000), 2_000_000);
    }

    #[test]
    fn echo_probe_is_a_total_function() {
        // Either the test process owns a console (Some) or it does not (None); both are valid,
        // and repeated samples must agree because nothing changes between them.
        let first = echo_input_disabled();
        assert_eq!(first, echo_input_disabled());
        let mut notes = Vec::new();
        let sampled = sample_echo(&mut notes);
        assert_eq!(sampled, first);
        assert_eq!(!notes.is_empty(), sampled.is_none());
    }

    #[test]
    fn member_pids_order_root_first_then_ascending() {
        assert_eq!(order_member_pids(40, &[900, 40, 20, 40]), vec![40, 20, 900]);
        assert_eq!(order_member_pids(7, &[900, 20]), vec![20, 900]);
        assert!(order_member_pids(1, &[]).is_empty());
    }

    #[test]
    fn walk_note_states_counts_cap_failures_and_verdict() {
        let clean = format_walk_note(2, 2, 0, None, Some(false), 1, 0);
        assert_eq!(clean, "wct: walked 2/2 thread(s) (batch 1, cursor 0), no cycle");
        let rotated = format_walk_note(24, MAX_WCT_THREADS, 0, None, Some(false), 2, 16);
        assert_eq!(
            rotated,
            format!("wct: walked {MAX_WCT_THREADS}/24 thread(s) (batch 2, cursor 16), no cycle")
        );
        let cycle = format_walk_note(20, MAX_WCT_THREADS, 0, None, Some(true), 2, 16);
        assert!(cycle.contains("cycle found"), "{cycle}");
        let failed = format_walk_note(3, 3, 1, Some(win_ffi::Win32Error::from_code(5)), Some(false), 1, 0);
        assert!(failed.contains("; 1 failed (last error: 5 ("), "{failed}");
        assert!(failed.ends_with(", no cycle"), "{failed}");
        let silent = format_walk_note(3, 3, 3, Some(win_ffi::Win32Error::from_code(5)), None, 1, 0);
        assert!(silent.ends_with(", no wait-chain result"), "{silent}");
    }

    #[test]
    fn rotation_window_advances_and_wraps_over_every_thread() {
        assert_eq!(rotation_window(24, 0), (0, 1, 8));
        assert_eq!(rotation_window(24, 8), (8, 2, 8));
        assert_eq!(rotation_window(24, 16), (16, 3, 8));
        assert_eq!(rotation_window(4, 0), (0, 1, 4));
        // Stale cursors are reduced modulo the current thread count.
        assert_eq!(rotation_window(10, 27), (7, 1, 8));
        // A full rotation (cursor back to 0) visits every index of the snapshot: odd counts.
        for total in [9usize, 13, 15, 20, 24] {
            let mut cursor = 0usize;
            let mut seen = vec![false; total];
            let mut rounds = 0usize;
            loop {
                let (start, _batch, len) = rotation_window(total, cursor);
                for offset in 0..len {
                    seen[(start + offset) % total] = true;
                }
                cursor = (start + len) % total;
                rounds += 1;
                assert!(rounds <= total, "rotation did not close for total={total}");
                if cursor == 0 {
                    break;
                }
            }
            assert!(seen.iter().all(|hit| *hit), "total={total} rounds={rounds}: {seen:?}");
        }
    }
}
