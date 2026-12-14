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
//! - `wct:` the wait-chain walk was skipped for lack of a thread id, or it failed;
//! - `echo:` the sampling process has no console attached to stdin.
//!
//! Contract R7/R8: this module only reads kernel state. It never signals, suspends or terminates
//! anything, and it has no `TerminateProcess`/`TerminateJobObject` call site; a silent log alone
//! can never make the probes kill a tree.

use sidecar_proto::{HealthSample, IoCounters, JobState};
use win_ffi::job::{self, JobObject};
use win_ffi::process;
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
/// No thread id is known for the tree, so the wait-chain probe reports `None` plus a `wct:` note.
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
}
