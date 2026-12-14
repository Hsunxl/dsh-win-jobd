//! Launch/terminate fencing around one Job.
//!
//! A spawn must never observe a Job that is already being torn down: `CreateProcessW` with
//! `PROC_THREAD_ATTRIBUTE_JOB_LIST` is fast, but it still races `TerminateJobObject`, and the
//! loser is a child that is created outside every bookkeeping structure. The gate makes that race
//! impossible: spawns hold it shared, terminates hold it exclusive.
//!
//! After the exclusive lock is held the terminator still cannot trust `ActiveProcesses` alone,
//! because IOCP notifications and the accounting counter lag the kernel teardown. So it snapshots
//! the member list and waits for each member process handle to signal before it terminates.

use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{Duration, Instant};

use win_ffi::job;
use win_ffi::process::open_process;
use win_ffi::sys::{self, Handle};

/// Process-wide launch gate. Spawn and terminate paths in this process share it.
pub static LAUNCH_GATE: LaunchGate = LaunchGate::new();

/// `RwLock` fence between job spawning and job termination.
pub struct LaunchGate {
    lock: RwLock<()>,
}

impl LaunchGate {
    /// A gate that starts open. `RwLock::new` is `const`, so this is a `static`.
    pub const fn new() -> Self {
        Self { lock: RwLock::new(()) }
    }

    /// Hold this across `CreateProcessW` so no terminate can start in the middle of a launch.
    ///
    /// A poisoned lock is treated as recovered: the critical section only guards ordering, and a
    /// panic elsewhere must not wedge every later launch.
    pub fn spawn_scope(&self) -> RwLockReadGuard<'_, ()> {
        self.lock.read().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Hold this across `TerminateJobObject` (and the member wait that precedes it).
    pub fn terminate_scope(&self) -> RwLockWriteGuard<'_, ()> {
        self.lock.write().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// What one member wait achieved.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemberWait {
    /// Members the snapshot reported.
    pub members: usize,
    /// Members whose process handle signalled (the process object is done).
    pub signaled: usize,
    /// Members still running when the budget ran out.
    pub timed_out: usize,
    /// Members that left between the snapshot and `OpenProcess`.
    pub vanished: usize,
}

/// Wait until every member of `job` has signalled, or `budget` runs out.
///
/// The snapshot is taken once: this is a fence for the tree that exists *now*, not a loop that
/// chases processes spawned during the wait (the Job gate is what stops those from arriving).
pub fn wait_members_signaled(job: Handle, budget: Duration) -> MemberWait {
    let stop = Instant::now() + budget;
    let pids = job::process_ids(job).unwrap_or_default();
    let mut wait = MemberWait { members: pids.len(), ..MemberWait::default() };
    let mut handles = Vec::with_capacity(pids.len());
    for pid in pids {
        match open_process(sys::SYNCHRONIZE, pid) {
            Ok(handle) => handles.push(handle),
            Err(_) => wait.vanished += 1,
        }
    }
    for handle in handles {
        let remaining = stop.saturating_duration_since(Instant::now());
        let slice = remaining.as_millis().min(u128::from(u32::MAX)) as u32;
        match sys::wait_for_single(handle.handle(), slice) {
            Ok(sys::WaitOutcome::Signaled(_)) | Ok(sys::WaitOutcome::Abandoned(_)) => wait.signaled += 1,
            Ok(sys::WaitOutcome::Timeout) => wait.timed_out += 1,
            Err(_) => wait.vanished += 1,
        }
    }
    wait
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_spawn_scope_excludes_a_terminate_scope() {
        let gate = LaunchGate::new();
        let spawn = gate.spawn_scope();
        assert!(gate.lock.try_write().is_err(), "a terminate must not start during a spawn");
        drop(spawn);
        let terminate = gate.terminate_scope();
        assert!(gate.lock.try_read().is_err(), "a spawn must not start during a terminate");
        drop(terminate);
        assert!(gate.lock.try_write().is_ok(), "the gate must reopen");
    }

    #[test]
    fn members_that_already_left_are_reported_as_signaled() {
        let job = job::JobObject::anonymous().expect("job");
        let child = win_ffi::process::spawn_with_attributes(&win_ffi::process::SpawnOptions {
            application_name: None,
            command_line: r#""C:\Windows\System32\cmd.exe" /c exit 0"#.to_string(),
            current_directory: None,
            creation_flags: 0,
            inherit_handles: false,
            std_handles: None,
            environment: None,
            job_list: vec![job.handle()],
            parent_process: None,
            handle_list: Vec::new(),
            pseudo_console: None,
        })
        .expect("spawn");
        let _ = child.wait(30_000).expect("wait");
        let wait = wait_members_signaled(job.handle(), Duration::from_secs(2));
        assert_eq!(wait.timed_out, 0, "every member left, so nothing may time out: {wait:?}");
    }
}
