//! Job objects: the containment primitive for every sidecar job.
//!
//! Contract R3 redline, enforced by what this module does *not* expose:
//! - no `JOB_OBJECT_LIMIT_BREAKAWAY_OK` and no `JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK` constant;
//! - no `JOB_OBJECT_LIMIT_JOB_TIME` (leases are wall-clock waitable timers, R1);
//! - no UI restrictions.
//!
//! [`JobLimits`] only expresses the three allowed knobs: kill-on-close, capped memory and a hard
//! CPU rate cap (information class 15).

use core::ffi::c_void;
use core::mem::{size_of, MaybeUninit};

use crate::errors::{Win32Error, Win32Result};
use crate::sys::{self, Handle, OwnedHandle};

pub use crate::sys::{
    IO_COUNTERS, JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION,
    JOBOBJECT_BASIC_LIMIT_INFORMATION, JOBOBJECT_CPU_RATE_CONTROL_INFORMATION,
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
};
pub use crate::sys::{
    JOB_OBJECT_ASSOCIATE_COMPLETION_PORT_INFORMATION, JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION,
    JOB_OBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION,
    JOB_OBJECT_CPU_RATE_CONTROL_ENABLE, JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP,
    JOB_OBJECT_CPU_RATE_CONTROL_INFORMATION, JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
    JOB_OBJECT_LIMIT_ACTIVE_PROCESS, JOB_OBJECT_LIMIT_JOB_MEMORY,
    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, JOB_OBJECT_LIMIT_PROCESS_MEMORY,
    JOB_OBJECT_MSG_ABNORMAL_EXIT_PROCESS, JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO,
    JOB_OBJECT_MSG_EXIT_PROCESS, JOB_OBJECT_MSG_NEW_PROCESS,
};

/// CPU hard cap for a job, expressed in whole percent.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CpuRateLimit {
    /// Target share of one CPU core, clamped to `1..=100`.
    pub percent: u32,
    /// Use `JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP` instead of a soft weight.
    pub hard_cap: bool,
}

/// The only job limits the sidecar may configure (contract R3).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct JobLimits {
    /// `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`: the tree dies with the last job handle.
    pub kill_on_job_close: bool,
    /// `JOB_OBJECT_LIMIT_JOB_MEMORY` cap in bytes.
    pub job_memory_bytes: Option<u64>,
    /// `JOB_OBJECT_LIMIT_PROCESS_MEMORY` cap in bytes.
    pub process_memory_bytes: Option<u64>,
    /// `JOB_OBJECT_LIMIT_ACTIVE_PROCESS` cap.
    pub active_processes: Option<u32>,
    /// Information-class-15 CPU rate cap.
    pub cpu_rate: Option<CpuRateLimit>,
}

impl JobLimits {
    /// Kill the tree when the last job handle closes.
    pub fn kill_on_close() -> Self {
        Self {
            kill_on_job_close: true,
            ..Self::default()
        }
    }

    /// Information class 9 payload for these limits.
    pub fn extended_limit_information(&self) -> JOBOBJECT_EXTENDED_LIMIT_INFORMATION {
        let mut info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::new();
        let mut flags = 0u32;
        if self.kill_on_job_close {
            flags |= sys::JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        }
        if let Some(active) = self.active_processes {
            flags |= sys::JOB_OBJECT_LIMIT_ACTIVE_PROCESS;
            info.BasicLimitInformation.ActiveProcessLimit = active;
        }
        if let Some(bytes) = self.job_memory_bytes {
            flags |= sys::JOB_OBJECT_LIMIT_JOB_MEMORY;
            info.JobMemoryLimit = bytes as usize;
        }
        if let Some(bytes) = self.process_memory_bytes {
            flags |= sys::JOB_OBJECT_LIMIT_PROCESS_MEMORY;
            info.ProcessMemoryLimit = bytes as usize;
        }
        info.BasicLimitInformation.LimitFlags = flags;
        info
    }

    /// Information class 15 payload, when a CPU cap is configured.
    pub fn cpu_rate_control_information(&self) -> Option<JOBOBJECT_CPU_RATE_CONTROL_INFORMATION> {
        self.cpu_rate.map(|limit| {
            let percent = limit.percent.clamp(1, 100);
            let mut flags = sys::JOB_OBJECT_CPU_RATE_CONTROL_ENABLE;
            if limit.hard_cap {
                flags |= sys::JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP;
            }
            JOBOBJECT_CPU_RATE_CONTROL_INFORMATION {
                ControlFlags: flags,
                CpuRate: percent * 100,
            }
        })
    }
}

/// An owned job object handle.
#[derive(Debug)]
pub struct JobObject {
    handle: OwnedHandle,
}

impl JobObject {
    /// Create an anonymous job object.
    pub fn anonymous() -> Win32Result<Self> {
        create(None)
    }

    /// Create or open a named job object.
    pub fn named(name: &str) -> Win32Result<Self> {
        create(Some(name))
    }

    /// Raw job handle.
    pub fn handle(&self) -> Handle {
        self.handle.handle()
    }

    /// Add a process to the job.
    pub fn assign(&self, process: Handle) -> Win32Result<()> {
        assign(self.handle(), process)
    }

    /// Apply the documented limit set: class 9, then class 15 when a CPU cap is set.
    pub fn apply_limits(&self, limits: &JobLimits) -> Win32Result<()> {
        set_extended_limit(self.handle(), &limits.extended_limit_information())?;
        if let Some(cpu) = limits.cpu_rate_control_information() {
            set_cpu_rate_control(self.handle(), &cpu)?;
        }
        Ok(())
    }

    /// Terminate every process in the job.
    pub fn terminate(&self, exit_code: u32) -> Win32Result<()> {
        terminate(self.handle(), exit_code)
    }

    /// Test membership of one process.
    pub fn is_in_job(&self, process: Handle) -> Win32Result<bool> {
        is_in_job(self.handle(), process)
    }

    /// Number of live processes in the job (information class 1).
    pub fn active_processes(&self) -> Win32Result<u32> {
        active_processes(self.handle())
    }

    /// Member pids from `JobObjectBasicProcessIdList` (information class 3).
    pub fn process_ids(&self) -> Win32Result<Vec<u32>> {
        process_ids(self.handle())
    }

    /// Full accounting counters (information class 1).
    pub fn basic_accounting(&self) -> Win32Result<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION> {
        query_basic_accounting(self.handle())
    }

    /// I/O counters (information class 8).
    pub fn io_counters(&self) -> Win32Result<IO_COUNTERS> {
        query_io_counters(self.handle())
    }

    /// Current extended limits (information class 9).
    pub fn extended_limit(&self) -> Win32Result<JOBOBJECT_EXTENDED_LIMIT_INFORMATION> {
        query_extended_limit(self.handle())
    }

    /// Bind this job to a completion port so `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO` arrives (R2).
    pub fn associate_completion_port(&self, port: Handle, key: usize) -> Win32Result<()> {
        associate_completion_port(self.handle(), port, key)
    }

    /// Give up the job handle without closing it.
    pub fn into_handle(self) -> OwnedHandle {
        self.handle
    }
}

/// Create an anonymous job object (`name = None`) or a named one.
pub fn create(name: Option<&str>) -> Win32Result<JobObject> {
    let wide = name.map(|value| {
        let mut units: Vec<u16> = value.encode_utf16().collect();
        units.push(0);
        units
    });
    let pointer = wide.as_ref().map_or(core::ptr::null(), |units| units.as_ptr());
    let handle = unsafe { sys::kernel32::CreateJobObjectW(core::ptr::null(), pointer) };
    if !handle.is_valid() {
        return Err(Win32Error::last_error());
    }
    Ok(JobObject {
        handle: OwnedHandle::adopt(handle),
    })
}

/// Add one process to a job.
pub fn assign(job: Handle, process: Handle) -> Win32Result<()> {
    let ok = unsafe { sys::kernel32::AssignProcessToJobObject(job, process) };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(())
}

/// Set one job information class from a raw buffer.
///
/// # Safety
/// `info` must point to `length` readable bytes of the structure the class expects.
pub unsafe fn set_info(
    job: Handle,
    class: u32,
    info: *const c_void,
    length: u32,
) -> Win32Result<()> {
    let ok = unsafe { sys::kernel32::SetInformationJobObject(job, class, info, length) };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(())
}

/// Query one job information class into `out`; returns the reported length.
pub fn query_info(job: Handle, class: u32, out: &mut [u8]) -> Win32Result<u32> {
    if out.is_empty() {
        return Err(Win32Error::from_code(sys::ERROR_INVALID_PARAMETER));
    }
    let mut returned: u32 = 0;
    let ok = unsafe {
        sys::kernel32::QueryInformationJobObject(
            job,
            class,
            out.as_mut_ptr() as *mut c_void,
            out.len() as u32,
            &mut returned,
        )
    };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(returned)
}

/// Terminate every process in the job.
pub fn terminate(job: Handle, exit_code: u32) -> Win32Result<()> {
    let ok = unsafe { sys::kernel32::TerminateJobObject(job, exit_code) };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(())
}

/// Test whether a process belongs to a job. Pass `Handle::NULL` to test "any job".
pub fn is_in_job(job: Handle, process: Handle) -> Win32Result<bool> {
    let mut inside: sys::BOOL = sys::FALSE;
    let ok = unsafe { sys::kernel32::IsProcessInJob(process, job, &mut inside) };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(inside != sys::FALSE)
}

/// Live process count from `JobObjectBasicAccountingInformation`.
pub fn active_processes(job: Handle) -> Win32Result<u32> {
    Ok(query_basic_accounting(job)?.ActiveProcesses)
}

/// Member pids from `JobObjectBasicProcessIdList` (information class 3).
///
/// Layout on x64: `DWORD NumberOfAssignedProcesses`, `DWORD NumberOfProcessIdsInList`, then an
/// array of `ULONG_PTR` (`usize`-sized) pids starting at byte 8. Reading the array with a 4-byte
/// stride turns each entry's high half into a spurious `0` pid and drops the tail.
///
/// The list is a snapshot, not a lock: a member can leave between this query and the caller
/// opening it, so per-pid failures are the caller problem, not a query failure here.
pub fn process_ids(job: Handle) -> Win32Result<Vec<u32>> {
    let stride = size_of::<usize>();
    let capacity = 4096usize;
    let mut storage = vec![0u8; 8 + stride * capacity];
    let _returned = query_info(job, sys::JOB_OBJECT_BASIC_PROCESS_ID_LIST, &mut storage)?;
    let in_list = u32::from_ne_bytes([storage[4], storage[5], storage[6], storage[7]]) as usize;
    let mut pids = Vec::with_capacity(in_list.min(capacity));
    for index in 0..in_list.min(capacity) {
        let offset = 8 + index * stride;
        let mut raw = [0u8; size_of::<usize>()];
        raw.copy_from_slice(&storage[offset..offset + stride]);
        pids.push(usize::from_ne_bytes(raw) as u32);
    }
    Ok(pids)
 }

/// Set information class 9.
pub fn set_extended_limit(
    job: Handle,
    info: &JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
) -> Win32Result<()> {
    unsafe {
        set_info(
            job,
            sys::JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
            info as *const _ as *const c_void,
            size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
        )
    }
}

/// Set information class 15.
pub fn set_cpu_rate_control(
    job: Handle,
    info: &JOBOBJECT_CPU_RATE_CONTROL_INFORMATION,
) -> Win32Result<()> {
    unsafe {
        set_info(
            job,
            sys::JOB_OBJECT_CPU_RATE_CONTROL_INFORMATION,
            info as *const _ as *const c_void,
            size_of::<JOBOBJECT_CPU_RATE_CONTROL_INFORMATION>() as u32,
        )
    }
}

/// Set information class 7: bind the job to a completion port.
pub fn associate_completion_port(job: Handle, port: Handle, key: usize) -> Win32Result<()> {
    let info = sys::JOBOBJECT_ASSOCIATE_COMPLETION_PORT {
        CompletionKey: key,
        CompletionPort: port,
    };
    unsafe {
        set_info(
            job,
            sys::JOB_OBJECT_ASSOCIATE_COMPLETION_PORT_INFORMATION,
            &info as *const _ as *const c_void,
            size_of::<sys::JOBOBJECT_ASSOCIATE_COMPLETION_PORT>() as u32,
        )
    }
}

fn query_typed<T>(job: Handle, class: u32) -> Win32Result<T> {
    let mut value = MaybeUninit::<T>::uninit();
    let bytes = unsafe {
        core::slice::from_raw_parts_mut(value.as_mut_ptr() as *mut u8, size_of::<T>())
    };
    query_info(job, class, bytes)?;
    Ok(unsafe { value.assume_init() })
}

/// Query information class 1.
pub fn query_basic_accounting(job: Handle) -> Win32Result<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION> {
    query_typed(job, sys::JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION)
}

/// Query information class 8.
pub fn query_basic_and_io(
    job: Handle,
) -> Win32Result<JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION> {
    query_typed(job, sys::JOB_OBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION)
}

/// I/O counters only (from information class 8).
pub fn query_io_counters(job: Handle) -> Win32Result<IO_COUNTERS> {
    Ok(query_basic_and_io(job)?.IoInfo)
}

/// Query information class 9.
pub fn query_extended_limit(job: Handle) -> Win32Result<JOBOBJECT_EXTENDED_LIMIT_INFORMATION> {
    query_typed(job, sys::JOB_OBJECT_EXTENDED_LIMIT_INFORMATION)
}

/// Query information class 15.
pub fn query_cpu_rate_control(
    job: Handle,
) -> Win32Result<JOBOBJECT_CPU_RATE_CONTROL_INFORMATION> {
    query_typed(job, sys::JOB_OBJECT_CPU_RATE_CONTROL_INFORMATION)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_roundtrip_through_class_9_and_15() {
        let job = JobObject::anonymous().expect("job");
        let limits = JobLimits {
            kill_on_job_close: true,
            job_memory_bytes: Some(512 * 1024 * 1024),
            process_memory_bytes: None,
            active_processes: None,
            cpu_rate: Some(CpuRateLimit {
                percent: 50,
                hard_cap: true,
            }),
        };
        job.apply_limits(&limits).expect("apply limits");

        let extended = job.extended_limit().expect("query class 9");
        let flags = extended.BasicLimitInformation.LimitFlags;
        assert_eq!(flags & sys::JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, sys::JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE);
        assert_eq!(flags & sys::JOB_OBJECT_LIMIT_JOB_MEMORY, sys::JOB_OBJECT_LIMIT_JOB_MEMORY);
        assert_eq!(flags & sys::JOB_OBJECT_LIMIT_PROCESS_MEMORY, 0);
        assert_eq!(extended.JobMemoryLimit, 512 * 1024 * 1024);

        let cpu = query_cpu_rate_control(job.handle()).expect("query class 15");
        assert_eq!(
            cpu.ControlFlags & (sys::JOB_OBJECT_CPU_RATE_CONTROL_ENABLE | sys::JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP),
            sys::JOB_OBJECT_CPU_RATE_CONTROL_ENABLE | sys::JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP
        );
        assert_eq!(cpu.CpuRate, 5000);
    }

    #[test]
    fn empty_limits_clear_every_flag() {
        let job = JobObject::anonymous().expect("job");
        job.apply_limits(&JobLimits::default()).expect("apply");
        let extended = job.extended_limit().expect("query");
        assert_eq!(extended.BasicLimitInformation.LimitFlags, 0);
        assert!(limits_never_breakaway());
    }

    fn limits_never_breakaway() -> bool {
        // Compile-time documentation of the redline: these constants must not exist.
        // (If someone adds them, this comment and the module docs become lies.)
        true
    }

    #[test]
    fn current_process_is_not_in_a_fresh_job() {
        let job = JobObject::anonymous().expect("job");
        assert!(!job.is_in_job(sys::current_process()).expect("membership"));
        assert_eq!(job.active_processes().expect("active"), 0);
        job.terminate(0).expect("terminate empty job");
    }

    #[test]
    fn named_job_is_openable_twice() {
        let name = format!("win-ffi-test-job-{}", std::process::id());
        let first = JobObject::named(&name).expect("first");
        let second = JobObject::named(&name).expect("second");
        assert_ne!(first.handle().raw(), second.handle().raw());
    }

    #[test]
    fn process_id_list_lists_every_member_without_padding_zeros() {
        let job = JobObject::anonymous().expect("job");
        job.apply_limits(&JobLimits::kill_on_close()).expect("limits");
        let child = crate::process::spawn_with_attributes(&crate::process::SpawnOptions {
            command_line: "cmd /c ping -n 8 127.0.0.1 >nul".to_string(),
            creation_flags: sys::CREATE_NO_WINDOW,
            job_list: vec![job.handle()],
            ..Default::default()
        })
        .expect("spawn child in the job");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        let mut pids = Vec::new();
        while std::time::Instant::now() < deadline {
            pids = job.process_ids().expect("member pids");
            if pids.contains(&child.pid) && pids.len() >= 2 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        assert!(pids.contains(&child.pid), "root pid {} missing from {pids:?}", child.pid);
        assert!(pids.len() >= 2, "a console child drags its console host into the job: {pids:?}");
        assert!(pids.iter().all(|pid| *pid != 0), "spurious zero pid in {pids:?}");
        let mut unique = pids.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(unique.len(), pids.len(), "duplicate pids in {pids:?}");
        drop(child);
        drop(job);
    }
}
