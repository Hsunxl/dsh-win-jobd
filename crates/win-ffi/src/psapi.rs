//! Per-process memory counters via `K32GetProcessMemoryInfo` (wave 4 optional probes).
//!
//! `K32GetProcessMemoryInfo` is exported by `kernel32.dll` on Windows 7 and later (it is the
//! documented replacement for the legacy `psapi.dll` `GetProcessMemoryInfo` export), so it links
//! through the same `raw-dylib` kernel32 binding as the rest of this crate. The call only reads
//! counters; it never signals or terminates a process.

use crate::errors::{Win32Error, Win32Result};
use crate::process;
use crate::sys::{self, Handle};

/// `PROCESS_VM_READ`; required next to a query right for memory counters.
const PROCESS_VM_READ: u32 = 0x0010;

/// `PROCESS_MEMORY_COUNTERS` (`psapi.h`), `repr(C)`.
///
/// Two `DWORD`s followed by eight `SIZE_T`s: 72 bytes on x64, 40 bytes on x86. `cb` must carry
/// `size_of::<PROCESS_MEMORY_COUNTERS>()`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProcessMemoryCounters {
    /// Structure size in bytes (`cb`).
    pub cb: u32,
    /// Page faults since the process started.
    pub page_fault_count: u32,
    /// Peak working set in bytes.
    pub peak_working_set_size: usize,
    /// Current working set in bytes.
    pub working_set_size: usize,
    /// Peak paged pool usage.
    pub quota_peak_paged_pool_usage: usize,
    /// Paged pool usage.
    pub quota_paged_pool_usage: usize,
    /// Peak non-paged pool usage.
    pub quota_peak_non_paged_pool_usage: usize,
    /// Non-paged pool usage.
    pub quota_non_paged_pool_usage: usize,
    /// Pagefile usage.
    pub pagefile_usage: usize,
    /// Peak pagefile usage.
    pub peak_pagefile_usage: usize,
}

impl ProcessMemoryCounters {
    /// Empty counters with `cb` already set to the ABI size.
    pub fn zeroed() -> Self {
        Self {
            cb: core::mem::size_of::<Self>() as u32,
            ..Self::default()
        }
    }
}

#[link(name = "kernel32", kind = "raw-dylib")]
extern "system" {
    fn K32GetProcessMemoryInfo(
        process: Handle,
        counters: *mut ProcessMemoryCounters,
        cb: u32,
    ) -> sys::BOOL;
}

/// Query `PROCESS_MEMORY_COUNTERS` for an open process handle.
pub fn memory_counters(process: Handle) -> Win32Result<ProcessMemoryCounters> {
    let mut counters = ProcessMemoryCounters::zeroed();
    let ok = unsafe { K32GetProcessMemoryInfo(process, &mut counters, counters.cb) };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(counters)
}

/// Current working set of an open process handle in bytes.
pub fn working_set_bytes_of(process: Handle) -> Win32Result<u64> {
    memory_counters(process).map(|counters| counters.working_set_size as u64)
}

/// Current working set of `pid` in bytes.
///
/// Opens the process with `PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_VM_READ`; a dead or
/// protected pid returns the `OpenProcess` error and is skipped by the caller.
pub fn working_set_bytes(pid: u32) -> Win32Result<u64> {
    let handle = process::open_process(
        sys::PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_VM_READ,
        pid,
    )?;
    working_set_bytes_of(handle.handle())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_struct_has_the_native_size() {
        // Two DWORDs + eight SIZE_Ts: 72 B on x64, 40 B on x86.
        let expected = 8 + 8 * core::mem::size_of::<usize>();
        assert_eq!(core::mem::size_of::<ProcessMemoryCounters>(), expected);
        assert_eq!(ProcessMemoryCounters::zeroed().cb as usize, expected);
    }

    #[test]
    fn own_working_set_is_positive_and_dead_pids_fail() {
        let own = working_set_bytes(std::process::id()).expect("own working set");
        assert!(own > 0, "own working set: {own}");
        // Pid 0 is never a user process; OpenProcess must refuse it.
        assert!(working_set_bytes(0).is_err());
    }
}
