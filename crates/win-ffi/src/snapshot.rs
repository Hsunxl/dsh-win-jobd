//! `CreateToolhelp32Snapshot` process enumeration.
//!
//! Used by the stop path to learn which pids belong to a job tree, so the sidecar can prove
//! those process objects are really gone before reporting a stop as settled.

use crate::errors::{Win32Error, Win32Result};
use crate::sys::{self, HANDLE};
use std::mem::size_of;

/// `TH32CS_SNAPPROCESS`.
pub const TH32CS_SNAPPROCESS: u32 = 0x0000_0002;
/// `INVALID_HANDLE_VALUE`.
const INVALID_HANDLE_VALUE: HANDLE = HANDLE::INVALID;

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct ProcessEntry32W {
    pub dw_size: u32,
    pub cnt_usage: u32,
    pub th32_process_id: u32,
    pub th32_default_heap_id: usize,
    pub th32_module_id: u32,
    pub cnt_threads: u32,
    pub th32_parent_process_id: u32,
    pub pc_pri_class_base: i32,
    pub dw_flags: u32,
    pub sz_exe_file: [u16; 260],
}

impl Default for ProcessEntry32W {
    fn default() -> Self {
        Self {
            dw_size: 0,
            cnt_usage: 0,
            th32_process_id: 0,
            th32_default_heap_id: 0,
            th32_module_id: 0,
            cnt_threads: 0,
            th32_parent_process_id: 0,
            pc_pri_class_base: 0,
            dw_flags: 0,
            sz_exe_file: [0u16; 260],
        }
    }
}

const _: () = assert!(size_of::<ProcessEntry32W>() == 568);

#[link(name = "kernel32", kind = "raw-dylib")]
extern "system" {
    fn CreateToolhelp32Snapshot(dw_flags: u32, th32_process_id: u32) -> HANDLE;
    fn Process32FirstW(snapshot: HANDLE, entry: *mut ProcessEntry32W) -> i32;
    fn Process32NextW(snapshot: HANDLE, entry: *mut ProcessEntry32W) -> i32;
    fn CloseHandle(handle: HANDLE) -> i32;
}

/// One row of the system process table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProcessRow {
    /// Process id.
    pub pid: u32,
    /// Parent process id.
    pub parent_pid: u32,
}

/// Snapshot every process in the system. Returns an empty vector if the snapshot cannot be taken.
pub fn processes() -> Vec<ProcessRow> {
    let mut rows = Vec::with_capacity(256);
    unsafe {
        let snapshot = CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0);
        if snapshot == INVALID_HANDLE_VALUE || snapshot.is_null() {
            return rows;
        }
        let mut entry = ProcessEntry32W { dw_size: size_of::<ProcessEntry32W>() as u32, ..Default::default() };
        let mut ok = Process32FirstW(snapshot, &mut entry);
        while ok != 0 {
            rows.push(ProcessRow { pid: entry.th32_process_id, parent_pid: entry.th32_parent_process_id });
            entry.dw_size = size_of::<ProcessEntry32W>() as u32;
            ok = Process32NextW(snapshot, &mut entry);
        }
        CloseHandle(snapshot);
    }
    rows
}

/// `root` plus every transitive descendant, in breadth-first order.
pub fn process_tree_pids(root: u32) -> Vec<u32> {
    let rows = processes();
    let mut tree = vec![root];
    let mut index = 0usize;
    while index < tree.len() {
        let parent = tree[index];
        for row in &rows {
            if row.parent_pid == parent && !tree.contains(&row.pid) {
                tree.push(row.pid);
            }
        }
        index += 1;
    }
    tree
}

/// True once the kernel reports no process object under this pid.
pub fn process_object_gone(pid: u32) -> bool {
    match crate::process::open_process(sys::SYNCHRONIZE, pid) {
        Ok(handle) => {
            let _ = handle;
            false
        }
        Err(error) => matches!(error.code, sys::ERROR_INVALID_PARAMETER | sys::ERROR_INVALID_HANDLE),
    }
}

/// Wait until every pid in `pids` has no process object left, or `timeout_ms` elapses.
pub fn wait_processes_gone(pids: &[u32], timeout_ms: u64) -> Win32Result<bool> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
    loop {
        if pids.iter().all(|pid| process_object_gone(*pid)) {
            return Ok(true);
        }
        if std::time::Instant::now() >= deadline {
            return Ok(false);
        }
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
}

/// `Win32Error` convenience for callers that treat a failed snapshot as fatal.
pub fn snapshot_error() -> Win32Error {
    Win32Error::from_code(sys::ERROR_INVALID_HANDLE)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_contains_this_process() {
        let rows = processes();
        assert!(!rows.is_empty(), "snapshot should list processes");
        assert!(rows.iter().any(|row| row.pid == std::process::id()), "own pid missing");
    }

    #[test]
    fn own_process_object_is_alive() {
        assert!(!process_object_gone(std::process::id()));
    }
}
