//! `CreateToolhelp32Snapshot` process and thread enumeration.
//!
//! Used by the stop path to learn which pids belong to a job tree, so the sidecar can prove
//! those process objects are really gone before reporting a stop as settled. The thread half
//! gives the wait-chain probe the live thread ids of a job tree without opening a thread handle.

use crate::errors::{Win32Error, Win32Result};
use crate::sys::{self, HANDLE};
use std::mem::size_of;

/// `TH32CS_SNAPPROCESS`.
pub const TH32CS_SNAPPROCESS: u32 = 0x0000_0002;
/// `TH32CS_SNAPTHREAD`.
pub const TH32CS_SNAPTHREAD: u32 = 0x0000_0004;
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

/// `THREADENTRY32` from `tlhelp32.h`.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct ThreadEntry32 {
    pub dw_size: u32,
    pub cnt_usage: u32,
    pub th32_thread_id: u32,
    pub th32_owner_process_id: u32,
    pub tp_base_pri: i32,
    pub tp_delta_pri: i32,
    pub dw_flags: u32,
}

impl Default for ThreadEntry32 {
    fn default() -> Self {
        Self {
            dw_size: 0,
            cnt_usage: 0,
            th32_thread_id: 0,
            th32_owner_process_id: 0,
            tp_base_pri: 0,
            tp_delta_pri: 0,
            dw_flags: 0,
        }
    }
}

const _: () = assert!(size_of::<ThreadEntry32>() == 28);

#[link(name = "kernel32", kind = "raw-dylib")]
extern "system" {
    fn CreateToolhelp32Snapshot(dw_flags: u32, th32_process_id: u32) -> HANDLE;
    fn Process32FirstW(snapshot: HANDLE, entry: *mut ProcessEntry32W) -> i32;
    fn Process32NextW(snapshot: HANDLE, entry: *mut ProcessEntry32W) -> i32;
    fn Thread32First(snapshot: HANDLE, entry: *mut ThreadEntry32) -> i32;
    fn Thread32Next(snapshot: HANDLE, entry: *mut ThreadEntry32) -> i32;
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

/// One row of the system thread table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThreadRow {
    /// Thread id.
    pub tid: u32,
    /// Owning process id.
    pub owner_pid: u32,
}

/// Snapshot every thread in the system. Returns an empty vector if the snapshot cannot be taken.
pub fn threads() -> Vec<ThreadRow> {
    let mut rows = Vec::with_capacity(512);
    unsafe {
        let snapshot = CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0);
        if snapshot == INVALID_HANDLE_VALUE || snapshot.is_null() {
            return rows;
        }
        let mut entry = ThreadEntry32 { dw_size: size_of::<ThreadEntry32>() as u32, ..Default::default() };
        let mut ok = Thread32First(snapshot, &mut entry);
        while ok != 0 {
            rows.push(ThreadRow { tid: entry.th32_thread_id, owner_pid: entry.th32_owner_process_id });
            entry.dw_size = size_of::<ThreadEntry32>() as u32;
            ok = Thread32Next(snapshot, &mut entry);
        }
        CloseHandle(snapshot);
    }
    rows
}

/// Thread ids owned by `process_ids`, ordered by input pid order and then ascending tid.
///
/// One `TH32CS_SNAPTHREAD` snapshot is filtered down to the requested owners; no thread handle is
/// opened. The caller chooses the pid order (the wait-chain walk puts the root first) and only
/// the listed processes are ever returned. Duplicate pids are ignored, and an empty list yields an
/// empty result without taking a snapshot.
pub fn thread_ids_for_processes(process_ids: &[u32]) -> Vec<u32> {
    let mut wanted: Vec<u32> = Vec::with_capacity(process_ids.len());
    for pid in process_ids {
        if !wanted.contains(pid) {
            wanted.push(*pid);
        }
    }
    if wanted.is_empty() {
        return Vec::new();
    }
    let rows = threads();
    let mut ordered = Vec::new();
    for pid in &wanted {
        let mut group: Vec<u32> = rows
            .iter()
            .filter(|row| row.owner_pid == *pid)
            .map(|row| row.tid)
            .collect();
        group.sort_unstable();
        ordered.extend(group);
    }
    ordered
}

/// One tree member together with the identity triple read while it was still alive.
///
/// Contract R6: a pid alone is not a process. Every consumer of a tree (a console control event, a
/// termination, a wait for the process objects to be released) compares against this triple, so a
/// recycled pid can never be acted on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TreeMember {
    /// Process id as it appeared in the snapshot.
    pub pid: u32,
    /// Identity triple read from the live process.
    pub identity: crate::process::ProcessIdentity,
}

/// `root` plus every transitive descendant, in breadth-first order, each verified by its triple.
///
/// The root is the one pid whose identity the caller already booked; a mismatch there means the pid
/// was recycled and the whole walk belongs to another process tree, so nothing is returned. Every
/// other pid is opened and read; a pid whose identity cannot be read (already gone, access denied)
/// is skipped rather than returned, because a caller must never signal a pid it cannot identify.
pub fn process_tree_members(
    root_pid: u32,
    root_identity: crate::process::ProcessIdentity,
) -> Vec<TreeMember> {
    checked_tree(root_pid, Some(root_identity))
}

/// `root` plus every transitive descendant, in breadth-first order.
///
/// Verified like [`process_tree_members`], but without a booked root triple: every returned pid
/// had a readable identity at walk time. Prefer [`process_tree_members`] on the stop path, where
/// the root identity is already known.
pub fn process_tree_pids(root: u32) -> Vec<u32> {
    checked_tree(root, None)
        .into_iter()
        .map(|member| member.pid)
        .collect()
}

fn checked_tree(root_pid: u32, root_identity: Option<crate::process::ProcessIdentity>) -> Vec<TreeMember> {
    let rows = processes();
    let pids = tree_pids_in(&rows, root_pid);
    let mut members: Vec<TreeMember> = Vec::with_capacity(pids.len());
    for (index, pid) in pids.iter().enumerate() {
        if index == 0 {
            if let Some(expected) = root_identity {
                if !crate::process::identity_matches(*pid, expected) {
                    return Vec::new();
                }
            }
        }
        if let Some(identity) = read_identity(*pid) {
            members.push(TreeMember {
                pid: *pid,
                identity,
            });
        }
    }
    members
}

/// Breadth-first `root` plus descendants, taken from an already-captured process table.
fn tree_pids_in(rows: &[ProcessRow], root: u32) -> Vec<u32> {
    let mut tree = vec![root];
    let mut index = 0usize;
    while index < tree.len() {
        let parent = tree[index];
        for row in rows {
            if row.parent_pid == parent && !tree.contains(&row.pid) {
                tree.push(row.pid);
            }
        }
        index += 1;
    }
    tree
}

/// Identity triple of a live pid, or `None` when it cannot be read.
fn read_identity(pid: u32) -> Option<crate::process::ProcessIdentity> {
    let process = crate::process::open_process(sys::PROCESS_QUERY_LIMITED_INFORMATION, pid).ok()?;
    crate::process::identity_from_handle(process.handle(), pid).ok()
}

/// Wait until every member is provably gone, or `timeout_ms` elapses.
///
/// A member counts as gone when its pid is unreadable or now carries a different triple: in both
/// cases the process object the caller booked no longer exists.
pub fn wait_members_gone(members: &[TreeMember], timeout_ms: u64) -> Win32Result<bool> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
    loop {
        if members.iter().all(member_gone) {
            return Ok(true);
        }
        if std::time::Instant::now() >= deadline {
            return Ok(false);
        }
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
}

/// True once the process object behind one member is gone or recycled.
fn member_gone(member: &TreeMember) -> bool {
    match crate::process::process_identity(member.pid) {
        Ok(current) => {
            current.process_seq != member.identity.process_seq
                || current.creation_time_100ns != member.identity.creation_time_100ns
        }
        Err(_) => true,
    }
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
    fn thread_snapshot_contains_own_threads_and_filters_by_owner() {
        let (tid_tx, tid_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let worker = std::thread::spawn(move || {
            tid_tx
                .send(crate::sys::current_thread_id())
                .expect("send worker tid");
            let _ = release_rx.recv();
        });
        let worker_tid = tid_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("worker tid");
        let own_pid = std::process::id();
        let own_tids = thread_ids_for_processes(&[own_pid]);
        assert!(own_tids.contains(&crate::sys::current_thread_id()), "current thread missing: {own_tids:?}");
        assert!(own_tids.contains(&worker_tid), "worker thread missing: {own_tids:?}");
        assert!(own_tids.windows(2).all(|pair| pair[0] <= pair[1]), "own tids must be sorted: {own_tids:?}");
        let repeated = thread_ids_for_processes(&[own_pid, own_pid]);
        assert!(
            repeated.windows(2).all(|pair| pair[0] < pair[1]),
            "a repeated pid must not duplicate (or reorder) thread ids: {repeated:?}"
        );
        assert!(thread_ids_for_processes(&[]).is_empty());
        assert!(thread_ids_for_processes(&[u32::MAX]).is_empty());
        let rows = threads();
        assert!(
            rows.iter().any(|row| row.tid == worker_tid && row.owner_pid == own_pid),
            "raw snapshot must carry the worker thread and its owner"
        );
        let _ = release_tx.send(());
        worker.join().expect("worker joins");
    }

    #[test]
    fn own_process_object_is_alive() {
        assert!(!process_object_gone(std::process::id()));
    }

    #[test]
    fn a_booked_triple_keeps_the_own_tree() {
        let identity = crate::process::process_identity(std::process::id()).expect("identity");
        let members = process_tree_members(std::process::id(), identity);
        assert!(
            members.iter().any(|member| member.pid == std::process::id()),
            "own pid missing from the verified tree"
        );
        assert_eq!(members[0].identity, identity);
    }

    #[test]
    fn a_stale_triple_drops_the_whole_tree() {
        let identity = crate::process::process_identity(std::process::id()).expect("identity");
        let stale = crate::process::ProcessIdentity {
            process_seq: identity.process_seq.wrapping_add(1),
            ..identity
        };
        assert!(
            process_tree_members(std::process::id(), stale).is_empty(),
            "a recycled pid must not yield a tree"
        );
        assert!(process_tree_pids(std::process::id()).contains(&std::process::id()));
    }

    #[test]
    fn wait_members_gone_accepts_a_stale_triple() {
        let identity = crate::process::process_identity(std::process::id()).expect("identity");
        let stale = TreeMember {
            pid: std::process::id(),
            identity: crate::process::ProcessIdentity {
                creation_time_100ns: identity.creation_time_100ns.wrapping_add(1),
                ..identity
            },
        };
        assert!(
            wait_members_gone(&[stale], 50).expect("wait"),
            "a member whose triple changed counts as gone"
        );
        let live = TreeMember {
            pid: std::process::id(),
            identity,
        };
        assert!(!wait_members_gone(&[live], 20).expect("wait"));
    }
}
