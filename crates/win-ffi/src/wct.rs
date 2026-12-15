//! Thread wait-chain traversal, the `diagnose_lock` backend.
//!
//! `WCT_OUT_OF_PROC_*` flags let the walk cross process boundaries; the node array layout is
//! `WAITCHAIN_NODE_INFO` from `wct.h` and is asserted in the `sys` ABI tests.

use crate::errors::{Win32Error, Win32Result};
use crate::sys::{self, BOOL, WAITCHAIN_NODE_INFO};
use std::sync::Mutex;

pub use crate::sys::{
    WCTP_GETINFO_ALL_FLAGS, WCTP_OPEN_ALL_FLAGS, WCT_ASYNC_OPEN_FLAG, WCT_MAX_NODE_COUNT,
    WCT_NETWORK_IO_FLAG, WCT_OBJNAME_LENGTH, WCT_OUT_OF_PROC_COM_FLAG, WCT_OUT_OF_PROC_CS_FLAG,
    WCT_OUT_OF_PROC_FLAG,
};

/// `HWCT`: an opaque wait-chain session handle.
pub type HWCT = *mut core::ffi::c_void;

/// Serializes every WCT entry point in this process.
///
/// On Windows 11 26300 `GetThreadWaitChain` is not concurrency-safe: two threads calling it at
/// the same time get `ERROR_INVALID_PARAMETER` and the process then access-violates. Measured
/// with a four-thread barrier probe (see `PROBES.md`); a blocked thread holds no version of this
/// lock, so a WCT walk can never deadlock the caller against itself. [`WaitChainSession::walk_threads`]
/// holds the gate for the whole bounded batch, so two walks can never interleave.
static WCT_GATE: Mutex<()> = Mutex::new(());

fn with_gate<T>(operation: impl FnOnce() -> T) -> T {
    let _guard = WCT_GATE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    operation()
}

/// One node of a wait chain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WaitChainNode {
    /// `WCT_*_TYPE`.
    pub object_type: u32,
    /// `WCT_STATUS_*`.
    pub object_status: u32,
    /// Owning process id for thread-like nodes; `0` otherwise.
    pub process_id: u32,
    /// Thread id for thread-like nodes; `0` otherwise.
    pub thread_id: u32,
    /// Wait time for thread-like nodes.
    pub wait_time_ms: u32,
    /// Context switches for thread-like nodes.
    pub context_switches: u32,
    /// Object name for lock-like nodes, when the object is named.
    pub object_name: Option<String>,
}

impl WaitChainNode {
    /// True for the wait-chain node types that carry `ThreadObject`.
    pub fn is_thread_like(&self) -> bool {
        matches!(
            self.object_type,
            sys::WCT_THREAD_TYPE | sys::WCT_THREAD_WAIT_TYPE | sys::WCT_PROCESS_WAIT_TYPE
        )
    }

    /// True when this node is blocked.
    pub fn is_blocked(&self) -> bool {
        self.object_status == sys::WCT_STATUS_BLOCKED
    }
}

/// A completed wait-chain walk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WaitChain {
    /// Nodes from the queried thread outwards.
    pub nodes: Vec<WaitChainNode>,
    /// True when the walk found a deadlock cycle.
    pub is_cycle: bool,
}

impl WaitChain {
    /// True when any node is blocked.
    pub fn is_blocked(&self) -> bool {
        self.nodes.iter().any(WaitChainNode::is_blocked)
    }

    /// True when a cycle was reported.
    pub fn has_cycle(&self) -> bool {
        self.is_cycle
    }
}

/// An owned wait-chain session.
#[derive(Debug)]
pub struct WaitChainSession {
    handle: HWCT,
}

impl WaitChainSession {
    /// Open a session; `flags` is normally `0` (synchronous) or `WCT_ASYNC_OPEN_FLAG`.
    pub fn open(flags: u32) -> Win32Result<Self> {
        with_gate(|| Self::open_locked(flags))
    }

    /// Open a session with the gate already held.
    fn open_locked(flags: u32) -> Win32Result<Self> {
        let handle =
            unsafe { sys::advapi32::OpenThreadWaitChainSession(flags, core::ptr::null()) };
        if handle.is_null() {
            return Err(Win32Error::last_error());
        }
        Ok(Self { handle })
    }

    /// Raw session handle.
    pub fn handle(&self) -> HWCT {
        self.handle
    }

    /// Walk the wait chain of one thread.
    pub fn get_thread_wait_chain(&self, thread_id: u32, flags: u32) -> Win32Result<WaitChain> {
        with_gate(|| self.get_thread_wait_chain_locked(thread_id, flags))
    }

    /// Walk the wait chain of one thread with the gate already held.
    fn get_thread_wait_chain_locked(&self, thread_id: u32, flags: u32) -> Win32Result<WaitChain> {
        // WAITCHAIN_NODE_INFO contains only integers, arrays and a union of those, so zeroing is
        // a valid initial value for the out-parameter array.
        let mut raw: [WAITCHAIN_NODE_INFO; sys::WCT_MAX_NODE_COUNT] = unsafe { core::mem::zeroed() };
        let mut count: u32 = raw.len() as u32;
        let mut is_cycle: BOOL = sys::FALSE;
        let ok = unsafe {
            sys::advapi32::GetThreadWaitChain(
                self.handle,
                0,
                flags,
                thread_id,
                &mut count,
                raw.as_mut_ptr(),
                &mut is_cycle,
            )
        };
        if ok == sys::FALSE {
            return Err(Win32Error::last_error());
        }
        let count = (count as usize).min(raw.len());
        Ok(WaitChain {
            nodes: raw[..count].iter().map(node_from_raw).collect(),
            is_cycle: is_cycle != sys::FALSE,
        })
    }

    /// Walk several threads in order while holding the process-wide gate once.
    ///
    /// The caller bounds `thread_ids` (a probe window walks a small subset of a job tree). One
    /// result per id comes back in order; a thread that disappeared or cannot be opened degrades
    /// to `Err` without aborting the batch. Holding the gate for the whole batch keeps another
    /// WCT caller from interleaving between the walks.
    pub fn walk_threads(
        &self,
        thread_ids: &[u32],
        flags: u32,
    ) -> Vec<(u32, Win32Result<WaitChain>)> {
        with_gate(|| {
            thread_ids
                .iter()
                .map(|thread_id| {
                    (*thread_id, self.get_thread_wait_chain_locked(*thread_id, flags))
                })
                .collect()
        })
    }
}

impl Drop for WaitChainSession {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            with_gate(|| unsafe {
                sys::advapi32::CloseThreadWaitChainSession(self.handle);
            });
        }
    }
}

/// One-shot wait-chain walk for a thread in this session.
pub fn thread_wait_chain(thread_id: u32) -> Win32Result<WaitChain> {
    let session = WaitChainSession::open(0)?;
    session.get_thread_wait_chain(thread_id, 0)
}

fn node_from_raw(raw: &WAITCHAIN_NODE_INFO) -> WaitChainNode {
    let mut node = WaitChainNode {
        object_type: raw.ObjectType,
        object_status: raw.ObjectStatus,
        process_id: 0,
        thread_id: 0,
        wait_time_ms: 0,
        context_switches: 0,
        object_name: None,
    };
    if node.is_thread_like() {
        let thread = unsafe { raw.u.ThreadObject };
        node.process_id = thread.ProcessId;
        node.thread_id = thread.ThreadId;
        node.wait_time_ms = thread.WaitTime;
        node.context_switches = thread.ContextSwitches;
    } else {
        let lock = unsafe { raw.u.LockObject };
        let length = lock
            .ObjectName
            .iter()
            .position(|unit| *unit == 0)
            .unwrap_or(lock.ObjectName.len());
        let name = String::from_utf16_lossy(&lock.ObjectName[..length]);
        if !name.is_empty() {
            node.object_name = Some(name);
        }
    }
    node
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sys;

    #[test]
    fn current_thread_has_a_wait_chain() {
        let thread_id = sys::current_thread_id();
        let chain = thread_wait_chain(thread_id).expect("wait chain");
        assert!(!chain.nodes.is_empty(), "wait chain must report the thread itself");
        let first = &chain.nodes[0];
        assert_eq!(first.object_type, sys::WCT_THREAD_TYPE);
        assert_eq!(first.process_id, std::process::id());
        assert_eq!(first.thread_id, thread_id);
        assert!(!chain.has_cycle());
    }

    #[test]
    fn session_is_reusable() {
        let session = WaitChainSession::open(0).expect("session");
        let first = session
            .get_thread_wait_chain(sys::current_thread_id(), 0)
            .expect("first walk");
        let second = session
            .get_thread_wait_chain(sys::current_thread_id(), 0)
            .expect("second walk");
        assert_eq!(first.nodes.len(), second.nodes.len());
    }

    #[test]
    fn walk_threads_returns_one_result_per_thread_in_order() {
        let session = WaitChainSession::open(0).expect("session");
        let current = sys::current_thread_id();
        let results = session.walk_threads(&[current, u32::MAX, current], 0);
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].0, current);
        assert!(!results[0].1.as_ref().expect("current thread chain").has_cycle());
        assert_eq!(results[1].0, u32::MAX);
        assert!(results[1].1.is_err(), "an impossible thread id must fail, not panic");
        assert_eq!(results[2].0, current);
        assert!(results[2].1.is_ok());
    }

    #[test]
    fn concurrent_walks_are_serialized_by_the_gate() {
        let workers: Vec<_> = (0..4)
            .map(|_| {
                std::thread::spawn(|| {
                    let session = WaitChainSession::open(0).expect("session");
                    let thread_id = sys::current_thread_id();
                    for _ in 0..20 {
                        let results = session.walk_threads(&[thread_id], 0);
                        assert_eq!(results.len(), 1);
                        let chain = results[0].1.as_ref().expect("walk under contention");
                        assert!(!chain.has_cycle());
                    }
                })
            })
            .collect();
        for worker in workers {
            worker.join().expect("worker joins");
        }
    }
}
