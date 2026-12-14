//! I/O completion ports, including job-object notifications.
//!
//! Contract R2: never block on the job handle. Bind the job to a port and wait for
//! `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO` (4) instead.
//!
//! Job notifications arrive through `GetQueuedCompletionStatus` with the message identifier in
//! `lpNumberOfBytesTransferred` and the process id (or `0` for job-level events) in `lpOverlapped`
//! (Windows docs, `JOBOBJECT_ASSOCIATE_COMPLETION_PORT`; measured on 26300, see `PROBES.md`).
//! That is why [`CompletionPacket::job_notification`] must only be used for keys that belong to a
//! job association: on a normal I/O completion those same fields mean byte count and pointer.

use crate::errors::{Win32Error, Win32Result};
use crate::sys::{self, Handle, OwnedHandle};

/// `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO`: the job's process tree is empty.
pub const JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO: usize = sys::JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO;

/// An owned completion port.
#[derive(Debug)]
pub struct CompletionPort {
    handle: OwnedHandle,
}

impl CompletionPort {
    /// Create a port; `concurrency` of `0` lets Windows pick the thread count.
    pub fn new(concurrency: u32) -> Win32Result<Self> {
        let handle = unsafe {
            sys::kernel32::CreateIoCompletionPort(
                Handle::INVALID,
                Handle::NULL,
                0,
                concurrency,
            )
        };
        if !handle.is_valid() {
            return Err(Win32Error::last_error());
        }
        Ok(Self {
            handle: OwnedHandle::adopt(handle),
        })
    }

    /// Raw port handle.
    pub fn handle(&self) -> Handle {
        self.handle.handle()
    }

    /// Attach a handle to this port, tagging its completions with `key`.
    pub fn associate(&self, handle: Handle, key: usize) -> Win32Result<()> {
        let attached = unsafe {
            sys::kernel32::CreateIoCompletionPort(handle, self.handle.handle(), key, 0)
        };
        if !attached.is_valid() {
            return Err(Win32Error::last_error());
        }
        Ok(())
    }

    /// Dequeue one completion packet; `Ok(None)` means the timeout elapsed.
    pub fn get(&self, timeout_ms: u32) -> Win32Result<Option<CompletionPacket>> {
        get_queued(self.handle.handle(), timeout_ms)
    }
}

/// One dequeued completion packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompletionPacket {
    /// Completion key supplied when the handle or job was associated.
    pub key: usize,
    /// Bytes transferred for I/O; the message identifier for a job notification.
    pub bytes: u32,
    /// `lpOverlapped` pointer for I/O; process id or `0` for a job notification.
    pub overlapped: usize,
}

impl CompletionPacket {
    /// Reinterpret this packet as a job notification.
    ///
    /// Only valid when `key` belongs to a job association (the caller chooses distinct keys per
    /// association), because an I/O completion uses the same two fields for byte count and pointer.
    pub fn job_notification(&self) -> JobNotification {
        JobNotification {
            message: self.bytes as usize,
            process_id: if self.overlapped == 0 {
                None
            } else {
                Some(self.overlapped as u32)
            },
        }
    }
}

/// A job-object notification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobNotification {
    /// `JOB_OBJECT_MSG_*` identifier.
    pub message: usize,
    /// Process id for process-scoped messages; `None` for job-level messages.
    pub process_id: Option<u32>,
}

impl JobNotification {
    /// True for the given `JOB_OBJECT_MSG_*` identifier.
    pub fn is(&self, message: usize) -> bool {
        self.message == message
    }

    /// True for `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO` (the R2 wait condition).
    pub fn is_active_process_zero(&self) -> bool {
        self.is(JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO)
    }

    /// True for `JOB_OBJECT_MSG_NEW_PROCESS`.
    pub fn is_new_process(&self) -> bool {
        self.is(sys::JOB_OBJECT_MSG_NEW_PROCESS)
    }

    /// True for `JOB_OBJECT_MSG_EXIT_PROCESS`.
    pub fn is_exit_process(&self) -> bool {
        self.is(sys::JOB_OBJECT_MSG_EXIT_PROCESS)
    }

    /// True for `JOB_OBJECT_MSG_ABNORMAL_EXIT_PROCESS`.
    pub fn is_abnormal_exit_process(&self) -> bool {
        self.is(sys::JOB_OBJECT_MSG_ABNORMAL_EXIT_PROCESS)
    }
}

/// Dequeue one packet from a raw port handle.
pub fn get_queued(port: Handle, timeout_ms: u32) -> Win32Result<Option<CompletionPacket>> {
    let mut bytes: u32 = 0;
    let mut key: usize = 0;
    let mut overlapped: *mut sys::OVERLAPPED = core::ptr::null_mut();
    let ok = unsafe {
        sys::kernel32::GetQueuedCompletionStatus(
            port,
            &mut bytes,
            &mut key,
            &mut overlapped,
            timeout_ms,
        )
    };
    if ok == sys::FALSE {
        let error = Win32Error::last_error();
        if error.code == sys::WAIT_TIMEOUT {
            return Ok(None);
        }
        return Err(error);
    }
    Ok(Some(CompletionPacket {
        key,
        bytes,
        overlapped: overlapped as usize,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::ffi::c_void;
    use std::io::Write;
    use std::os::windows::fs::OpenOptionsExt;
    use std::os::windows::io::AsRawHandle;

    #[test]
    fn completion_port_delivers_overlapped_read() {
        let path = std::env::temp_dir().join(format!("win-ffi-iocp-{}.bin", std::process::id()));
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .expect("create file");
        file.write_all(b"abcdefgh").expect("seed file");
        drop(file);

        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(sys::FILE_FLAG_OVERLAPPED)
            .open(&path)
            .expect("open overlapped");
        let raw = Handle::new(file.as_raw_handle() as isize);

        let port = CompletionPort::new(1).expect("port");
        port.associate(raw, 0x1234).expect("associate");

        let mut buffer = [0u8; 8];
        let mut overlapped = sys::OVERLAPPED::new();
        let ok = unsafe {
            sys::kernel32::ReadFile(
                raw,
                buffer.as_mut_ptr() as *mut c_void,
                buffer.len() as u32,
                core::ptr::null_mut(),
                &mut overlapped,
            )
        };
        if ok == sys::FALSE {
            assert_eq!(Win32Error::last_error().code, sys::ERROR_IO_PENDING);
        }

        let packet = port.get(5000).expect("get").expect("packet");
        assert_eq!(packet.key, 0x1234);
        assert_eq!(packet.bytes, 8);
        assert_eq!(packet.overlapped, &mut overlapped as *mut sys::OVERLAPPED as usize);
        assert_eq!(&buffer, b"abcdefgh");

        drop(file);
        let _ = std::fs::remove_file(&path);
    }
}