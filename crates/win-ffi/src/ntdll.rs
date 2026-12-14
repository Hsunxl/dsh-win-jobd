//! Safe helpers over `ntdll` for process identity and handle inspection.
//!
//! `ProcessSequenceNumber` (information class 92) returns a `ULONGLONG` and requires a buffer of
//! exactly 8 bytes; a larger buffer is rejected with `STATUS_INFO_LENGTH_MISMATCH`. This was
//! measured on Windows 11 26300 (see `PROBES.md`).

use core::ffi::c_void;
use core::mem::size_of;

use crate::errors::{Win32Error, Win32Result};
use crate::sys;

/// One entry of the system-wide handle table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SystemHandleEntry {
    /// Owning process id.
    pub pid: u32,
    /// Handle value inside the owning process.
    pub handle_value: usize,
    /// Kernel object type index (`NtQueryObject` class 2 gives the name).
    pub object_type_index: u16,
    /// Granted access mask.
    pub granted_access: u32,
    /// Kernel object address (diagnostic only; never dereference).
    pub object_address: usize,
}

/// `NtQueryInformationProcess(ProcessSequenceNumber)` for one process handle.
///
/// The sequence number is a boot-wide monotonic counter assigned at process creation, which is
/// what makes `(pid, process_seq, creation_time)` a reusable identity triple after pid reuse.
pub fn process_sequence_number(process: sys::Handle) -> Win32Result<u64> {
    let mut sequence: u64 = 0;
    let status = unsafe {
        sys::ntdll::NtQueryInformationProcess(
            process,
            sys::PROCESS_SEQUENCE_NUMBER_CLASS,
            &mut sequence as *mut u64 as *mut c_void,
            size_of::<u64>() as u32,
            core::ptr::null_mut(),
        )
    };
    if status < 0 {
        return Err(Win32Error::from_ntstatus(status));
    }
    Ok(sequence)
}

/// `NtQueryInformationProcess(ProcessBasicInformation)`: `(parent_pid, unique_pid)`.
pub fn basic_process_information(process: sys::Handle) -> Win32Result<sys::PROCESS_BASIC_INFORMATION> {
    let mut info = sys::PROCESS_BASIC_INFORMATION::default();
    let status = unsafe {
        sys::ntdll::NtQueryInformationProcess(
            process,
            sys::PROCESS_BASIC_INFORMATION_CLASS,
            &mut info as *mut _ as *mut c_void,
            size_of::<sys::PROCESS_BASIC_INFORMATION>() as u32,
            core::ptr::null_mut(),
        )
    };
    if status < 0 {
        return Err(Win32Error::from_ntstatus(status));
    }
    Ok(info)
}

/// Parent pid of a live process handle.
pub fn parent_pid(process: sys::Handle) -> Win32Result<u32> {
    Ok(basic_process_information(process)?.InheritedFromUniqueProcessId as u32)
}

/// Enumerate the system-wide extended handle table.
///
/// Returns every handle in every process; callers filter by pid and object type. Requires no
/// special privilege for metadata, but object names of protected processes are unreadable.
pub fn system_handles() -> Win32Result<Vec<SystemHandleEntry>> {
    let mut size: u32 = 1 << 20;
    for _ in 0..8 {
        let mut buffer = vec![0u8; size as usize];
        let mut returned: u32 = 0;
        let status = unsafe {
            sys::ntdll::NtQuerySystemInformation(
                sys::SYSTEM_EXTENDED_HANDLE_INFORMATION,
                buffer.as_mut_ptr() as *mut c_void,
                size,
                &mut returned,
            )
        };
        if status == sys::STATUS_INFO_LENGTH_MISMATCH
            || status == sys::STATUS_BUFFER_TOO_SMALL
            || status == sys::STATUS_BUFFER_OVERFLOW
        {
            size = returned.max(size.saturating_mul(2));
            continue;
        }
        if status < 0 {
            return Err(Win32Error::from_ntstatus(status));
        }

        let entry_size = size_of::<sys::SYSTEM_HANDLE_TABLE_ENTRY_INFO_EX>();
        let header_size = size_of::<sys::SYSTEM_HANDLE_INFORMATION_EX>() - entry_size;
        let count = unsafe { core::ptr::read_unaligned(buffer.as_ptr() as *const usize) };
        let available = buffer.len().saturating_sub(header_size) / entry_size;
        let count = count.min(available);
        let mut handles = Vec::with_capacity(count);
        for index in 0..count {
            let offset = header_size + index * entry_size;
            let entry = unsafe {
                core::ptr::read_unaligned(
                    buffer.as_ptr().add(offset) as *const sys::SYSTEM_HANDLE_TABLE_ENTRY_INFO_EX,
                )
            };
            handles.push(SystemHandleEntry {
                pid: entry.UniqueProcessId as u32,
                handle_value: entry.HandleValue,
                object_type_index: entry.ObjectTypeIndex,
                granted_access: entry.GrantedAccess,
                object_address: entry.Object,
            });
        }
        return Ok(handles);
    }
    Err(Win32Error::from_code(sys::ERROR_INSUFFICIENT_BUFFER))
}

/// Kernel object type name (`Event`, `File`, `Process`, ...) for a handle in this process.
pub fn object_type_name(handle: sys::Handle) -> Win32Result<String> {
    query_leading_unicode_string(handle, sys::OBJECT_TYPE_INFORMATION_CLASS)
}

/// Kernel object name for a handle in this process; empty when the object is unnamed.
pub fn object_name(handle: sys::Handle) -> Win32Result<String> {
    query_leading_unicode_string(handle, sys::OBJECT_NAME_INFORMATION_CLASS)
}

fn query_leading_unicode_string(handle: sys::Handle, class: u32) -> Win32Result<String> {
    let mut size = 1024usize;
    for _ in 0..4 {
        let mut buffer = vec![0u8; size];
        let mut returned: u32 = 0;
        let status = unsafe {
            sys::ntdll::NtQueryObject(
                handle,
                class,
                buffer.as_mut_ptr() as *mut c_void,
                size as u32,
                &mut returned,
            )
        };
        if status == sys::STATUS_INFO_LENGTH_MISMATCH
            || status == sys::STATUS_BUFFER_TOO_SMALL
            || status == sys::STATUS_BUFFER_OVERFLOW
        {
            size = (returned as usize).max(size.saturating_mul(2));
            continue;
        }
        if status < 0 {
            return Err(Win32Error::from_ntstatus(status));
        }
        let text: sys::UNICODE_STRING =
            unsafe { core::ptr::read_unaligned(buffer.as_ptr() as *const sys::UNICODE_STRING) };
        if text.Buffer.is_null() || text.Length == 0 {
            return Ok(String::new());
        }
        let chars = text.Length as usize / 2;
        let slice = unsafe { core::slice::from_raw_parts(text.Buffer, chars) };
        return Ok(String::from_utf16_lossy(slice));
    }
    Err(Win32Error::from_code(sys::ERROR_INSUFFICIENT_BUFFER))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sys::{OwnedHandle, TRUE};

    #[test]
    fn current_process_has_sequence_and_parent() {
        let current = sys::current_process();
        let sequence = process_sequence_number(current).expect("sequence number");
        assert!(sequence > 0, "sequence number must be positive");
        let info = basic_process_information(current).expect("basic information");
        assert_eq!(info.UniqueProcessId, std::process::id() as usize);
        assert!(info.InheritedFromUniqueProcessId > 0);
        assert_ne!(info.InheritedFromUniqueProcessId as u32, std::process::id());
    }

    #[test]
    fn handle_table_contains_our_event() {
        let event = unsafe {
            sys::kernel32::CreateEventW(core::ptr::null(), TRUE, TRUE, core::ptr::null())
        };
        assert!(event.is_valid());
        let owned = OwnedHandle::adopt(event);

        let handles = system_handles().expect("handle table");
        assert!(!handles.is_empty());
        assert!(!handles.iter().any(|entry| entry.pid == 0));
        let me = std::process::id();
        let found = handles
            .iter()
            .find(|entry| entry.pid == me && entry.handle_value == event.raw() as usize)
            .expect("current process event handle must be listed");
        assert!(found.granted_access > 0);

        let type_name = object_type_name(owned.handle()).expect("type name");
        assert_eq!(type_name.to_ascii_lowercase(), "event");
    }

    #[test]
    fn unnamed_object_has_empty_name() {
        let event = unsafe {
            sys::kernel32::CreateEventW(core::ptr::null(), TRUE, TRUE, core::ptr::null())
        };
        let owned = OwnedHandle::adopt(event);
        assert_eq!(object_name(owned.handle()).expect("object name"), "");
    }
}