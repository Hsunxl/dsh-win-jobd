//! Named pipes, overlapped I/O and file handles.
//!
//! Contract: the listener is `PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED` with
//! `FILE_FLAG_FIRST_PIPE_INSTANCE` on the primary instance, byte mode, `PIPE_REJECT_REMOTE_CLIENTS`,
//! and an owner+system-only DACL. Client handles are never inheritable.

use core::ffi::c_void;

use crate::errors::{Win32Error, Win32Result};
use crate::sys::{self, Handle, OwnedHandle};

/// Named-pipe creation options with contract defaults.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NamedPipeOptions {
    /// `PIPE_ACCESS_*` bits.
    pub access: u32,
    /// Add `FILE_FLAG_FIRST_PIPE_INSTANCE` (primary listener only).
    pub first_instance: bool,
    /// Add `FILE_FLAG_OVERLAPPED`.
    pub overlapped: bool,
    /// Add `PIPE_REJECT_REMOTE_CLIENTS`.
    pub reject_remote_clients: bool,
    /// Outbound buffer size; `0` uses the system default.
    pub out_buffer_size: u32,
    /// Inbound buffer size; `0` uses the system default.
    pub in_buffer_size: u32,
    /// Default client timeout; `0` means the default of 50 ms.
    pub default_timeout_ms: u32,
    /// Instance limit; `PIPE_UNLIMITED_INSTANCES` by default.
    pub max_instances: u32,
}

impl Default for NamedPipeOptions {
    fn default() -> Self {
        Self {
            access: sys::PIPE_ACCESS_DUPLEX,
            first_instance: false,
            overlapped: true,
            reject_remote_clients: true,
            out_buffer_size: 0,
            in_buffer_size: 0,
            default_timeout_ms: 0,
            max_instances: sys::PIPE_UNLIMITED_INSTANCES,
        }
    }
}

impl NamedPipeOptions {
    /// `dwOpenMode` for `CreateNamedPipeW`.
    pub fn open_mode(&self) -> u32 {
        let mut mode = self.access;
        if self.first_instance {
            mode |= sys::FILE_FLAG_FIRST_PIPE_INSTANCE;
        }
        if self.overlapped {
            mode |= sys::FILE_FLAG_OVERLAPPED;
        }
        mode
    }

    /// `dwPipeMode` for `CreateNamedPipeW`: byte type, byte read mode, blocking.
    pub fn pipe_mode(&self) -> u32 {
        let mut mode = sys::PIPE_TYPE_BYTE | sys::PIPE_READMODE_BYTE | sys::PIPE_WAIT;
        if self.reject_remote_clients {
            mode |= sys::PIPE_REJECT_REMOTE_CLIENTS;
        }
        mode
    }
}

/// Result of `ConnectNamedPipe`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectOutcome {
    /// A client connected during the call.
    Connected,
    /// Overlapped connect is in flight; wait for the completion port.
    Pending,
    /// A client had already connected before the call.
    AlreadyConnected,
}

/// Result of a read/write/overlapped operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoStatus {
    /// Operation finished; carries the byte count.
    Complete(usize),
    /// Overlapped operation is in flight.
    Pending,
    /// Peer closed the pipe / end of file; no bytes were transferred.
    Eof,
    /// The overlapped operation was cancelled.
    Aborted,
}

fn to_wide(value: &str) -> Vec<u16> {
    let mut units: Vec<u16> = value.encode_utf16().collect();
    units.push(0);
    units
}

/// Create one named-pipe instance.
pub fn create_named_pipe(
    name: &str,
    options: &NamedPipeOptions,
    security: Option<&sys::SECURITY_ATTRIBUTES>,
) -> Win32Result<OwnedHandle> {
    let wide = to_wide(name);
    let security_pointer = security.map_or(core::ptr::null(), |attributes| attributes);
    let handle = unsafe {
        sys::kernel32::CreateNamedPipeW(
            wide.as_ptr(),
            options.open_mode(),
            options.pipe_mode(),
            options.max_instances,
            options.out_buffer_size,
            options.in_buffer_size,
            options.default_timeout_ms,
            security_pointer,
        )
    };
    if !handle.is_valid() {
        return Err(Win32Error::last_error());
    }
    Ok(OwnedHandle::adopt(handle))
}

/// Connect a server-side instance to a client.
pub fn connect_named_pipe(
    pipe: Handle,
    overlapped: Option<&mut sys::OVERLAPPED>,
) -> Win32Result<ConnectOutcome> {
    let overlapped_pointer = overlapped.map_or(core::ptr::null_mut(), |value| value);
    let ok = unsafe { sys::kernel32::ConnectNamedPipe(pipe, overlapped_pointer) };
    if ok != sys::FALSE {
        return Ok(ConnectOutcome::Connected);
    }
    match Win32Error::last_error().code {
        sys::ERROR_IO_PENDING => Ok(ConnectOutcome::Pending),
        sys::ERROR_PIPE_CONNECTED => Ok(ConnectOutcome::AlreadyConnected),
        code => Err(Win32Error::from_code(code)),
    }
}

/// Disconnect the current client of a server-side instance.
pub fn disconnect_named_pipe(pipe: Handle) -> Win32Result<()> {
    let ok = unsafe { sys::kernel32::DisconnectNamedPipe(pipe) };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(())
}

/// Create or open a file, pipe or device with explicit flags.
pub fn create_file(
    path: &str,
    access: u32,
    share: u32,
    creation: u32,
    flags: u32,
    security: Option<&sys::SECURITY_ATTRIBUTES>,
) -> Win32Result<OwnedHandle> {
    let wide = to_wide(path);
    let security_pointer = security.map_or(core::ptr::null(), |attributes| attributes);
    let handle = unsafe {
        sys::kernel32::CreateFileW(
            wide.as_ptr(),
            access,
            share,
            security_pointer,
            creation,
            flags,
            Handle::NULL,
        )
    };
    if !handle.is_valid() {
        return Err(Win32Error::last_error());
    }
    Ok(OwnedHandle::adopt(handle))
}

/// Connect to a named pipe as a client.
///
/// Fails with `ERROR_PIPE_BUSY` when every instance is in use; callers retry with
/// `WaitNamedPipeW` or a short sleep.
pub fn connect_to_named_pipe(name: &str, overlapped: bool) -> Win32Result<OwnedHandle> {
    let flags = if overlapped {
        sys::FILE_FLAG_OVERLAPPED
    } else {
        0
    };
    create_file(
        name,
        sys::GENERIC_READ | sys::GENERIC_WRITE,
        0,
        sys::OPEN_EXISTING,
        flags,
        None,
    )
}

/// Read bytes, optionally overlapped.
pub fn read(
    handle: Handle,
    buffer: &mut [u8],
    overlapped: Option<&mut sys::OVERLAPPED>,
) -> Win32Result<IoStatus> {
    let overlapped_pointer = overlapped.map_or(core::ptr::null_mut(), |value| value);
    let mut transferred: u32 = 0;
    let ok = unsafe {
        sys::kernel32::ReadFile(
            handle,
            buffer.as_mut_ptr() as *mut c_void,
            buffer.len() as u32,
            &mut transferred,
            overlapped_pointer,
        )
    };
    if ok != sys::FALSE {
        return Ok(IoStatus::Complete(transferred as usize));
    }
    match Win32Error::last_error().code {
        sys::ERROR_IO_PENDING => Ok(IoStatus::Pending),
        sys::ERROR_BROKEN_PIPE | sys::ERROR_HANDLE_EOF | sys::ERROR_PIPE_NOT_CONNECTED | sys::ERROR_NO_DATA => {
            Ok(IoStatus::Eof)
        }
        code => Err(Win32Error::from_code(code)),
    }
}

/// Write bytes, optionally overlapped.
pub fn write(
    handle: Handle,
    buffer: &[u8],
    overlapped: Option<&mut sys::OVERLAPPED>,
) -> Win32Result<IoStatus> {
    let overlapped_pointer = overlapped.map_or(core::ptr::null_mut(), |value| value);
    let mut transferred: u32 = 0;
    let ok = unsafe {
        sys::kernel32::WriteFile(
            handle,
            buffer.as_ptr() as *const c_void,
            buffer.len() as u32,
            &mut transferred,
            overlapped_pointer,
        )
    };
    if ok != sys::FALSE {
        return Ok(IoStatus::Complete(transferred as usize));
    }
    match Win32Error::last_error().code {
        sys::ERROR_IO_PENDING => Ok(IoStatus::Pending),
        sys::ERROR_BROKEN_PIPE | sys::ERROR_NO_DATA | sys::ERROR_PIPE_NOT_CONNECTED => Ok(IoStatus::Eof),
        code => Err(Win32Error::from_code(code)),
    }
}

/// Collect the result of an overlapped operation.
pub fn get_overlapped_result(
    handle: Handle,
    overlapped: &mut sys::OVERLAPPED,
    wait: bool,
) -> Win32Result<IoStatus> {
    let mut transferred: u32 = 0;
    let ok = unsafe {
        sys::kernel32::GetOverlappedResult(
            handle,
            overlapped,
            &mut transferred,
            if wait { sys::TRUE } else { sys::FALSE },
        )
    };
    if ok != sys::FALSE {
        return Ok(IoStatus::Complete(transferred as usize));
    }
    match Win32Error::last_error().code {
        sys::ERROR_IO_INCOMPLETE => Ok(IoStatus::Pending),
        sys::ERROR_OPERATION_ABORTED => Ok(IoStatus::Aborted),
        sys::ERROR_BROKEN_PIPE | sys::ERROR_HANDLE_EOF | sys::ERROR_PIPE_NOT_CONNECTED => Ok(IoStatus::Eof),
        code => Err(Win32Error::from_code(code)),
    }
}

/// Cancel overlapped I/O on a handle (all operations when `overlapped` is `None`).
pub fn cancel_io(handle: Handle, overlapped: Option<&sys::OVERLAPPED>) -> Win32Result<()> {
    let pointer = overlapped.map_or(core::ptr::null(), |value| value);
    let ok = unsafe { sys::kernel32::CancelIoEx(handle, pointer) };
    if ok == sys::FALSE {
        let error = Win32Error::last_error();
        // The operation already finished: cancellation is a no-op, not a failure.
        if error.code != sys::ERROR_NOT_FOUND {
            return Err(error);
        }
    }
    Ok(())
}

/// Move a file pointer; `method` is `FILE_BEGIN`, `FILE_CURRENT` or `FILE_END`.
pub fn set_file_pointer(handle: Handle, distance: i64, method: u32) -> Win32Result<u64> {
    let mut new_position = sys::LARGE_INTEGER::new(0);
    let ok = unsafe {
        sys::kernel32::SetFilePointerEx(
            handle,
            sys::LARGE_INTEGER::new(distance),
            &mut new_position,
            method,
        )
    };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(new_position.value() as u64)
}

/// Create an anonymous pipe; both ends inherit when `inherit` is set.
pub fn create_pipe(buffer_size: u32, inherit: bool) -> Win32Result<(OwnedHandle, OwnedHandle)> {
    let attributes = sys::SECURITY_ATTRIBUTES::new(core::ptr::null_mut(), inherit);
    let mut read = Handle::NULL;
    let mut write = Handle::NULL;
    let ok = unsafe {
        sys::kernel32::CreatePipe(&mut read, &mut write, &attributes, buffer_size)
    };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok((OwnedHandle::adopt(read), OwnedHandle::adopt(write)))
}

/// Bytes a pipe already holds, without consuming them.
///
/// A synchronous pipe read blocks until the peer writes, so a caller that must not block has to peek
/// first. A broken pipe (the peer is gone) is an error, not "no data".
pub fn available(handle: Handle) -> Win32Result<u32> {
    let mut available: u32 = 0;
    let ok = unsafe {
        sys::kernel32::PeekNamedPipe(
            handle,
            core::ptr::null_mut(),
            0,
            core::ptr::null_mut(),
            &mut available,
            core::ptr::null_mut(),
        )
    };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(available)
}

/// A self-relative security descriptor built from SDDL.
pub struct SecurityDescriptor {
    raw: *mut c_void,
    length: u32,
}

impl SecurityDescriptor {
    /// Parse an SDDL string such as `D:P(A;;GA;;;OW)(A;;GA;;;SY)`.
    pub fn from_sddl(sddl: &str) -> Win32Result<Self> {
        let wide = to_wide(sddl);
        let mut raw: *mut c_void = core::ptr::null_mut();
        let mut length: u32 = 0;
        let ok = unsafe {
            sys::advapi32::ConvertStringSecurityDescriptorToSecurityDescriptorW(
                wide.as_ptr(),
                sys::SDDL_REVISION_1,
                &mut raw,
                &mut length,
            )
        };
        if ok == sys::FALSE {
            return Err(Win32Error::last_error());
        }
        Ok(Self { raw, length })
    }

    /// Raw self-relative descriptor.
    pub fn as_ptr(&self) -> *mut c_void {
        self.raw
    }

    /// Descriptor length in bytes.
    pub fn len(&self) -> u32 {
        self.length
    }

    /// True when the descriptor is empty (never for a parsed SDDL).
    pub fn is_empty(&self) -> bool {
        self.length == 0
    }

    /// `SECURITY_ATTRIBUTES` referring to this descriptor.
    pub fn attributes(&self, inherit: bool) -> sys::SECURITY_ATTRIBUTES {
        sys::SECURITY_ATTRIBUTES::new(self.raw, inherit)
    }
}

impl Drop for SecurityDescriptor {
    fn drop(&mut self) {
        if !self.raw.is_null() {
            unsafe {
                sys::kernel32::LocalFree(self.raw);
            }
        }
    }
}

impl core::fmt::Debug for SecurityDescriptor {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SecurityDescriptor")
            .field("length", &self.length)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn unique_pipe_name(tag: &str) -> String {
        let id = COUNTER.fetch_add(1, Ordering::SeqCst);
        format!(
            "\\\\.\\pipe\\win-ffi-{}-{}-{}",
            std::process::id(),
            tag,
            id
        )
    }

    fn connect_with_retry(name: &str, overlapped: bool) -> OwnedHandle {
        for _ in 0..200 {
            match connect_to_named_pipe(name, overlapped) {
                Ok(handle) => return handle,
                Err(error) if error.code == sys::ERROR_FILE_NOT_FOUND || error.code == sys::ERROR_PIPE_BUSY => {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(error) => panic!("connect failed: {error}"),
            }
        }
        panic!("client could not connect to {name}");
    }

    #[test]
    fn named_pipe_roundtrip_in_byte_mode() {
        let name = unique_pipe_name("roundtrip");
        let server_name = name.clone();
        let server = std::thread::spawn(move || {
            let options = NamedPipeOptions {
                first_instance: true,
                overlapped: false,
                ..NamedPipeOptions::default()
            };
            let pipe = create_named_pipe(&server_name, &options, None).expect("create pipe");
            let outcome = connect_named_pipe(pipe.handle(), None).expect("connect");
            assert!(matches!(
                outcome,
                ConnectOutcome::Connected | ConnectOutcome::AlreadyConnected
            ));
            let mut buffer = [0u8; 4];
            assert_eq!(
                read(pipe.handle(), &mut buffer, None).expect("server read"),
                IoStatus::Complete(4)
            );
            assert_eq!(&buffer, b"ping");
            assert_eq!(
                write(pipe.handle(), b"pong", None).expect("server write"),
                IoStatus::Complete(4)
            );
        });

        let client = connect_with_retry(&name, false);
        assert_eq!(
            write(client.handle(), b"ping", None).expect("client write"),
            IoStatus::Complete(4)
        );
        let mut buffer = [0u8; 4];
        assert_eq!(
            read(client.handle(), &mut buffer, None).expect("client read"),
            IoStatus::Complete(4)
        );
        assert_eq!(&buffer, b"pong");
        server.join().expect("server thread");
    }

    #[test]
    fn overlapped_file_roundtrip() {
        let path = std::env::temp_dir().join(format!("win-ffi-pipe-{}.bin", std::process::id()));
        let handle = create_file(
            path.to_str().expect("path"),
            sys::GENERIC_READ | sys::GENERIC_WRITE,
            0,
            sys::CREATE_ALWAYS,
            sys::FILE_FLAG_OVERLAPPED,
            None,
        )
        .expect("create");

        let mut write_overlapped = sys::OVERLAPPED::new();
        match write(handle.handle(), b"overlapped", Some(&mut write_overlapped)).expect("write") {
            IoStatus::Complete(bytes) => assert_eq!(bytes, 10),
            IoStatus::Pending => {
                assert_eq!(
                    get_overlapped_result(handle.handle(), &mut write_overlapped, true).expect("write result"),
                    IoStatus::Complete(10)
                );
            }
            other => panic!("unexpected write status: {other:?}"),
        }

        assert_eq!(set_file_pointer(handle.handle(), 0, sys::FILE_BEGIN).expect("seek"), 0);
        let mut buffer = [0u8; 10];
        let mut read_overlapped = sys::OVERLAPPED::new();
        match read(handle.handle(), &mut buffer, Some(&mut read_overlapped)).expect("read") {
            IoStatus::Complete(bytes) => assert_eq!(bytes, 10),
            IoStatus::Pending => {
                assert_eq!(
                    get_overlapped_result(handle.handle(), &mut read_overlapped, true).expect("read result"),
                    IoStatus::Complete(10)
                );
            }
            other => panic!("unexpected read status: {other:?}"),
        }
        assert_eq!(&buffer, b"overlapped");

        drop(handle);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn owner_and_system_sddl_is_accepted() {
        let name = unique_pipe_name("sddl");
        let descriptor = SecurityDescriptor::from_sddl("D:P(A;;GA;;;OW)(A;;GA;;;SY)").expect("sddl");
        assert!(descriptor.len() > 0);
        let attributes = descriptor.attributes(false);
        let options = NamedPipeOptions {
            first_instance: true,
            ..NamedPipeOptions::default()
        };
        let pipe = create_named_pipe(&name, &options, Some(&attributes));
        if let Err(error) = &pipe {
            panic!("create pipe with SDDL failed: {error}");
        }
        drop(pipe);
    }

    #[test]
    fn anonymous_pipe_is_byte_identical() {
        let (read_end, write_end) = create_pipe(0, false).expect("pipe");
        assert_eq!(
            write(write_end.handle(), b"abc", None).expect("write"),
            IoStatus::Complete(3)
        );
        let mut buffer = [0u8; 3];
        assert_eq!(
            read(read_end.handle(), &mut buffer, None).expect("read"),
            IoStatus::Complete(3)
        );
        assert_eq!(&buffer, b"abc");
        drop(write_end);
        assert_eq!(
            read(read_end.handle(), &mut buffer, None).expect("eof"),
            IoStatus::Eof
        );
    }
}
