//! Win32 error values shared by every wrapper in this crate.

use core::fmt;

use crate::sys;

/// `ERROR_SUCCESS`; also returned by APIs that report success as a `DWORD`.
pub const ERROR_SUCCESS: u32 = 0;

/// A Win32 error code captured from `GetLastError`, an `NTSTATUS`, or a Win32 API that
/// returns an error code directly.
///
/// The value is the raw `u32` code; use [`Win32Error::message`] to render the system text.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Win32Error {
    /// Raw error code (`ERROR_*`, `NTSTATUS` mapped through `RtlNtStatusToDosError`, or an
    /// `HRESULT` from the ConPTY APIs).
    pub code: u32,
}

impl Win32Error {
    /// Wrap a raw code without consulting the thread error slot.
    pub const fn from_code(code: u32) -> Self {
        Self { code }
    }

    /// Capture `GetLastError()` for the current thread.
    pub fn last_error() -> Self {
        Self { code: unsafe { sys::kernel32::GetLastError() } }
    }

    /// Translate a negative `NTSTATUS` into its Win32 equivalent; success statuses map to 0.
    pub fn from_ntstatus(status: i32) -> Self {
        if status >= 0 {
            Self { code: ERROR_SUCCESS }
        } else {
            Self { code: unsafe { sys::ntdll::RtlNtStatusToDosError(status) } }
        }
    }

    /// Raw numeric code.
    pub const fn code(self) -> u32 {
        self.code
    }

    /// True when the code equals `code`.
    pub const fn is(self, code: u32) -> bool {
        self.code == code
    }

    /// Human readable message from `FormatMessageW`, with the `Win32 error N` fallback.
    ///
    /// Localised system text is returned when the OS has a message for the code; the fallback
    /// keeps diagnostics stable for codes without a message (some NTSTATUS mappings).
    pub fn message(self) -> String {
        const FORMAT_MESSAGE_FROM_SYSTEM: u32 = 0x0000_1000;
        const FORMAT_MESSAGE_IGNORE_INSERTS: u32 = 0x0000_0200;
        const FORMAT_MESSAGE_ALLOCATE_BUFFER: u32 = 0x0000_0100;

        let flags = FORMAT_MESSAGE_FROM_SYSTEM | FORMAT_MESSAGE_IGNORE_INSERTS | FORMAT_MESSAGE_ALLOCATE_BUFFER;
        let mut buffer: *mut u16 = core::ptr::null_mut();
        let written = unsafe {
            sys::kernel32::FormatMessageW(
                flags,
                core::ptr::null(),
                self.code,
                0,
                &mut buffer as *mut *mut u16 as *mut u16,
                0,
                core::ptr::null_mut(),
            )
        };
        if written == 0 || buffer.is_null() {
            return format!("Win32 error {} (no system message)", self.code);
        }
        let text = unsafe {
            let slice = core::slice::from_raw_parts(buffer, written as usize);
            let owned = String::from_utf16_lossy(slice);
            sys::kernel32::LocalFree(buffer as *mut core::ffi::c_void);
            owned
        };
        text.trim_end_matches(['\r', '\n', ' ']).to_string()
    }
}

impl fmt::Display for Win32Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} (0x{:X}): {}", self.code, self.code, self.message())
    }
}

impl fmt::Debug for Win32Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Win32Error({}): {}", self.code, self.message())
    }
}

impl std::error::Error for Win32Error {}

/// Convenience alias for the crate's fallible Win32 wrappers.
pub type Win32Result<T> = Result<T, Win32Error>;

/// Capture the current thread's last error.
pub fn last_error() -> Win32Error {
    Win32Error::last_error()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_falls_back_for_unknown_codes() {
        let err = Win32Error::from_code(0xFFFF_FFF0);
        assert!(err.message().contains("Win32 error"), "{}", err.message());
        assert_eq!(err.code(), 0xFFFF_FFF0);
    }

    #[test]
    fn last_error_is_readable() {
        // A failing API leaves a code behind; GetLastError itself always succeeds.
        unsafe {
            let bogus = sys::kernel32::OpenProcess(0, 0, 0);
            assert!(!bogus.is_valid());
        }
        let err = last_error();
        assert_ne!(err.code(), 0);
        assert!(!err.message().is_empty());
    }

    #[test]
    fn ntstatus_maps_to_win32_code() {
        // STATUS_ACCESS_DENIED -> ERROR_ACCESS_DENIED (5).
        let err = Win32Error::from_ntstatus(0xC000_0022u32 as i32);
        assert_eq!(err.code(), 5);
    }
}