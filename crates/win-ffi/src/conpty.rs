//! Pseudo console (ConPTY) wrapper.
//!
//! Contract R4: ConPTY jobs omit `CREATE_NEW_PROCESS_GROUP`, get `0x03` on stdin instead of a
//! console control event, and `ClosePseudoConsole` runs on a dedicated thread because it blocks.
//! This module only wraps the handles; the threading policy belongs to the caller.

use crate::errors::{Win32Error, Win32Result};
use crate::sys::{self, Handle, COORD};

/// `HPCON`: a pseudo console handle, closed with `ClosePseudoConsole` (never `CloseHandle`).
pub type HPCON = Handle;

/// Pseudo console dimensions in character cells.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConsoleSize {
    /// Columns.
    pub width: i16,
    /// Rows.
    pub height: i16,
}

impl ConsoleSize {
    /// New size.
    pub fn new(width: i16, height: i16) -> Self {
        Self { width, height }
    }

    /// `COORD` for the Win32 calls.
    pub fn coord(self) -> COORD {
        COORD {
            x: self.width,
            y: self.height,
        }
    }
}

/// An owned pseudo console.
#[derive(Debug)]
pub struct PseudoConsole {
    handle: HPCON,
}

impl PseudoConsole {
    /// Create a pseudo console over an input pipe (read side) and an output pipe (write side).
    pub fn create(
        input: Handle,
        output: Handle,
        size: ConsoleSize,
        flags: u32,
    ) -> Win32Result<Self> {
        let mut handle = Handle::NULL;
        let status = unsafe {
            sys::kernel32::CreatePseudoConsole(size.coord(), input, output, flags, &mut handle)
        };
        if status < 0 {
            return Err(Win32Error::from_code(status as u32));
        }
        if !handle.is_valid() {
            return Err(Win32Error::from_code(sys::ERROR_INVALID_HANDLE));
        }
        Ok(Self { handle })
    }

    /// Raw pseudo console handle (for `PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE`).
    pub fn handle(&self) -> HPCON {
        self.handle
    }

    /// Resize the console.
    pub fn resize(&self, size: ConsoleSize) -> Win32Result<()> {
        let status = unsafe { sys::kernel32::ResizePseudoConsole(self.handle, size.coord()) };
        if status < 0 {
            return Err(Win32Error::from_code(status as u32));
        }
        Ok(())
    }

    /// Close on the calling thread (blocking).
    pub fn close(self) {
        drop(self);
    }

    /// Give up the handle without closing it.
    pub fn into_raw(self) -> HPCON {
        let handle = self.handle;
        core::mem::forget(self);
        handle
    }
}

impl Drop for PseudoConsole {
    fn drop(&mut self) {
        if self.handle.is_valid() {
            unsafe {
                sys::kernel32::ClosePseudoConsole(self.handle);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sys::OwnedHandle;

    fn pipe() -> (OwnedHandle, OwnedHandle) {
        let mut read = Handle::NULL;
        let mut write = Handle::NULL;
        let ok = unsafe {
            sys::kernel32::CreatePipe(&mut read, &mut write, core::ptr::null(), 0)
        };
        assert_eq!(ok, sys::TRUE);
        (OwnedHandle::adopt(read), OwnedHandle::adopt(write))
    }

    #[test]
    fn create_resize_and_close_pseudo_console() {
        let (console_input, host_input) = pipe();
        let (host_output, console_output) = pipe();
        let console = PseudoConsole::create(
            console_input.handle(),
            console_output.handle(),
            ConsoleSize::new(80, 25),
            0,
        )
        .expect("pseudo console");
        assert!(console.handle().is_valid());
        console
            .resize(ConsoleSize::new(120, 30))
            .expect("resize");
        drop(host_input);
        drop(host_output);
        console.close();
    }
}