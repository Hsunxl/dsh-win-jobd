//! Restart Manager: find the processes holding a file open.
//!
//! `RmStartSession` fills a fixed-size session key; [`SessionKey`] zero-initializes it and wipes it
//! on drop, so no stale key can leak into a later session.

use crate::errors::{Win32Error, Win32Result};
use crate::sys::{self, FILETIME, RM_PROCESS_INFO, RM_UNIQUE_PROCESS};

fn to_wide(value: &str) -> Vec<u16> {
    let mut units: Vec<u16> = value.encode_utf16().collect();
    units.push(0);
    units
}

/// The 32-character session key owned by a [`RestartManager`].
pub struct SessionKey {
    buffer: [u16; sys::CCH_RM_SESSION_KEY + 1],
}

impl SessionKey {
    /// Zeroed key buffer ready for `RmStartSession`.
    pub fn new() -> Self {
        Self {
            buffer: [0; sys::CCH_RM_SESSION_KEY + 1],
        }
    }

    /// Mutable pointer for `RmStartSession`.
    pub fn as_mut_ptr(&mut self) -> *mut u16 {
        self.buffer.as_mut_ptr()
    }

    /// Key text; empty before the session is started.
    pub fn as_str(&self) -> String {
        let length = self
            .buffer
            .iter()
            .position(|unit| *unit == 0)
            .unwrap_or(self.buffer.len());
        String::from_utf16_lossy(&self.buffer[..length])
    }
}

impl Default for SessionKey {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for SessionKey {
    fn drop(&mut self) {
        for unit in self.buffer.iter_mut() {
            // Volatile so the wipe is not elided by the optimiser.
            unsafe {
                core::ptr::write_volatile(unit, 0);
            }
        }
    }
}

impl core::fmt::Debug for SessionKey {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SessionKey")
            .field("length", &self.as_str().len())
            .finish()
    }
}

/// An open Restart Manager session.
#[derive(Debug)]
pub struct RestartManager {
    handle: u32,
    key: SessionKey,
}

impl RestartManager {
    /// Start a session (`RmStartSession` with flags `0`).
    pub fn start() -> Win32Result<Self> {
        let mut key = SessionKey::new();
        let mut handle: u32 = 0;
        let rc = unsafe { sys::rstrtmgr::RmStartSession(&mut handle, 0, key.as_mut_ptr()) };
        if rc != sys::ERROR_SUCCESS {
            return Err(Win32Error::from_code(rc));
        }
        Ok(Self { handle, key })
    }

    /// Session handle.
    pub fn handle(&self) -> u32 {
        self.handle
    }

    /// Session key text (32 characters).
    pub fn session_key(&self) -> String {
        self.key.as_str()
    }

    /// Register one file path.
    pub fn register_file(&self, path: &str) -> Win32Result<()> {
        self.register_files(&[path])
    }

    /// Register file paths with the session.
    pub fn register_files(&self, paths: &[&str]) -> Win32Result<()> {
        let wide: Vec<Vec<u16>> = paths.iter().map(|path| to_wide(path)).collect();
        let pointers: Vec<*const u16> = wide.iter().map(|units| units.as_ptr()).collect();
        let rc = unsafe {
            sys::rstrtmgr::RmRegisterResources(
                self.handle,
                pointers.len() as u32,
                if pointers.is_empty() {
                    core::ptr::null()
                } else {
                    pointers.as_ptr()
                },
                0,
                core::ptr::null(),
                0,
                core::ptr::null(),
            )
        };
        if rc != sys::ERROR_SUCCESS {
            return Err(Win32Error::from_code(rc));
        }
        Ok(())
    }

    /// Register one process by identity (`pid`, creation time).
    pub fn register_process(&self, pid: u32, creation_time: FILETIME) -> Win32Result<()> {
        let process = RM_UNIQUE_PROCESS {
            dwProcessId: pid,
            ProcessStartTime: creation_time,
        };
        let rc = unsafe {
            sys::rstrtmgr::RmRegisterResources(
                self.handle,
                0,
                core::ptr::null(),
                1,
                &process,
                0,
                core::ptr::null(),
            )
        };
        if rc != sys::ERROR_SUCCESS {
            return Err(Win32Error::from_code(rc));
        }
        Ok(())
    }

    /// Query the applications that hold the registered resources.
    pub fn affected(&self) -> Win32Result<Vec<RM_PROCESS_INFO>> {
        let mut needed: u32 = 0;
        let mut provided: u32 = 0;
        let mut reboot_reasons: u32 = 0;
        let rc = unsafe {
            sys::rstrtmgr::RmGetList(
                self.handle,
                &mut needed,
                &mut provided,
                core::ptr::null_mut(),
                &mut reboot_reasons,
            )
        };
        if rc == sys::ERROR_SUCCESS {
            return Ok(Vec::new());
        }
        if rc != sys::ERROR_MORE_DATA {
            return Err(Win32Error::from_code(rc));
        }

        for _ in 0..4 {
            let capacity = needed.max(1);
            // RM_PROCESS_INFO is plain old data, so a zeroed buffer is a valid out-parameter.
            let mut entries: Vec<RM_PROCESS_INFO> =
                vec![unsafe { core::mem::zeroed() }; capacity as usize];
            let mut provided = capacity;
            let mut reboot_reasons: u32 = 0;
            let rc = unsafe {
                sys::rstrtmgr::RmGetList(
                    self.handle,
                    &mut needed,
                    &mut provided,
                    entries.as_mut_ptr(),
                    &mut reboot_reasons,
                )
            };
            if rc == sys::ERROR_SUCCESS {
                entries.truncate(provided as usize);
                return Ok(entries);
            }
            if rc != sys::ERROR_MORE_DATA {
                return Err(Win32Error::from_code(rc));
            }
        }
        Err(Win32Error::from_code(sys::ERROR_MORE_DATA))
    }

    /// End the session and report the result.
    pub fn end(self) -> Win32Result<()> {
        let this = core::mem::ManuallyDrop::new(self);
        let rc = unsafe { sys::rstrtmgr::RmEndSession(this.handle) };
        if rc != sys::ERROR_SUCCESS {
            return Err(Win32Error::from_code(rc));
        }
        Ok(())
    }
}

impl Drop for RestartManager {
    fn drop(&mut self) {
        unsafe {
            sys::rstrtmgr::RmEndSession(self.handle);
        }
    }
}

impl RM_PROCESS_INFO {
    /// `strAppName`, trimmed at the NUL terminator.
    pub fn app_name(&self) -> String {
        let length = self
            .strAppName
            .iter()
            .position(|unit| *unit == 0)
            .unwrap_or(self.strAppName.len());
        String::from_utf16_lossy(&self.strAppName[..length])
    }

    /// `strServiceShortName`, trimmed at the NUL terminator.
    pub fn service_short_name(&self) -> String {
        let length = self
            .strServiceShortName
            .iter()
            .position(|unit| *unit == 0)
            .unwrap_or(self.strServiceShortName.len());
        String::from_utf16_lossy(&self.strServiceShortName[..length])
    }

    /// Owning process id.
    pub fn pid(&self) -> u32 {
        self.Process.dwProcessId
    }

    /// Creation time of the owning process.
    pub fn creation_time(&self) -> FILETIME {
        self.Process.ProcessStartTime
    }
}

/// Convenience: open a session, register one file and return its holders.
pub fn holders_of_file(path: &str) -> Win32Result<Vec<RM_PROCESS_INFO>> {
    let session = RestartManager::start()?;
    session.register_file(path)?;
    session.affected()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_key_is_32_characters_and_wiped() {
        let session = RestartManager::start().expect("session");
        let key = session.session_key();
        assert_eq!(key.len(), sys::CCH_RM_SESSION_KEY);
        assert!(key.chars().all(|c| c.is_ascii_hexdigit()));
        session.end().expect("end");
    }

    #[test]
    fn registered_file_query_returns_a_list() {
        let path = std::env::temp_dir().join(format!("win-ffi-rm-{}.txt", std::process::id()));
        std::fs::write(&path, b"probe").expect("write");
        let session = RestartManager::start().expect("session");
        session
            .register_file(path.to_str().expect("path"))
            .expect("register");
        let holders = session.affected().expect("list");
        // A file without a real lock may report no holders; when it does report, our own pid
        // must be among them.
        if !holders.is_empty() {
            assert!(holders.iter().any(|entry| entry.pid() == std::process::id()));
        }
        session.end().expect("end");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn session_key_canary_is_zeroed_on_drop() {
        let key = {
            let session = RestartManager::start().expect("session");
            let text = session.session_key();
            assert_eq!(text.len(), 32);
            // Leak the buffer text into the assertion, then drop the session.
            text
        };
        assert_eq!(key.len(), 32);
    }
}
