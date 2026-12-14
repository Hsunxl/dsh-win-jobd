//! Token helpers used for `user_hash`.

use core::ffi::c_void;

use crate::errors::{Win32Error, Win32Result};
use crate::sys::{self, Handle, OwnedHandle};

/// SID string (`S-1-5-...`) of the current process token's user.
pub fn current_user_sid_string() -> Win32Result<String> {
    user_sid_string(sys::current_process())
}

/// SID string of the user that owns `process`'s token.
pub fn user_sid_string(process: Handle) -> Win32Result<String> {
    let mut token = Handle::NULL;
    let ok = unsafe {
        sys::advapi32::OpenProcessToken(process, sys::TOKEN_QUERY, &mut token)
    };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    let token = OwnedHandle::adopt(token);

    let mut needed: u32 = 0;
    unsafe {
        sys::advapi32::GetTokenInformation(
            token.handle(),
            sys::TOKEN_USER_CLASS,
            core::ptr::null_mut(),
            0,
            &mut needed,
        );
    }
    if needed == 0 {
        return Err(Win32Error::last_error());
    }

    let mut buffer = vec![0u8; needed as usize];
    let mut returned: u32 = 0;
    let ok = unsafe {
        sys::advapi32::GetTokenInformation(
            token.handle(),
            sys::TOKEN_USER_CLASS,
            buffer.as_mut_ptr() as *mut c_void,
            needed,
            &mut returned,
        )
    };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }

    // TOKEN_USER starts with SID_AND_ATTRIBUTES whose first member is the PSID; the buffer is
    // byte-aligned, so read the pointer unaligned.
    let sid = unsafe { core::ptr::read_unaligned(buffer.as_ptr() as *const *mut c_void) };
    if sid.is_null() {
        return Err(Win32Error::from_code(sys::ERROR_INVALID_HANDLE));
    }

    let mut string_sid: *mut u16 = core::ptr::null_mut();
    let ok = unsafe { sys::advapi32::ConvertSidToStringSidW(sid, &mut string_sid) };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    if string_sid.is_null() {
        return Err(Win32Error::from_code(sys::ERROR_INVALID_HANDLE));
    }

    let mut length = 0usize;
    while unsafe { *string_sid.add(length) } != 0 {
        length += 1;
    }
    let text = unsafe {
        let slice = core::slice::from_raw_parts(string_sid, length);
        let owned = String::from_utf16_lossy(slice);
        sys::kernel32::LocalFree(string_sid as *mut c_void);
        owned
    };
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn current_user_sid_has_sddl_shape() {
        let sid = current_user_sid_string().expect("sid");
        assert!(sid.starts_with("S-1-5-"), "unexpected sid: {sid}");
        assert!(sid.len() > 6);
    }
}