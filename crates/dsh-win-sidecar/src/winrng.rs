//! CSPRNG bytes from `bcrypt.dll`.
//!
//! Contract §2 requires the handshake token to be 32 CSPRNG bytes. `win-ffi` (wave 0) exposes no
//! RNG entry and sibling crates are frozen for this wave, so the one import this unit needs lives
//! here: a binding, not a wrapper around any frozen interface.

use core::ffi::c_void;

/// `BCRYPT_USE_SYSTEM_PREFERRED_RNG`: let the OS pick the algorithm; no handle to close.
const BCRYPT_USE_SYSTEM_PREFERRED_RNG: u32 = 0x0000_0002;

#[link(name = "bcrypt", kind = "raw-dylib")]
extern "system" {
    fn BCryptGenRandom(
        h_algorithm: *mut c_void,
        buffer: *mut u8,
        length: u32,
        flags: u32,
    ) -> i32;
}

/// Why a CSPRNG draw failed. The token is never derived from a weaker source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RngError {
    /// Raw `NTSTATUS` returned by `BCryptGenRandom`.
    pub status: i32,
}

impl core::fmt::Display for RngError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "BCryptGenRandom failed with NTSTATUS 0x{:08X}", self.status)
    }
}

impl std::error::Error for RngError {}

/// Fill `buffer` from the system preferred CSPRNG.
pub fn fill_random(buffer: &mut [u8]) -> Result<(), RngError> {
    if buffer.is_empty() {
        return Ok(());
    }
    let status = unsafe {
        BCryptGenRandom(
            core::ptr::null_mut(),
            buffer.as_mut_ptr(),
            buffer.len() as u32,
            BCRYPT_USE_SYSTEM_PREFERRED_RNG,
        )
    };
    if status < 0 {
        return Err(RngError { status });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn random_bytes_are_not_all_zero_and_differ_between_draws() {
        let mut first = [0u8; 32];
        let mut second = [0u8; 32];
        fill_random(&mut first).expect("CSPRNG available");
        fill_random(&mut second).expect("CSPRNG available");
        assert!(first.iter().any(|byte| *byte != 0));
        assert_ne!(first, second);
    }
}
