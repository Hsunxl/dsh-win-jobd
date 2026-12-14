//! UUID v4 from CSPRNG bytes (job ids).

use crate::winrng;

/// Render 16 random bytes as a lowercase hyphenated UUID v4.
pub fn uuid_v4_from_bytes(bytes: [u8; 16]) -> String {
    let mut body = bytes;
    body[6] = (body[6] & 0x0f) | 0x40; // version 4
    body[8] = (body[8] & 0x3f) | 0x80; // RFC 4122 variant
    let hex = crate::hexcodec::to_hex_lower(&body);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

/// Draw a fresh UUID v4 from the CSPRNG.
pub fn new_uuid_v4() -> Result<String, winrng::RngError> {
    let mut bytes = [0u8; 16];
    winrng::fill_random(&mut bytes)?;
    Ok(uuid_v4_from_bytes(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uuid_sets_version_and_variant_bits() {
        let id = uuid_v4_from_bytes([0xff; 16]);
        assert_eq!(id.len(), 36);
        assert_eq!(&id[14..15], "4");
        assert!(matches!(&id[19..20], "8" | "9" | "a" | "b"));
        assert_eq!(id, id.to_ascii_lowercase());
    }

    #[test]
    fn uuid_is_unique_per_draw() {
        assert_ne!(new_uuid_v4().unwrap(), new_uuid_v4().unwrap());
    }
}
