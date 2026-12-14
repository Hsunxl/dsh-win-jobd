//! Hex, base64 and constant-time string comparison.
//!
//! Both encodings are hand-rolled so the crate keeps zero third-party dependencies beyond
//! `serde`: the sidecar ships as one binary built offline with the GNU toolchain.

const BASE64_TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Lowercase hex for `bytes` (`encode_frame` banners, tokens, codec tests).
pub fn to_hex_lower(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(DIGITS[(byte >> 4) as usize] as char);
        out.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    out
}

/// Decode hex; accepts upper and lower case and an optional `0x` prefix.
pub fn from_hex(text: &str) -> Option<Vec<u8>> {
    let trimmed = text.trim();
    let body = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    if body.is_empty() || body.len() % 2 != 0 {
        return None;
    }
    let raw = body.as_bytes();
    let mut out = Vec::with_capacity(raw.len() / 2);
    let mut index = 0;
    while index < raw.len() {
        let high = hex_digit(raw[index])?;
        let low = hex_digit(raw[index + 1])?;
        out.push((high << 4) | low);
        index += 2;
    }
    Some(out)
}

fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Standard padded base64, the `read_output.data_b64` encoding.
pub fn base64_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    let mut chunks = data.chunks_exact(3);
    for chunk in chunks.by_ref() {
        let packed = ((chunk[0] as u32) << 16) | ((chunk[1] as u32) << 8) | chunk[2] as u32;
        out.push(BASE64_TABLE[((packed >> 18) & 0x3f) as usize] as char);
        out.push(BASE64_TABLE[((packed >> 12) & 0x3f) as usize] as char);
        out.push(BASE64_TABLE[((packed >> 6) & 0x3f) as usize] as char);
        out.push(BASE64_TABLE[(packed & 0x3f) as usize] as char);
    }
    match chunks.remainder() {
        [only] => {
            let packed = (*only as u32) << 16;
            out.push(BASE64_TABLE[((packed >> 18) & 0x3f) as usize] as char);
            out.push(BASE64_TABLE[((packed >> 12) & 0x3f) as usize] as char);
            out.push('=');
            out.push('=');
        }
        [first, second] => {
            let packed = ((*first as u32) << 16) | ((*second as u32) << 8);
            out.push(BASE64_TABLE[((packed >> 18) & 0x3f) as usize] as char);
            out.push(BASE64_TABLE[((packed >> 12) & 0x3f) as usize] as char);
            out.push(BASE64_TABLE[((packed >> 6) & 0x3f) as usize] as char);
            out.push('=');
        }
        _ => {}
    }
    out
}

/// Constant-time string comparison for the handshake token (contract §2).
///
/// The length is compared first (that is public information: the token is always 64 hex
/// characters), then every byte is folded into one accumulator so the comparison time does not
/// depend on where the first difference is.
pub fn constant_time_eq(left: &str, right: &str) -> bool {
    let left = left.as_bytes();
    let right = right.as_bytes();
    let mut difference = (left.len() ^ right.len()) as u8;
    let length = left.len().min(right.len());
    for index in 0..length {
        difference |= left[index] ^ right[index];
    }
    // Fold the tail of the longer input so unequal lengths still scan their full prefix.
    let mut index = length;
    while index < left.len() {
        difference |= left[index];
        index += 1;
    }
    let mut index = length;
    while index < right.len() {
        difference |= right[index];
        index += 1;
    }
    difference == 0
}

/// True for exactly 64 hex characters (the `token_hex` shape of contract §2).
pub fn is_token_hex(text: &str) -> bool {
    text.len() == 64 && text.as_bytes().iter().all(|byte| hex_digit(*byte).is_some())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_roundtrips_and_accepts_upper_case() {
        assert_eq!(to_hex_lower(&[0x00, 0x0f, 0xa5, 0xff]), "000fa5ff");
        assert_eq!(from_hex("000FA5FF"), Some(vec![0x00, 0x0f, 0xa5, 0xff]));
        assert_eq!(from_hex("0x00ff"), Some(vec![0x00, 0xff]));
        assert_eq!(from_hex("abc"), None);
        assert_eq!(from_hex("zz"), None);
    }

    #[test]
    fn base64_matches_known_vectors() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
        assert_eq!(base64_encode(&[0xff, 0xfe, 0xfd]), "//79");
    }

    #[test]
    fn constant_time_compare_rejects_differing_tokens() {
        assert!(constant_time_eq("abcd", "abcd"));
        assert!(!constant_time_eq("abcd", "abce"));
        assert!(!constant_time_eq("abcd", "abcde"));
        assert!(!constant_time_eq("", "a"));
    }

    #[test]
    fn token_shape_is_64_hex_chars() {
        assert!(is_token_hex(&"a".repeat(64)));
        assert!(!is_token_hex(&"a".repeat(63)));
        assert!(!is_token_hex(&"g".repeat(64)));
    }
}
