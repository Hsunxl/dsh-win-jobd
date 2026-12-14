//! Handshake token: generation, file parsing and constant-time verification.
//!
//! Contract §2: 32 CSPRNG bytes rendered as 64 lowercase hex characters, stored in
//! `sidecar.lock.json` as `token_hex`, and compared in constant time on `hello`.

use std::path::Path;

use crate::hexcodec::{constant_time_eq, is_token_hex, to_hex_lower};
use crate::winrng;

/// Token handling failure; every variant is a startup failure, never a silent downgrade.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenError {
    /// The CSPRNG was unavailable.
    Rng(String),
    /// The supplied token file did not contain a 64-hex token.
    Malformed(String),
    /// The token file could not be read.
    Io(String),
}

impl core::fmt::Display for TokenError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            TokenError::Rng(detail) => write!(f, "token rng: {detail}"),
            TokenError::Malformed(detail) => write!(f, "token file: {detail}"),
            TokenError::Io(detail) => write!(f, "token file io: {detail}"),
        }
    }
}

impl std::error::Error for TokenError {}

/// Draw a fresh 64-character token from the CSPRNG.
pub fn generate_token_hex() -> Result<String, TokenError> {
    let mut bytes = [0u8; 32];
    winrng::fill_random(&mut bytes).map_err(|error| TokenError::Rng(error.to_string()))?;
    Ok(to_hex_lower(&bytes))
}

/// Parse a token from file text: either a bare 64-hex line or a JSON object with `token_hex`.
///
/// Both shapes are accepted because the lock file is JSON while `--token-file` (tests) is
/// usually plain text; normalizing to lowercase keeps `constant_time_eq` a byte comparison.
pub fn parse_token_text(text: &str) -> Result<String, TokenError> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(TokenError::Malformed("empty token file".to_string()));
    }
    let candidate = if trimmed.starts_with('{') {
        let parsed: serde_json::Value = serde_json::from_str(trimmed)
            .map_err(|error| TokenError::Malformed(format!("invalid json: {error}")))?;
        parsed
            .get("token_hex")
            .and_then(|value| value.as_str())
            .ok_or_else(|| TokenError::Malformed("json has no token_hex string".to_string()))?
            .to_string()
    } else {
        trimmed.to_string()
    };
    let lowered = candidate.trim().to_ascii_lowercase();
    if !is_token_hex(&lowered) {
        return Err(TokenError::Malformed(
            "expected 64 hex characters (32 bytes)".to_string(),
        ));
    }
    Ok(lowered)
}

/// Read a token file, failing closed on any malformed content.
pub fn read_token_file(path: &Path) -> Result<String, TokenError> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| TokenError::Io(format!("{error}")))?;
    parse_token_text(&text)
}

/// Token source precedence: an explicit `--token-file`, otherwise a fresh CSPRNG token.
pub fn resolve_token(token_file: Option<&Path>) -> Result<String, TokenError> {
    match token_file {
        Some(path) => read_token_file(path),
        None => generate_token_hex(),
    }
}

/// Constant-time verification of a presented token against the expected one.
///
/// Shape is validated first (a 63-character token is rejected without hitting the comparison),
/// then the comparison itself is [`constant_time_eq`].
pub fn verify(expected: &str, presented: &str) -> bool {
    if !is_token_hex(presented) || !is_token_hex(expected) {
        return false;
    }
    constant_time_eq(expected, presented)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_tokens_are_64_hex_chars_and_unique() {
        let first = generate_token_hex().expect("CSPRNG available");
        let second = generate_token_hex().expect("CSPRNG available");
        assert!(is_token_hex(&first));
        assert_ne!(first, second);
        assert_eq!(first, first.to_ascii_lowercase());
    }

    #[test]
    fn parse_accepts_bare_hex_and_lock_json() {
        let hex = "ab".repeat(32);
        assert_eq!(parse_token_text(&hex).unwrap(), hex);
        assert_eq!(parse_token_text(&hex.to_ascii_uppercase()).unwrap(), hex);
        let json = format!("{{\"pid\":1,\"token_hex\":\"{hex}\"}}");
        assert_eq!(parse_token_text(&json).unwrap(), hex);
        assert!(parse_token_text("").is_err());
        assert!(parse_token_text("nope").is_err());
        assert!(parse_token_text("{\"pid\":1}").is_err());
    }

    #[test]
    fn verify_rejects_wrong_and_malformed_tokens() {
        let expected = "ab".repeat(32);
        assert!(verify(&expected, &expected));
        let mut tampered = expected.clone();
        tampered.replace_range(63..64, "c");
        assert!(!verify(&expected, &tampered));
        assert!(!verify(&expected, &expected[..63]));
    }
}
