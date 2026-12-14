//! One error type for every broker entry point.

use std::fmt;

use sidecar_proto::ErrorCode;

/// Failure of an atomic spawn, a log sink, or the broker worker loop.
#[derive(Debug)]
pub enum BrokerError {
    /// A Win32 call failed; `code` is `GetLastError` (or an `NTSTATUS` mapped by `win-ffi`).
    Win32(win_ffi::Win32Error),
    /// Local I/O failed: log file, thread plumbing.
    Io(std::io::Error),
    /// The wire line was not valid JSON for the broker request shape.
    Json(serde_json::Error),
    /// The request is structurally wrong: empty command, forbidden flag, dead stdio handles.
    InvalidRequest(String),
    /// The request names an operation that belongs to a later wave.
    Unsupported(String),
}

impl BrokerError {
    /// Wire code the sidecar should report for this failure.
    ///
    /// Advisory: the caller adds context (`LogSink` file failures surface as `ERR_SPAWN_FAILED`
    /// here but the registry may refine them).
    pub fn code(&self) -> ErrorCode {
        match self {
            BrokerError::InvalidRequest(_) => ErrorCode::InvalidRequest,
            BrokerError::Unsupported(_) => ErrorCode::NotImplemented,
            BrokerError::Json(_) => ErrorCode::ParseError,
            BrokerError::Win32(_) | BrokerError::Io(_) => ErrorCode::SpawnFailed,
        }
    }

    /// Raw Win32 code when the failure came from the kernel.
    pub fn win32_code(&self) -> Option<u32> {
        match self {
            BrokerError::Win32(error) => Some(error.code()),
            _ => None,
        }
    }

    /// True when the failure is the caller's fault, not the machine's.
    pub fn is_invalid_request(&self) -> bool {
        matches!(self, BrokerError::InvalidRequest(_))
    }
}

impl fmt::Display for BrokerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BrokerError::Win32(error) => write!(formatter, "win32: {error}"),
            BrokerError::Io(error) => write!(formatter, "io: {error}"),
            BrokerError::Json(error) => write!(formatter, "json: {error}"),
            BrokerError::InvalidRequest(message) => write!(formatter, "invalid request: {message}"),
            BrokerError::Unsupported(message) => write!(formatter, "unsupported: {message}"),
        }
    }
}

impl std::error::Error for BrokerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            BrokerError::Win32(error) => Some(error),
            BrokerError::Io(error) => Some(error),
            BrokerError::Json(error) => Some(error),
            BrokerError::InvalidRequest(_) | BrokerError::Unsupported(_) => None,
        }
    }
}

impl From<win_ffi::Win32Error> for BrokerError {
    fn from(error: win_ffi::Win32Error) -> Self {
        BrokerError::Win32(error)
    }
}

impl From<std::io::Error> for BrokerError {
    fn from(error: std::io::Error) -> Self {
        BrokerError::Io(error)
    }
}

impl From<serde_json::Error> for BrokerError {
    fn from(error: serde_json::Error) -> Self {
        BrokerError::Json(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_codes_are_the_contract_codes() {
        let invalid = BrokerError::InvalidRequest("missing command".to_string());
        assert_eq!(invalid.code(), ErrorCode::InvalidRequest);
        assert_eq!(invalid.code().code(), -32600);
        assert!(invalid.is_invalid_request());
        assert_eq!(invalid.win32_code(), None);

        let win32 = BrokerError::Win32(win_ffi::Win32Error::from_code(87));
        assert_eq!(win32.code(), ErrorCode::SpawnFailed);
        assert_eq!(win32.win32_code(), Some(87));
        assert!(!win32.is_invalid_request());
    }

    #[test]
    fn messages_name_the_layer_that_failed() {
        let io = BrokerError::from(std::io::Error::from(std::io::ErrorKind::NotFound));
        assert!(io.to_string().starts_with("io: "), "{io}");
        let unsupported = BrokerError::Unsupported("later wave".to_string());
        assert_eq!(unsupported.code(), ErrorCode::NotImplemented);
    }
}
