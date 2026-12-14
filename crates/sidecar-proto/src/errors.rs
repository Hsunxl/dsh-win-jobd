//! Stable JSON-RPC error codes (v1 contract).

use serde::{Deserialize, Serialize};

/// JSON-RPC 2.0 reserved plus sidecar-specific error codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ErrorCode {
    /// Malformed JSON payload.
    ParseError,
    /// Envelope is JSON but not a valid JSON-RPC request.
    InvalidRequest,
    /// Unknown method name for this protocol version.
    MethodNotFound,
    /// `hello` was not completed on this connection.
    Unauthenticated,
    /// `proto_version` is not supported.
    UnsupportedProto,
    /// No job with that id (or not owned by the calling session).
    JobNotFound,
    /// The job is not in a state that allows the request.
    InvalidState,
    /// The job hit its output byte cap.
    OutputQuotaExceeded,
    /// Process creation or Job assignment failed.
    SpawnFailed,
    /// Named pipe operation failed.
    PipeFailed,
    /// Registry persistence failed.
    DbError,
    /// `expected_fencing_token` did not match the stored token.
    StaleFencingToken,
    /// A `cwd_norm` prefix is quarantined by an `uncertain` job.
    CwdQuarantined,
    /// The optional lock diagnosis backend is unavailable.
    LockDiagnosisUnsupported,
    /// Implemented but intentionally deferred to a later wave.
    NotImplemented,
}

impl ErrorCode {
    /// Numeric wire code for this variant.
    pub fn code(self) -> i32 {
        match self {
            ErrorCode::ParseError => -32700,
            ErrorCode::InvalidRequest => -32600,
            ErrorCode::MethodNotFound => -32601,
            ErrorCode::Unauthenticated => -32001,
            ErrorCode::UnsupportedProto => -32002,
            ErrorCode::JobNotFound => -32003,
            ErrorCode::InvalidState => -32004,
            ErrorCode::OutputQuotaExceeded => -32005,
            ErrorCode::SpawnFailed => -32006,
            ErrorCode::PipeFailed => -32007,
            ErrorCode::DbError => -32008,
            ErrorCode::StaleFencingToken => -32009,
            ErrorCode::CwdQuarantined => -32010,
            ErrorCode::LockDiagnosisUnsupported => -32011,
            ErrorCode::NotImplemented => -32012,
        }
    }

    /// Stable symbolic name, also used as the JSON-RPC `message`.
    pub fn name(self) -> &'static str {
        match self {
            ErrorCode::ParseError => "ERR_PARSE",
            ErrorCode::InvalidRequest => "ERR_INVALID_REQUEST",
            ErrorCode::MethodNotFound => "ERR_METHOD_NOT_FOUND",
            ErrorCode::Unauthenticated => "ERR_UNAUTHENTICATED",
            ErrorCode::UnsupportedProto => "ERR_UNSUPPORTED_PROTO",
            ErrorCode::JobNotFound => "ERR_JOB_NOT_FOUND",
            ErrorCode::InvalidState => "ERR_INVALID_STATE",
            ErrorCode::OutputQuotaExceeded => "ERR_OUTPUT_QUOTA",
            ErrorCode::SpawnFailed => "ERR_SPAWN_FAILED",
            ErrorCode::PipeFailed => "ERR_PIPE_FAILED",
            ErrorCode::DbError => "ERR_DB",
            ErrorCode::StaleFencingToken => "ERR_STALE_FENCING_TOKEN",
            ErrorCode::CwdQuarantined => "ERR_CWD_QUARANTINED",
            ErrorCode::LockDiagnosisUnsupported => "ERR_LOCK_DIAGNOSIS_UNSUPPORTED",
            ErrorCode::NotImplemented => "ERR_NOT_IMPLEMENTED",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ErrorCode;

    #[test]
    fn codes_are_stable() {
        assert_eq!(ErrorCode::StaleFencingToken.code(), -32009);
        assert_eq!(ErrorCode::CwdQuarantined.code(), -32010);
        assert_eq!(ErrorCode::StaleFencingToken.name(), "ERR_STALE_FENCING_TOKEN");
    }
}
