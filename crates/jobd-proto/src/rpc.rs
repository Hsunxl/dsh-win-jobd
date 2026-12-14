//! JSON-RPC 2.0 envelope used by every frame.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::errors::ErrorCode;

/// Request identifier echoed back by the sidecar.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RequestId {
    /// Numeric id.
    Num(u64),
    /// String id, accepted for JSON-RPC compliance.
    Str(String),
}

/// One inbound call.
#[derive(Debug, Clone, Deserialize)]
pub struct JsonRpcRequest {
    /// Literal `"2.0"`.
    pub jsonrpc: String,
    /// Caller-chosen id, echoed in the response.
    pub id: Option<RequestId>,
    /// Method name, one of [`crate::types::methods`].
    pub method: String,
    /// Method parameters; shape is method-specific.
    #[serde(default)]
    pub params: Option<Value>,
}

/// Structured error body.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcError {
    /// Numeric code from [`ErrorCode::code`].
    pub code: i32,
    /// Stable symbolic name from [`ErrorCode::name`].
    pub message: String,
    /// Optional structured detail.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub data: Option<Value>,
}

impl JsonRpcError {
    /// Build an error from a contract code plus human-free detail.
    pub fn new(code: ErrorCode, data: Option<Value>) -> Self {
        Self { code: code.code(), message: code.name().to_string(), data }
    }

    /// Build an error with an explicit message, preserving the contract code.
    pub fn with_message(code: ErrorCode, message: impl Into<String>, data: Option<Value>) -> Self {
        Self { code: code.code(), message: message.into(), data }
    }
}

/// One outbound reply: exactly one of `result` / `error` is present.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    /// Literal `"2.0"`.
    pub jsonrpc: String,
    /// Echoed request id; `null` when the request could not be parsed.
    pub id: Option<RequestId>,
    /// Success payload.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub result: Option<Value>,
    /// Failure payload.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub error: Option<JsonRpcError>,
}

impl JsonRpcResponse {
    /// Success reply.
    pub fn ok(id: Option<RequestId>, result: Value) -> Self {
        Self { jsonrpc: "2.0".to_string(), id, result: Some(result), error: None }
    }

    /// Failure reply.
    pub fn err(id: Option<RequestId>, error: JsonRpcError) -> Self {
        Self { jsonrpc: "2.0".to_string(), id, result: None, error: Some(error) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_parses_numbers_and_strings() {
        let a: JsonRpcRequest = serde_json::from_str(r#"{"jsonrpc":"2.0","id":7,"method":"hello","params":null}"#).unwrap();
        assert_eq!(a.id, Some(RequestId::Num(7)));
        let b: JsonRpcRequest = serde_json::from_str(r#"{"jsonrpc":"2.0","id":"x","method":"hello"}"#).unwrap();
        assert_eq!(b.id, Some(RequestId::Str("x".into())));
    }

    #[test]
    fn response_serializes_only_one_side() {
        let ok = JsonRpcResponse::ok(Some(RequestId::Num(1)), serde_json::json!({"a":1}));
        let text = serde_json::to_string(&ok).unwrap();
        assert!(text.contains("\"result\""));
        assert!(!text.contains("\"error\""));
        let bad = JsonRpcResponse::err(None, JsonRpcError::new(crate::ErrorCode::ParseError, None));
        let text = serde_json::to_string(&bad).unwrap();
        assert!(text.contains("\"error\""));
        assert!(!text.contains("\"result\""));
    }
}
