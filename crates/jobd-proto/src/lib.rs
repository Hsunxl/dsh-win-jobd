//! Frozen wire contract v1 for the Windows background-job sidecar.
//!
//! Invariants owned here:
//! - framing: `u32` little-endian byte length prefix + UTF-8 JSON-RPC 2.0 object,
//!   payload length capped by [`MAX_FRAME_BYTES`];
//! - protocol version is [`PROTO_VERSION`] and a mismatched hello is rejected;
//! - error codes in [`errors`] are part of the public contract.

pub mod errors;
pub mod frame;
pub mod rpc;
pub mod types;

pub use errors::ErrorCode;
pub use frame::{decode_frame, encode_frame, FrameError, MAX_FRAME_BYTES};
pub use rpc::{JsonRpcError, JsonRpcRequest, JsonRpcResponse, RequestId};
pub use types::*;

/// Wire protocol version negotiated by `hello`.
pub const PROTO_VERSION: u32 = 1;

/// Default byte cap for one job log when `start_job` omits it.
pub const DEFAULT_OUTPUT_BYTES_CAP: u64 = 512 * 1024 * 1024;
