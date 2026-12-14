//! `u32` LE length-prefixed JSON frames over a byte-mode pipe.

use std::fmt;

/// Maximum accepted payload length, in bytes, for one frame.
pub const MAX_FRAME_BYTES: u32 = 4 * 1024 * 1024;

/// Rejection reasons for the framing layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameError {
    /// Declared length exceeds [`MAX_FRAME_BYTES`].
    TooLarge(u32),
    /// Buffer did not contain a full frame yet.
    Incomplete { have: usize, need: usize },
    /// Declared length was zero.
    Empty,
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FrameError::TooLarge(n) => write!(f, "frame too large: {n} bytes"),
            FrameError::Incomplete { have, need } => write!(f, "incomplete frame: have {have} of {need}"),
            FrameError::Empty => f.write_str("empty frame"),
        }
    }
}

impl std::error::Error for FrameError {}

/// Wrap one payload in a length prefix.
pub fn encode_frame(payload: &[u8]) -> Result<Vec<u8>, FrameError> {
    if payload.is_empty() {
        return Err(FrameError::Empty);
    }
    if payload.len() > MAX_FRAME_BYTES as usize {
        return Err(FrameError::TooLarge(payload.len() as u32));
    }
    let mut out = Vec::with_capacity(4 + payload.len());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(payload);
    Ok(out)
}

/// Split the first complete frame off `buf`, draining those bytes on success.
pub fn decode_frame(buf: &mut Vec<u8>) -> Result<Option<Vec<u8>>, FrameError> {
    if buf.len() < 4 {
        return Ok(None);
    }
    let declared = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
    if declared == 0 {
        return Err(FrameError::Empty);
    }
    if declared > MAX_FRAME_BYTES {
        return Err(FrameError::TooLarge(declared));
    }
    let need = 4 + declared as usize;
    if buf.len() < need {
        return Err(FrameError::Incomplete { have: buf.len(), need });
    }
    let payload = buf[4..need].to_vec();
    buf.drain(..need);
    Ok(Some(payload))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_single_frame() {
        let payload = br#"{"jsonrpc":"2.0","id":1,"method":"hello"}"#;
        let mut wire = encode_frame(payload).expect("encode");
        let got = decode_frame(&mut wire).expect("decode").expect("frame");
        assert_eq!(got, payload);
        assert!(wire.is_empty());
    }

    #[test]
    fn partial_frame_reports_incomplete_and_keeps_bytes() {
        let payload = b"{\"a\":1}";
        let wire = encode_frame(payload).expect("encode");
        let mut buf = wire[..5].to_vec();
        assert!(matches!(decode_frame(&mut buf), Err(FrameError::Incomplete { .. })));
        assert_eq!(buf.len(), 5);
    }

    #[test]
    fn oversized_length_is_rejected_before_allocation() {
        let mut buf = (MAX_FRAME_BYTES + 1).to_le_bytes().to_vec();
        buf.extend_from_slice(&[0u8; 8]);
        assert!(matches!(decode_frame(&mut buf), Err(FrameError::TooLarge(_))));
    }

    #[test]
    fn empty_payload_is_rejected() {
        assert_eq!(encode_frame(&[]), Err(FrameError::Empty));
    }
}
