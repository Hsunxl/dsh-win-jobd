/**
 * Frame layer: `u32` little-endian byte length prefix + one UTF-8 JSON payload.
 *
 * The wire contract mirrors `crates/sidecar-proto/src/frame.rs` byte for byte:
 * an empty payload is rejected, a declared length above {@link MAX_FRAME_BYTES}
 * is rejected *before* any buffer is allocated, and a short buffer reports how
 * many bytes the stream still owes. Nothing here touches a socket, so the
 * decoder can be exercised with plain byte arrays.
 * @module dsh-sidecar-adapter/frame
 */

/** Maximum accepted payload length in bytes for one frame; the crate's cap. */
export const MAX_FRAME_BYTES = 4 * 1024 * 1024

/** Size of the little-endian length prefix. */
export const PREFIX_BYTES = 4

/** Stable frame rejection kinds, matching the crate's `FrameError` variants. */
export const FRAME_ERROR = Object.freeze({
  TOO_LARGE: 'FRAME_TOO_LARGE',
  INCOMPLETE: 'FRAME_INCOMPLETE',
  EMPTY: 'FRAME_EMPTY',
})

/** Framing failure carrying one {@link FRAME_ERROR} kind. */
export class FrameError extends Error {
  /**
   * @param {string} kind - one {@link FRAME_ERROR} value.
   * @param {string} message - human-readable detail.
   * @param {object} [detail] - structured facts recorded on the error.
   */
  constructor(kind, message, detail = {}) {
    super(message)
    this.name = 'FrameError'
    this.kind = kind
    Object.assign(this, detail)
  }
}

/**
 * Wrap one payload in its length prefix.
 * @param {Uint8Array} payload - UTF-8 JSON bytes; must be non-empty.
 * @returns {Buffer} the framed bytes.
 * @throws {FrameError} `FRAME_EMPTY` or `FRAME_TOO_LARGE`.
 */
export function encodeFrame(payload) {
  const bytes = Buffer.isBuffer(payload) ? payload : Buffer.from(payload)
  if (bytes.length === 0) {
    throw new FrameError(FRAME_ERROR.EMPTY, 'empty frame')
  }
  if (bytes.length > MAX_FRAME_BYTES) {
    throw new FrameError(FRAME_ERROR.TOO_LARGE, `frame too large: ${bytes.length} bytes`, { declared: bytes.length })
  }
  const out = Buffer.allocUnsafe(PREFIX_BYTES + bytes.length)
  out.writeUInt32LE(bytes.length, 0)
  bytes.copy(out, PREFIX_BYTES)
  return out
}

/**
 * Encode one JSON-serialisable value as a framed UTF-8 payload.
 * @param {unknown} value - the JSON-RPC envelope.
 * @returns {Buffer} the framed bytes.
 */
export function encodeJsonFrame(value) {
  return encodeFrame(Buffer.from(JSON.stringify(value), 'utf8'))
}

/**
 * Split the first complete frame off `buffer`.
 *
 * `status:` `complete` carries the payload and the remaining bytes;
 * `incomplete` carries the untouched buffer plus the total length still owed,
 * so a caller can wait without copying. A rejected declared length throws
 * instead of buffering, which is the crate's allocation guard.
 * @param {Uint8Array} buffer - bytes accumulated from the transport.
 * @returns {{ status: 'complete'|'incomplete', payload: Buffer|null, rest: Buffer, need: number }}
 * @throws {FrameError} `FRAME_EMPTY` or `FRAME_TOO_LARGE`.
 */
export function decodeFrame(buffer) {
  const bytes = Buffer.isBuffer(buffer) ? buffer : Buffer.from(buffer)
  if (bytes.length < PREFIX_BYTES) {
    return { status: 'incomplete', payload: null, rest: bytes, need: PREFIX_BYTES }
  }
  const declared = bytes.readUInt32LE(0)
  if (declared === 0) {
    throw new FrameError(FRAME_ERROR.EMPTY, 'empty frame')
  }
  if (declared > MAX_FRAME_BYTES) {
    throw new FrameError(FRAME_ERROR.TOO_LARGE, `frame too large: ${declared} bytes`, { declared })
  }
  const need = PREFIX_BYTES + declared
  if (bytes.length < need) {
    return { status: 'incomplete', payload: null, rest: bytes, need }
  }
  return { status: 'complete', payload: bytes.subarray(PREFIX_BYTES, need), rest: bytes.subarray(need), need }
}

/**
 * Drain every complete frame from `buffer`.
 * @param {Uint8Array} buffer - bytes accumulated from the transport.
 * @returns {{ payloads: Buffer[], rest: Buffer }} published payloads and the trailing partial bytes.
 * @throws {FrameError} on a rejected declared length.
 */
export function decodeFrames(buffer) {
  let rest = Buffer.isBuffer(buffer) ? buffer : Buffer.from(buffer)
  const payloads = []
  for (;;) {
    const frame = decodeFrame(rest)
    if (frame.status === 'incomplete') return { payloads, rest: frame.rest }
    payloads.push(frame.payload)
    rest = frame.rest
  }
}
