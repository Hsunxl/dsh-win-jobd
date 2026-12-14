import assert from 'node:assert/strict'
import test from 'node:test'
import {
  FRAME_ERROR,
  FrameError,
  MAX_FRAME_BYTES,
  PREFIX_BYTES,
  decodeFrame,
  decodeFrames,
  encodeFrame,
  encodeJsonFrame,
} from '../src/frame.mjs'

test('frame: one payload round-trips through the u32 little-endian prefix', () => {
  const payload = Buffer.from('{"jsonrpc":"2.0","id":1,"method":"hello"}', 'utf8')
  const framed = encodeFrame(payload)
  assert.equal(framed.length, PREFIX_BYTES + payload.length)
  assert.equal(framed.readUInt32LE(0), payload.length, 'prefix is the payload length in bytes')
  const decoded = decodeFrame(framed)
  assert.equal(decoded.status, 'complete')
  assert.deepEqual(decoded.payload, payload)
  assert.equal(decoded.rest.length, 0)
})

test('frame: prefix is little-endian, not big-endian', () => {
  const payload = Buffer.alloc(1, 0x41)
  const framed = encodeFrame(payload)
  assert.deepEqual([...framed.subarray(0, 4)], [1, 0, 0, 0])
})

test('frame: a JSON envelope round-trips as UTF-8 bytes', () => {
  const envelope = { jsonrpc: '2.0', id: 7, method: 'read_output', params: { job_id: 'bash-1', offset_bytes: 0 } }
  const framed = encodeJsonFrame(envelope)
  const decoded = decodeFrame(framed)
  assert.equal(decoded.status, 'complete')
  assert.deepEqual(JSON.parse(decoded.payload.toString('utf8')), envelope)
})

test('frame: non-ASCII payload length is measured in bytes, not characters', () => {
  const text = JSON.stringify({ text: '背景任务' + String.fromCodePoint(0x1f600) })
  const framed = encodeJsonFrame(JSON.parse(text))
  const bytes = Buffer.byteLength(text, 'utf8')
  assert.equal(framed.readUInt32LE(0), bytes)
  assert.ok(bytes > text.length, 'the string has fewer UTF-16 units than UTF-8 bytes')
})

test('frame: payloads at the 4 MiB cap are accepted', () => {
  const payload = Buffer.alloc(MAX_FRAME_BYTES, 0x7b)
  const framed = encodeFrame(payload)
  assert.equal(framed.readUInt32LE(0), MAX_FRAME_BYTES)
  const decoded = decodeFrame(framed)
  assert.equal(decoded.status, 'complete')
  assert.equal(decoded.payload.length, MAX_FRAME_BYTES)
})

test('frame: one byte past the 4 MiB cap is rejected on encode', () => {
  const oversized = Buffer.alloc(MAX_FRAME_BYTES + 1, 0x7b)
  assert.throws(() => encodeFrame(oversized), (error) => {
    assert.ok(error instanceof FrameError)
    assert.equal(error.kind, FRAME_ERROR.TOO_LARGE)
    return true
  })
})

test('frame: an oversized declared length is rejected before allocation', () => {
  const header = Buffer.alloc(PREFIX_BYTES)
  header.writeUInt32LE(MAX_FRAME_BYTES + 1, 0)
  const buffer = Buffer.concat([header, Buffer.alloc(8)])
  assert.throws(() => decodeFrame(buffer), (error) => {
    assert.ok(error instanceof FrameError)
    assert.equal(error.kind, FRAME_ERROR.TOO_LARGE)
    assert.equal(error.declared, MAX_FRAME_BYTES + 1)
    return true
  })
  assert.throws(() => decodeFrames(buffer), /frame too large/)
})

test('frame: a declared length of zero is rejected as empty', () => {
  const buffer = Buffer.alloc(PREFIX_BYTES)
  buffer.writeUInt32LE(0, 0)
  assert.throws(() => decodeFrame(buffer), (error) => {
    assert.equal(error.kind, FRAME_ERROR.EMPTY)
    return true
  })
})

test('frame: an empty payload is rejected on encode', () => {
  assert.throws(() => encodeFrame(Buffer.alloc(0)), (error) => {
    assert.equal(error.kind, FRAME_ERROR.EMPTY)
    return true
  })
})

test('frame: a partial frame reports the bytes still owed and keeps them', () => {
  const framed = encodeJsonFrame({ a: 1 })
  const partial = framed.subarray(0, framed.length - 2)
  const decoded = decodeFrame(partial)
  assert.equal(decoded.status, 'incomplete')
  assert.equal(decoded.payload, null)
  assert.equal(decoded.need, framed.length)
  assert.equal(decoded.rest.length, partial.length)
})

test('frame: a length prefix shorter than four bytes stays incomplete', () => {
  const decoded = decodeFrame(Buffer.from([1, 2]))
  assert.equal(decoded.status, 'incomplete')
  assert.equal(decoded.need, PREFIX_BYTES)
})

test('frame: several frames coalesced into one buffer all decode in order', () => {
  const wire = Buffer.concat([encodeJsonFrame({ id: 1 }), encodeJsonFrame({ id: 2 }), encodeJsonFrame({ id: 3 })])
  const drained = decodeFrames(wire)
  assert.equal(drained.payloads.length, 3)
  assert.deepEqual(drained.payloads.map(payload => JSON.parse(payload.toString('utf8')).id), [1, 2, 3])
  assert.equal(drained.rest.length, 0)
})

test('frame: a trailing partial frame is retained after a full one', () => {
  const second = encodeJsonFrame({ id: 2 })
  const wire = Buffer.concat([encodeJsonFrame({ id: 1 }), second.subarray(0, 3)])
  const drained = decodeFrames(wire)
  assert.equal(drained.payloads.length, 1)
  assert.equal(drained.rest.length, 3)
})
