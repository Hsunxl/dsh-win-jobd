import assert from 'node:assert/strict'
import test from 'node:test'
import { OutputRing } from '../src/ring.mjs'

const CAP = 1024 * 1024

/** Append one chunk at the default cap. */
function append(ring, text, cap = CAP) {
  return ring.append(text, { cap })
}

test('ring: readAt at zero returns every chunk and the resume offset is the total', () => {
  const ring = new OutputRing()
  append(ring, 'first\n')
  append(ring, 'second\n')
  append(ring, 'third\n')
  const read = ring.readFrom(0)
  assert.deepEqual(read.chunks.map(chunk => chunk.text), ['first\n', 'second\n', 'third\n'])
  assert.equal(read.next, ring.total)
  assert.equal(read.next, Buffer.byteLength('first\nsecond\nthird\n'))
  assert.equal(read.lossy, false)
})

test('ring: chunk offsets are absolute and adjacency-checked', () => {
  const ring = new OutputRing()
  append(ring, 'abc')
  append(ring, 'de')
  const [first, second] = ring.readFrom(0).chunks
  assert.equal(first.at, 0)
  assert.equal(second.at, 3)
  assert.equal(first.at + Buffer.byteLength(first.text), second.at)
})

test('ring: readAt from the current total returns nothing and keeps the offset', () => {
  const ring = new OutputRing()
  append(ring, 'abc')
  const read = ring.readFrom(ring.total)
  assert.deepEqual(read.chunks, [])
  assert.equal(read.next, 3)
  assert.equal(read.lossy, false)
})

test('ring: readAt inside a retained chunk returns that whole chunk', () => {
  const ring = new OutputRing()
  append(ring, 'aaaa')
  append(ring, 'bbbb')
  const inside = ring.readFrom(2)
  assert.equal(inside.chunks.length, 2, 'offset 2 falls inside the first chunk, so both overlap')
  assert.equal(inside.chunks[0].at, 0)
  assert.ok(inside.chunks[0].at <= 2, 'the chunk may start before the requested offset')
  assert.equal(inside.next, 8)
  const afterFirst = ring.readFrom(4)
  assert.deepEqual(afterFirst.chunks.map(chunk => chunk.text), ['bbbb'], 'a chunk that ends at the offset is skipped')
  assert.equal(afterFirst.next, 8)
})

test('ring: readAt advances offsets across several calls without consuming', () => {
  const ring = new OutputRing()
  append(ring, 'one')
  const first = ring.readFrom(0)
  append(ring, 'two')
  const afterHead = ring.readFrom(first.next)
  assert.equal(first.next, 3)
  assert.deepEqual(afterHead.chunks.map(chunk => chunk.text), ['two'])
  assert.equal(afterHead.next, 6)
  const again = ring.readFrom(first.next)
  assert.deepEqual(again.chunks.map(chunk => chunk.text), ['two'], 'a second read at the same offset is idempotent')
  assert.equal(again.next, 6)
})

test('ring: offets advance by UTF-8 bytes, not characters', () => {
  const ring = new OutputRing()
  append(ring, '背景')
  append(ring, 'task')
  assert.equal(ring.total, 6 + 4)
  const read = ring.readFrom(6)
  assert.deepEqual(read.chunks.map(chunk => chunk.text), ['task'])
})

test('ring: eviction keeps absolute offsets and reports a lossy read', () => {
  const ring = new OutputRing()
  append(ring, 'a'.repeat(10), 10)
  append(ring, 'b'.repeat(10), 10)
  append(ring, 'c'.repeat(10), 10)
  assert.equal(ring.total, 30)
  assert.ok(ring.earliest > 0, 'the head was evicted to stay inside the cap')
  assert.ok(ring.retainedBytes <= 10)
  const lossy = ring.readFrom(0)
  assert.equal(lossy.lossy, true)
  assert.equal(lossy.next, 30)
  assert.ok(lossy.chunks.length >= 1)
  const retained = ring.readFrom(ring.earliest)
  assert.equal(retained.lossy, false, 'reading at the retained head is not lossy')
})

test('ring: a single oversized chunk keeps a UTF-8-safe tail with a gap marker', () => {
  const ring = new OutputRing()
  append(ring, 'x'.repeat(20), 5)
  assert.equal(ring.total, 20)
  const read = ring.readFrom(0)
  assert.equal(read.lossy, true)
  assert.equal(read.chunks.length, 1)
  assert.equal(read.chunks[0].gapBefore, true)
  assert.ok(Buffer.byteLength(read.chunks[0].text) <= 5)
  assert.equal(read.chunks[0].at, 15, 'the surviving tail keeps its absolute offset')
  assert.equal(ring.total, 20, 'trimming never rewrites the total')
})

test('ring: an empty append is a no-op', () => {
  const ring = new OutputRing()
  assert.equal(ring.append('', { cap: CAP }), false)
  assert.equal(ring.total, 0)
  assert.equal(ring.earliest, 0)
})

test('ring: channels and gap markers survive a read as copies', () => {
  const ring = new OutputRing()
  ring.append('out', { cap: CAP, channel: 'stdout' })
  ring.append('err', { cap: CAP, channel: 'stderr', gapBefore: true })
  const read = ring.readFrom(0)
  assert.equal(read.chunks[0].channel, 'stdout')
  assert.equal(read.chunks[1].channel, 'stderr')
  assert.equal(read.chunks[1].gapBefore, true)
  read.chunks[0].text = 'mutated'
  assert.equal(ring.readFrom(0).chunks[0].text, 'out', 'reads hand out copies, not live state')
})