/**
 * Bounded output ring mirroring one sidecar job's log.
 *
 * The `ctx.jobs` seam serves `read` and `readAt` synchronously while the log
 * bytes live in another process, so the registry keeps this bounded local
 * mirror: the pump appends decoded bytes at absolute offsets and both readers
 * consume them without touching each other's cursor. Offsets never move once
 * assigned, so eviction only advances `earliest`.
 * @module dsh-sidecar-adapter/ring
 */

/**
 * The UTF-8-safe tail of `text` no longer than `maxBytes`: the cut advances
 * past continuation bytes so surviving text never starts inside a code point.
 * @param {string} text - the oversized chunk text.
 * @param {number} maxBytes - positive byte budget for the surviving tail.
 * @returns {{ text: string, bytes: number }} the surviving tail and its byte length.
 */
function utf8Tail(text, maxBytes) {
  const raw = Buffer.from(text, 'utf8')
  let start = raw.length - maxBytes
  while (start < raw.length && (raw[start] & 0xc0) === 0x80) start += 1
  const tail = raw.subarray(start)
  return { text: tail.toString('utf8'), bytes: tail.length }
}

/** One bounded, offset-addressed byte ring. */
export class OutputRing {
  constructor() {
    /** Retained chunks in offset order. */
    this.chunks = []
    /** Sum of the retained chunks' byte lengths. */
    this.retainedBytes = 0
    /** Total UTF-8 bytes ever appended; the offset the next chunk starts at. */
    this.total = 0
    /** Offset of the oldest retained byte (equals {@link total} when nothing is retained). */
    this.earliest = 0
  }

  /**
   * Append one chunk and trim the head to `cap`.
   * @param {string} text - chunk text exactly as produced.
   * @param {{ cap: number, channel?: string, gapBefore?: true }} options - retention cap plus markers.
   * @returns {boolean} false when the chunk was empty and nothing changed.
   */
  append(text, options) {
    if (text.length === 0) return false
    const bytes = Buffer.byteLength(text, 'utf8')
    const chunk = { at: this.total, text, bytes }
    if (options.channel !== undefined) chunk.channel = options.channel
    if (options.gapBefore !== undefined) chunk.gapBefore = options.gapBefore
    this.chunks.push(chunk)
    this.total += bytes
    this.retainedBytes += bytes
    this.trim(options.cap)
    return true
  }

  /**
   * Drop retained head chunks until the ring fits `cap`; a single oversized
   * chunk keeps only its UTF-8-safe tail with a `gapBefore` marker.
   * @param {number} cap - retention cap in UTF-8 bytes.
   * @returns {void}
   */
  trim(cap) {
    while (this.retainedBytes > cap && this.chunks.length > 1) {
      const dropped = this.chunks.shift()
      if (dropped === undefined) break
      this.retainedBytes -= dropped.bytes
    }
    const single = this.chunks.length === 1 ? this.chunks[0] : undefined
    if (single !== undefined && single.bytes > cap) {
      const tail = utf8Tail(single.text, cap)
      single.at += single.bytes - tail.bytes
      single.text = tail.text
      single.bytes = tail.bytes
      single.gapBefore = true
      this.retainedBytes = tail.bytes
    }
    this.earliest = this.chunks[0]?.at ?? this.total
  }

  /**
   * Retained chunks overlapping `[from, total)` as fresh copies.
   * @param {number} from - absolute byte offset to read from.
   * @returns {{ chunks: Array<{at: number, text: string, channel?: string, gapBefore?: true}>, next: number, lossy: boolean }}
   */
  readFrom(from) {
    const chunks = []
    for (const chunk of this.chunks) {
      if (chunk.at + chunk.bytes <= from) continue
      const copy = { at: chunk.at, text: chunk.text }
      if (chunk.channel !== undefined) copy.channel = chunk.channel
      if (chunk.gapBefore !== undefined) copy.gapBefore = chunk.gapBefore
      chunks.push(copy)
    }
    return { chunks, next: this.total, lossy: from < this.earliest }
  }
}
