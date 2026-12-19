/**
 * Framed JSON-RPC 2.0 over a Windows named pipe, with the v1 `hello`
 * handshake and bounded reconnect.
 *
 * The transport owns three invariants: exactly one in-flight id per request,
 * `hello` before any other method on a fresh connection, and a rejected
 * pending call (never a hang) when the pipe dies. Sockets are injected through
 * `options.connect`, so unit tests drive the framing and the handshake with an
 * in-memory duplex instead of a real pipe.
 * @module dsh-win-jobd/transport
 */

import { connect as netConnect } from 'node:net'
import { decodeFrames, encodeJsonFrame } from './frame.mjs'
import { ContractError, METHODS, assertHelloParams, assertHelloResult, isResponse, parseMessage, requestEnvelope } from './rpc.mjs'
import { PIPE_FAILED, SidecarRpcError, rpcErrorFrom } from './errors.mjs'

/** Default per-call timeout in milliseconds. */
export const DEFAULT_REQUEST_TIMEOUT_MS = 30_000

/** Default handshake timeout in milliseconds. */
export const DEFAULT_HELLO_TIMEOUT_MS = 10_000

/** Default reconnect policy; four attempts spans roughly one process start. */
export const DEFAULT_RECONNECT = Object.freeze({ attempts: 4, baseMs: 25, maxMs: 1_000, factor: 2 })

/** Transport states a caller can observe. */
export const TRANSPORT_STATE = Object.freeze({
  IDLE: 'idle',
  CONNECTING: 'connecting',
  READY: 'ready',
  CLOSED: 'closed',
})

/**
 * One request/reply pipe session.
 *
 * `token` may be a string or an async provider, because the hello secret is
 * read from the sidecar lock file and may not exist until the sidecar starts.
 */
export class PipeTransport {
  /** @type {string} one of {@link TRANSPORT_STATE}. */
  state = TRANSPORT_STATE.IDLE
  /** Connections opened so far; reconnect tests assert on this. */
  connectCount = 0
  /** Successful handshakes so far. */
  helloCount = 0
  #socket = null
  #buffer = Buffer.alloc(0)
  #pending = new Map()
  #nextId = 1
  #helloResult = null
  #closeRequested = false
  #options

  /**
   * @param {object} options - transport configuration.
   * @param {string} options.pipePath - full pipe path, normally from {@link resolveSidecarCoordinates}.
   * @param {string|(() => string|Promise<string>)} options.token - hello secret or a provider for it.
   * @param {string} [options.clientName] - diagnostic client name sent in `hello`.
   * @param {(path: string) => import('node:stream').Duplex} [options.connect] - socket factory; tests inject a duplex.
   * @param {number} [options.requestTimeoutMs] - per-call bound.
   * @param {number} [options.helloTimeoutMs] - handshake bound.
   * @param {{ attempts: number, baseMs: number, maxMs: number, factor: number }} [options.reconnect] - reconnect policy.
   * @param {(message: string) => void} [options.log] - diagnostic sink, silent by default.
   * @param {(ms: number) => Promise<void>} [options.sleep] - backoff sleeper; tests inject an instant one.
   */
  constructor(options) {
    if (typeof options?.pipePath !== 'string' || options.pipePath.length === 0) {
      throw new TypeError('PipeTransport: pipePath must be a non-empty string')
    }
    this.#options = {
      pipePath: options.pipePath,
      token: options.token,
      clientName: options.clientName ?? 'dsh-win-jobd',
      connect: options.connect ?? (path => netConnect({ path })),
      requestTimeoutMs: options.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS,
      helloTimeoutMs: options.helloTimeoutMs ?? DEFAULT_HELLO_TIMEOUT_MS,
      reconnect: { ...DEFAULT_RECONNECT, ...options.reconnect },
      log: options.log ?? (() => {}),
      sleep: options.sleep ?? (ms => new Promise(resolve => setTimeout(resolve, ms))),
    }
  }

  /** Path this transport dials. */
  get pipePath() {
    return this.#options.pipePath
  }

  /** Validated `hello` result, or `null` before the first handshake. */
  get helloResult() {
    return this.#helloResult
  }

  /** Whether the session is handshaken and usable without a new dial. */
  get ready() {
    return this.state === TRANSPORT_STATE.READY && this.#socket !== null && !this.#socket.destroyed
  }

  /**
   * Send one request and await its reply.
   * @param {string} method - one {@link METHODS} value.
   * @param {unknown} [params] - method parameters.
   * @param {{ timeoutMs?: number }} [options] - per-call overrides.
   * @returns {Promise<any>} the `result` member.
   * @throws {SidecarRpcError} on a wire error, a dead pipe, or a timeout.
   */
  async call(method, params, options = {}) {
    await this.#ensureReady()
    return this.#send(method, params, options.timeoutMs ?? this.#options.requestTimeoutMs)
  }

  /**
   * Perform the `hello` handshake on the current connection.
   * @returns {Promise<{ proto_version: number, pid: number, user_hash: string }>} the validated result.
   */
  async hello() {
    const token = await this.#resolveToken()
    const params = assertHelloParams({
      token,
      client_name: this.#options.clientName,
      proto_version: this.#options.protoVersion ?? 1,
    })
    const result = await this.#send(METHODS.HELLO, params, this.#options.helloTimeoutMs)
    this.#helloResult = assertHelloResult(result)
    this.helloCount += 1
    return this.#helloResult
  }

  /** Close the session and reject anything still in flight. */
  async close() {
    this.#closeRequested = true
    this.state = TRANSPORT_STATE.CLOSED
    const socket = this.#socket
    this.#socket = null
    this.#helloResult = null
    this.#failAll(new SidecarRpcError(PIPE_FAILED, 'transport closed'))
    if (socket === null) return
    await new Promise(resolve => {
      socket.once('close', resolve)
      socket.destroy()
      resolve()
    })
  }

  /** Dial with the reconnect policy, then handshake when the connection is fresh. */
  async #ensureReady() {
    if (this.#closeRequested) {
      throw new SidecarRpcError(PIPE_FAILED, 'transport closed')
    }
    if (this.ready) {
      if (this.#helloResult !== null) return
      await this.hello()
      return
    }
    const { attempts, baseMs, maxMs, factor } = this.#options.reconnect
    let lastFailure = null
    for (let attempt = 0; attempt < Math.max(1, attempts); attempt += 1) {
      try {
        await this.#open()
        await this.hello()
        return
      } catch (failure) {
        lastFailure = failure
        this.#teardown()
        // A refused handshake is a contract answer, not a transient outage:
        // retrying it only multiplies the same refusal.
        if (failure instanceof SidecarRpcError && (failure.wireCode === -32001 || failure.wireCode === -32002)) {
          throw failure
        }
        // A malformed local handshake is a configuration mistake; report it once.
        if (failure instanceof ContractError) throw failure
        if (attempt + 1 >= Math.max(1, attempts)) break
        const delay = Math.min(maxMs, baseMs * Math.pow(factor, attempt))
        this.#options.log(`sidecar transport: dial attempt ${attempt + 1} failed (${String(failure)}); retrying in ${delay}ms`)
        await this.#options.sleep(delay)
      }
    }
    throw lastFailure instanceof SidecarRpcError
      ? lastFailure
      : new SidecarRpcError(PIPE_FAILED, `cannot reach sidecar pipe ${this.#options.pipePath}: ${String(lastFailure)}`)
  }

  /** Open one socket and wire its framing. */
  async #open() {
    this.state = TRANSPORT_STATE.CONNECTING
    this.#buffer = Buffer.alloc(0)
    this.connectCount += 1
    const socket = this.#options.connect(this.#options.pipePath)
    this.#socket = socket
    socket.on('data', chunk => this.#onData(chunk))
    socket.on('error', error => this.#onFailure(error))
    socket.on('close', () => this.#onFailure(new Error('sidecar pipe closed')))
    await new Promise((resolve, reject) => {
      const onConnect = () => {
        cleanup()
        resolve()
      }
      const onError = error => {
        cleanup()
        reject(error)
      }
      const cleanup = () => {
        socket.off('connect', onConnect)
        socket.off('error', onError)
      }
      socket.once('connect', onConnect)
      socket.once('error', onError)
      if (typeof socket.connecting === 'boolean' && socket.connecting === false) {
        cleanup()
        resolve()
      }
    })
    this.state = TRANSPORT_STATE.READY
  }

  /** Resolve the hello secret from a literal or a provider. */
  async #resolveToken() {
    const token = this.#options.token
    if (typeof token === 'function') return await token()
    if (typeof token !== 'string') {
      throw new SidecarRpcError(PIPE_FAILED, 'no sidecar hello token was resolved (set DSH_JOBD_TOKEN or the sidecar lock file)')
    }
    return token
  }

  /** Write one request envelope and await its matching reply. */
  async #send(method, params, timeoutMs) {
    const socket = this.#socket
    if (socket === null || socket.destroyed) {
      throw new SidecarRpcError(PIPE_FAILED, `sidecar pipe is not connected (method ${method})`)
    }
    const id = this.#nextId
    this.#nextId += 1
    const framed = encodeJsonFrame(requestEnvelope(id, method, params))
    return await new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.#pending.delete(id)
        reject(new SidecarRpcError(PIPE_FAILED, `sidecar call ${method} timed out after ${timeoutMs}ms`))
      }, timeoutMs)
      // Stay referenced: a pending call is a live reason to keep the process alive. An unref'd
      // timer lets Node exit mid-call, so the caller never observes either the reply or the
      // timeout and a stop request can be silently abandoned.
      this.#pending.set(id, { resolve, reject, timer, method })
      socket.write(framed, error => {
        if (!error) return
        const entry = this.#pending.get(id)
        if (entry === undefined) return
        this.#pending.delete(id)
        clearTimeout(entry.timer)
        entry.reject(new SidecarRpcError(PIPE_FAILED, `sidecar write failed for ${method}: ${String(error)}`))
      })
    })
  }

  /** Append bytes and dispatch every complete frame. */
  #onData(chunk) {
    this.#buffer = this.#buffer.length === 0 ? Buffer.from(chunk) : Buffer.concat([this.#buffer, chunk])
    let drained
    try {
      drained = decodeFrames(this.#buffer)
    } catch (error) {
      this.#failAll(new SidecarRpcError(PIPE_FAILED, `sidecar framing failed: ${String(error)}`))
      this.#teardown()
      return
    }
    this.#buffer = drained.rest
    for (const payload of drained.payloads) this.#dispatch(payload)
  }

  /** Settle the pending call one reply names. */
  #dispatch(payload) {
    let message
    try {
      message = parseMessage(payload)
    } catch (error) {
      this.#options.log(`sidecar transport: unparsable frame dropped: ${String(error)}`)
      return
    }
    if (!isResponse(message)) {
      this.#options.log('sidecar transport: inbound server request dropped (v1 is request/response only)')
      return
    }
    const entry = this.#pending.get(message.id)
    if (entry === undefined) {
      this.#options.log(`sidecar transport: reply for unknown id ${String(message.id)} dropped`)
      return
    }
    this.#pending.delete(message.id)
    clearTimeout(entry.timer)
    if (message.error !== undefined && message.error !== null) {
      entry.reject(rpcErrorFrom(message.error, entry.method))
      return
    }
    entry.resolve(message.result)
  }

  /** Contain one socket failure: reject in-flight calls, then drop the session. */
  #onFailure(error) {
    if (this.state === TRANSPORT_STATE.CLOSED) return
    const message = error instanceof Error ? error.message : String(error)
    this.#options.log(`sidecar transport: pipe failure: ${message}`)
    this.#failAll(new SidecarRpcError(PIPE_FAILED, `sidecar pipe failure: ${message}`))
    this.#teardown()
  }

  /** Reject every in-flight call with one error. */
  #failAll(error) {
    const pending = [...this.#pending.values()]
    this.#pending.clear()
    for (const entry of pending) {
      clearTimeout(entry.timer)
      entry.reject(error)
    }
  }

  /** Drop the connection without closing the transport. */
  #teardown() {
    const socket = this.#socket
    this.#socket = null
    this.#helloResult = null
    this.#buffer = Buffer.alloc(0)
    if (this.state !== TRANSPORT_STATE.CLOSED) this.state = TRANSPORT_STATE.IDLE
    if (socket !== null && !socket.destroyed) socket.destroy()
  }
}