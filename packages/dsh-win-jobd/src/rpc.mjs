/**
 * JSON-RPC 2.0 envelopes plus the frozen v1 method table.
 *
 * Field names stay snake_case on the wire because they are the crate's serde
 * names; the adapter never renames them on the way out.
 * @module dsh-win-jobd/rpc
 */

import { FRAME_ERROR, FrameError } from './frame.mjs'

/** Wire protocol version negotiated by `hello`; must equal the crate's `PROTO_VERSION`. */
export const PROTO_VERSION = 1

/** Literal JSON-RPC version every envelope carries. */
export const JSONRPC_VERSION = '2.0'

/** Every method name accepted by protocol v1, in the crate's declaration order. */
export const METHODS = Object.freeze({
  HELLO: 'hello',
  START_JOB: 'start_job',
  READ_OUTPUT: 'read_output',
  QUERY_HEALTH: 'query_health',
  RENEW_LEASE: 'renew_lease',
  STOP_JOB: 'stop_job',
  LIST_JOBS: 'list_jobs',
  REMOVE_JOB: 'remove_job',
  RECONCILE: 'reconcile',
  ATTACH_EVENTS: 'attach_events',
  DIAGNOSE_LOCK: 'diagnose_lock',
  WRITE_STDIN: 'write_stdin',
  APPLY_WATCHDOG_VERDICT: 'apply_watchdog_verdict',
  MONITOR_JOB: 'monitor_job',
  SET_CHECKIN: 'set_checkin',
})

/** Every v1 method as a list, handy for coverage assertions in tests. */
export const METHOD_NAMES = Object.freeze(Object.values(METHODS))

/** Token length of the `hello` secret in bytes (32 bytes rendered as 64 lowercase hex digits). */
export const HELLO_TOKEN_HEX_LENGTH = 64

/** Longest accepted `client_name`, so a rogue peer cannot push a frame past the cap with a name. */
export const HELLO_CLIENT_NAME_MAX = 128

/** Local argument rejection, raised before anything is written to the pipe. */
export class ContractError extends Error {
  /**
   * @param {string} message - what is malformed.
   * @param {string} code - stable machine code, e.g. `ERR_HELLO_TOKEN`.
   */
  constructor(message, code) {
    super(message)
    this.name = 'ContractError'
    this.code = code
  }
}

/**
 * Assert one `hello` request matches the v1 contract.
 *
 * Validation is local on purpose: a malformed handshake must fail with the
 * contract code instead of consuming a round trip, and every rejection here
 * maps to a code the sidecar would have answered with anyway.
 * @param {{ token: string, client_name: string, proto_version: number }} params - candidate handshake.
 * @returns {{ token: string, client_name: string, proto_version: number }} the same values, frozen.
 * @throws {ContractError} `ERR_HELLO_TOKEN`, `ERR_HELLO_CLIENT_NAME`, or `ERR_UNSUPPORTED_PROTO`.
 */
export function assertHelloParams(params) {
  if (params === null || typeof params !== 'object') {
    throw new ContractError('hello: params must be an object', 'ERR_HELLO_PARAMS')
  }
  const token = params.token
  if (typeof token !== 'string' || token.length !== HELLO_TOKEN_HEX_LENGTH || !/^[0-9a-f]{64}$/.test(token)) {
    throw new ContractError(
      `hello: token must be ${HELLO_TOKEN_HEX_LENGTH} lowercase hex characters (32 bytes)`,
      'ERR_HELLO_TOKEN',
    )
  }
  const clientName = params.client_name
  if (typeof clientName !== 'string' || clientName.length === 0 || clientName.length > HELLO_CLIENT_NAME_MAX) {
    throw new ContractError(
      `hello: client_name must be a non-empty string of at most ${HELLO_CLIENT_NAME_MAX} characters`,
      'ERR_HELLO_CLIENT_NAME',
    )
  }
  if (params.proto_version !== PROTO_VERSION) {
    throw new ContractError(
      `hello: proto_version ${String(params.proto_version)} is not supported (expected ${PROTO_VERSION})`,
      'ERR_UNSUPPORTED_PROTO',
    )
  }
  return Object.freeze({ token, client_name: clientName, proto_version: PROTO_VERSION })
}

/**
 * Assert one `hello` reply matches the v1 contract.
 * @param {unknown} result - candidate `hello` result.
 * @returns {{ proto_version: number, pid: number, user_hash: string }} the validated result.
 * @throws {ContractError} `ERR_UNSUPPORTED_PROTO` or `ERR_HELLO_RESULT`.
 */
export function assertHelloResult(result) {
  if (result === null || typeof result !== 'object') {
    throw new ContractError('hello: result must be an object', 'ERR_HELLO_RESULT')
  }
  const { proto_version: protoVersion, pid, user_hash: userHash } = /** @type {any} */ (result)
  if (protoVersion !== PROTO_VERSION) {
    throw new ContractError(
      `hello: sidecar negotiated proto_version ${String(protoVersion)}, expected ${PROTO_VERSION}`,
      'ERR_UNSUPPORTED_PROTO',
    )
  }
  if (!Number.isInteger(pid) || pid <= 0) {
    throw new ContractError('hello: result.pid must be a positive integer', 'ERR_HELLO_RESULT')
  }
  if (typeof userHash !== 'string') {
    throw new ContractError('hello: result.user_hash must be a string', 'ERR_HELLO_RESULT')
  }
  return { proto_version: PROTO_VERSION, pid, user_hash: userHash }
}

/**
 * Build one request envelope.
 * @param {number} id - caller-chosen request id, echoed by the reply.
 * @param {string} method - one {@link METHODS} value.
 * @param {unknown} [params] - method parameters (omitted when undefined).
 * @returns {Record<string, unknown>} the envelope.
 */
export function requestEnvelope(id, method, params) {
  const envelope = { jsonrpc: JSONRPC_VERSION, id, method }
  if (params !== undefined) envelope.params = params
  return envelope
}

/**
 * Parse one payload into a JSON-RPC message.
 * @param {Buffer|Uint8Array} payload - one frame payload.
 * @returns {Record<string, unknown>} the parsed message.
 * @throws {FrameError} `FRAME_EMPTY` when the payload holds no JSON.
 */
export function parseMessage(payload) {
  const text = Buffer.from(payload).toString('utf8').trim()
  if (text.length === 0) throw new FrameError(FRAME_ERROR.EMPTY, 'empty payload')
  return JSON.parse(text)
}

/**
 * Whether one parsed message is a response (it carries `id` and exactly one of `result`/`error`).
 * @param {Record<string, unknown>} message - parsed message.
 * @returns {boolean} true for responses.
 */
export function isResponse(message) {
  return message !== null && typeof message === 'object' && 'id' in message
    && ('result' in message || 'error' in message)
}
