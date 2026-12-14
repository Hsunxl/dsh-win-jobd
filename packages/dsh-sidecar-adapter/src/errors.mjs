/**
 * The v1 error-code table and its projection onto the `ctx.jobs` seam.
 *
 * The seam exposes six {@link https://github.com/deepseek-ai/deepseek-harness} `JobError` codes while the
 * sidecar publishes fifteen. The mapping is therefore lossy by construction:
 * every sidecar code picks the seam code with the same consumer-visible
 * meaning, and the untouched sidecar code stays reachable through
 * `error.cause.sidecarCode` so a caller never loses the precise reason.
 * @module dsh-sidecar-adapter/errors
 */

/**
 * Every v1 sidecar code.
 *
 * `jobCode` is the seam code a `ctx.jobs` caller should route on, or `null`
 * when the seam has no equivalent and the call site must decide (a refused
 * start settles the record `failed`; a refused read throws a plain state
 * error, matching `dsh-jobs-local`'s own choice for the same situation).
 * @type {ReadonlyArray<{ wireCode: number, name: string, jobCode: string|null, meaning: string }>}
 */
export const SIDECAR_ERRORS = Object.freeze([
  { wireCode: -32700, name: 'ERR_PARSE', jobCode: null, meaning: 'payload was not JSON' },
  { wireCode: -32600, name: 'ERR_INVALID_REQUEST', jobCode: null, meaning: 'envelope was not a v1 request' },
  { wireCode: -32601, name: 'ERR_METHOD_NOT_FOUND', jobCode: 'JOB_CONTROLLER_UNAVAILABLE', meaning: 'this adapter speaks a method the sidecar does not implement' },
  { wireCode: -32001, name: 'ERR_UNAUTHENTICATED', jobCode: 'JOB_CONTROLLER_UNAVAILABLE', meaning: 'hello has not completed on this connection' },
  { wireCode: -32002, name: 'ERR_UNSUPPORTED_PROTO', jobCode: 'JOB_CONTROLLER_UNAVAILABLE', meaning: 'proto_version mismatch, so this sidecar cannot serve this registry' },
  { wireCode: -32003, name: 'ERR_JOB_NOT_FOUND', jobCode: 'JOB_NOT_FOUND', meaning: 'no job with that id, or none owned by the calling session' },
  { wireCode: -32004, name: 'ERR_INVALID_STATE', jobCode: null, meaning: 'the job is not in a state that allows the request' },
  { wireCode: -32005, name: 'ERR_OUTPUT_QUOTA', jobCode: 'JOB_LIMIT_REACHED', meaning: 'the job hit its output byte cap' },
  { wireCode: -32006, name: 'ERR_SPAWN_FAILED', jobCode: null, meaning: 'process creation or Job assignment failed' },
  { wireCode: -32007, name: 'ERR_PIPE_FAILED', jobCode: 'JOB_CONTROLLER_UNAVAILABLE', meaning: 'the named-pipe transport is unusable' },
  { wireCode: -32008, name: 'ERR_DB', jobCode: 'JOB_CONTROLLER_UNAVAILABLE', meaning: 'the sidecar registry could not persist the change' },
  { wireCode: -32009, name: 'ERR_STALE_FENCING_TOKEN', jobCode: 'JOB_OWNER_NOT_LIVE', meaning: 'expected_fencing_token no longer owns the job, so the caller lost its lease' },
  { wireCode: -32010, name: 'ERR_CWD_QUARANTINED', jobCode: 'JOB_CONTROLLER_UNAVAILABLE', meaning: 'an uncertain job quarantines this cwd prefix, so no controller may serve it yet' },
  { wireCode: -32011, name: 'ERR_LOCK_DIAGNOSIS_UNSUPPORTED', jobCode: null, meaning: 'the optional lock-diagnosis backend is unavailable' },
  { wireCode: -32012, name: 'ERR_NOT_IMPLEMENTED', jobCode: null, meaning: 'implemented but deferred to a later wave' },
])

/** Wire code to table row. */
export const SIDECAR_ERROR_BY_CODE = new Map(SIDECAR_ERRORS.map(entry => [entry.wireCode, entry]))

/** Symbolic name to table row, for replies that carry a message but a surprising code. */
export const SIDECAR_ERROR_BY_NAME = new Map(SIDECAR_ERRORS.map(entry => [entry.name, entry]))

/** Code the transport uses when the pipe itself cannot be reached. */
export const PIPE_FAILED = -32007

/** One structured sidecar failure, raised by the transport and the client. */
export class SidecarRpcError extends Error {
  /**
   * @param {number} code - one wire code from {@link SIDECAR_ERRORS}.
   * @param {string} message - the sidecar's message (a symbolic name unless it sent prose).
   * @param {{ method?: string, data?: unknown }} [options] - calling method and structured detail.
   */
  constructor(code, message, options = {}) {
    super(message)
    this.name = 'SidecarRpcError'
    this.wireCode = code
    this.method = options.method
    this.data = options.data
  }

  /** Table row for this code, when the sidecar sent a code this adapter knows. */
  get entry() {
    return SIDECAR_ERROR_BY_CODE.get(this.wireCode) ?? null
  }

  /** Symbolic `ERR_*` name, falling back to the sidecar's own message. */
  get symbolicName() {
    return this.entry?.name ?? `ERR_UNKNOWN(${this.wireCode})`
  }

  /** Seam `JobError` code this failure routes on, or `null` when the seam has none. */
  get jobCode() {
    return this.entry?.jobCode ?? null
  }
}

/**
 * Build one {@link SidecarRpcError} from a wire `error` object.
 * @param {{ code?: unknown, message?: unknown, data?: unknown }} error - the JSON-RPC error member.
 * @param {string} [method] - the method whose call failed.
 * @returns {SidecarRpcError} the structured failure.
 */
export function rpcErrorFrom(error, method) {
  const wireCode = typeof error?.code === 'number' ? error.code : PIPE_FAILED
  const message = typeof error?.message === 'string' && error.message.length > 0
    ? error.message
    : `sidecar call ${method ?? '<unknown>'} failed without a message`
  return new SidecarRpcError(wireCode, message, { method, data: error?.data })
}

/**
 * Project one failure onto the seam.
 *
 * A mapped failure becomes a `JobError` of the seam package so consumers can
 * route on `error.code` exactly as they would with the process-local
 * registry; an unmapped one stays a plain `Error` whose `cause` is the
 * {@link SidecarRpcError}. Both paths keep the sidecar code reachable.
 * @param {unknown} failure - the thrown value.
 * @param {new (message: string, code: string, options?: { cause?: unknown }) => Error} JobError - the seam's error class.
 * @param {string} what - short operation description used in the message.
 * @returns {Error} the throwable to hand the caller.
 */
export function toJobFailure(failure, JobError, what) {
  if (failure instanceof SidecarRpcError) {
    const jobCode = failure.jobCode
    if (jobCode !== null) {
      return new JobError(`${what}: ${failure.symbolicName} (${failure.message})`, jobCode, { cause: failure })
    }
  }
  const error = new Error(`${what}: ${failure instanceof Error ? failure.message : String(failure)}`, { cause: failure })
  return error
}
