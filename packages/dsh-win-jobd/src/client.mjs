/**
 * Typed v1 RPC call sites: every method the sidecar serves, with the crate's
 * snake_case field names preserved and local argument validation in front of
 * the wire.
 * @module dsh-win-jobd/client
 */

import { METHODS, PROTO_VERSION } from './rpc.mjs'
import { SidecarRpcError, PIPE_FAILED } from './errors.mjs'
import { assertWatchdogVerdict } from './watchdog.mjs'
import { MAX_CHECKIN_MS, normalizeProgressContract } from './checkin.mjs'

/** Maximum bytes one `read_output` may ask for; the sidecar clamps above this. */
export const READ_OUTPUT_MAX_BYTES = 1024 * 1024

/** Largest stdin payload one `write_stdin` may carry, before base64 expansion. */
// The server rejects anything above its own 64 KiB stdin cap, so the adapter fails locally with a
// clear error instead of round-tripping a request that cannot succeed.
export const WRITE_STDIN_MAX_BYTES = 64 * 1024
/** Default poll cadence for {@link SidecarClient.waitForTerminal}. */
export const DEFAULT_HEALTH_POLL_MS = 150

/**
 * Assert a required string parameter.
 * @param {Record<string, unknown>} params - candidate parameters.
 * @param {string} key - required snake_case key.
 * @returns {string} the value.
 */
function requireString(params, key) {
  const value = params?.[key]
  if (typeof value !== 'string' || value.length === 0) {
    throw new TypeError(`sidecar call: ${key} must be a non-empty string`)
  }
  return value
}

/**
 * Assert a required integer parameter.
 * @param {Record<string, unknown>} params - candidate parameters.
 * @param {string} key - required snake_case key.
 * @returns {number} the value.
 */
function requireInteger(params, key) {
  const value = params?.[key]
  if (!Number.isSafeInteger(value)) {
    throw new TypeError(`sidecar call: ${key} must be a safe integer`)
  }
  return value
}

/**
 * Assert a check-in duration parameter: an integer in `0..=MAX_CHECKIN_MS`.
 * @param {unknown} value - candidate value.
 * @param {string} key - parameter name for the error message.
 * @returns {number} the validated value.
 */
function requireCheckinMs(value, key) {
  if (!Number.isSafeInteger(value) || value < 0 || value > MAX_CHECKIN_MS) {
    throw new TypeError(`set_checkin: ${key} must be an integer in 0..${MAX_CHECKIN_MS}, got ${JSON.stringify(value)}`)
  }
  return value
}

/** True for the three terminal job states of protocol v1. */
export function isTerminalState(state) {
  return state === 'completed' || state === 'failed' || state === 'cancelled'
}

/**
 * Pass through an `attach_events` page, keeping the additive wave-5 retention
 * fields (`earliest_seq`, `latest_seq`, `truncated`).
 *
 * An older daemon omits them, so the result is returned untouched without
 * inventing defaults; only a missing or non-array `events` becomes empty.
 * @param {unknown} result - raw wire result.
 * @returns {{ events: any[], earliest_seq?: number, latest_seq?: number, truncated?: boolean }} the page.
 */
function normalizeAttachEventsResult(result) {
  const source = result !== null && typeof result === 'object' ? result : {}
  return { ...source, events: Array.isArray(source.events) ? source.events : [] }
}

/**
 * One v1 protocol client.
 *
 * The transport is duck-typed around `call(method, params)`, so a test can
 * substitute a scripted sidecar and exercise every mapping without a pipe.
 */
export class SidecarClient {
  /** @type {{ call: (method: string, params?: unknown, options?: { timeoutMs?: number }) => Promise<any> }} */
  #transport
  #options

  /**
   * @param {{ call: Function }} transport - pipe transport or an equivalent stand-in.
   * @param {{ healthPollMs?: number, sleep?: (ms: number) => Promise<void>, now?: () => number }} [options] - polling controls.
   */
  constructor(transport, options = {}) {
    if (typeof transport?.call !== 'function') {
      throw new TypeError('SidecarClient: transport must expose call(method, params)')
    }
    this.#transport = transport
    this.#options = {
      healthPollMs: options.healthPollMs ?? DEFAULT_HEALTH_POLL_MS,
      sleep: options.sleep ?? (ms => new Promise(resolve => setTimeout(resolve, ms))),
      now: options.now ?? (() => Date.now()),
    }
  }

  /** Underlying transport, exposed for state assertions. */
  get transport() {
    return this.#transport
  }

  /**
   * Raw call, for methods without a typed wrapper and for tests.
   * @param {string} method - one {@link METHODS} value.
   * @param {unknown} [params] - method parameters.
   * @returns {Promise<any>} the `result` member.
   */
  async call(method, params) {
    return await this.#transport.call(method, params)
  }

  /** Handshake, normally performed by the transport on connect. */
  async hello(params) {
    const result = await this.#transport.call(METHODS.HELLO, params)
    if (result?.proto_version !== PROTO_VERSION) {
      throw new SidecarRpcError(-32002, `hello: negotiated proto_version ${String(result?.proto_version)}`)
    }
    return result
  }

  /**
   * `start_job`: spawn one managed job.
   * @param {{ session_id: string, command: string, cwd: string, mode?: 'pipe'|'conpty', log_path: string,
   *   workspace_id?: string, done_condition?: string, output_bytes_cap?: number, lease_ms?: number,
   *   env?: Record<string, string> }} params - snake_case request body.
   * @returns {Promise<any>} the `start_job` result.
   */
  async startJob(params) {
    requireString(params, 'session_id')
    requireString(params, 'command')
    requireString(params, 'cwd')
    requireString(params, 'log_path')
    const mode = params.mode ?? 'pipe'
    if (mode !== 'pipe' && mode !== 'conpty') {
      throw new TypeError(`start_job: mode must be "pipe" or "conpty", got ${JSON.stringify(mode)}`)
    }
    return await this.#transport.call(METHODS.START_JOB, { ...params, mode })
  }

  /**
   * `read_output`: pull log bytes by absolute offset.
   * @param {{ job_id: string, offset_bytes: number, max_bytes: number, session_id?: string }} params - request body.
   * @returns {Promise<any>} the `read_output` result carrying `data_b64` and `next_offset`.
   */
  async readOutput(params) {
    requireString(params, 'job_id')
    const offset = requireInteger(params, 'offset_bytes')
    const maxBytes = requireInteger(params, 'max_bytes')
    if (offset < 0) throw new TypeError('read_output: offset_bytes must be non-negative')
    if (maxBytes <= 0 || maxBytes > READ_OUTPUT_MAX_BYTES) {
      throw new TypeError(`read_output: max_bytes must be within 1..${READ_OUTPUT_MAX_BYTES}`)
    }
    return await this.#transport.call(METHODS.READ_OUTPUT, params)
  }

  /**
   * `query_health`: sample multi-signal health for one job.
   * @param {string} jobId - target job.
   * @param {{ memory?: boolean, files?: string[] }} [probes] - optional on-demand probes.
   * @returns {Promise<any>} the `query_health` result.
   */
  async queryHealth(jobId, probes) {
    const params = { job_id: requireString({ job_id: jobId }, 'job_id') }
    if (probes !== undefined && probes !== null) {
      if (typeof probes !== 'object' || Array.isArray(probes)) {
        throw new TypeError(`query_health: probes must be an object, got ${JSON.stringify(probes)}`)
      }
      const normalized = {}
      if (probes.memory !== undefined) {
        if (typeof probes.memory !== 'boolean') {
          throw new TypeError(`query_health: probes.memory must be a boolean, got ${JSON.stringify(probes.memory)}`)
        }
        if (probes.memory) normalized.memory = true
      }
      if (probes.files !== undefined) {
        if (!Array.isArray(probes.files) || probes.files.some(file => typeof file !== 'string' || file.length === 0)) {
          throw new TypeError('query_health: probes.files must be an array of non-empty strings')
        }
        if (probes.files.length > 0) normalized.files = [...probes.files]
      }
      if (Object.keys(normalized).length > 0) params.probes = normalized
    }
    return await this.#transport.call(METHODS.QUERY_HEALTH, params)
  }

  /**
   * `set_checkin`: arm, replace or clear one job's check-in timers and progress contract.
   * @param {{ job_id: string, expected_fencing_token: number, check_every_ms?: number,
   *   expected_max_ms?: number, clear?: boolean, progress_contract?: { files?: string[],
   *   log_patterns?: string[] } }} params - snake_case request body.
   * @returns {Promise<any>} the `set_checkin` result carrying the state in force.
   */
  async setCheckin(params) {
    const out = {
      job_id: requireString(params, 'job_id'),
      expected_fencing_token: requireInteger(params, 'expected_fencing_token'),
    }
    if (params.check_every_ms !== undefined) out.check_every_ms = requireCheckinMs(params.check_every_ms, 'check_every_ms')
    if (params.expected_max_ms !== undefined) out.expected_max_ms = requireCheckinMs(params.expected_max_ms, 'expected_max_ms')
    if (params.clear !== undefined) {
      if (typeof params.clear !== 'boolean') throw new TypeError('set_checkin: clear must be a boolean')
      if (params.clear) out.clear = true
    }
    if (out.clear === true && (out.check_every_ms !== undefined || out.expected_max_ms !== undefined)) {
      throw new TypeError('set_checkin: clear requires check_every_ms and expected_max_ms to be absent')
    }
    if (params.progress_contract !== undefined) {
      const contract = normalizeProgressContract(params.progress_contract, 'progress_contract')
      if (contract !== null) out.progress_contract = contract
    }
    return await this.#transport.call(METHODS.SET_CHECKIN, out)
  }

  /**
   * `renew_lease`: extend a lease under fencing CAS.
   * @param {{ job_id: string, expected_fencing_token: number, lease_ms: number }} params - request body.
   * @returns {Promise<any>} the incremented token and new deadline.
   */
  async renewLease(params) {
    requireString(params, 'job_id')
    requireInteger(params, 'expected_fencing_token')
    const leaseMs = requireInteger(params, 'lease_ms')
    if (leaseMs <= 0) throw new TypeError('renew_lease: lease_ms must be positive')
    return await this.#transport.call(METHODS.RENEW_LEASE, params)
  }

  /**
   * `stop_job`: escalating stop.
   * @param {{ job_id: string, force_user_stop?: boolean, expected_fencing_token?: number, reason?: string }} params - request body.
   * @returns {Promise<any>} the final state and the teardown stage log.
   */
  async stopJob(params) {
    requireString(params, 'job_id')
    return await this.#transport.call(METHODS.STOP_JOB, params)
  }

  /**
   * `list_jobs`: list jobs, optionally filtered by session.
   * @param {string} [sessionId] - restrict to one owning session.
   * @returns {Promise<any>} the row projections.
   */
  async listJobs(sessionId) {
    return await this.#transport.call(METHODS.LIST_JOBS, sessionId === undefined ? {} : { session_id: sessionId })
  }

  /**
   * `remove_job`: drop a settled record.
   * @param {string} jobId - target job.
   * @param {number} [expectedFencingToken] - CAS token for a still-live record.
   * @returns {Promise<any>} whether a row was deleted.
   */
  async removeJob(jobId, expectedFencingToken) {
    const params = { job_id: requireString({ job_id: jobId }, 'job_id') }
    if (expectedFencingToken !== undefined) params.expected_fencing_token = expectedFencingToken
    return await this.#transport.call(METHODS.REMOVE_JOB, params)
  }

  /**
   * `reconcile`: boot-time cross-session reconciliation.
   * @returns {Promise<any>} per-job verdicts and quarantined cwd prefixes.
   */
  async reconcile() {
    return await this.#transport.call(METHODS.RECONCILE, {})
  }

  /**
   * `attach_events`: replay registry events after `since_seq`.
   *
   * Wave 5 adds `earliest_seq`, `latest_seq` and `truncated` to the result;
   * they pass through untouched so the registry can warn about a retention gap
   * and continue from the returned events. An older daemon omits them.
   * @param {number} sinceSeq - exclusive sequence to replay from.
   * @param {number} [limit] - upper bound, clamped by the sidecar.
   * @returns {Promise<{ events: any[], earliest_seq?: number, latest_seq?: number, truncated?: boolean }>} the replayed events and retention metadata.
   */
  async attachEvents(sinceSeq, limit) {
    const seq = requireInteger({ since_seq: sinceSeq }, 'since_seq')
    const params = { since_seq: seq }
    if (limit !== undefined) params.limit = requireInteger({ limit }, 'limit')
    const result = await this.#transport.call(METHODS.ATTACH_EVENTS, params)
    return normalizeAttachEventsResult(result)
  }

  /**
   * `diagnose_lock`: lock-holder diagnosis for a path.
   * @param {string} path - path to inspect.
   * @returns {Promise<any>} holders plus backend notes.
   */
  async diagnoseLock(path) {
    return await this.#transport.call(METHODS.DIAGNOSE_LOCK, { path: requireString({ path }, 'path') })
  }

  /**
   * `write_stdin`: push bytes into a job's stdin pipe.
   *
   * A job that was waiting in `input_required` returns to `working` and the
   * sidecar bumps its fencing token once the write succeeds, because a human
   * answering a prompt is exactly the event that invalidates a pending
   * verdict.
   * @param {{ job_id: string, data_b64: string, expected_fencing_token?: number }} params - request body.
   * @returns {Promise<any>} the byte count, the post-write state, and the token.
   */
  async writeStdin(params) {
    requireString(params, 'job_id')
    const data = params.data_b64
    if (typeof data !== 'string' || data.length === 0) {
      throw new TypeError('write_stdin: data_b64 must be a non-empty base64 string')
    }
    if (params.expected_fencing_token !== undefined) requireInteger(params, 'expected_fencing_token')
    return await this.#transport.call(METHODS.WRITE_STDIN, params)
  }

  /**
   * `apply_watchdog_verdict`: ask the sidecar to act on one verdict under fencing CAS.
   * @param {{ job_id: string, expected_fencing_token: number, verdict: string, extend_ms?: number,
   *   prompt_excerpt?: string, reason: string }} params - request body.
   * @returns {Promise<any>} the new state, token, and any settle outcome.
   */
  async applyWatchdogVerdict(params) {
    requireString(params, 'job_id')
    requireInteger(params, 'expected_fencing_token')
    assertWatchdogVerdict(params.verdict)
    if (typeof params.reason !== 'string' || params.reason.length === 0) {
      throw new TypeError('apply_watchdog_verdict: reason must be a non-empty string')
    }
    if (params.extend_ms !== undefined) requireInteger(params, 'extend_ms')
    if (params.prompt_excerpt !== undefined && typeof params.prompt_excerpt !== 'string') {
      throw new TypeError('apply_watchdog_verdict: prompt_excerpt must be a string')
    }
    return await this.#transport.call(METHODS.APPLY_WATCHDOG_VERDICT, params)
  }

  /**
   * `monitor_job`: wait inside the sidecar for one log line, one state, or the bound.
   *
   * The sidecar wakes its monitor on the log sink and on every registry
   * transition, so the call settles at the event plus one round trip instead of
   * at the next poll tick. The transport budget is widened past the requested
   * wait: a monitor that times out on the server must answer the client, not
   * race the client's own timeout.
   * @param {{ job_id: string, from_offset?: number, regex_pattern?: string, wake_states?: string[],
   *   timeout_ms: number }} params - request body.
   * @returns {Promise<any>} `matched`, `reason`, the matched line, the next offset, state, and token.
   */
  async monitorJob(params) {
    requireString(params, 'job_id')
    const timeoutMs = requireInteger(params, 'timeout_ms')
    if (timeoutMs <= 0) throw new TypeError('monitor_job: timeout_ms must be positive')
    if (params.from_offset !== undefined) requireInteger(params, 'from_offset')
    const pattern = params.regex_pattern
    const states = params.wake_states
    const hasPattern = typeof pattern === 'string' && pattern.length > 0
    const hasStates = Array.isArray(states) && states.length > 0
    if (!hasPattern && !hasStates) {
      throw new TypeError('monitor_job: pass a regex_pattern or a non-empty wake_states')
    }
    if (hasPattern) {
      try {
        new RegExp(pattern)
      } catch (failure) {
        throw new TypeError(`monitor_job: regex_pattern is not a valid regular expression: ${failure.message}`)
      }
    }
    return await this.#transport.call(METHODS.MONITOR_JOB, params, { timeoutMs: timeoutMs + 5_000 })
  }

  /**
   * Poll `query_health` until the job reaches a terminal state.
   *
   * This is the `ctx.jobs.wait` primitive: the seam wants a promise that
   * settles without cancelling the job, and the sidecar exposes no push
   * channel for one job's state, so the client samples instead.
   * @param {string} jobId - target job.
   * @param {{ timeoutMs: number, signal?: AbortSignal, pollMs?: number }} options - wait bound and cancellation.
   * @returns {Promise<any>} the last health sample, terminal when the wait succeeded.
   * @throws {Error} on a non-positive timeout or caller abort.
   */
  async waitForTerminal(jobId, options) {
    const timeoutMs = options?.timeoutMs
    if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
      throw new Error(`invalid wait timeout: expected a positive number of milliseconds, got ${JSON.stringify(timeoutMs)}`)
    }
    const pollMs = options.pollMs ?? this.#options.healthPollMs
    const deadline = this.#options.now() + timeoutMs
    let last
    for (;;) {
      if (options.signal?.aborted) throw new Error(`wait for job ${jobId} aborted`)
      last = await this.queryHealth(jobId)
      if (isTerminalState(last?.health?.state)) return last
      const remaining = deadline - this.#options.now()
      if (remaining <= 0) return last
      await this.#options.sleep(Math.min(pollMs, remaining))
    }
  }
}

export { METHODS, SidecarRpcError, PIPE_FAILED }
