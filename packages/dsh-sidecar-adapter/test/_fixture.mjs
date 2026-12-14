/**
 * Test fixtures: where the installed DeepSeek Harness packages live, and a
 * scripted sidecar that answers the eleven RPCs without a pipe.
 *
 * The install root is resolved from `DSH_INSTALL_ROOT` so a different machine
 * only needs one environment variable; the default is the documented package
 * location this repository is developed against.
 * @module test/_fixture
 */

import { existsSync } from 'node:fs'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'

/** Default install root of the harness packages. */
const DEFAULT_ROOT = 'D:/lib/nodejs/node_modules/@deepseek-ai/dsh'

/**
 * Absolute path of the installed harness package root.
 * @returns {string} the root directory.
 */
export function dshRoot() {
  const root = process.env.DSH_INSTALL_ROOT ?? DEFAULT_ROOT
  if (!existsSync(join(root, 'package.json'))) {
    throw new Error(`test fixture: no harness install at "${root}"; set DSH_INSTALL_ROOT to the @deepseek-ai/dsh package directory`)
  }
  return root
}

/** Packages installed beside the harness core live under `node_modules/@deepseek-ai`. */
function scopedDir(name) {
  return join(dshRoot(), 'node_modules', '@deepseek-ai', name)
}

/**
 * Absolute `file:` URL of one installed harness package entry point.
 * @param {string} name - package directory name, e.g. `dsh-jobs`.
 * @param {string} [entry] - entry path inside the package.
 * @returns {string} the module URL.
 */
export function packageUrl(name, entry = 'lib/index.js') {
  const path = join(scopedDir(name), entry)
  if (!existsSync(path)) {
    throw new Error(`test fixture: "${path}" is missing; the adapter is developed against the published @deepseek-ai/dsh 0.3.0-rc.1 packages`)
  }
  return pathToFileURL(path).href
}

/** Module URL of the `ctx.jobs` seam package. */
export function jobSeamUrl() {
  return packageUrl('dsh-jobs')
}

/** Module URL of the cordis runtime the seam was built against. */
export function cordisUrl() {
  return packageUrl('cordis')
}

/** Module URL of the composition patch parser (`applyEntryPatches`). */
export function includeUrl() {
  return packageUrl('cordis-plugin-include')
}

/**
 * Wait until a predicate holds.
 * @param {() => boolean} predicate - condition to poll.
 * @param {{ timeoutMs?: number, intervalMs?: number, label?: string }} [options] - bounds.
 * @returns {Promise<void>} resolves once the predicate is true.
 */
export async function until(predicate, options = {}) {
  const timeoutMs = options.timeoutMs ?? 4000
  const intervalMs = options.intervalMs ?? 5
  const started = Date.now()
  while (!predicate()) {
    if (Date.now() - started > timeoutMs) {
      throw new Error(`timed out after ${timeoutMs}ms waiting for ${options.label ?? 'predicate'}`)
    }
    await new Promise(resolve => setTimeout(resolve, intervalMs))
  }
}

/** Resolve after `ms` milliseconds. */
export function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms))
}

/**
 * A scripted stand-in for the pipe: it records every call and answers from
 * per-method handlers, so registry tests exercise the real mapping code paths
 * without a socket, a sidecar process, or a named pipe.
 */
export class FakeSidecar {
  /** @type {Array<{ method: string, params: any }>} every call, in order. */
  calls = []
  /** @type {Map<string, (params: any) => any>} */
  handlers = new Map()

  /**
   * @param {Record<string, (params: any) => any>} [handlers] - per-method responders.
   */
  constructor(handlers = {}) {
    for (const [method, handler] of Object.entries(handlers)) this.handlers.set(method, handler)
  }

  /**
   * Answer one method.
   * @param {string} method - wire method name.
   * @param {any} params - request parameters.
   * @returns {Promise<any>} the handler's result.
   */
  async call(method, params) {
    this.calls.push({ method, params })
    const handler = this.handlers.get(method)
    if (handler === undefined) {
      throw new Error(`fake sidecar: no handler for ${method}`)
    }
    return await handler(params)
  }

  /** Every recorded method name, in call order. */
  methodNames() {
    return this.calls.map(call => call.method)
  }

  /** Last recorded call for one method. */
  last(method) {
    for (let index = this.calls.length - 1; index >= 0; index -= 1) {
      const call = this.calls[index]
      if (call.method === method) return call
    }
    return undefined
  }

  /** Number of recorded calls for one method. */
  count(method) {
    return this.calls.filter(call => call.method === method).length
  }
}

/**
 * Build a `start_job` result body with the crate's field names.
 * @param {{ job_id?: string, state?: string, fencing_token?: number }} [overrides] - field overrides.
 * @returns {Record<string, unknown>} the result.
 */
export function startJobResult(overrides = {}) {
  return {
    job_id: overrides.job_id ?? 'sidecar-job-1',
    state: overrides.state ?? 'working',
    root_pid: 4242,
    process_seq: 17,
    creation_time_100ns: 133_000_000_000_000_000,
    fencing_token: overrides.fencing_token ?? 1,
    lease_expires_at_ms: Date.now() + 60_000,
  }
}

/**
 * Build a `read_output` result body that hands back one UTF-8 payload.
 * @param {{ text?: string, offset_bytes?: number, next_offset?: number, state?: string, exit_code?: number,
 *   truncated?: boolean, rotated?: boolean, total_written?: number }} [options] - field overrides.
 * @returns {Record<string, unknown>} the result.
 */
export function readOutputResult(options = {}) {
  const text = options.text ?? ''
  const offset = options.offset_bytes ?? 0
  const bytes = Buffer.byteLength(text, 'utf8')
  const result = {
    data_b64: Buffer.from(text, 'utf8').toString('base64'),
    offset_bytes: offset,
    next_offset: options.next_offset ?? offset + bytes,
    total_written: options.total_written ?? offset + bytes,
    truncated: options.truncated ?? false,
    rotated: options.rotated ?? false,
    state: options.state ?? 'working',
  }
  if (options.exit_code !== undefined) result.exit_code = options.exit_code
  return result
}

/**
 * Build a `query_health` result body.
 * @param {{ state?: string, active_processes?: number }} [overrides] - field overrides.
 * @returns {Record<string, unknown>} the result.
 */
export function queryHealthResult(overrides = {}) {
  return {
    job_id: overrides.job_id ?? 'sidecar-job-1',
    health: {
      state: overrides.state ?? 'working',
      active_processes: overrides.active_processes ?? 2,
      cpu_time_100ns: 1_000,
      io: {
        read_operations: 1,
        write_operations: 2,
        other_operations: 0,
        read_bytes: 10,
        write_bytes: 20,
        other_bytes: 0,
      },
      listening_ports: [],
      sampled_at_ms: Date.now(),
    },
  }
}
