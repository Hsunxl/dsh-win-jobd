/**
 * Test fixtures: where the installed DeepSeek Harness packages live, and a
 * scripted sidecar that answers the v1 RPCs without a pipe.
 *
 * The install root is resolved from `DSH_INSTALL_ROOT` when it is set, then by
 * resolving `@deepseek-ai/dsh` from this package, then by walking up from the
 * test directory looking for `node_modules/@deepseek-ai/dsh`. When no install is
 * found the harness-dependent suites report `skip` instead of failing: the seam
 * URLs point at {@link ./harness-stub.mjs} and every test registered through
 * `suiteTest` is skipped with the reason.
 * @module test/_fixture
 */

import { existsSync } from 'node:fs'
import { createRequire } from 'node:module'
import { dirname, join } from 'node:path'
import nodeTest from 'node:test'
import { pathToFileURL } from 'node:url'

const require = createRequire(import.meta.url)

/** Placeholder module the harness URLs fall back to when nothing is installed. */
const STUB_URL = pathToFileURL(join(import.meta.dirname, 'harness-stub.mjs')).href

/**
 * Candidate harness package roots, most explicit first.
 * @returns {string[]} absolute directories that may hold `@deepseek-ai/dsh`.
 */
function candidateRoots() {
  const roots = []
  if (typeof process.env.DSH_INSTALL_ROOT === 'string' && process.env.DSH_INSTALL_ROOT.length > 0) {
    roots.push(process.env.DSH_INSTALL_ROOT)
  }
  try {
    roots.push(dirname(require.resolve('@deepseek-ai/dsh/package.json')))
  } catch {
    /* not resolvable from this package: fall through to the directory walk */
  }
  const starts = [import.meta.dirname, process.cwd()]
  for (const start of starts) {
    let directory = start
    for (let depth = 0; depth < 6; depth += 1) {
      roots.push(join(directory, 'node_modules', '@deepseek-ai', 'dsh'))
      const parent = dirname(directory)
      if (parent === directory) break
      directory = parent
    }
  }
  return roots
}

/**
 * Absolute path of the installed harness package root, or `null` when absent.
 * @returns {string|null} the root directory.
 */
export function findDshRoot() {
  for (const root of candidateRoots()) {
    if (existsSync(join(root, 'package.json'))) return root
  }
  return null
}

/**
 * Why the harness-dependent suites cannot run, or `null` when they can.
 * @returns {string|null} a skip reason.
 */
export function harnessSkipReason() {
  if (findDshRoot() !== null) return null
  return 'no @deepseek-ai/dsh install found; set DSH_INSTALL_ROOT or install @deepseek-ai/dsh@0.3.0-rc.1 with --no-save'
}

/**
 * Register one test, skipped with the reason when the harness install is absent.
 *
 * `node --test` runs on machines without the harness (CI before the install, or a
 * plain checkout); those runs must report `skip`, not a module-load failure.
 * @param {string} name - test name.
 * @param {object|Function} optionsOrFn - test options or the test body.
 * @param {Function} [maybeFn] - test body when options were passed.
 * @returns {void}
 */
export function suiteTest(name, optionsOrFn, maybeFn) {
  const reason = harnessSkipReason()
  if (reason !== null) {
    nodeTest(name, { skip: reason }, () => {})
    return
  }
  nodeTest(name, optionsOrFn, maybeFn)
}

/**
 * Absolute path of the installed harness package root.
 * @returns {string} the root directory.
 * @throws {Error} when no install exists; callers that must skip use {@link harnessSkipReason}.
 */
export function dshRoot() {
  const root = findDshRoot()
  if (root === null) {
    throw new Error('test fixture: no harness install found; set DSH_INSTALL_ROOT to the @deepseek-ai/dsh package directory')
  }
  return root
}

/** Packages installed beside the harness core live under `node_modules/@deepseek-ai`. */
function scopedDir(name) {
  return join(dshRoot(), 'node_modules', '@deepseek-ai', name)
}

/**
 * Absolute `file:` URL of one installed harness package entry point.
 *
 * Returns the stub module when no harness install exists at all, so the suites can load and skip;
 * a missing package *inside* a found install is still an error, because that is a broken setup
 * rather than a machine without the harness.
 * @param {string} name - package directory name, e.g. `dsh-jobs`.
 * @param {string} [entry] - entry path inside the package.
 * @returns {string} the module URL.
 */
export function packageUrl(name, entry = 'lib/index.js') {
  if (findDshRoot() === null) return STUB_URL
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
