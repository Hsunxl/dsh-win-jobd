/**
 * Sidecar lifetime: spawn the executable the way a hidden background service
 * must be spawned, then read the one-line startup banner the CLI contract
 * prints.
 *
 * Two options are correctness, not style:
 * - `windowsHide: true` keeps the console host from creating a window for the
 *   sidecar, which would otherwise flash a black box on every host start and
 *   leave a console attached to the pipe server.
 * - `detached` stays `false`. A detached sidecar survives the host that owns
 *   its jobs and its registry lock, so the next host start finds a live pipe it
 *   cannot identify; the launcher therefore never sets it, and the option is
 *   spelled out so a reviewer can see that it was considered.
 * @module dsh-win-jobd/launch
 */

import { spawn as nodeSpawn } from 'node:child_process'
import { mkdirSync } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

/** Default bound on the startup banner. */
export const DEFAULT_STARTUP_TIMEOUT_MS = 30_000

/** Default bound on a graceful sidecar stop before a tree kill. */
export const DEFAULT_STOP_TIMEOUT_MS = 5_000

/**
 * Spawn options shared by every sidecar launch.
 *
 * Frozen so no configuration can quietly turn a managed sidecar into a detached
 * orphan: the launcher spreads its own `env` and `cwd` on top of this object and
 * never overrides these three keys.
 */
export const SIDECAR_SPAWN_OPTIONS = Object.freeze({
  windowsHide: true,
  detached: false,
  stdio: Object.freeze(['ignore', 'pipe', 'pipe']),
})

/**
 * Spawn one sidecar process with the frozen options.
 * @param {{ exe: string, args?: string[], env?: Record<string, string>, cwd?: string,
 *   spawnImpl?: Function }} options - executable, arguments, and injection point.
 * @returns {import('node:child_process').ChildProcess} the live child.
 * @throws {TypeError} when `exe` is not a non-empty string.
 */
export function spawnSidecar(options) {
  const exe = options?.exe
  if (typeof exe !== 'string' || exe.length === 0) {
    throw new TypeError('spawnSidecar: exe must be a non-empty string')
  }
  const spawnImpl = options.spawnImpl ?? nodeSpawn
  const spawnOptions = {
    ...SIDECAR_SPAWN_OPTIONS,
    stdio: [...SIDECAR_SPAWN_OPTIONS.stdio],
    ...(options.cwd === undefined ? {} : { cwd: options.cwd }),
    ...(options.env === undefined ? {} : { env: { ...process.env, ...options.env } }),
  }
  return spawnImpl(exe, options.args ?? [], spawnOptions)
}

/**
 * Read the first JSON line from a child's stdout: the pipe path, token, and lock file.
 * @param {import('node:child_process').ChildProcess} proc - spawned sidecar.
 * @param {{ timeoutMs?: number, onStderr?: (chunk: string) => void }} [options] - bounds and diagnostics sink.
 * @returns {Promise<Record<string, any>>} the parsed banner.
 * @throws {Error} when the child exits, errors, or stays silent past the bound.
 */
export function readStartupBanner(proc, options = {}) {
  const timeoutMs = options.timeoutMs ?? DEFAULT_STARTUP_TIMEOUT_MS
  return new Promise((resolve, reject) => {
    let buffer = ''
    let settled = false
    const finish = (failure, banner) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      proc.stdout?.off('data', onStdout)
      proc.off('close', onClose)
      proc.off('error', onError)
      if (failure) reject(failure)
      else resolve(banner)
    }
    const timer = setTimeout(() => {
      finish(new Error(`sidecar printed no startup banner within ${timeoutMs}ms`))
    }, timeoutMs)
    // Safe to unref: the spawned child handle itself keeps the loop alive until it exits, and
    // `finish` clears this timer as soon as the banner, a close or an error arrives.
    timer.unref?.()
    const onStdout = (chunk) => {
      buffer += chunk
      const newline = buffer.indexOf('\n')
      if (newline < 0) return
      const line = buffer.slice(0, newline).trim()
      if (line.length === 0) return
      let banner
      try {
        banner = JSON.parse(line)
      } catch {
        return
      }
      if (typeof banner?.pipe !== 'string' || banner.pipe.length === 0) return
      finish(null, banner)
    }
    const onClose = (code, signal) => finish(new Error(`sidecar exited rc=${String(code)} signal=${String(signal)} before printing the banner`))
    const onError = (failure) => finish(new Error(`sidecar failed to start: ${failure instanceof Error ? failure.message : String(failure)}`))
    proc.stdout?.setEncoding?.('utf8')
    proc.stdout?.on('data', onStdout)
    proc.stderr?.setEncoding?.('utf8')
    proc.stderr?.on('data', (chunk) => options.onStderr?.(chunk))
    proc.once('close', onClose)
    proc.once('error', onError)
  })
}

/**
 * Stop one sidecar: terminate first, then let the child exit, then stop waiting.
 *
 * The sidecar's own shutdown closes its registry and its pipe; a process that
 * ignores the request is left to its parent's tree kill rather than being
 * killed here, because a hard kill of the registry owner is what leaves
 * unowned job rows behind for the next `reconcile`.
 * @param {import('node:child_process').ChildProcess} proc - live sidecar child.
 * @param {{ timeoutMs?: number }} [options] - graceful bound.
 * @returns {Promise<{ code: number|null, signal: string|null }>} the exit result.
 */
export async function stopSidecar(proc, options = {}) {
  const timeoutMs = options.timeoutMs ?? DEFAULT_STOP_TIMEOUT_MS
  if (proc.exitCode !== null || proc.signalCode !== null) {
    return { code: proc.exitCode, signal: proc.signalCode }
  }
  const exited = new Promise((resolve) => {
    proc.once('exit', (code, signal) => resolve({ code, signal }))
  })
  try {
    proc.kill('SIGTERM')
  } catch {
    /* already gone: the exit promise settles from the 'exit' event */
  }
  const winner = await Promise.race([
    exited,
    new Promise((resolve) => {
      // Stay referenced: the graceful window is the only thing that lets this stop resolve when
      // the child ignores SIGTERM, and an unref'd timer lets Node exit mid-stop.
      const timer = setTimeout(() => resolve(null), timeoutMs)
    }),
  ])
  return winner ?? { code: proc.exitCode, signal: proc.signalCode }
}

/**
 * Launch one sidecar into `--serve` mode and wait for its banner.
 * @param {{ exe: string, stateDir?: string, args?: string[], pipe?: string,
 *   tokenFile?: string, logLevel?: string, env?: Record<string, string>, cwd?: string,
 *   startupTimeoutMs?: number, onStderr?: (chunk: string) => void, spawnImpl?: Function }} options - launch configuration.
 * @returns {Promise<{ proc: any, banner: Record<string, any>, pipe: string, token: string,
 *   lockPath: string, pid: number, stop: (options?: { timeoutMs?: number }) => Promise<any> }>} the live handle.
 */
export async function launchSidecar(options) {
  const stateDir = options.stateDir ?? join(tmpdir(), 'dsh-win-jobd')
  mkdirSync(stateDir, { recursive: true })
  const args = [...(options.args ?? []), '--serve', '--state-dir', stateDir]
  if (options.pipe !== undefined) args.push('--pipe', String(options.pipe))
  if (options.tokenFile !== undefined) args.push('--token-file', String(options.tokenFile))
  if (options.logLevel !== undefined) args.push('--log-level', String(options.logLevel))
  const proc = spawnSidecar({
    exe: options.exe,
    args,
    ...(options.cwd === undefined ? {} : { cwd: options.cwd }),
    ...(options.env === undefined ? {} : { env: options.env }),
    ...(options.spawnImpl === undefined ? {} : { spawnImpl: options.spawnImpl }),
  })
  let banner
  try {
    banner = await readStartupBanner(proc, {
      timeoutMs: options.startupTimeoutMs ?? DEFAULT_STARTUP_TIMEOUT_MS,
      ...(options.onStderr === undefined ? {} : { onStderr: options.onStderr }),
    })
  } catch (failure) {
    try { proc.kill('SIGKILL') } catch { /* already gone */ }
    throw failure
  }
  const lockPath = typeof banner.lock === 'string' && banner.lock.length > 0
    ? banner.lock
    : join(stateDir, 'jobd.lock.json')
  const token = typeof banner.token === 'string' ? banner.token : ''
  return {
    proc,
    banner,
    pipe: banner.pipe,
    token,
    lockPath,
    pid: typeof banner.pid === 'number' ? banner.pid : proc.pid,
    stop: (stopOptions = {}) => stopSidecar(proc, stopOptions),
  }
}
