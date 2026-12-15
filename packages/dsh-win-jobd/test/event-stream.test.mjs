/**
 * Real-daemon event relay tests for the adapter.
 *
 * These boot a real `dsh-win-jobd --serve` child (unique pipe, temporary state
 * directory) and drive the daemon's own probe loop and lease watchdog so that
 * `input_required`, `watchdog_escalation` and `foreground_nudge` are produced by
 * the sidecar and delivered to `registry.events` subscribers by the mirror pump —
 * no test calls `attach_events` or injects an event by hand.
 *
 * The binary is looked up at `DSH_JOBD_EXE`, then `target/debug`, then
 * `target/release`; when no build is present the tests are skipped rather than
 * failing, because `node --test` is also run before `cargo build`.
 * @module dsh-win-jobd/test/event-stream
 */

import assert from 'node:assert/strict'
import { randomBytes } from 'node:crypto'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import test from 'node:test'
import { PipeTransport } from '../src/transport.mjs'
import { cordisUrl, jobSeamUrl, sleep, until } from './_fixture.mjs'

process.env.DSH_JOBS_SEAM_URL = jobSeamUrl()

const { Context } = await import(cordisUrl())
const { WinJobdRegistry } = await import('../src/registry.mjs')

const repoRoot = path.resolve(import.meta.dirname, '../../..')

/** Locate a built sidecar binary, or null when the workspace has not been built. */
function findSidecarExe() {
  if (typeof process.env.DSH_JOBD_EXE === 'string' && process.env.DSH_JOBD_EXE.length > 0) return process.env.DSH_JOBD_EXE
  for (const relative of ['target/debug/dsh-win-jobd.exe', 'target/release/dsh-win-jobd.exe']) {
    const candidate = path.join(repoRoot, relative)
    if (fs.existsSync(candidate)) return candidate
  }
  return null
}

const sidecarExe = findSidecarExe()

/** Register a test that needs a real binary, skipping it when none was built. */
function withRealDaemon(name, fn) {
  if (sidecarExe === null) {
    test(name, { skip: 'no dsh-win-jobd.exe under target/debug or target/release; run cargo build first' }, fn)
    return
  }
  test(name, fn)
}

/** Retry removal: the daemon releases its registry and pipe handles asynchronously. */
async function removeTree(dir) {
  for (let attempt = 0; attempt < 20; attempt += 1) {
    try {
      fs.rmSync(dir, { recursive: true, force: true, maxRetries: 1, retryDelay: 20 })
    } catch {
      /* still held by the exiting child */
    }
    if (!fs.existsSync(dir)) return
    await sleep(50)
  }
}

/**
 * Compose one registry against a freshly launched real sidecar.
 * @param {string} prefix - unique temp-dir and pipe label.
 * @param {{ leaseMs?: number, transportForSidecar?: Function }} [options] - overrides.
 * @returns {Promise<{ registry: any, seen: any[], logs: string[], handle: any, stop: () => Promise<void> }>} the live fixture.
 */
async function composeReal(prefix, options = {}) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), `dsh-adapter-event-${prefix}-`))
  const stateDir = path.join(root, 'state')
  const logDir = path.join(root, 'logs')
  fs.mkdirSync(logDir, { recursive: true })
  const pipe = `dsh-adapter-${prefix}-${process.pid}-${randomBytes(4).toString('hex')}`
  const logs = []
  const ctx = new Context()
  const fiber = ctx.plugin(WinJobdRegistry, {
    sidecar: {
      exe: sidecarExe,
      stateDir,
      pipe,
      // Wave 4 startup grace (default 5 min) observes quietly and never escalates a
      // sleeper, so this relay test disables it to exercise the pre-grace escalation path.
      args: ['--probe-interval-ms', '150', '--lease-ms', '400', '--startup-grace-ms', '0'],
      logDir,
    },
    logDir,
    pollMs: 25,
    maxConcurrentJobs: 0,
    leaseMs: options.leaseMs ?? 60_000,
    log: message => logs.push(message),
    ...(options.transportForSidecar === undefined ? {} : { transportForSidecar: options.transportForSidecar }),
  })
  await fiber
  const registry = ctx.jobs
  const seen = []
  registry.events.subscribe({ owners: 'all' }, event => seen.push(event))
  const handle = await registry.ensureSidecar()
  registry.attachController('event-stream-real')
  return {
    registry,
    seen,
    logs,
    handle,
    async stop() {
      try {
        await fiber.dispose()
      } catch (failure) {
        logs.push(`dispose: ${String(failure)}`)
      }
      try {
        await handle.stop({ timeoutMs: 3000 })
      } catch (failure) {
        logs.push(`sidecar stop: ${String(failure)}`)
      }
      await removeTree(root)
    },
  }
}

withRealDaemon('adapter: a real daemon relays input_required, watchdog_escalation and foreground_nudge live', async () => {
  const real = await composeReal('live')
  try {
    // A quiet tree that printed a trailing prompt: the probe loop emits input_required.
    const promptId = real.registry.start({
      kind: 'bash',
      label: "node -e \"console.log('Password:'); setTimeout(function () {}, 30000)\"",
    })
    // A quiet sleeper: heartbeats, lease expiry and watchdog_escalation, with no reviewer.
    const sleeperId = real.registry.start({
      kind: 'bash',
      label: 'node -e "setTimeout(function () {}, 30000)"',
    })

    await until(() => real.seen.some(event => event.type === 'input_required' && event.job.id === promptId), {
      label: 'live input_required event',
      timeoutMs: 12000,
    })
    const input = real.seen.find(event => event.type === 'input_required' && event.job.id === promptId)
    assert.equal(input.job.status, 'running', 'input_required projects onto the seam running state')
    assert.equal(input.promptExcerpt, 'Password:')
    assert.match(String(input.reason), /prompt/i)
    assert.ok(Number.isSafeInteger(input.fencingToken) && input.fencingToken >= 2, 'the relayed event carries the bumped token: ' + input.fencingToken)

    await until(() => real.seen.some(event => event.type === 'watchdog_escalation' && event.job.id === sleeperId), {
      label: 'live watchdog_escalation event',
      timeoutMs: 15000,
    })
    const escalation = real.seen.find(event => event.type === 'watchdog_escalation' && event.job.id === sleeperId)
    assert.equal(escalation.job.status, 'running', 'suspected_stall projects onto the seam running state')
    assert.match(String(escalation.reason), /silent/)
    assert.ok(escalation.health !== null && typeof escalation.health === 'object', 'escalation carries the probe health')
    assert.equal(typeof escalation.tailExcerpt, 'string')

    // The mirror adopted the token carried by the replayed escalation, so a verdict built
    // without an explicit expected token wins the daemon's fencing CAS.
    const outcome = await real.registry.applyWatchdogVerdict(sleeperId, {
      verdict: 'NUDGE_FOREGROUND',
      reason: 'event stream live test',
    })
    assert.equal(outcome.verdict, 'NUDGE_FOREGROUND')
    assert.ok(Number.isSafeInteger(outcome.fencingToken) && outcome.fencingToken >= 2)
    await until(() => real.seen.some(event => event.type === 'foreground_nudge' && event.job.id === sleeperId), {
      label: 'live foreground_nudge event',
      timeoutMs: 8000,
    })
    const nudge = real.seen.find(event => event.type === 'foreground_nudge' && event.job.id === sleeperId)
    assert.equal(nudge.reason, 'event stream live test')
    assert.equal(nudge.fencingToken, outcome.fencingToken, 'the relayed nudge carries the token the verdict produced')

    assert.equal(real.seen.filter(event => event.type === 'settled').length, 0, 'no live job was settled by the event stream')
  } finally {
    await real.stop()
  }
})

withRealDaemon('adapter: lease renewals survive the daemon probe loop bumping fencing tokens', async () => {
  const calls = []
  const real = await composeReal('renew', {
    leaseMs: 1000,
    transportForSidecar: launched => {
      const transport = new PipeTransport({
        pipePath: launched.pipe,
        token: launched.token,
        clientName: 'event-stream-renew',
      })
      const call = transport.call.bind(transport)
      transport.call = async (method, params, options) => {
        calls.push({ method, params })
        return await call(method, params, options)
      }
      return transport
    },
  })
  try {
    // Quiet tree with a short adapter lease: the daemon's probe emits auto_renewed and bumps
    // the fencing token while the adapter's half-life rule makes it call renew_lease.
    const id = real.registry.start({ kind: 'bash', label: 'node -e "setTimeout(function () {}, 30000)"' })
    await until(() => calls.filter(call => call.method === 'renew_lease').length >= 2, {
      label: 'two adapter lease renewals',
      timeoutMs: 12000,
    })
    const renewCalls = calls.filter(call => call.method === 'renew_lease')
    assert.ok(
      renewCalls[0].params.expected_fencing_token >= 2,
      'the first renewal uses a token learned from auto_renewed events, not the start token: ' + JSON.stringify(renewCalls[0].params),
    )
    await sleep(250)
    assert.equal(real.registry.get(id).status, 'running', 'the job stays running while the daemon and the adapter renew its lease')
    assert.equal(real.seen.filter(event => event.type === 'settled').length, 0, 'no settled event for a healthy job')
    assert.ok(real.logs.every(line => !line.includes('lease lost')), 'no synthetic lease-lost settlement: ' + JSON.stringify(real.logs))

    // By now the probe's quiet heartbeats are spent and only the adapter renews the lease, so
    // the mirror's token is current and a verdict without an explicit token is accepted.
    const verdict = await real.registry.applyWatchdogVerdict(id, {
      verdict: 'NUDGE_FOREGROUND',
      reason: 'mirror token stays current',
    })
    assert.equal(verdict.verdict, 'NUDGE_FOREGROUND')
    assert.ok(Number.isSafeInteger(verdict.fencingToken) && verdict.fencingToken >= 2)

    assert.equal(real.registry.kill(id, undefined, 'event stream cleanup'), 'requested')
    await until(() => real.registry.get(id).status === 'killed', { label: 'stopped job settles', timeoutMs: 12000 })
  } finally {
    await real.stop()
  }
})
