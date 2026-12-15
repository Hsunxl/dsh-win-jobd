import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import test from 'node:test'
import {
  FakeSidecar,
  cordisUrl,
  jobSeamUrl,
  queryHealthResult,
  readOutputResult,
  sleep,
  startJobResult,
  until,
} from './_fixture.mjs'

process.env.DSH_JOBS_SEAM_URL = jobSeamUrl()

const { Context } = await import(cordisUrl())
const { WinJobdRegistry, SIDECAR_JOB_STATE } = await import('../src/registry.mjs')
const { SidecarClient } = await import('../src/client.mjs')
const { SidecarRpcError } = await import('../src/errors.mjs')
const { WATCHDOG_VERDICTS, isStaleFencingToken } = await import('../src/watchdog.mjs')
const { SIDECAR_SPAWN_OPTIONS, launchSidecar, spawnSidecar } = await import('../src/launch.mjs')

const POLL_MS = 5

/**
 * Compose the registry inside a throwaway context with a scripted sidecar.
 * @param {Record<string, Function>} handlers - per-method responders.
 * @param {Record<string, unknown>} [config] - registry config overrides.
 * @returns {Promise<{ sidecar: FakeSidecar, registry: any, stop: () => Promise<void> }>} the composed registry.
 */
async function compose(handlers, config = {}) {
  const ctx = new Context()
  const sidecar = new FakeSidecar(handlers)
  const fiber = ctx.plugin(WinJobdRegistry, { transport: sidecar, pollMs: POLL_MS, log: () => {}, ...config })
  await fiber
  return {
    sidecar,
    registry: ctx.jobs,
    stop: async () => {
      await fiber.dispose()
    },
  }
}

/** Responders that keep one job alive, silent, and event-free. */
function idleHandlers(overrides = {}) {
  return {
    start_job: () => startJobResult(),
    read_output: () => readOutputResult({ text: '' }),
    query_health: () => queryHealthResult(),
    stop_job: () => ({ state: SIDECAR_JOB_STATE.CANCELLED, active_processes_after: 0, stages: [] }),
    remove_job: () => ({ removed: true }),
    list_jobs: () => ({ jobs: [] }),
    attach_events: () => ({ events: [] }),
    renew_lease: () => ({ fencing_token: 9, lease_expires_at_ms: Date.now() + 60_000 }),
    reconcile: () => ({ reconciled: [], quarantined_cwd: [] }),
    diagnose_lock: () => ({ supported: true, holders: [], notes: [] }),
    ...overrides,
  }
}

/** Start one job and wait until the sidecar accepted it. */
async function startedJob(registry, sidecar, label = 'long') {
  registry.attachController('test')
  const id = registry.start({ kind: 'bash', label })
  await until(() => sidecar.count('start_job') === 1, { label: 'start_job call' })
  return id
}

test('adapter: monitor sends the wake conditions and projects the answer', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers({
    monitor_job: () => ({
      matched: true,
      reason: 'regex_match',
      matched_line: 'ready on 5173',
      next_offset: 64,
      state: 'working',
      fencing_token: 5,
    }),
  }))
  const id = await startedJob(registry, sidecar)
  const verdict = await registry.monitor(id, {
    fromOffset: 32,
    regexPattern: 'ready on \\d+',
    wakeStates: ['cancelled'],
    timeoutMs: 2_000,
  })
  const params = sidecar.last('monitor_job').params
  assert.deepEqual(params, {
    job_id: 'sidecar-job-1',
    timeout_ms: 2_000,
    from_offset: 32,
    regex_pattern: 'ready on \\d+',
    wake_states: ['cancelled'],
  })
  assert.deepEqual(verdict, {
    matched: true,
    reason: 'regex_match',
    nextOffset: 64,
    state: 'working',
    fencingToken: 5,
    matchedLine: 'ready on 5173',
  })
  await stop()
})

test('adapter: monitor rejects a wait with neither pattern nor states, and a bad pattern', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers())
  const id = await startedJob(registry, sidecar)
  await assert.rejects(() => registry.monitor(id, { timeoutMs: 100 }), /regex_pattern or a non-empty wake_states/)
  await assert.rejects(() => registry.monitor(id, { regexPattern: '([' , timeoutMs: 100 }), /not a valid regular expression/)
  await assert.rejects(() => registry.monitor(id, { wakeStates: ['working'], timeoutMs: 0 }), /timeout_ms/)
  assert.equal(sidecar.count('monitor_job'), 0, 'a rejected request never reaches the wire')
  await stop()
})

test('adapter: writeStdin base64-encodes the payload and adopts the bumped token', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers({
    write_stdin: () => ({ job_id: 'sidecar-job-1', bytes_written: 3, state: 'working', fencing_token: 6 }),
  }))
  const id = await startedJob(registry, sidecar)
  const answer = await registry.writeStdin(id, 'yes', { expectedFencingToken: 5 })
  const params = sidecar.last('write_stdin').params
  assert.equal(params.job_id, 'sidecar-job-1')
  assert.equal(params.data_b64, Buffer.from('yes', 'utf8').toString('base64'))
  assert.equal(params.expected_fencing_token, 5)
  assert.deepEqual(answer, { bytesWritten: 3, state: 'working', fencingToken: 6 })
  await stop()
})

test('adapter: writeStdin refuses an empty payload before the wire', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers())
  const id = await startedJob(registry, sidecar)
  await assert.rejects(() => registry.writeStdin(id, ''), /non-empty string or byte array/)
  assert.equal(sidecar.count('write_stdin'), 0)
  await stop()
})

test('adapter: applyWatchdogVerdict maps every verdict parameter and adopts the settle', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers({
    apply_watchdog_verdict: () => ({
      job_id: 'sidecar-job-1',
      verdict: 'TERMINATE_AND_POSTMORTEM',
      state: 'cancelled',
      fencing_token: 7,
      stopped: true,
      failure_class: 'watchdog_terminated',
    }),
  }))
  const id = await startedJob(registry, sidecar)
  const outcome = await registry.applyWatchdogVerdict(id, {
    expectedFencingToken: 6,
    verdict: 'TERMINATE_AND_POSTMORTEM',
    promptExcerpt: 'Password:',
    extendMs: 1_500,
    reason: 'stalled 90s',
  })
  assert.deepEqual(sidecar.last('apply_watchdog_verdict').params, {
    job_id: 'sidecar-job-1',
    expected_fencing_token: 6,
    verdict: 'TERMINATE_AND_POSTMORTEM',
    reason: 'stalled 90s',
    extend_ms: 1_500,
    prompt_excerpt: 'Password:',
  })
  assert.deepEqual(outcome, {
    verdict: 'TERMINATE_AND_POSTMORTEM',
    state: 'cancelled',
    fencingToken: 7,
    stopped: true,
    failureClass: 'watchdog_terminated',
  })
  assert.equal(registry.get(id).status, 'killed')
  assert.match(registry.get(id).detail, /watchdog_terminated/)
  await stop()
})

test('adapter: a stale token surfaces as -32009 with the current token attached', async () => {
  const stale = new SidecarRpcError(-32009, 'ERR_STALE_FENCING_TOKEN', {
    method: 'apply_watchdog_verdict',
    data: { current_fencing_token: 9, state: 'working' },
  })
  const { sidecar, registry, stop } = await compose(idleHandlers({
    apply_watchdog_verdict: () => { throw stale },
    renew_lease: () => { throw stale },
  }))
  const id = await startedJob(registry, sidecar)
  await assert.rejects(
    () => registry.applyWatchdogVerdict(id, { expectedFencingToken: 1, verdict: 'RENEW_LEASE', reason: 'heartbeat' }),
    (failure) => {
      assert.ok(failure instanceof SidecarRpcError, 'the wire error is not re-wrapped')
      assert.equal(failure.wireCode, -32009)
      assert.equal(failure.jobCode, 'JOB_OWNER_NOT_LIVE', 'the seam code routes a lost lease')
      assert.deepEqual(failure.data, { current_fencing_token: 9, state: 'working' })
      assert.equal(isStaleFencingToken(failure), true)
      return true
    },
  )
  await stop()
})

test('adapter: query_health carries the fencing token into the mirror (M4)', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers({
    query_health: () => ({ ...queryHealthResult(), fencing_token: 9 }),
    apply_watchdog_verdict: params => ({
      job_id: 'sidecar-job-1',
      verdict: params.verdict,
      state: 'working',
      fencing_token: params.expected_fencing_token + 1,
      stopped: false,
    }),
  }))
  const id = await startedJob(registry, sidecar)
  await until(() => registry._store.get(id).fencingToken === 9, { label: 'health fencing token adopted' })
  const outcome = await registry.applyWatchdogVerdict(id, { verdict: 'RENEW_LEASE', reason: 'heartbeat' })
  assert.equal(sidecar.last('apply_watchdog_verdict').params.expected_fencing_token, 9, 'the verdict quotes the token query_health reported')
  assert.equal(outcome.fencingToken, 10)
  await stop()
})

test('adapter: a verdict refused by the fencing CAS retries with the current token (M4)', async () => {
  const tokens = []
  const { sidecar, registry, stop } = await compose(idleHandlers({
    apply_watchdog_verdict: (params) => {
      tokens.push(params.expected_fencing_token)
      if (params.expected_fencing_token !== 9) {
        throw new SidecarRpcError(-32009, 'ERR_STALE_FENCING_TOKEN', {
          method: 'apply_watchdog_verdict',
          data: { current_fencing_token: 9, state: 'working' },
        })
      }
      return { job_id: 'sidecar-job-1', verdict: params.verdict, state: 'working', fencing_token: 10, stopped: false }
    },
  }))
  const id = await startedJob(registry, sidecar)
  const outcome = await registry.applyWatchdogVerdict(id, { verdict: 'RENEW_LEASE', reason: 'heartbeat' })
  assert.deepEqual(tokens, [1, 9], 'the refusal wrote nothing, so the same verdict is re-sent with the current token')
  assert.equal(outcome.fencingToken, 10)
  assert.equal(registry._store.get(id).fencingToken, 10)
  await stop()
})

test('adapter: a caller-supplied token still surfaces its own refusal (M4)', async () => {
  const stale = new SidecarRpcError(-32009, 'ERR_STALE_FENCING_TOKEN', {
    method: 'apply_watchdog_verdict',
    data: { current_fencing_token: 9, state: 'working' },
  })
  const tokens = []
  const { sidecar, registry, stop } = await compose(idleHandlers({
    apply_watchdog_verdict: (params) => {
      tokens.push(params.expected_fencing_token)
      throw stale
    },
  }))
  const id = await startedJob(registry, sidecar)
  await assert.rejects(
    () => registry.applyWatchdogVerdict(id, { expectedFencingToken: 1, verdict: 'RENEW_LEASE', reason: 'heartbeat' }),
    (failure) => failure === stale,
  )
  assert.deepEqual(tokens, [1], 'an explicit token is never silently replaced')
  await stop()
})

test('adapter: the escalation event is relayed and the reviewer verdict is applied with the current token', async () => {
  const state = { events: [] }
  const { sidecar, registry, stop } = await compose({
    ...idleHandlers({
      apply_watchdog_verdict: params => ({
        job_id: params.job_id,
        verdict: params.verdict,
        state: 'working',
        fencing_token: 12,
        lease_expires_at_ms: Date.now() + 15_000,
      }),
    }),
    attach_events: () => ({ events: state.events }),
  })
  const seen = []
  registry.events.subscribe({ owners: 'all' }, event => seen.push(event))
  const id = await startedJob(registry, sidecar)
  const reviewed = []
  registry.watchdogReviewer = async (context) => {
    reviewed.push(context)
    return 'RENEW_LEASE'
  }
  state.events = [{
    seq: 1,
    job_id: 'sidecar-job-1',
    kind: 'watchdog_escalation',
    payload_json: JSON.stringify({ reason: 'no cpu for 30s', health: { cpu_delta_ms: 0 }, tail_excerpt: 'waiting' }),
  }]
  await until(() => sidecar.count('apply_watchdog_verdict') === 1, { label: 'reviewer verdict' })
  const params = sidecar.last('apply_watchdog_verdict').params
  assert.equal(params.verdict, 'RENEW_LEASE', 'the reviewer verdict is the one applied')
  assert.equal(params.expected_fencing_token, 1, 'the token the mirror holds at that moment')
  assert.equal(reviewed.length, 1)
  assert.equal(reviewed[0].jobId, id, 'the reviewer sees the registry id, not the wire id')
  assert.deepEqual(reviewed[0].health, { cpu_delta_ms: 0 })
  assert.equal(reviewed[0].tail, 'waiting')
  assert.equal(seen.filter(event => event.type === 'watchdog_escalation').length, 1, 'one escalation, not one per pump tick')
  await stop()
})

test('adapter: a reviewer that declines or throws reaches no verdict', async () => {
  const state = { events: [], seq: 1 }
  const { sidecar, registry, stop } = await compose({
    ...idleHandlers(),
    attach_events: () => ({ events: state.events }),
  })
  await startedJob(registry, sidecar)
  state.events = [{ seq: 1, job_id: 'sidecar-job-1', kind: 'watchdog_escalation', payload_json: '{"reason":"quiet"}' }]
  registry.watchdogReviewer = async () => { throw new Error('reviewer bug') }
  await until(() => registry.get(registry.list()[0].id).status === 'running', { label: 'job alive' })
  await new Promise(resolve => setTimeout(resolve, 60))
  assert.equal(sidecar.count('apply_watchdog_verdict'), 0, 'a throwing reviewer applies nothing')
  assert.equal(registry.get(registry.list()[0].id).status, 'running', 'and the job keeps running')
  registry.watchdogReviewer = async () => undefined
  state.events = [{ seq: 2, job_id: 'sidecar-job-1', kind: 'watchdog_escalation', payload_json: '{"reason":"quiet"}' }]
  await new Promise(resolve => setTimeout(resolve, 60))
  assert.equal(sidecar.count('apply_watchdog_verdict'), 0, 'a declining reviewer applies nothing')
  await stop()
})

test('adapter: input_required and foreground_nudge reach subscribers with the job projection', async () => {
  const state = { events: [] }
  const { sidecar, registry, stop } = await compose({
    ...idleHandlers(),
    attach_events: () => ({ events: state.events }),
  })
  const seen = []
  registry.events.subscribe({ owners: 'all' }, event => seen.push(event))
  const id = await startedJob(registry, sidecar)
  state.events = [
    { seq: 1, job_id: 'sidecar-job-1', kind: 'input_required', payload_json: JSON.stringify({ prompt_excerpt: 'Password:', reason: 'echo disabled', fencing_token: 3 }) },
    { seq: 2, job_id: 'sidecar-job-1', kind: 'foreground_nudge', payload_json: JSON.stringify({ reason: 'asks for the user', fencing_token: 4 }) },
  ]
  await until(() => seen.some(event => event.type === 'foreground_nudge'), { label: 'both events' })
  const required = seen.find(event => event.type === 'input_required')
  const nudge = seen.find(event => event.type === 'foreground_nudge')
  assert.equal(required.promptExcerpt, 'Password:')
  assert.equal(required.fencingToken, 3)
  assert.equal(required.job.id, id)
  assert.equal(nudge.reason, 'asks for the user')
  assert.equal(nudge.fencingToken, 4)
  assert.equal(registry.get(id).status, 'running', 'a prompt-waiting job is still the caller\'s job')
  await stop()
})


test('adapter: the sidecar spawn options hide the window and never detach', () => {
  const calls = []
  const proc = spawnSidecar({
    exe: 'dsh-win-jobd.exe',
    args: ['--serve', '--state-dir', 'C:/state'],
    env: { DSH_TEST: '1' },
    spawnImpl: (exe, args, options) => {
      calls.push({ exe, args, options })
      return { pid: 1 }
    },
  })
  assert.equal(proc.pid, 1)
  assert.equal(calls.length, 1)
  assert.equal(calls[0].exe, 'dsh-win-jobd.exe')
  assert.deepEqual(calls[0].args, ['--serve', '--state-dir', 'C:/state'])
  assert.equal(calls[0].options.windowsHide, true)
  assert.equal(calls[0].options.detached, false, 'a detached sidecar would outlive its owner')
  assert.deepEqual([...calls[0].options.stdio], ['ignore', 'pipe', 'pipe'])
  assert.equal(SIDECAR_SPAWN_OPTIONS.windowsHide, true)
  assert.equal(SIDECAR_SPAWN_OPTIONS.detached, false)
  assert.throws(() => spawnSidecar({ exe: '' }), /non-empty string/)
})

test('adapter: launchSidecar reads the banner from a --serve child with the same hidden options', async () => {
  const stateDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-adapter-launch-'))
  const observed = []
  class FakeChild extends EventEmitter {
    constructor() {
      super()
      this.pid = 5150
      this.exitCode = null
      this.signalCode = null
      this.stdout = Object.assign(new EventEmitter(), { setEncoding: () => {} })
      this.stderr = Object.assign(new EventEmitter(), { setEncoding: () => {} })
    }

    kill() {
      this.exitCode = 0
      this.emit('exit', 0, null)
      return true
    }
  }
  try {
    const handle = await launchSidecar({
      exe: 'dsh-win-jobd.exe',
      stateDir,
      pipe: 'dsh-test-pipe',
      logLevel: 'warn',
      spawnImpl: (exe, args, options) => {
        observed.push({ exe, args, options })
        const child = new FakeChild()
        setImmediate(() => {
          child.stdout.emit('data', JSON.stringify({
            pipe: '\\\\.\\pipe\\dsh-test-pipe',
            token: 'a'.repeat(64),
            lock: path.join(stateDir, 'jobd.lock.json'),
            pid: 5150,
            proto_version: 1,
          }) + '\n')
        })
        return child
      },
    })
    assert.equal(observed.length, 1)
    assert.deepEqual(observed[0].args, ['--serve', '--state-dir', stateDir, '--pipe', 'dsh-test-pipe', '--log-level', 'warn'])
    assert.equal(observed[0].options.windowsHide, true)
    assert.equal(observed[0].options.detached, false)
    assert.equal(handle.pipe, '\\\\.\\pipe\\dsh-test-pipe')
    assert.equal(handle.token, 'a'.repeat(64))
    assert.equal(handle.pid, 5150)
    assert.equal(typeof handle.stop, 'function')
  } finally {
    fs.rmSync(stateDir, { recursive: true, force: true })
  }
})

test('adapter: ensureSidecar wires a client once and stops what it launched', async () => {
  const ctx = new Context()
  const launched = []
  const transports = []
  const fiber = ctx.plugin(WinJobdRegistry, {
    pollMs: POLL_MS,
    log: () => {},
    launchSidecar: async (configuration) => {
      launched.push(configuration)
      return { pipe: 'p', token: 't', stop: async () => { launched.push({ stopped: true }) } }
    },
    transportForSidecar: () => {
      const transport = { call: async () => ({ events: [] }) }
      transports.push(transport)
      return transport
    },
  })
  await fiber
  const registry = ctx.jobs
  assert.equal(registry.client, null, 'no transport is wired before ensureSidecar')
  const first = await registry.ensureSidecar({ exe: 'dsh-win-jobd.exe', stateDir: 'C:/state' })
  const second = await registry.ensureSidecar({ exe: 'dsh-win-jobd.exe', stateDir: 'C:/state' })
  assert.equal(first, second, 'a second call reuses the launched sidecar')
  assert.equal(launched.length, 1, 'exactly one spawn')
  assert.equal(launched[0].exe, 'dsh-win-jobd.exe')
  assert.equal(launched[0].stateDir, 'C:/state')
  assert.equal(transports.length, 1)
  assert.ok(registry.client instanceof SidecarClient)
  await fiber.dispose()
  await until(() => launched.some(entry => entry.stopped === true), { label: 'sidecar shutdown' })
})

test('adapter: an unknown verdict is refused locally', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers())
  const id = await startedJob(registry, sidecar)
  await assert.rejects(() => registry.applyWatchdogVerdict(id, { verdict: 'KILL_IT', reason: 'x' }), /watchdog verdict must be one of/)
  assert.equal(sidecar.count('apply_watchdog_verdict'), 0)
  await stop()
})

test('adapter: replayed event fencing tokens advance the mirror and never regress', async () => {
  // The daemon's probe loop bumps the token on every auto_renewed window, and that
  // payload carries no token; only the top-level RegistryEvent.fencing_token has it.
  const state = { events: [] }
  const verdictTokens = []
  const { sidecar, registry, stop } = await compose(idleHandlers({
    start_job: () => {
      // Events exist only once the job has been spawned, as on the real daemon.
      state.events.push(
        { seq: 1, job_id: 'sidecar-job-1', ts_ms: 1, fencing_token: 1, kind: 'registered', payload_json: '{"state":"spawning"}' },
        { seq: 2, job_id: 'sidecar-job-1', ts_ms: 2, fencing_token: 7, kind: 'auto_renewed', payload_json: '{"state":"working"}' },
      )
      return startJobResult({ fencing_token: 1 })
    },
    attach_events: params => ({ events: state.events.filter(event => event.seq > params.since_seq) }),
    apply_watchdog_verdict: params => {
      verdictTokens.push(params.expected_fencing_token)
      return {
        job_id: 'sidecar-job-1',
        verdict: params.verdict,
        state: 'working',
        fencing_token: verdictTokens.length === 1 ? 9 : 11,
      }
    },
  }))
  registry.attachController('test')
  const id = registry.start({ kind: 'bash', label: 'quiet' })
  await until(() => sidecar.calls.some(call => call.method === 'attach_events' && call.params.since_seq === 2), {
    label: 'auto_renewed event applied',
  })
  await registry.applyWatchdogVerdict(id, { verdict: 'NUDGE_FOREGROUND', reason: 'from the replayed token' })
  assert.equal(verdictTokens[0], 7, 'the mirror used the fencing token carried by the auto_renewed event')

  // An event emitted before the verdict reply but replayed after it must not pull the
  // mirror back: fencing tokens only increase, so the mirror keeps the highest seen.
  state.events.push({ seq: 3, job_id: 'sidecar-job-1', ts_ms: 3, fencing_token: 6, kind: 'auto_renewed', payload_json: '{"state":"working"}' })
  await until(() => sidecar.calls.some(call => call.method === 'attach_events' && call.params.since_seq === 3), {
    label: 'stale replayed event applied',
  })
  await registry.applyWatchdogVerdict(id, { verdict: 'NUDGE_FOREGROUND', reason: 'after the replay race' })
  assert.deepEqual(verdictTokens, [7, 9], 'the verdict reply token 9 wins over the replayed event token 6')
  await stop()
})

test('adapter: renew_lease that loses the CAS retries with the current token instead of failing the job', async () => {
  const renewTokens = []
  const settled = []
  const { sidecar, registry, stop } = await compose(idleHandlers({
    start_job: () => ({ ...startJobResult({ fencing_token: 1 }), lease_expires_at_ms: Date.now() - 1 }),
    renew_lease: params => {
      renewTokens.push(params.expected_fencing_token)
      if (params.expected_fencing_token === 1) {
        throw new SidecarRpcError(-32009, 'ERR_STALE_FENCING_TOKEN', {
          method: 'renew_lease',
          data: { current_fencing_token: 5, state: 'working' },
        })
      }
      return { fencing_token: 6, lease_expires_at_ms: Date.now() + 60_000 }
    },
  }))
  registry.attachController('test')
  registry.events.subscribe({ owners: 'all' }, event => {
    if (event.type === 'settled') settled.push(event)
  })
  const id = registry.start({ kind: 'bash', label: 'quiet' })
  await until(() => renewTokens.length >= 2, { label: 'renewal retry' })
  assert.deepEqual(renewTokens.slice(0, 2), [1, 5], 'the stale CAS reply supplies the token for the retry')
  await sleep(50)
  assert.equal(registry.get(id).status, 'running', 'a CAS race with the daemon probe loop must not fail the job')
  assert.equal(settled.length, 0, 'no settled event is emitted for a healthy job')
  assert.equal(sidecar.count('renew_lease'), 2, 'the retry succeeds with the fresh token and stops renewing')
  await stop()
})

test('adapter: renew_lease refused on a terminal row neither retries nor fails the job', async () => {
  const renewTokens = []
  const settled = []
  let reads = 0
  const { registry, stop } = await compose(idleHandlers({
    start_job: () => ({ ...startJobResult({ fencing_token: 1 }), lease_expires_at_ms: Date.now() - 1 }),
    read_output: () => {
      reads += 1
      return reads === 1 ? readOutputResult({ text: '' }) : readOutputResult({ text: '', state: 'completed', exit_code: 0 })
    },
    renew_lease: params => {
      renewTokens.push(params.expected_fencing_token)
      throw new SidecarRpcError(-32009, 'ERR_STALE_FENCING_TOKEN', {
        method: 'renew_lease',
        data: { current_fencing_token: 6, state: 'completed' },
      })
    },
  }))
  registry.attachController('test')
  registry.events.subscribe({ owners: 'all' }, event => {
    if (event.type === 'settled') settled.push(event)
  })
  const id = registry.start({ kind: 'bash', label: 'just-finished' })
  await until(() => registry.get(id).status === 'completed', { label: 'terminal drain settlement' })
  await sleep(50)
  assert.deepEqual(renewTokens, [1], 'a terminal row needs no retry and a settled row needs no renewal')
  assert.equal(settled.length, 1, 'the job settles once, from read_output, as completed')
  assert.equal(settled[0].job.status, 'completed')
  await stop()
})
