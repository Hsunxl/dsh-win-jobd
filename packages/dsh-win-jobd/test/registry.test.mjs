import assert from 'node:assert/strict'
import { dirname, join } from 'node:path'
import {
  FakeSidecar,
  cordisUrl,
  jobSeamUrl,
  queryHealthResult,
  readOutputResult,
  sleep,
  startJobResult,
  suiteTest as test,
  until,
} from './_fixture.mjs'

process.env.DSH_JOBS_SEAM_URL = jobSeamUrl()

const { Context } = await import(cordisUrl())
const { JobError } = await import(jobSeamUrl())
const { WinJobdRegistry, SIDECAR_JOB_STATE, seamStatusFor } = await import('../src/registry.mjs')

const POLL_MS = 5

/**
 * Compose the registry inside a throwaway context with a scripted sidecar.
 * @param {Record<string, Function>} handlers - per-method sidecar responders.
 * @param {Record<string, unknown>} [config] - registry config overrides.
 * @returns {Promise<{ ctx: any, sidecar: FakeSidecar, registry: any, stop: () => Promise<void> }>}
 */
async function compose(handlers, config = {}) {
  const ctx = new Context()
  const sidecar = new FakeSidecar(handlers)
  const fiber = ctx.plugin(WinJobdRegistry, {
    transport: sidecar,
    pollMs: POLL_MS,
    log: () => {},
    ...config,
  })
  await fiber
  return {
    ctx,
    sidecar,
    registry: ctx.jobs,
    stop: async () => {
      await fiber.dispose()
    },
  }
}

/**
 * Start one job and wait until the sidecar accepted it.
 * @param {any} registry - composed registry.
 * @param {any} sidecar - scripted sidecar.
 * @param {string} [label] - command line shown as the job label.
 * @returns {Promise<string>} registry-issued job id.
 */
async function startedJob(registry, sidecar, label = 'long') {
  registry.attachController('test')
  const id = registry.start({ kind: 'bash', label })
  await until(() => sidecar.count('start_job') === 1, { label: 'start_job call' })
  return id
}

/** Responders that keep one job alive but silent. */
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

test('registry: loading the plugin registers ctx.jobs as this implementation', async () => {
  const { ctx, registry, stop } = await compose(idleHandlers())
  assert.ok(registry instanceof WinJobdRegistry)
  assert.ok(ctx.jobs instanceof WinJobdRegistry, 'ctx.jobs resolves to this implementation')
  assert.equal(ctx.jobs.name, 'jobs', 'the seam binds the service name itself')
  await stop()
})

test('registry: start maps a JobSpec onto start_job with snake_case fields', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers())
  registry.attachController('test')
  const id = registry.start({ kind: 'bash', label: 'cmd /c echo hi' })
  assert.match(id, /^bash-[0-9a-f]{16}$/)
  await until(() => sidecar.count('start_job') === 1, { label: 'start_job call' })
  const params = sidecar.last('start_job').params
  assert.equal(params.session_id, 'unowned', 'an unowned spec is recorded under the sentinel session')
  assert.equal(params.command, 'cmd /c echo hi', 'the label is the command line for shell producers')
  assert.equal(params.mode, 'pipe')
  assert.equal(params.done_condition, '')
  assert.equal(params.lease_ms, 60_000)
  assert.ok(params.cwd.length > 0, 'a cwd is always sent')
  assert.match(params.log_path, /bash-[0-9a-f]{16}\.log$/)
  await until(() => registry.get(id).status === 'running', { label: 'adoption' })
  await stop()
})

test('registry: a spec command override wins over the label', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers(), {
    commandFor: spec => 'pwsh -Command ' + spec.label,
    cwdFor: () => 'D:/work',
    logDir: 'D:/work/logs',
  })
  registry.attachController('test')
  registry.start({ kind: 'bash', label: 'Get-Date' })
  await until(() => sidecar.count('start_job') === 1, { label: 'start_job call' })
  const params = sidecar.last('start_job').params
  assert.equal(params.command, 'pwsh -Command Get-Date')
  assert.equal(params.cwd, 'D:/work')
  assert.equal(dirname(params.log_path), dirname(join('D:/work/logs', 'x')), 'the configured log directory is used')
  await stop()
})

test('registry: start refuses work while no controller is attached', async () => {
  const { registry, stop } = await compose(idleHandlers())
  assert.throws(() => registry.start({ kind: 'bash', label: 'x' }), (error) => {
    assert.ok(error instanceof JobError)
    assert.equal(error.code, 'JOB_CONTROLLER_UNAVAILABLE')
    return true
  })
  await stop()
})

test('registry: a refused start settles the record failed with the symbolic code', async () => {
  const { registry, stop } = await compose(idleHandlers({
    start_job: () => {
      throw Object.assign(new Error('quarantined'), { name: 'SidecarRpcError', wireCode: -32010 })
    },
  }))
  registry.attachController('test')
  const id = registry.start({ kind: 'bash', label: 'x' })
  await until(() => registry.get(id).status === 'failed', { label: 'settlement' })
  assert.match(registry.get(id).detail, /ERR_CWD_QUARANTINED|quarantined/)
  await stop()
})

test('registry: the drain mirrors log bytes and readAt advances by absolute offset', async () => {
  const reads = [
    readOutputResult({ text: 'hello\n', offset_bytes: 0 }),
    readOutputResult({ text: 'world\n', offset_bytes: 6 }),
    readOutputResult({ text: '', offset_bytes: 12 }),
  ]
  let index = 0
  const { registry, stop } = await compose(idleHandlers({
    read_output: () => reads[Math.min(index++, reads.length - 1)],
  }))
  registry.attachController('test')
  const id = registry.start({ kind: 'bash', label: 'emit' })
  await until(() => registry.get(id).output.total === 12, { label: 'mirrored output' })

  const first = registry.readAt(id, 0)
  assert.deepEqual(first.chunks.map(chunk => chunk.text), ['hello\n', 'world\n'])
  assert.equal(first.next, 12)
  assert.equal(first.lossy, false)

  const resumed = registry.readAt(id, 6)
  assert.deepEqual(resumed.chunks.map(chunk => chunk.text), ['world\n'], 'a mid-chunk offset returns the whole chunk')
  assert.equal(resumed.next, 12)

  const beyond = registry.readAt(id, 12)
  assert.deepEqual(beyond.chunks, [])
  assert.equal(beyond.next, 12)
  await stop()
})

test('registry: read consumes the model cursor while readAt never moves it', async () => {
  let index = 0
  const { registry, stop } = await compose(idleHandlers({
    read_output: () => (index++ === 0
      ? readOutputResult({ text: 'abc' })
      : readOutputResult({ text: '', offset_bytes: 3 })),
  }))
  registry.attachController('test')
  const id = registry.start({ kind: 'bash', label: 'emit' })
  await until(() => registry.get(id).output.total === 3, { label: 'mirrored output' })

  assert.deepEqual(registry.readAt(id, 0).chunks.map(chunk => chunk.text), ['abc'])
  const consumed = registry.read(id)
  assert.deepEqual(consumed.chunks.map(chunk => chunk.text), ['abc'])
  assert.equal(consumed.job.output.total, 3)
  assert.deepEqual(registry.read(id).chunks, [], 'the model cursor advanced past the only chunk')
  assert.deepEqual(registry.readAt(id, 0).chunks.map(chunk => chunk.text), ['abc'], 'readAt still sees the retained bytes')
  await stop()
})

test('registry: readAt rejects a negative or non-integer offset', async () => {
  const { registry, stop } = await compose(idleHandlers())
  registry.attachController('test')
  const id = registry.start({ kind: 'bash', label: 'x' })
  assert.throws(() => registry.readAt(id, -1), /invalid output read offset/)
  assert.throws(() => registry.readAt(id, 1.5), /invalid output read offset/)
  assert.throws(() => registry.readAt('bash-0000000000000000', 0), (error) => {
    assert.equal(error.code, 'JOB_NOT_FOUND')
    return true
  })
  await stop()
})

test('registry: kill forwards a forced stop under the fencing token and settles killed', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers())
  registry.attachController('test')
  const id = registry.start({ kind: 'bash', label: 'long' })
  await until(() => sidecar.count('start_job') === 1, { label: 'start_job call' })
  assert.equal(registry.kill(id, undefined, 'user asked'), 'requested')
  await until(() => sidecar.count('stop_job') === 1, { label: 'stop_job call' })
  const params = sidecar.last('stop_job').params
  assert.equal(params.force_user_stop, true)
  assert.equal(params.expected_fencing_token, 1, 'the fencing token from start_job is forwarded')
  assert.equal(params.reason, 'user asked')
  const settled = await registry.wait(id, 500)
  assert.equal(settled.status, 'killed')
  assert.match(settled.detail, /user asked/)
  assert.equal(registry.kill(id), 'already-finished')
  await stop()
})

test('registry: wait resolves on a self-completed job and records the exit code', async () => {
  let reads = 0
  const { registry, stop } = await compose(idleHandlers({
    read_output: () => {
      reads += 1
      if (reads < 2) return readOutputResult({ text: 'done\n' })
      return readOutputResult({ text: '', offset_bytes: 5, state: 'completed', exit_code: 3 })
    },
  }))
  registry.attachController('test')
  const id = registry.start({ kind: 'bash', label: 'exit 3' })
  const settled = await registry.wait(id, 1000)
  assert.equal(settled.status, 'completed')
  assert.equal(settled.exitCode, 3)
  assert.match(settled.detail, /exit code: 3/)
  assert.equal(settled.output.total, 5)
  await stop()
})

test('registry: remove refuses a live job and forwards the settled one', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers({
    read_output: () => readOutputResult({ text: 'x', state: 'completed', exit_code: 0 }),
  }))
  registry.attachController('test')
  const id = registry.start({ kind: 'bash', label: 'x' })
  assert.throws(() => registry.remove(id), /is still running; kill it and wait for settlement before removing it/)
  await stop()
})

test('registry: a settled job can be removed and stops being listed', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers({
    read_output: () => readOutputResult({ text: 'x', state: 'completed', exit_code: 0 }),
  }))
  registry.attachController('test')
  const id = registry.start({ kind: 'bash', label: 'x' })
  await registry.wait(id, 1000)
  assert.equal(registry.list().length, 1)
  registry.remove(id)
  assert.equal(registry.list().length, 0)
  await until(() => sidecar.count('remove_job') === 1, { label: 'remove_job call' })
  assert.throws(() => registry.get(id), (error) => {
    assert.equal(error.code, 'JOB_NOT_FOUND')
    return true
  })
  await stop()
})

test('registry: subscribers hear registered, output, settled and removed', async () => {
  const seen = []
  const { registry, stop } = await compose(idleHandlers({
    read_output: () => readOutputResult({ text: 'hi', state: 'completed', exit_code: 0 }),
  }))
  registry.attachController('test')
  registry.events.subscribe({ owners: 'all' }, event => seen.push(event.type))
  const id = registry.start({ kind: 'bash', label: 'hi' })
  await registry.wait(id, 1000)
  registry.remove(id)
  assert.ok(seen.includes('registered'))
  assert.ok(seen.includes('output'))
  assert.ok(seen.includes('settled'))
  assert.ok(seen.includes('removed'))
  assert.equal(seen[0], 'registered', 'the first event a job announces is its registration')
  await stop()
})

test('registry: an owned job is fenced to its session and a foreign filter hears nothing', async () => {
  const ctx = new Context()
  const sidecar = new FakeSidecar(idleHandlers())
  const session = { append: () => {} }
  ctx.provide('agents', { get: id => (id === 'session-1' ? { id: 'session-1', session } : undefined) })
  const fiber = ctx.plugin(WinJobdRegistry, { transport: sidecar, pollMs: POLL_MS, log: () => {} })
  await fiber
  const registry = ctx.jobs
  registry.attachController('test')
  const foreign = []
  registry.events.subscribe({ owner: 'session-2' }, event => foreign.push(event))
  const id = registry.start({ kind: 'bash', label: 'owned', owner: 'session-1' })
  assert.equal(registry.list('session-2').length, 0)
  assert.throws(() => registry.get(id, 'session-2'), (error) => {
    assert.equal(error.code, 'JOB_FOREIGN_SESSION')
    return true
  })
  assert.equal(registry.get(id, 'session-1').owner, 'session-1')
  assert.equal(foreign.length, 0, 'another session does not hear this job')
  await until(() => sidecar.count('start_job') === 1, { label: 'start_job call' })
  assert.equal(sidecar.last('start_job').params.session_id, 'session-1')
  await fiber.dispose()
})

test('registry: ownership without an agent registry is refused', async () => {
  const { registry, stop } = await compose(idleHandlers())
  registry.attachController('test')
  assert.throws(() => registry.start({ kind: 'bash', label: 'x', owner: 'session-1' }), (error) => {
    assert.equal(error.code, 'JOB_OWNER_REGISTRY_UNAVAILABLE')
    return true
  })
  await stop()
})

test('registry: an ownership claim for a session with no live agent is refused', async () => {
  const ctx = new Context()
  const sidecar = new FakeSidecar(idleHandlers())
  ctx.provide('agents', { get: () => undefined })
  const fiber = ctx.plugin(WinJobdRegistry, { transport: sidecar, pollMs: POLL_MS, log: () => {} })
  await fiber
  const registry = ctx.jobs
  registry.attachController('test')
  assert.throws(() => registry.start({ kind: 'bash', label: 'x', owner: 'session-9' }), (error) => {
    assert.equal(error.code, 'JOB_OWNER_NOT_LIVE')
    return true
  })
  await fiber.dispose()
})

test('registry: the per-owner ceiling rejects with the limit code', async () => {
  const { registry, stop } = await compose(idleHandlers(), { maxConcurrentJobs: 1 })
  registry.attachController('test')
  registry.start({ kind: 'bash', label: 'first' })
  assert.throws(() => registry.start({ kind: 'bash', label: 'second' }), (error) => {
    assert.ok(error instanceof JobError)
    assert.equal(error.code, 'JOB_LIMIT_REACHED')
    return true
  })
  await stop()
})

test('registry: renewal of an expiring lease forwards the fencing token', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers({
    start_job: () => ({ ...startJobResult({ fencing_token: 4 }), lease_expires_at_ms: Date.now() - 1 }),
    read_output: () => readOutputResult({ text: '' }),
  }), { leaseMs: 60_000 })
  registry.attachController('test')
  registry.start({ kind: 'bash', label: 'x' })
  await until(() => sidecar.count('renew_lease') >= 1, { label: 'renew_lease call' })
  const params = sidecar.last('renew_lease').params
  assert.equal(params.expected_fencing_token, 4, 'the token issued by start_job is presented')
  assert.equal(params.lease_ms, 60_000)
  await stop()
})

test('registry: attaching a controller replays registry events from the stored sequence', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers())
  registry.attachController('first')
  registry.attachController('second')
  await until(() => sidecar.count('attach_events') === 2, { label: 'attach_events replay' })
  assert.deepEqual(sidecar.calls.filter(call => call.method === 'attach_events').map(call => call.params.since_seq), [0, 0])
  await stop()
})

test('registry: a refused drain start is reported without leaking the payload', async () => {
  const { registry, stop } = await compose(idleHandlers({
    start_job: () => {
      throw new Error('spawn refused')
    },
  }))
  registry.attachController('test')
  const id = registry.start({ kind: 'bash', label: 'nope' })
  await until(() => registry.get(id).status === 'failed', { label: 'settlement' })
  assert.match(registry.get(id).detail, /start_job refused: spawn refused/)
  await stop()
})

test('registry: disposal stops live work', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers())
  registry.attachController('test')
  registry.start({ kind: 'bash', label: 'live' })
  await until(() => sidecar.count('start_job') === 1, { label: 'start_job call' })
  await stop()
  assert.ok(sidecar.count('stop_job') >= 1, 'teardown asked the sidecar to stop the live job')
})

test('registry: the seam state projection covers every wire state', () => {
  assert.equal(seamStatusFor(SIDECAR_JOB_STATE.SPAWNING), 'running')
  assert.equal(seamStatusFor(SIDECAR_JOB_STATE.WORKING), 'running')
  assert.equal(seamStatusFor(SIDECAR_JOB_STATE.SUSPECTED_STALL), 'running')
  assert.equal(seamStatusFor(SIDECAR_JOB_STATE.INPUT_REQUIRED), 'running')
  assert.equal(seamStatusFor(SIDECAR_JOB_STATE.STOPPING), 'stopping')
  assert.equal(seamStatusFor(SIDECAR_JOB_STATE.COMPLETED), 'completed')
  assert.equal(seamStatusFor(SIDECAR_JOB_STATE.CANCELLED), 'killed')
  assert.equal(seamStatusFor(SIDECAR_JOB_STATE.FAILED), 'failed')
  assert.equal(seamStatusFor(SIDECAR_JOB_STATE.UNCERTAIN), 'stopping', 'quarantined, not terminal')
})

test('registry: an uncertain row stays live and quarantined until the sidecar settles it (M5)', async () => {
  const current = { state: SIDECAR_JOB_STATE.WORKING }
  const { sidecar, registry, stop } = await compose(idleHandlers({
    read_output: () => readOutputResult({ text: '', state: current.state }),
    query_health: () => queryHealthResult({ state: current.state }),
  }))
  const id = await startedJob(registry, sidecar)
  await until(() => registry.get(id).status === 'running', { label: 'working adopted' })

  current.state = SIDECAR_JOB_STATE.UNCERTAIN
  await until(() => registry.get(id).status === 'stopping', { label: 'uncertain projected as stopping' })
  const quarantined = registry.get(id)
  assert.equal(quarantined.quarantined, true, 'the mirror flags the quarantine')
  assert.equal(quarantined.finishedAt, undefined, 'an uncertain row is not settled')
  assert.equal(quarantined.detail, undefined, 'no terminal detail is invented')
  assert.ok(registry.list().some(job => job.id === id && job.quarantined === true), 'the listing carries the flag')

  current.state = SIDECAR_JOB_STATE.CANCELLED
  await until(() => registry.get(id).status === 'killed', { label: 'the real settlement lands' })
  assert.equal(registry.get(id).quarantined, undefined, 'a settled record carries no quarantine flag')
  assert.notEqual(registry.get(id).finishedAt, undefined)
  await stop()
})

test('registry: the mirror evicts the oldest settled records past maxRecords (L6)', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers({
    read_output: () => readOutputResult({ text: '', state: SIDECAR_JOB_STATE.CANCELLED }),
  }), { maxRecords: 1 })
  const first = await startedJob(registry, sidecar)
  await until(() => registry.get(first).status === 'killed', { label: 'first settled' })

  const second = registry.start({ kind: 'bash', label: 'second' })
  await until(() => sidecar.count('start_job') === 2, { label: 'second start_job' })
  await until(() => registry.get(second).status === 'killed', { label: 'second settled' })

  assert.equal(registry._store.size, 1, 'only the ceiling worth of settled records survives')
  assert.throws(() => registry.get(first), /unknown job/, 'the oldest settled record is gone')
  assert.equal(registry.get(second).status, 'killed', 'the newest settlement is kept')
  await stop()
})

test('registry: a quiet job that exits still settles with its exit code and detail (A1)', async () => {
  // The log never grows after the first tick: the job printed everything before the pump started.
  // A pump that decides "the log did not move, so do not read" would settle this job from the
  // health sample alone, losing `exit_code` and leaving `detail` empty.
  const current = { state: SIDECAR_JOB_STATE.WORKING, exitCode: undefined }
  const { sidecar, registry, stop } = await compose(idleHandlers({
    list_jobs: () => ({
      jobs: [{
        job_id: 'sidecar-job-1',
        state: current.state,
        output_bytes_written: 0,
        exit_code: current.exitCode,
        fencing_token: 1,
        lease_expires_at_ms: Date.now() + 60_000,
      }],
    }),
    read_output: () => readOutputResult({ text: '', state: current.state, exit_code: current.exitCode }),
    query_health: () => queryHealthResult({ state: current.state }),
  }))
  const id = await startedJob(registry, sidecar)
  await until(() => registry.get(id).status === 'running', { label: 'working adopted' })
  const readsBeforeExit = sidecar.count('read_output')

  current.state = SIDECAR_JOB_STATE.COMPLETED
  current.exitCode = 7
  await until(() => registry.get(id).status === 'completed', { label: 'settled completed' })

  const view = registry.get(id)
  assert.equal(view.exitCode, 7, 'the settling read still carries the exit code')
  assert.equal(view.detail, 'exit code: 7', 'the terminal detail is derived from it')
  assert.notEqual(view.finishedAt, undefined)
  assert.ok(
    sidecar.count('read_output') > readsBeforeExit,
    'a state change forces the read even though the byte counter stood still',
  )
  await stop()
})

test('registry: a stale health sample cannot override the row or revive a stopping job (B1)', async () => {
  const current = { rowState: SIDECAR_JOB_STATE.WORKING, healthState: SIDECAR_JOB_STATE.WORKING }
  const { sidecar, registry, stop } = await compose(idleHandlers({
    list_jobs: () => ({
      jobs: [{
        job_id: 'sidecar-job-1',
        state: current.rowState,
        output_bytes_written: 0,
        fencing_token: 1,
        lease_expires_at_ms: Date.now() + 60_000,
      }],
    }),
    read_output: () => readOutputResult({ text: '', state: current.rowState }),
    query_health: () => queryHealthResult({ state: current.healthState }),
  }))
  const id = await startedJob(registry, sidecar)
  await until(() => registry.get(id).status === 'running', { label: 'working adopted' })

  // The row moved to `stopping`; the health record is sampled separately and still says `working`.
  current.rowState = SIDECAR_JOB_STATE.STOPPING
  await until(() => registry.get(id).status === 'stopping', { label: 'stopping adopted' })
  await sleep(POLL_MS * 6)
  assert.equal(registry.get(id).status, 'stopping', 'the older sample must not revive the record')
  assert.equal(registry._store.get(id).wireState, SIDECAR_JOB_STATE.STOPPING)

  // The row settles; a later running projection may not rewrite the record.
  current.rowState = SIDECAR_JOB_STATE.COMPLETED
  await until(() => registry.get(id).status === 'completed', { label: 'settled completed' })
  const settledWireState = registry._store.get(id).wireState
  current.rowState = SIDECAR_JOB_STATE.WORKING
  current.healthState = SIDECAR_JOB_STATE.WORKING
  await registry.refresh('unowned')
  assert.equal(registry.get(id).status, 'completed', 'a settled record keeps its status')
  assert.equal(registry._store.get(id).wireState, settledWireState, 'and the wire state it settled with')
  await stop()
})
