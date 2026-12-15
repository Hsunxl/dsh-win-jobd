import assert from 'node:assert/strict'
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

const POLL_MS = 5

/** A plain owner-agent stub recording followup/inject calls. */
function fakeAgent(id = 's1', status = 'idle') {
  const agent = {
    id,
    status,
    followups: [],
    injected: [],
    followup(message) { agent.followups.push(message) },
    inject(message) { agent.injected.push(message) },
  }
  return agent
}

/** Responders that keep one job alive, silent and event-free unless overridden. */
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

/** Compose the registry with a scripted sidecar and optional owner agents. */
async function compose(handlers, config = {}, options = {}) {
  const ctx = new Context()
  const agents = new Map()
  for (const agent of options.agents ?? []) agents.set(agent.id, agent)
  ctx.provide('agents', { get: id => agents.get(id) })
  const sidecar = new FakeSidecar(handlers)
  const logs = []
  const fiber = ctx.plugin(WinJobdRegistry, {
    transport: sidecar,
    pollMs: POLL_MS,
    log: line => logs.push(String(line)),
    ...config,
  })
  await fiber
  return {
    ctx,
    sidecar,
    logs,
    registry: ctx.jobs,
    stop: async () => {
      await fiber.dispose()
    },
  }
}

/** Build one wire-shaped registry event row. */
function eventRow(seq, kind, payload, overrides = {}) {
  return {
    seq,
    job_id: overrides.job_id ?? 'sidecar-job-1',
    ts_ms: 1000 + seq,
    fencing_token: overrides.fencing_token ?? 2,
    kind,
    payload_json: typeof payload === 'string' ? payload : JSON.stringify(payload),
  }
}

/** Compose one registry with a stateful event feed, subscribe, attach and start one job. */
async function projecting(overrides = {}, config = {}, options = {}) {
  const state = { events: [] }
  const composed = await compose(idleHandlers({
    attach_events: params => ({ events: state.events.filter(event => event.seq > params.since_seq) }),
    ...overrides,
  }), config, options)
  const seen = []
  composed.registry.events.subscribe({ owners: 'all' }, event => seen.push(event))
  composed.registry.attachController('test')
  const id = composed.registry.start({
    kind: 'bash',
    label: options.label ?? 'projected',
    ...(options.owner === undefined ? {} : { owner: options.owner }),
  })
  await until(() => composed.registry._store.get(id)?.sidecarId === 'sidecar-job-1', {
    label: 'start_job adopted',
  })
  return { ...composed, state, seen, id }
}

// ---------------------------------------------------------------------------
// settled projection
// ---------------------------------------------------------------------------

test('event-projection: settled projects payload state, exit_code and failure_class', async () => {
  const fx = await projecting()
  try {
    fx.state.events = [eventRow(1, 'settled', { state: 'failed', exit_code: 7, failure_class: 'exit_code:7' })]
    await until(() => fx.registry.get(fx.id).status === 'failed', { label: 'settled projection' })
    const view = fx.registry.get(fx.id)
    assert.equal(view.status, 'failed')
    assert.equal(view.exitCode, 7)
    assert.equal(view.detail, 'exit_code:7')
    assert.equal(fx.registry._store.get(fx.id).wireState, 'failed')
    const settled = fx.seen.filter(event => event.type === 'settled')
    assert.equal(settled.length, 1)
    assert.equal(settled[0].cause, 'producer')
    assert.equal(settled[0].awaited, false)
    assert.equal(settled[0].job.id, fx.id)
    assert.equal(settled[0].job.status, 'failed')
    assert.equal(settled[0].job.exitCode, 7)
    assert.equal(settled[0].job.detail, 'exit_code:7')
    assert.equal(typeof settled[0].job.finishedAt, 'number')
  } finally {
    await fx.stop()
  }
})

test('event-projection: settled completed adopts exit_code 0 without inventing a detail', async () => {
  const fx = await projecting()
  try {
    fx.state.events = [eventRow(1, 'settled', { state: 'completed', exit_code: 0, failure_class: null })]
    await until(() => fx.registry.get(fx.id).status === 'completed', { label: 'completed projection' })
    const view = fx.registry.get(fx.id)
    assert.equal(view.status, 'completed')
    assert.equal(view.exitCode, 0)
    assert.equal(view.detail, undefined)
    assert.equal(fx.registry._store.get(fx.id).wireState, 'completed')
    assert.equal(fx.seen.filter(event => event.type === 'settled').length, 1)
  } finally {
    await fx.stop()
  }
})

test('event-projection: a stop-settled job surfaces cancelled and keeps the settled seam shape', async () => {
  let stopping = false
  const fx = await projecting({
    read_output: () => readOutputResult({ text: '', state: stopping ? 'stopping' : 'working' }),
    stop_job: () => {
      stopping = true
      return { state: 'stopping', active_processes_after: 1, stages: [] }
    },
  })
  try {
    fx.registry.kill(fx.id, undefined, 'user stop')
    await until(() => fx.sidecar.count('stop_job') === 1, { label: 'stop_job call' })
    await until(() => fx.registry.get(fx.id).status === 'stopping', { label: 'stopping adopted' })
    fx.state.events = [eventRow(1, 'settled', { state: 'cancelled', failure_class: 'stop:cleanup' })]
    await until(() => fx.registry.get(fx.id).status === 'killed', { label: 'cancelled projection' })
    const view = fx.registry.get(fx.id)
    assert.equal(view.status, 'killed')
    assert.equal(view.detail, 'stop:cleanup; user stop')
    assert.equal(view.exitCode, undefined)
    const settled = fx.seen.filter(event => event.type === 'settled')
    assert.equal(settled.length, 1)
    assert.equal(settled[0].cause, 'producer')
    assert.equal(settled[0].job.status, 'killed')
    assert.deepEqual(Object.keys(settled[0]).sort(), ['awaited', 'cause', 'job', 'type'])
  } finally {
    await fx.stop()
  }
})

test('event-projection: settled detail comes from failure_class, detail or notes in that order', async () => {
  const cases = [
    [{ state: 'failed', failure_class: 'cls', detail: 'boom' }, 'cls'],
    [{ state: 'failed', detail: 'boom', notes: 'ignored' }, 'boom'],
    [{ state: 'failed', notes: 'lost handle' }, 'lost handle'],
    [{ state: 'failed', detail: '' }, undefined],
  ]
  for (const [payload, expected] of cases) {
    const fx = await projecting()
    try {
      fx.state.events = [eventRow(1, 'settled', payload)]
      await until(() => fx.registry.get(fx.id).status === 'failed', { label: 'settled detail projection' })
      assert.equal(fx.registry.get(fx.id).detail, expected, `detail for ${JSON.stringify(payload)}`)
    } finally {
      await fx.stop()
    }
  }
})

test('event-projection: settled falls back to the pre-wave-5 derivation when payload.state is absent or unknown', async () => {
  const completed = await projecting()
  try {
    completed.state.events = [eventRow(1, 'settled', { state: 'mystery_state' })]
    await until(() => completed.registry.get(completed.id).status === 'completed', { label: 'unknown state fallback' })
    const view = completed.registry.get(completed.id)
    assert.equal(view.status, 'completed', 'an unknown payload state keeps the local derivation')
    assert.equal(view.exitCode, undefined)
    assert.equal(view.detail, undefined)
  } finally {
    await completed.stop()
  }

  let stopping = false
  const stopped = await projecting({
    read_output: () => readOutputResult({ text: '', state: stopping ? 'stopping' : 'working' }),
    stop_job: () => {
      stopping = true
      return { state: 'stopping', active_processes_after: 1, stages: [] }
    },
  })
  try {
    stopped.registry.kill(stopped.id, undefined, 'fallback kill')
    await until(() => stopped.sidecar.count('stop_job') === 1, { label: 'stop_job call' })
    await until(() => stopped.registry.get(stopped.id).status === 'stopping', { label: 'stopping adopted' })
    stopped.state.events = [eventRow(1, 'settled', {})]
    await until(() => stopped.registry.get(stopped.id).status === 'killed', { label: 'stopping fallback' })
    const view = stopped.registry.get(stopped.id)
    assert.equal(view.status, 'killed', 'a locally stopping record falls back to killed')
    assert.equal(view.detail, 'fallback kill')
    assert.equal(view.exitCode, undefined)
  } finally {
    await stopped.stop()
  }
})

test('event-projection: a settled replay never regresses an already terminal record', async () => {
  const fx = await projecting()
  try {
    fx.state.events = [eventRow(1, 'settled', { state: 'completed', exit_code: 0 })]
    await until(() => fx.registry.get(fx.id).status === 'completed', { label: 'first settle' })
    fx.state.events.push(eventRow(2, 'settled', { state: 'failed', exit_code: 9, failure_class: 'exit_code:9' }))
    await until(() => fx.sidecar.calls.some(call => call.method === 'attach_events' && call.params.since_seq === 2), {
      label: 'second settled event applied',
    })
    await sleep(20)
    const view = fx.registry.get(fx.id)
    assert.equal(view.status, 'completed')
    assert.equal(view.exitCode, 0)
    assert.equal(view.detail, undefined)
    assert.equal(fx.seen.filter(event => event.type === 'settled').length, 1)
  } finally {
    await fx.stop()
  }
})

// ---------------------------------------------------------------------------
// reconciled projection
// ---------------------------------------------------------------------------

test('event-projection: reconciled projects payload state, failure_class and clears timers and notices', async () => {
  const agent = fakeAgent('s1')
  const fx = await projecting({
    start_job: () => ({
      ...startJobResult(),
      next_check_due_ms: 1_700_000_000_000,
      deadline_at_ms: 1_700_000_100_000,
      check_every_ms: 60_000,
      expected_max_ms: 3_600_000,
    }),
  }, {}, { agents: [agent], owner: 's1', label: 'reconciled-job' })
  try {
    fx.state.events = [
      eventRow(1, 'checkin_due', {
        job_id: 'sidecar-job-1', due_at_ms: 10, fired_at_ms: 20, check_every_ms: 60_000,
        missed_periods: 1, next_check_due_ms: 60_010, state: 'working',
      }),
      eventRow(2, 'reconciled', {
        verdict: 'gone', previous_state: 'working', process_seq_mismatch: true,
        root_pid: 4242, process_seq: 17, state: 'failed', exit_code: null,
        failure_class: 'reconcile_gone',
      }),
    ]
    await until(() => fx.registry.get(fx.id, 's1').status === 'failed', { label: 'reconciled settle' })
    const view = fx.registry.get(fx.id, 's1')
    assert.equal(view.status, 'failed')
    assert.equal(view.exitCode, undefined)
    assert.equal(view.detail, 'reconcile_gone')
    assert.equal(view.checkEveryMs, null)
    assert.equal(view.expectedMaxMs, null)
    assert.equal(view.nextCheckDueAt, null)
    assert.equal(view.deadlineAt, null)
    assert.equal(agent.followups.length + agent.injected.length, 0, 'a settle in the same batch drops pending notices')
    const settled = fx.seen.filter(event => event.type === 'settled')
    assert.equal(settled.length, 1)
    assert.equal(settled[0].cause, 'producer')
    assert.equal(settled[0].job.status, 'failed')
    assert.equal(fx.registry._store.get(fx.id).wireState, 'failed')
  } finally {
    await fx.stop()
  }
})

test('event-projection: reconciled cancelled and never-started payloads map through the settle path', async () => {
  const cancelled = await projecting()
  try {
    cancelled.state.events = [eventRow(1, 'reconciled', {
      verdict: 'gone', previous_state: 'stopping', state: 'cancelled', exit_code: null,
      failure_class: 'reconcile_gone',
    })]
    await until(() => cancelled.registry.get(cancelled.id).status === 'killed', { label: 'reconciled cancelled' })
    const view = cancelled.registry.get(cancelled.id)
    assert.equal(view.status, 'killed')
    assert.equal(view.detail, 'reconcile_gone')
    assert.equal(view.exitCode, undefined)
  } finally {
    await cancelled.stop()
  }

  const neverStarted = await projecting()
  try {
    neverStarted.state.events = [eventRow(1, 'reconciled', {
      verdict: 'gone', previous_state: 'spawning', state: 'failed', exit_code: null,
      failure_class: 'reconcile_never_started',
    })]
    await until(() => neverStarted.registry.get(neverStarted.id).status === 'failed', { label: 'reconciled failed' })
    assert.equal(neverStarted.registry.get(neverStarted.id).detail, 'reconcile_never_started')
    assert.equal(neverStarted.seen.filter(event => event.type === 'settled').length, 1)
  } finally {
    await neverStarted.stop()
  }
})

test('event-projection: legacy reconciled payloads derive cancelled from previous_state stopping or uncertain, else failed', async () => {
  const cases = [
    ['stopping', 'killed'],
    ['uncertain', 'killed'],
    ['working', 'failed'],
    ['spawning', 'failed'],
    [undefined, 'failed'],
  ]
  for (const [previousState, expected] of cases) {
    const fx = await projecting()
    try {
      const payload = { verdict: 'gone', process_seq_mismatch: false, root_pid: 4242, process_seq: 17 }
      if (previousState !== undefined) payload.previous_state = previousState
      fx.state.events = [eventRow(1, 'reconciled', payload)]
      await until(() => fx.registry.get(fx.id).status === expected, { label: `legacy reconciled ${previousState ?? 'missing'}` })
      const view = fx.registry.get(fx.id)
      assert.equal(view.status, expected, `previous_state ${previousState ?? '(missing)'}`)
      assert.equal(view.exitCode, undefined, 'a legacy reconcile carries no exit code')
      assert.equal(fx.seen.filter(event => event.type === 'settled').length, 1)
    } finally {
      await fx.stop()
    }
  }
})

// ---------------------------------------------------------------------------
// pump lifetime
// ---------------------------------------------------------------------------

test('event-projection: the pump relays with zero live jobs while a controller is attached and stops after detach', async () => {
  const sidecar = new FakeSidecar(idleHandlers())
  const ctx = new Context()
  const fiber = ctx.plugin(WinJobdRegistry, { transport: sidecar, pollMs: POLL_MS, log: () => {} })
  await fiber
  const registry = ctx.jobs
  assert.equal(sidecar.count('attach_events'), 0, 'no consumer starts no pump')
  const detach = registry.attachController('test')
  await until(() => sidecar.count('attach_events') >= 3, { label: 'pump relays with zero live jobs' })
  assert.equal(registry.list().length, 0, 'no local job exists')
  assert.ok(
    sidecar.calls.filter(call => call.method === 'attach_events').every(call => call.params.since_seq === 0),
    'zero live jobs still replay from the stored sequence',
  )
  detach()
  await until(() => registry._pumping === false, { label: 'pump stops after detach' })
  const frozen = sidecar.count('attach_events')
  await sleep(POLL_MS * 4)
  assert.equal(sidecar.count('attach_events'), frozen, 'no replay after the last controller detached')
  await fiber.dispose()
})

test('event-projection: a seam subscriber starts the pump with zero live jobs and unsubscribing stops it', async () => {
  const sidecar = new FakeSidecar(idleHandlers())
  const ctx = new Context()
  const fiber = ctx.plugin(WinJobdRegistry, { transport: sidecar, pollMs: POLL_MS, log: () => {} })
  await fiber
  const registry = ctx.jobs
  const unsubscribe = registry.events.subscribe({ owners: 'all' }, () => {})
  await until(() => sidecar.count('attach_events') >= 3, { label: 'subscriber keeps the pump alive' })
  assert.equal(registry.list().length, 0)
  unsubscribe()
  await until(() => registry._pumping === false, { label: 'pump stops after unsubscribe' })
  const frozen = sidecar.count('attach_events')
  await sleep(POLL_MS * 4)
  assert.equal(sidecar.count('attach_events'), frozen, 'no replay after the last subscriber left')
  await fiber.dispose()
})

test('event-projection: the pump keeps draining live work after detach and exits once the job settles', async () => {
  let reads = 0
  const sidecar = new FakeSidecar(idleHandlers({
    read_output: () => {
      reads += 1
      return reads < 3 ? readOutputResult({ text: '' }) : readOutputResult({ text: '', state: 'completed', exit_code: 0 })
    },
  }))
  const ctx = new Context()
  const fiber = ctx.plugin(WinJobdRegistry, { transport: sidecar, pollMs: POLL_MS, log: () => {} })
  await fiber
  const registry = ctx.jobs
  const detach = registry.attachController('test')
  const id = registry.start({ kind: 'bash', label: 'short-lived' })
  await until(() => registry._store.get(id)?.sidecarId === 'sidecar-job-1', { label: 'start_job adopted' })
  detach()
  await until(() => registry.get(id).status === 'completed', { label: 'live job settles after detach' })
  await until(() => registry._pumping === false, { label: 'pump exits once live work is drained' })
  assert.ok(sidecar.count('attach_events') >= 1, 'events were relayed while the job was live')
  await fiber.dispose()
})

// ---------------------------------------------------------------------------
// retention gap
// ---------------------------------------------------------------------------

test('event-projection: attachEvents passes earliest_seq, latest_seq and truncated through', async () => {
  const calls = []
  const client = new SidecarClient({
    call: async (method, params) => {
      calls.push({ method, params })
      return { events: [{ seq: 6 }], earliest_seq: 6, latest_seq: 9, truncated: true }
    },
  })
  const page = await client.attachEvents(0)
  assert.deepEqual(calls[0], { method: 'attach_events', params: { since_seq: 0 } })
  assert.deepEqual(page, { events: [{ seq: 6 }], earliest_seq: 6, latest_seq: 9, truncated: true })
  const legacy = new SidecarClient({ call: async () => ({ events: [] }) })
  assert.deepEqual(await legacy.attachEvents(3), { events: [] }, 'an old daemon omits the retention fields')
  await assert.rejects(() => client.attachEvents(1.5), /since_seq/)
})

test('event-projection: a truncated page warns once, advances the cursor and applies the returned events', async () => {
  const state = { gap: false, events: [] }
  const logs = []
  const sidecar = new FakeSidecar(idleHandlers({
    attach_events: params => {
      if (!state.gap) return { events: [] }
      if (params.since_seq < 6) {
        return { events: state.events, earliest_seq: 6, latest_seq: 9, truncated: true }
      }
      return {
        events: state.events.filter(event => event.seq > params.since_seq),
        earliest_seq: 6,
        latest_seq: 9,
        truncated: false,
      }
    },
  }))
  const ctx = new Context()
  const fiber = ctx.plugin(WinJobdRegistry, { transport: sidecar, pollMs: POLL_MS, log: line => logs.push(String(line)) })
  await fiber
  const registry = ctx.jobs
  const seen = []
  registry.events.subscribe({ owners: 'all' }, event => seen.push(event))
  registry.attachController('test')
  const id = registry.start({ kind: 'bash', label: 'gap-job' })
  await until(() => registry._store.get(id)?.sidecarId === 'sidecar-job-1', { label: 'start_job adopted' })
  state.events = [eventRow(6, 'settled', { state: 'completed', exit_code: 0 })]
  state.gap = true
  await until(() => registry.get(id).status === 'completed', { label: 'truncated page applied' })
  await sleep(POLL_MS * 4)
  const view = registry.get(id)
  assert.equal(view.status, 'completed')
  assert.equal(view.exitCode, 0)
  assert.equal(seen.filter(event => event.type === 'settled').length, 1)
  const warnings = logs.filter(line => /attach_events truncated/.test(line))
  assert.equal(warnings.length, 1, 'exactly one warning for the retention gap')
  assert.match(warnings[0], /skipped seq 1\.\.5/)
  assert.match(warnings[0], /continuing from seq 6/)
  assert.ok(
    sidecar.calls.some(call => call.method === 'attach_events' && call.params.since_seq === 6),
    'the cursor advanced to the highest applied seq',
  )
  await fiber.dispose()
})

test('event-projection: a seq jump without the truncated flag is accepted without a warning', async () => {
  const fx = await projecting()
  try {
    fx.state.events = [eventRow(10, 'input_required', { prompt_excerpt: 'Password:', reason: 'prompt', fencing_token: 4 })]
    await until(() => fx.seen.some(event => event.type === 'input_required'), { label: 'jumped event relayed' })
    const relayed = fx.seen.find(event => event.type === 'input_required')
    assert.equal(relayed.promptExcerpt, 'Password:')
    assert.equal(relayed.fencingToken, 4)
    assert.equal(fx.registry._store.get(fx.id).fencingToken, 4)
    await sleep(POLL_MS * 4)
    assert.equal(fx.seen.filter(event => event.type === 'input_required').length, 1, 'the jumped event relays once')
    assert.equal(fx.logs.filter(line => /truncated/.test(line)).length, 0, 'a silent gap logs no truncation warning')
  } finally {
    await fx.stop()
  }
})

test('event-projection: a repeated truncated report of the same window warns once and never stalls the pump', async () => {
  const sidecar = new FakeSidecar(idleHandlers({
    attach_events: () => ({ events: [], earliest_seq: 5, latest_seq: 9, truncated: true }),
  }))
  const ctx = new Context()
  const logs = []
  const fiber = ctx.plugin(WinJobdRegistry, { transport: sidecar, pollMs: POLL_MS, log: line => logs.push(String(line)) })
  await fiber
  const registry = ctx.jobs
  const detach = registry.attachController('test')
  await until(() => sidecar.count('attach_events') >= 4, { label: 'pump keeps polling after the gap' })
  assert.equal(logs.filter(line => /attach_events truncated/.test(line)).length, 1, 'one warning for the same window')
  assert.ok(
    sidecar.calls.filter(call => call.method === 'attach_events').some(call => call.params.since_seq === 9),
    'an empty truncated page advances the cursor to latest_seq',
  )
  assert.ok(
    sidecar.calls.filter(call => call.method === 'attach_events' && call.params.since_seq === 9).length >= 2,
    'the pump keeps polling after the gap instead of stalling',
  )
  detach()
  await until(() => registry._pumping === false, { label: 'pump stops after detach' })
  await fiber.dispose()
})
