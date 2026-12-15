/**
 * Wave 4/5 adapter tests: check-in config hooks, set_checkin/query_health probes,
 * notice delivery for every supervision event, the wake budget, the documented
 * profile policy example config and the host-free model tool factory. No test
 * spawns a daemon or opens a pipe: the sidecar is a scripted FakeSidecar and
 * owner agents are plain stubs.
 * @module dsh-win-jobd/test/checkin
 */

import assert from 'node:assert/strict'
import test from 'node:test'
import {
  FakeSidecar,
  cordisUrl,
  jobSeamUrl,
  queryHealthResult,
  readOutputResult,
  startJobResult,
  until,
} from './_fixture.mjs'
import {
  CHECKIN_DELIVERY,
  CHECKIN_SOURCE_KIND,
  DEFAULT_MAX_CHECKIN_WAKES,
  MAX_CHECKIN_MS,
  buildCheckinNoticeText,
  checkinNoticeSummary,
  createCheckinUserMessage,
  defaultCreateUserMessage,
  formatHealthHighlights,
  formatCheckinTime,
  isEmptyProgressContract,
  normalizeProgressContract,
  validateCheckinMs,
} from '../src/checkin.mjs'
import { createCheckinTools } from '../src/checkin-tool.mjs'
import { METHODS, METHOD_NAMES } from '../src/rpc.mjs'
import { SidecarClient } from '../src/client.mjs'
import { SidecarRpcError } from '../src/errors.mjs'
import {
  CHECKIN_EVENT_KINDS,
  SUSPECTED_SPIN_REASON,
  isCheckinEventKind,
  isSuspectedSpinReason,
  parseCheckinPayload,
  parseEventPayload,
} from '../src/watchdog.mjs'

process.env.DSH_JOBS_SEAM_URL = jobSeamUrl()

const { Context } = await import(cordisUrl())
const { WinJobdRegistry, SIDECAR_JOB_STATE } = await import('../src/registry.mjs')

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

/** Responders that keep a job alive, silent and event-free. */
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
    ...overrides,
  }
}

/** Compose the registry with a scripted sidecar and a fake agents service. */
async function compose(handlers, config = {}, options = {}) {
  const ctx = new Context()
  const agents = new Map()
  for (const agent of options.agents ?? []) agents.set(agent.id, agent)
  ctx.provide('agents', { get: id => agents.get(id) })
  const logs = []
  const sidecar = new FakeSidecar(handlers)
  const fiber = ctx.plugin(WinJobdRegistry, {
    transport: sidecar,
    pollMs: POLL_MS,
    log: message => logs.push(message),
    ...config,
  })
  await fiber
  return {
    ctx,
    sidecar,
    agents,
    logs,
    registry: ctx.jobs,
    stop: async () => { await fiber.dispose() },
  }
}

/** Start one job and wait until its start_job reply was adopted. */
async function startJob(registry, sidecar, options = {}) {
  const before = sidecar.count('start_job')
  const spec = { kind: options.kind ?? 'bash', label: options.label ?? 'long-job' }
  if (options.owner !== undefined) spec.owner = options.owner
  const id = registry.start(spec)
  await until(() => sidecar.count('start_job') === before + 1, { label: 'start_job call' })
  await until(() => registry._store.get(id)?.sidecarId !== null && registry._store.get(id) !== undefined, { label: 'start_job adopted' })
  return id
}

/** Push events into a replayed event state and wait for delivery count. */
function eventSource() {
  const state = { events: [] }
  const handlers = {
    attach_events: params => ({ events: state.events.filter(event => event.seq > params.since_seq) }),
  }
  return { state, handlers }
}

/** Build one replayed checkin/watchdog event row. */
function eventRow(seq, kind, payload, overrides = {}) {
  return {
    seq,
    job_id: 'sidecar-job-1',
    ts_ms: 1000 + seq,
    fencing_token: overrides.fencing_token ?? 3,
    kind,
    payload_json: typeof payload === 'string' ? payload : JSON.stringify(payload),
  }
}

/** Wait until the stub agent has received `expected` total messages. */
function delivered(agent) {
  return agent.followups.length + agent.injected.length
}

async function waitDelivered(agent, expected, label = 'notice delivered') {
  await until(() => delivered(agent) >= expected, { label, timeoutMs: 2000 })
}

/** Stateful fake set_checkin that mirrors the wire state machine. */
function statefulCheckin(startToken = 1) {
  const stored = {}
  const tokens = []
  return {
    stored,
    tokens,
    handler(params) {
      tokens.push(params.expected_fencing_token)
      if (params.clear === true) {
        for (const key of ['check_every_ms', 'expected_max_ms', 'next_check_due_ms', 'deadline_at_ms']) delete stored[key]
      }
      if (params.check_every_ms !== undefined) {
        if (params.check_every_ms === 0) {
          delete stored.check_every_ms
          delete stored.next_check_due_ms
        } else {
          stored.check_every_ms = params.check_every_ms
          stored.next_check_due_ms = 10_000 + params.check_every_ms
        }
      }
      if (params.expected_max_ms !== undefined) {
        if (params.expected_max_ms === 0) {
          delete stored.expected_max_ms
          delete stored.deadline_at_ms
        } else {
          stored.expected_max_ms = params.expected_max_ms
          stored.deadline_at_ms = 20_000 + params.expected_max_ms
        }
      }
      if (params.progress_contract !== undefined) {
        if (isEmptyProgressContract(params.progress_contract)) delete stored.progress_contract
        else stored.progress_contract = params.progress_contract
      }
      return { job_id: params.job_id, fencing_token: startToken + tokens.length, ...structuredClone(stored) }
    },
  }
}

// ---------------------------------------------------------------------------
// RPC method list and client wrapper
// ---------------------------------------------------------------------------

test('checkin: rpc exposes SET_CHECKIN in the frozen method table', () => {
  assert.equal(METHODS.SET_CHECKIN, 'set_checkin')
  assert.ok(METHOD_NAMES.includes('set_checkin'))
  assert.equal(METHOD_NAMES.length, 15, 'fourteen v1 methods plus set_checkin')
  assert.equal(new Set(METHOD_NAMES).size, METHOD_NAMES.length)
  assert.ok(Object.isFrozen(METHODS))
  assert.ok(Object.isFrozen(METHOD_NAMES))
})

test('checkin: client.setCheckin normalizes wire params and validates locally', async () => {
  const calls = []
  const client = new SidecarClient({ call: async (method, params) => { calls.push({ method, params }); return { ok: true } } })
  const result = await client.setCheckin({
    job_id: 'j1',
    expected_fencing_token: 4,
    check_every_ms: 1_000,
    expected_max_ms: 0,
    progress_contract: { files: ['a.log'], log_patterns: ['DONE'] },
  })
  assert.deepEqual(result, { ok: true })
  assert.deepEqual(calls.at(-1), {
    method: 'set_checkin',
    params: {
      job_id: 'j1',
      expected_fencing_token: 4,
      check_every_ms: 1_000,
      expected_max_ms: 0,
      progress_contract: { files: ['a.log'], log_patterns: ['DONE'] },
    },
  })
  await client.setCheckin({ job_id: 'j1', expected_fencing_token: 4, clear: true })
  assert.deepEqual(calls.at(-1).params, { job_id: 'j1', expected_fencing_token: 4, clear: true })
  await client.setCheckin({ job_id: 'j1', expected_fencing_token: 4, progress_contract: {} })
  assert.deepEqual(calls.at(-1).params.progress_contract, { files: [], log_patterns: [] }, 'an empty contract is forwarded to clear it')
  const before = calls.length
  await assert.rejects(() => client.setCheckin({ job_id: '', expected_fencing_token: 1 }), /job_id/)
  await assert.rejects(() => client.setCheckin({ job_id: 'j1', expected_fencing_token: 1.5 }), /expected_fencing_token/)
  await assert.rejects(() => client.setCheckin({ job_id: 'j1', expected_fencing_token: 1, check_every_ms: -1 }), /check_every_ms/)
  await assert.rejects(() => client.setCheckin({ job_id: 'j1', expected_fencing_token: 1, check_every_ms: MAX_CHECKIN_MS + 1 }), /check_every_ms/)
  await assert.rejects(() => client.setCheckin({ job_id: 'j1', expected_fencing_token: 1, expected_max_ms: 1.5 }), /expected_max_ms/)
  await assert.rejects(() => client.setCheckin({ job_id: 'j1', expected_fencing_token: 1, clear: 'yes' }), /clear must be a boolean/)
  await assert.rejects(() => client.setCheckin({ job_id: 'j1', expected_fencing_token: 1, clear: true, check_every_ms: 5 }), /clear requires/)
  await assert.rejects(() => client.setCheckin({ job_id: 'j1', expected_fencing_token: 1, progress_contract: { files: 'x' } }), /progress_contract\.files/)
  assert.equal(calls.length, before, 'a rejected request never reaches the wire')
})

test('checkin: client.queryHealth forwards optional probes and drops empty ones', async () => {
  const calls = []
  const client = new SidecarClient({ call: async (method, params) => { calls.push({ method, params }); return { ok: true } } })
  await client.queryHealth('j1')
  assert.deepEqual(calls.at(-1), { method: 'query_health', params: { job_id: 'j1' } })
  await client.queryHealth('j1', { memory: true, files: ['a', 'b'] })
  assert.deepEqual(calls.at(-1).params, { job_id: 'j1', probes: { memory: true, files: ['a', 'b'] } })
  await client.queryHealth('j1', { memory: false, files: [] })
  assert.deepEqual(calls.at(-1).params, { job_id: 'j1' }, 'empty probes are omitted')
  const before = calls.length
  await assert.rejects(() => client.queryHealth('j1', { memory: 'yes' }), /probes\.memory/)
  await assert.rejects(() => client.queryHealth('j1', { files: [''] }), /probes\.files/)
  await assert.rejects(() => client.queryHealth('j1', 'bad'), /probes must be an object/)
  assert.equal(calls.length, before)
})

// ---------------------------------------------------------------------------
// Helper exports
// ---------------------------------------------------------------------------

test('checkin: watchdog predicates and parsers normalize the four wave-4 payloads', () => {
  assert.deepEqual([...CHECKIN_EVENT_KINDS], ['checkin_due', 'checkin_deadline', 'startup_no_progress', 'no_output_hint'])
  assert.equal(isCheckinEventKind('checkin_due'), true)
  assert.equal(isCheckinEventKind('watchdog_escalation'), false)
  assert.equal(isSuspectedSpinReason(SUSPECTED_SPIN_REASON), true)
  assert.equal(isSuspectedSpinReason('silent_windows'), false)
  const due = parseCheckinPayload('checkin_due', JSON.stringify({
    job_id: 'j1', fencing_token: 4, due_at_ms: 100, fired_at_ms: 120, check_every_ms: 50,
    missed_periods: 3, next_check_due_ms: 170, deadline_at_ms: 900, state: 'working',
  }))
  assert.equal(due.kind, 'checkin_due')
  assert.equal(due.fencingToken, 4)
  assert.equal(due.dueAtMs, 100)
  assert.equal(due.firedAtMs, 120)
  assert.equal(due.checkEveryMs, 50)
  assert.equal(due.missedPeriods, 3)
  assert.equal(due.nextCheckDueMs, 170)
  assert.equal(due.deadlineAtMs, 900)
  assert.equal(due.state, 'working')
  assert.equal(parseCheckinPayload('checkin_due', '{}').missedPeriods, 1)
  const deadline = parseCheckinPayload('checkin_deadline', JSON.stringify({
    deadline_at_ms: 900, fired_at_ms: 910, expected_max_ms: 600, check_every_ms: 50, state: 'working',
  }))
  assert.equal(deadline.deadlineAtMs, 900)
  assert.equal(deadline.expectedMaxMs, 600)
  assert.equal(deadline.checkEveryMs, 50)
  const grace = parseCheckinPayload('startup_no_progress', JSON.stringify({
    startup_grace_ms: 3000, elapsed_ms: 3010, health: { state: 'working' }, tail_excerpt: 'booting',
  }))
  assert.equal(grace.startupGraceMs, 3000)
  assert.equal(grace.elapsedMs, 3010)
  assert.deepEqual(grace.health, { state: 'working' })
  assert.equal(grace.tailExcerpt, 'booting')
  const hint = parseCheckinPayload('no_output_hint', JSON.stringify({
    busy_no_output_windows: 4, threshold: 4, health: { state: 'working' }, tail_excerpt: 'spin',
  }))
  assert.equal(hint.busyNoOutputWindows, 4)
  assert.equal(hint.threshold, 4)
  assert.equal(hint.tailExcerpt, 'spin')
  assert.equal(parseCheckinPayload('watchdog_escalation', '{}'), null)
  assert.deepEqual(parseEventPayload('not-json'), {})
})

test('checkin: config helper validation and contract normalization', () => {
  assert.equal(validateCheckinMs(null, 'x'), null)
  assert.equal(validateCheckinMs(undefined, 'x'), null)
  assert.equal(validateCheckinMs(0, 'x'), 0)
  assert.equal(validateCheckinMs(MAX_CHECKIN_MS, 'x'), MAX_CHECKIN_MS)
  assert.throws(() => validateCheckinMs(-1, 'x'), /invalid x/)
  assert.throws(() => validateCheckinMs(MAX_CHECKIN_MS + 1, 'x'), /invalid x/)
  assert.throws(() => validateCheckinMs(1.5, 'x'), /invalid x/)
  assert.deepEqual(normalizeProgressContract({ files: ['a'], log_patterns: ['x'] }), { files: ['a'], log_patterns: ['x'] })
  assert.deepEqual(normalizeProgressContract({ files: [], logPatterns: ['x'] }), { files: [], log_patterns: ['x'] })
  assert.equal(normalizeProgressContract(null), null)
  assert.equal(isEmptyProgressContract({ files: [], log_patterns: [] }), true)
  assert.equal(isEmptyProgressContract({ files: ['a'], log_patterns: [] }), false)
  assert.throws(() => normalizeProgressContract('bad'), /expected an object/)
  assert.throws(() => normalizeProgressContract({ log_patterns: [1] }), /log_patterns/)
})

test('checkin: default user message is frozen with the checkin source kind', () => {
  assert.equal(CHECKIN_SOURCE_KIND, 'win-jobd-checkin')
  assert.deepEqual(CHECKIN_DELIVERY, { WAKEUP: 'wakeup', QUIET: 'quiet' })
  assert.equal(DEFAULT_MAX_CHECKIN_WAKES, 12)
  const message = defaultCreateUserMessage({
    content: [{ type: 'text', text: 'hello' }],
    source: { kind: CHECKIN_SOURCE_KIND, form: 'notice', summary: 'a summary' },
  })
  assert.equal(message.role, 'user')
  assert.match(message.id, /^[0-9a-f-]{36}$/)
  assert.deepEqual(message.content, [{ type: 'text', text: 'hello' }])
  assert.deepEqual(message.source, { kind: CHECKIN_SOURCE_KIND, form: 'notice', summary: 'a summary' })
  assert.ok(Object.isFrozen(message))
  assert.ok(Object.isFrozen(message.content))
  assert.ok(Object.isFrozen(message.content[0]))
  assert.ok(Object.isFrozen(message.source))
  const hooked = createCheckinUserMessage({
    createUserMessage: input => ({ id: 'hook', role: 'user', ...input }),
    text: 'body',
    summary: 'sum',
  })
  assert.equal(hooked.id, 'hook')
  assert.equal(hooked.content[0].text, 'body')
  assert.equal(hooked.source.kind, CHECKIN_SOURCE_KIND)
})

test('checkin: notice text builders name the job and stay actionable per kind', () => {
  const job = { id: 'bash-abc', kind: 'bash', label: 'train model', state: 'working' }
  const health = { silent_windows: 1, busy_no_output_windows: 4, active_processes: 3, grace_active: false, wct_note: 'wct: walked 8/8 thread(s) (batch 1, cursor 8), no cycle', output_progress: false, contract_satisfied: false, wct_is_cycle: false }
  const due = buildCheckinNoticeText({
    job,
    health,
    notice: { kind: 'checkin_due', state: 'working', dueAtMs: 1000, firedAtMs: 1010, checkEveryMs: 5000, missedPeriods: 3, nextCheckDueMs: 6000, deadlineAtMs: 9000 },
  })
  assert.match(due, /Periodic check-in/)
  assert.match(due, /background job bash-abc/)
  assert.match(due, /bash-abc/)
  assert.match(due, /kind: bash/)
  assert.match(due, /label: train model/)
  assert.match(due, /train model/)
  assert.match(due, /state: working/)
  assert.match(due, /silent_windows=1/)
  assert.match(due, /busy_no_output_windows=4/)
  assert.match(due, /active_processes=3/)
  assert.match(due, /grace_active=false/)
  assert.match(due, /output_progress=false/)
  assert.match(due, /contract_satisfied=false/)
  assert.match(due, /wct_is_cycle=false/)
  assert.match(due, /wct_note=wct: walked 8\/8/)
  assert.match(due, /missed_periods=3/)
  assert.ok(due.includes(formatCheckinTime(6000)))
  assert.match(due, /call job_output\(\{ job_id: "bash-abc" \}\)/)
  assert.match(due, /job_health\(\{ job_id: "bash-abc", memory: true \}\)/)
  assert.match(due, /job_watch\(\{ job_id: "bash-abc", check_every_ms, expected_max_ms, progress_contract \}\)/)
  assert.match(due, /job_kill\(\{ job_id: "bash-abc" \}\)/)
  const deadline = buildCheckinNoticeText({
    job,
    health,
    notice: { kind: 'checkin_deadline', state: 'working', deadlineAtMs: 9000, expectedMaxMs: 3600000, checkEveryMs: 5000 },
  })
  assert.match(deadline, /Estimated maximum duration reached/)
  assert.match(deadline, /kind: bash/)
  assert.match(deadline, /state: working/)
  assert.match(deadline, /expected_max_ms=3600000/)
  assert.match(deadline, /Periodic check-in remains armed every 5000 ms/)
  assert.match(deadline, /job_health\(\{ job_id: "bash-abc", memory: true \}\)/)
  assert.match(deadline, /job_watch\(\{ job_id: "bash-abc", expected_max_ms \}\)/)
  assert.match(deadline, /job_kill\(\{ job_id: "bash-abc" \}\)/)
  assert.ok(deadline.includes(formatCheckinTime(9000)))
  const grace = buildCheckinNoticeText({
    job: { ...job, state: 'suspected_stall' },
    health,
    notice: { kind: 'startup_no_progress', state: 'suspected_stall', startupGraceMs: 300000, elapsedMs: 301000, tailExcerpt: 'still booting' },
  })
  assert.match(grace, /Startup grace/)
  assert.match(grace, /kind: bash/)
  assert.match(grace, /state: suspected_stall/)
  assert.match(grace, /will not be renewed automatically/)
  assert.match(grace, /job_output\(\{ job_id: "bash-abc" \}\)/)
  assert.match(grace, /job_health\(\{ job_id: "bash-abc", memory: true \}\)/)
  assert.match(grace, /job_watch\(\{ job_id: "bash-abc", progress_contract:/)
  assert.match(grace, /job_kill\(\{ job_id: "bash-abc" \}\)/)
  assert.match(grace, /still booting/)
  const hint = buildCheckinNoticeText({
    job,
    health,
    notice: { kind: 'no_output_hint', state: 'working', busyNoOutputWindows: 4, threshold: 4, tailExcerpt: 'cc1' },
  })
  assert.match(hint, /No-output hint/)
  assert.match(hint, /kind: bash/)
  assert.match(hint, /no progress contract/)
  assert.match(hint, /threshold=4/)
  assert.match(hint, /Hint only: no state change/)
  assert.match(hint, /progress_contract/)
  assert.match(hint, /job_output\(\{ job_id: "bash-abc" \}\)/)
  assert.match(hint, /job_health\(\{ job_id: "bash-abc", memory: true \}\)/)
  assert.match(hint, /job_watch\(\{ job_id: "bash-abc", progress_contract:/)
  const spin = buildCheckinNoticeText({
    job,
    health,
    notice: { kind: 'suspected_spin', state: 'working', progressContract: { files: ['out.bin'], log_patterns: ['epoch'] }, tailExcerpt: 'spin' },
  })
  assert.match(spin, /Suspected spin/)
  assert.match(spin, /kind: bash/)
  assert.match(spin, /out\.bin/)
  assert.match(spin, /job_health\(\{ job_id: "bash-abc", memory: true \}\)/)
  assert.match(spin, /job_output\(\{ job_id: "bash-abc" \}\)/)
  assert.match(spin, /job_watch\(\{ job_id: "bash-abc", progress_contract \}\)/)
  assert.match(spin, /job_watch\(\{ job_id: "bash-abc", expected_max_ms \}\)/)
  assert.match(spin, /job_kill\(\{ job_id: "bash-abc" \}\)/)
  const other = buildCheckinNoticeText({ job, health: null, notice: { kind: 'mystery', state: 'working' } })
  assert.match(other, /Check-in notice \(mystery\)/)
  assert.match(other, /kind: bash/)
  assert.match(other, /no highlights available/)
  assert.match(other, /job_output\(\{ job_id: "bash-abc" \}\)/)
  assert.match(other, /job_watch\(\{ job_id: "bash-abc" \}\)/)
  assert.match(other, /job_kill\(\{ job_id: "bash-abc" \}\)/)
})

test('checkin: health highlights and the source summary name the job identity and cycle/grace fields', () => {
  assert.equal(formatHealthHighlights(null), 'Health: (no highlights available).')
  const highlights = formatHealthHighlights({
    silent_windows: 2,
    busy_no_output_windows: 4,
    active_processes: 3,
    grace_active: false,
    output_progress: false,
    contract_satisfied: true,
    wct_is_cycle: true,
    wct_cycle: false,
    wct_note: 'wct: walked 8/12 thread(s) (batch 2, cursor 8), cycle found',
  })
  assert.match(highlights, /silent_windows=2/)
  assert.match(highlights, /busy_no_output_windows=4/)
  assert.match(highlights, /active_processes=3/)
  assert.match(highlights, /grace_active=false/)
  assert.match(highlights, /output_progress=false/)
  assert.match(highlights, /contract_satisfied=true/)
  assert.match(highlights, /wct_is_cycle=true/)
  assert.doesNotMatch(highlights, /wct_cycle=/)
  assert.match(highlights, /wct_note=wct: walked 8\/12/)
  assert.match(formatHealthHighlights({ wct_cycle: true }), /wct_cycle=true/, 'the legacy wct_cycle spelling still prints')
  const job = { id: 'bash-abc', kind: 'bash', label: 'train model', state: 'working' }
  const summary = checkinNoticeSummary('checkin_due', job)
  assert.ok(summary.length <= 120)
  assert.match(summary, /check-in due/)
  assert.match(summary, /bash-abc/)
  assert.match(summary, /kind: bash/)
  assert.match(summary, /label: train model/)
  assert.match(summary, /state: working/)
  assert.match(checkinNoticeSummary('checkin_deadline', job), /check-in deadline/)
  assert.ok(checkinNoticeSummary('startup_no_progress', { ...job, label: 'x'.repeat(300) }).length <= 120)
})

// ---------------------------------------------------------------------------
// Config validation and start_job mapping
// ---------------------------------------------------------------------------

test('checkin: config validation rejects bad delivery, budget, durations and hooks', async () => {
  const invalid = [
    [{ checkinDelivery: 'loud' }, /invalid checkinDelivery/],
    [{ maxCheckinWakes: -1 }, /invalid maxCheckinWakes/],
    [{ maxCheckinWakes: 1.5 }, /invalid maxCheckinWakes/],
    [{ checkEveryMs: -5 }, /invalid checkEveryMs/],
    [{ expectedMaxMs: MAX_CHECKIN_MS + 1 }, /invalid expectedMaxMs/],
    [{ startupGraceMs: 'soon' }, /invalid startupGraceMs/],
    [{ checkinFor: 'nope' }, /invalid checkinFor/],
    [{ progressContractFor: {} }, /invalid progressContractFor/],
    [{ startupGraceMsFor: true }, /invalid startupGraceMsFor/],
    [{ createUserMessage: 5 }, /invalid createUserMessage/],
  ]
  for (const [config, pattern] of invalid) {
    await assert.rejects(() => compose(idleHandlers(), config), pattern)
  }
})

test('checkin: start_job omits check-in params when no default or hook decides', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers(), {}, { agents: [fakeAgent('s1')] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1' })
  const params = sidecar.last('start_job').params
  for (const key of ['startup_grace_ms', 'check_every_ms', 'expected_max_ms', 'progress_contract']) {
    assert.equal(Object.hasOwn(params, key), false, `${key} is not sent when unresolved`)
  }
  const view = registry.get(id, 's1')
  assert.equal(view.checkEveryMs, null)
  assert.equal(view.expectedMaxMs, null)
  assert.equal(view.nextCheckDueAt, null)
  assert.equal(view.deadlineAt, null)
  assert.equal(view.progressContract, null)
  await stop()
})

test('checkin: config defaults and hooks populate start_job and the mirror from StartJobResult', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers({
    start_job: () => ({
      ...startJobResult(),
      next_check_due_ms: 1_700_000_500_000,
      deadline_at_ms: 1_700_000_600_000,
    }),
  }), {
    checkEveryMs: 5_000,
    expectedMaxMs: 60_000,
    startupGraceMs: 120_000,
    progressContractFor: spec => ({ files: [`/tmp/${spec.label}.out`], log_patterns: ['READY'] }),
  }, { agents: [fakeAgent('s1')] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1', label: 'compile' })
  const params = sidecar.last('start_job').params
  assert.equal(params.startup_grace_ms, 120_000)
  assert.equal(params.check_every_ms, 5_000)
  assert.equal(params.expected_max_ms, 60_000)
  assert.deepEqual(params.progress_contract, { files: ['/tmp/compile.out'], log_patterns: ['READY'] })
  const view = registry.get(id, 's1')
  assert.equal(view.checkEveryMs, 5_000)
  assert.equal(view.expectedMaxMs, 60_000)
  assert.equal(view.nextCheckDueAt, 1_700_000_500_000)
  assert.equal(view.deadlineAt, 1_700_000_600_000)
  assert.deepEqual(view.progressContract, { files: ['/tmp/compile.out'], log_patterns: ['READY'] })
  assert.deepEqual(registry.list('s1')[0].progressContract, view.progressContract, 'list maps the same fields')
  await stop()
})

test('checkin: per-spec hooks override config defaults and 0 disables a timer', async () => {
  const seenProgressHooks = []
  const { sidecar, registry, stop } = await compose(idleHandlers(), {
    checkEveryMs: 5_000,
    expectedMaxMs: 60_000,
    startupGraceMs: 120_000,
    checkinFor: spec => (spec.label === 'special'
      ? { checkEveryMs: 7_000, expectedMaxMs: 0, progressContract: { files: ['spec.bin'], logPatterns: ['STEP'] } }
      : null),
    progressContractFor: spec => { seenProgressHooks.push(spec.label); return { files: ['global.bin'], log_patterns: [] } },
    startupGraceMsFor: spec => (spec.label === 'special' ? 0 : null),
  }, { agents: [fakeAgent('s1')] })
  registry.attachController('test')
  await startJob(registry, sidecar, { owner: 's1', label: 'special' })
  const special = sidecar.last('start_job').params
  assert.equal(special.startup_grace_ms, 0, '0 disables the daemon startup grace')
  assert.equal(special.check_every_ms, 7_000)
  assert.equal(special.expected_max_ms, 0, '0 is resolved and forwarded as not armed')
  assert.deepEqual(special.progress_contract, { files: ['spec.bin'], log_patterns: ['STEP'] })
  assert.deepEqual(seenProgressHooks, [], 'a checkinFor contract wins over progressContractFor')
  await startJob(registry, sidecar, { owner: 's1', label: 'normal' })
  const normal = sidecar.last('start_job').params
  assert.equal(normal.startup_grace_ms, 120_000, 'a null hook result falls back to the config default')
  assert.equal(normal.check_every_ms, 5_000)
  assert.equal(normal.expected_max_ms, 60_000)
  assert.deepEqual(normal.progress_contract, { files: ['global.bin'], log_patterns: [] })
  assert.deepEqual(seenProgressHooks, ['normal'])
  await stop()
})

test('checkin: the documented profile policy example config is accepted and applied per kind', async () => {
  const policy = {
    checkEveryMs: 120_000,
    expectedMaxMs: 1_800_000,
    startupGraceMs: 300_000,
    checkinDelivery: 'wakeup',
    maxCheckinWakes: 12,
    createUserMessage: null,
    checkinFor: spec => {
      if (spec.kind === 'workflow') return { checkEveryMs: 60_000, expectedMaxMs: 3_600_000 }
      if (spec.kind === 'terminal') return { checkEveryMs: 0, expectedMaxMs: 0 }
      return null
    },
    progressContractFor: spec => (spec.kind === 'bash' && spec.label.toLowerCase().includes('build')
      ? { files: [], log_patterns: ['DONE', 'BUILD SUCCESS'] }
      : null),
  }
  const { sidecar, registry, stop } = await compose(idleHandlers(), policy, { agents: [fakeAgent('s1')] })
  registry.attachController('test')
  const bashId = await startJob(registry, sidecar, { owner: 's1', kind: 'bash', label: 'build project' })
  const bashParams = sidecar.last('start_job').params
  assert.equal(bashParams.startup_grace_ms, 300_000)
  assert.equal(bashParams.check_every_ms, 120_000)
  assert.equal(bashParams.expected_max_ms, 1_800_000)
  assert.deepEqual(bashParams.progress_contract, { files: [], log_patterns: ['DONE', 'BUILD SUCCESS'] })
  assert.equal(registry.get(bashId, 's1').checkEveryMs, 120_000)
  assert.equal(registry.get(bashId, 's1').expectedMaxMs, 1_800_000)
  const workflowId = await startJob(registry, sidecar, { owner: 's1', kind: 'workflow', label: 'nightly pipeline' })
  const workflowParams = sidecar.last('start_job').params
  assert.equal(workflowParams.startup_grace_ms, 300_000, 'startup grace inherits the config default')
  assert.equal(workflowParams.check_every_ms, 60_000, 'checkinFor overrides the cadence per kind')
  assert.equal(workflowParams.expected_max_ms, 3_600_000, 'checkinFor overrides the deadline per kind')
  assert.equal(Object.hasOwn(workflowParams, 'progress_contract'), false, 'no contract for a non-matching job')
  assert.equal(registry.get(workflowId, 's1').checkEveryMs, 60_000)
  const terminalId = await startJob(registry, sidecar, { owner: 's1', kind: 'terminal', label: 'shell' })
  const terminalParams = sidecar.last('start_job').params
  assert.equal(terminalParams.check_every_ms, 0, '0 disables the periodic timer for terminal jobs')
  assert.equal(terminalParams.expected_max_ms, 0, '0 disables the deadline for terminal jobs')
  assert.equal(registry.get(terminalId, 's1').checkEveryMs, null)
  assert.equal(registry.get(terminalId, 's1').expectedMaxMs, null)
  await stop()

  // The adapter defaults stay off: a row without policy timers arms nothing.
  const bare = await compose(idleHandlers(), {}, { agents: [fakeAgent('s1')] })
  bare.registry.attachController('test')
  await startJob(bare.registry, bare.sidecar, { owner: 's1', label: 'untimed' })
  const bareParams = bare.sidecar.last('start_job').params
  for (const key of ['startup_grace_ms', 'check_every_ms', 'expected_max_ms', 'progress_contract']) {
    assert.equal(Object.hasOwn(bareParams, key), false, `${key} stays unset without a policy`)
  }
  await bare.stop()
})

test('checkin: an empty progress contract is omitted from start_job and clears the mirror field', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers(), {
    progressContractFor: () => ({ files: [], log_patterns: [] }),
  }, { agents: [fakeAgent('s1')] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1' })
  assert.equal(Object.hasOwn(sidecar.last('start_job').params, 'progress_contract'), false)
  assert.equal(registry.get(id, 's1').progressContract, null)
  await stop()
})

test('checkin: invalid hook results fail start synchronously before any job registers', async () => {
  const cases = [
    [{ checkinFor: () => ({ checkEveryMs: -5 }) }, /invalid checkEveryMs/],
    [{ checkinFor: () => 'bad' }, /invalid checkinFor result/],
    [{ progressContractFor: () => ({ files: 'x' }) }, /invalid progressContract\.files/],
    [{ startupGraceMsFor: () => MAX_CHECKIN_MS + 1 }, /invalid startupGraceMs/],
    [{ checkinFor: () => { throw new Error('hook exploded') } }, /hook exploded/],
  ]
  for (const [config, pattern] of cases) {
    const { sidecar, registry, stop } = await compose(idleHandlers(), config, { agents: [fakeAgent('s1')] })
    registry.attachController('test')
    assert.throws(() => registry.start({ kind: 'bash', label: 'x', owner: 's1' }), pattern)
    assert.equal(registry.list('s1').length, 0)
    assert.equal(sidecar.count('start_job'), 0)
    await stop()
  }
})

// ---------------------------------------------------------------------------
// watch / unwatch / health
// ---------------------------------------------------------------------------

test('checkin: watch maps options to set_checkin, returns SetCheckinResult and updates the mirror', async () => {
  const model = statefulCheckin(1)
  const { sidecar, registry, stop } = await compose(idleHandlers({ set_checkin: params => model.handler(params) }), {}, { agents: [fakeAgent('s1')] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1' })
  const result = await registry.watch(id, {
    owner: 's1',
    checkEveryMs: 2_000,
    expectedMaxMs: 10_000,
    progressContract: { files: ['out.bin'], log_patterns: ['DONE'] },
  })
  assert.deepEqual(sidecar.last('set_checkin').params, {
    job_id: 'sidecar-job-1',
    expected_fencing_token: 1,
    check_every_ms: 2_000,
    expected_max_ms: 10_000,
    progress_contract: { files: ['out.bin'], log_patterns: ['DONE'] },
  })
  assert.deepEqual(result, {
    job_id: 'sidecar-job-1',
    fencing_token: 2,
    check_every_ms: 2_000,
    expected_max_ms: 10_000,
    next_check_due_ms: 12_000,
    deadline_at_ms: 30_000,
    progress_contract: { files: ['out.bin'], log_patterns: ['DONE'] },
  })
  const view = registry.get(id, 's1')
  assert.equal(view.checkEveryMs, 2_000)
  assert.equal(view.expectedMaxMs, 10_000)
  assert.equal(view.nextCheckDueAt, 12_000)
  assert.equal(view.deadlineAt, 30_000)
  assert.deepEqual(view.progressContract, { files: ['out.bin'], log_patterns: ['DONE'] })
  assert.equal(registry._store.get(id).fencingToken, 2, 'the result token is adopted')
  // 0 removes a timer; the complete result state clears the corresponding mirror fields.
  await registry.watch(id, { owner: 's1', checkEveryMs: 0 })
  assert.equal(sidecar.last('set_checkin').params.check_every_ms, 0)
  assert.equal(registry.get(id, 's1').checkEveryMs, null)
  assert.equal(registry.get(id, 's1').nextCheckDueAt, null)
  assert.equal(registry.get(id, 's1').expectedMaxMs, 10_000, 'the untouched deadline stays armed')
  // An empty contract clears the stored one.
  await registry.watch(id, { owner: 's1', progressContract: { files: [], log_patterns: [] } })
  assert.deepEqual(sidecar.last('set_checkin').params.progress_contract, { files: [], log_patterns: [] })
  assert.equal(registry.get(id, 's1').progressContract, null)
  // unwatch clears both timers in one call.
  const cleared = await registry.unwatch(id, { owner: 's1' })
  assert.deepEqual(sidecar.last('set_checkin').params, { job_id: 'sidecar-job-1', expected_fencing_token: 4, clear: true })
  assert.equal(cleared.check_every_ms, undefined)
  assert.equal(cleared.deadline_at_ms, undefined)
  const after = registry.get(id, 's1')
  assert.equal(after.checkEveryMs, null)
  assert.equal(after.expectedMaxMs, null)
  assert.equal(after.nextCheckDueAt, null)
  assert.equal(after.deadlineAt, null)
  await stop()
})

test('checkin: watch retries a stale fencing token with the current token and surfaces terminal or exhausted refusals', async () => {
  const tokens = []
  const { sidecar, registry, stop } = await compose(idleHandlers({
    set_checkin: params => {
      tokens.push(params.expected_fencing_token)
      if (params.expected_fencing_token !== 5) {
        throw new SidecarRpcError(-32009, 'ERR_STALE_FENCING_TOKEN', {
          method: 'set_checkin',
          data: { current_fencing_token: 5, state: 'working' },
        })
      }
      return { job_id: params.job_id, fencing_token: 6, check_every_ms: 3_000, next_check_due_ms: 777 }
    },
  }), {}, { agents: [fakeAgent('s1')] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1' })
  const result = await registry.watch(id, { owner: 's1', checkEveryMs: 3_000 })
  assert.deepEqual(tokens, [1, 5], 'the stale CAS reply supplies the token for the retry')
  assert.equal(result.fencing_token, 6)
  assert.equal(registry.get(id, 's1').checkEveryMs, 3_000)
  assert.equal(registry.get(id, 's1').nextCheckDueAt, 777)
  assert.equal(registry._store.get(id).fencingToken, 6)
  await stop()
})

test('checkin: watch stops after three stale attempts and does not retry a terminal or non-stale refusal', async () => {
  let mode = 'exhaust'
  const tokens = []
  const { sidecar, registry, stop } = await compose(idleHandlers({
    set_checkin: params => {
      tokens.push(params.expected_fencing_token)
      if (mode === 'exhaust') {
        throw new SidecarRpcError(-32009, 'ERR_STALE_FENCING_TOKEN', {
          method: 'set_checkin',
          data: { current_fencing_token: params.expected_fencing_token + 1, state: 'working' },
        })
      }
      if (mode === 'terminal') {
        throw new SidecarRpcError(-32009, 'ERR_STALE_FENCING_TOKEN', {
          method: 'set_checkin',
          data: { current_fencing_token: 9, state: 'completed' },
        })
      }
      throw new SidecarRpcError(-32004, 'ERR_INVALID_STATE', { method: 'set_checkin' })
    },
  }), {}, { agents: [fakeAgent('s1')] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1' })
  await assert.rejects(() => registry.watch(id, { owner: 's1', checkEveryMs: 100 }), (failure) => {
    assert.ok(failure instanceof SidecarRpcError)
    assert.equal(failure.wireCode, -32009)
    return true
  })
  assert.deepEqual(tokens, [1, 2, 3], 'three attempts total')
  tokens.length = 0
  mode = 'terminal'
  await assert.rejects(() => registry.watch(id, { owner: 's1', checkEveryMs: 100 }), (failure) => failure.wireCode === -32009)
  assert.deepEqual(tokens, [4], 'a terminal row never retries')
  tokens.length = 0
  mode = 'invalid'
  await assert.rejects(() => registry.watch(id, { owner: 's1', checkEveryMs: 100 }), (failure) => failure.wireCode === -32004)
  assert.deepEqual(tokens, [9], 'a non-stale error propagates immediately')
  assert.equal(registry._store.get(id).fencingToken, 9, 'the stale reply token was adopted before the refusal')
  await stop()
})

test('checkin: watch and health enforce ownership like other registry methods', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers({
    set_checkin: params => statefulCheckin(1).handler(params),
  }), {}, { agents: [fakeAgent('s1'), fakeAgent('s2')] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1' })
  for (const call of [
    () => registry.watch(id, { checkEveryMs: 100 }),
    () => registry.watch(id, { owner: 's2', checkEveryMs: 100 }),
    () => registry.unwatch(id, { owner: 's2' }),
    () => registry.health(id, {}),
    () => registry.health(id, { owner: 's2', probes: { memory: true } }),
  ]) {
    await assert.rejects(call, (failure) => {
      assert.equal(failure.code, 'JOB_FOREIGN_SESSION')
      return true
    })
  }
  assert.equal(sidecar.count('set_checkin'), 0, 'a foreign caller never reaches set_checkin')
  await assert.rejects(() => registry.watch('nope', { owner: 's1' }), (failure) => failure.code === 'JOB_NOT_FOUND')
  await assert.rejects(() => registry.health('nope', { owner: 's1' }), (failure) => failure.code === 'JOB_NOT_FOUND')
  await registry.watch(id, { owner: 's1', checkEveryMs: 100 })
  assert.equal(sidecar.count('set_checkin'), 1)
  await stop()
})

test('checkin: watch validates options locally before the wire', async () => {
  const { sidecar, registry, stop } = await compose(idleHandlers({
    set_checkin: params => statefulCheckin(1).handler(params),
  }), {}, { agents: [fakeAgent('s1')] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1' })
  const bad = [
    [{ checkEveryMs: -1 }, /invalid checkEveryMs/],
    [{ checkEveryMs: MAX_CHECKIN_MS + 1 }, /invalid checkEveryMs/],
    [{ expectedMaxMs: 1.5 }, /invalid expectedMaxMs/],
    [{ clear: 'yes' }, /clear must be a boolean/],
    [{ clear: true, checkEveryMs: 100 }, /clear requires/],
    [{ progressContract: { files: [1] } }, /progressContract\.files/],
  ]
  for (const [options, pattern] of bad) {
    await assert.rejects(() => registry.watch(id, { owner: 's1', ...options }), pattern)
  }
  assert.equal(sidecar.count('set_checkin'), 0)
  await stop()
})

test('checkin: health forwards optional probes and adopts the sample without probing by default', async () => {
  const probes = []
  const sample = {
    ...queryHealthResult({ state: 'working', active_processes: 3 }),
    health: {
      ...queryHealthResult().health,
      state: 'working',
      active_processes: 3,
      memory: { working_set_bytes: 4096, processes: [{ pid: 7, working_set_bytes: 4096 }] },
      files: [{ path: 'C:/out.bin', exists: true, size_bytes: 12, modified_at_ms: 55 }],
    },
  }
  const { sidecar, registry, stop } = await compose(idleHandlers({
    query_health: params => { probes.push(params); return sample },
  }), {}, { agents: [fakeAgent('s1')] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1' })
  // The pump's periodic path (not the on-demand health call) issues plain query_health calls;
  // wait for the first tick so this does not race the poll interval, then check none carry probes.
  await until(() => probes.length >= 1, { label: 'periodic query_health sample' })
  assert.ok(probes.every(params => !Object.hasOwn(params, 'probes')), 'the periodic path never probes')
  const result = await registry.health(id, { owner: 's1', probes: { memory: true, files: ['C:/out.bin'] } })
  assert.deepEqual(probes.at(-1), { job_id: 'sidecar-job-1', probes: { memory: true, files: ['C:/out.bin'] } })
  assert.deepEqual(result, sample)
  assert.deepEqual(registry._store.get(id).health.memory, { working_set_bytes: 4096, processes: [{ pid: 7, working_set_bytes: 4096 }] })
  assert.equal(registry.get(id, 's1').progress, '3 processes')
  await registry.health(id, { owner: 's1' })
  assert.deepEqual(probes.at(-1), { job_id: 'sidecar-job-1' })
  await assert.rejects(() => registry.health(id, { owner: 's1', probes: { memory: 'yes' } }), /probes\.memory/)
  await assert.rejects(() => registry.health(id, { owner: 's1', probes: { files: [''] } }), /probes\.files/)
  await stop()
})

test('checkin: refresh adopts list_jobs check-in fields and clears them when the row disarms', async () => {
  const rows = { list: [] }
  const { sidecar, registry, stop } = await compose(idleHandlers({
    list_jobs: () => ({ jobs: rows.list }),
  }), {}, { agents: [fakeAgent('s1')] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1' })
  rows.list = [{
    job_id: 'sidecar-job-1',
    state: 'working',
    fencing_token: 9,
    lease_expires_at_ms: Date.now() + 60_000,
    output_bytes_written: 0,
    check_every_ms: 4_000,
    expected_max_ms: 8_000,
    next_check_due_ms: 1_111,
    deadline_at_ms: 2_222,
    progress_contract: { files: ['f'], log_patterns: ['p'] },
  }]
  await registry.refresh('s1')
  const armed = registry.get(id, 's1')
  assert.equal(armed.checkEveryMs, 4_000)
  assert.equal(armed.expectedMaxMs, 8_000)
  assert.equal(armed.nextCheckDueAt, 1_111)
  assert.equal(armed.deadlineAt, 2_222)
  assert.deepEqual(armed.progressContract, { files: ['f'], log_patterns: ['p'] })
  rows.list = [{ job_id: 'sidecar-job-1', state: 'working', fencing_token: 10, lease_expires_at_ms: Date.now() + 60_000, output_bytes_written: 0 }]
  await registry.refresh('s1')
  const disarmed = registry.get(id, 's1')
  assert.equal(disarmed.checkEveryMs, null)
  assert.equal(disarmed.expectedMaxMs, null)
  assert.equal(disarmed.nextCheckDueAt, null)
  assert.equal(disarmed.deadlineAt, null)
  assert.equal(disarmed.progressContract, null)
  await stop()
})

// ---------------------------------------------------------------------------
// Notice delivery
// ---------------------------------------------------------------------------

test('checkin: checkin_due delivers one actionable frozen message on an idle owner and updates the mirror', async () => {
  const agent = fakeAgent('s1')
  const source = eventSource()
  const health = {
    ...queryHealthResult().health,
    state: 'working',
    silent_windows: 3,
    busy_no_output_windows: 2,
    wct_note: 'wct: walked 8/8 thread(s) (batch 1, cursor 8), no cycle',
  }
  const { sidecar, registry, stop } = await compose(idleHandlers({
    ...source.handlers,
    query_health: () => ({ job_id: 'sidecar-job-1', health }),
  }), {}, { agents: [agent] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1', label: 'long-job' })
  await until(() => registry._store.get(id).health !== null, { label: 'first health sample' })
  source.state.events = [eventRow(1, 'checkin_due', {
    job_id: 'sidecar-job-1', fencing_token: 4, due_at_ms: 1_700_000_000_000, fired_at_ms: 1_700_000_005_000,
    check_every_ms: 60_000, missed_periods: 2, next_check_due_ms: 1_700_000_060_000,
    deadline_at_ms: 1_700_000_600_000, state: 'working',
  })]
  await waitDelivered(agent, 1)
  assert.equal(agent.followups.length, 1, 'an idle owner is woken with followup')
  assert.equal(agent.injected.length, 0)
  const message = agent.followups[0]
  assert.ok(Object.isFrozen(message))
  assert.ok(Object.isFrozen(message.content))
  assert.ok(Object.isFrozen(message.source))
  assert.equal(message.role, 'user')
  assert.match(message.id, /^[0-9a-f-]{36}$/)
  assert.equal(message.content.length, 1)
  assert.equal(message.content[0].type, 'text')
  assert.equal(message.source.kind, CHECKIN_SOURCE_KIND)
  assert.equal(message.source.form, 'notice')
  assert.ok(message.source.summary.length <= 120)
  assert.match(message.source.summary, /check-in due/)
  assert.match(message.source.summary, /kind: bash/)
  assert.match(message.source.summary, /label: long-job/)
  assert.match(message.source.summary, /state: working/)
  const text = message.content[0].text
  assert.ok(text.includes(id))
  assert.match(text, /long-job/)
  assert.match(text, /kind: bash/)
  assert.match(text, /label: long-job/)
  assert.match(text, /state: working/)
  assert.match(text, /active_processes=2/)
  assert.match(text, /silent_windows=3/)
  assert.match(text, /busy_no_output_windows=2/)
  assert.match(text, /wct_note=wct: walked 8\/8/)
  assert.ok(text.includes(formatCheckinTime(1_700_000_060_000)))
  assert.match(text, /missed_periods=2/)
  assert.match(text, /Coalesced 2 missed periods/)
  assert.match(text, /job_output/)
  assert.match(text, /job_health/)
  assert.match(text, /job_watch/)
  assert.match(text, /job_kill\(\{ job_id: "/)
  assert.match(text, /job_output\(\{ job_id: "/)
  const view = registry.get(id, 's1')
  assert.equal(view.nextCheckDueAt, 1_700_000_060_000)
  assert.equal(view.deadlineAt, 1_700_000_600_000)
  assert.equal(view.checkEveryMs, 60_000)
  assert.equal(registry._store.get(id).fencingToken, 4)
  await stop()
})

test('checkin: checkin_deadline clears the deadline and tells the model to extend, stop or ignore', async () => {
  const agent = fakeAgent('s1')
  const source = eventSource()
  const { sidecar, registry, stop } = await compose(idleHandlers({
    ...source.handlers,
    start_job: () => ({ ...startJobResult(), deadline_at_ms: 1_700_000_100_000 }),
    query_health: () => ({ job_id: 'sidecar-job-1', health: { ...queryHealthResult().health, silent_windows: 1, busy_no_output_windows: 1, wct_note: 'wct: walked 0/0 thread(s) (batch 0, cursor 0), no cycle' } }),
  }), {}, { agents: [agent] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1', label: 'deadline-job' })
  assert.equal(registry.get(id, 's1').deadlineAt, 1_700_000_100_000)
  source.state.events = [eventRow(1, 'checkin_deadline', {
    job_id: 'sidecar-job-1', fencing_token: 5, deadline_at_ms: 1_700_000_100_000, fired_at_ms: 1_700_000_100_010,
    expected_max_ms: 3_600_000, check_every_ms: 60_000, state: 'working',
  })]
  await waitDelivered(agent, 1)
  assert.equal(agent.injected.length, 0)
  const text = agent.followups[0].content[0].text
  assert.ok(text.includes(id))
  assert.match(text, /deadline-job/)
  assert.match(text, /Estimated maximum duration reached/)
  assert.ok(text.includes(formatCheckinTime(1_700_000_100_000)))
  assert.match(text, /expected_max_ms=3600000/)
  assert.match(text, /job_health/)
  assert.match(text, /job_watch/)
  assert.match(text, /job_kill/)
  assert.equal(registry.get(id, 's1').deadlineAt, null, 'the deadline event disarms the mirrored deadline')
  await stop()
})

test('checkin: startup_no_progress moves the wire state to suspected_stall and suggests changing approach or stopping', async () => {
  const agent = fakeAgent('s1')
  const source = eventSource()
  const { sidecar, registry, stop } = await compose(idleHandlers({
    ...source.handlers,
    query_health: () => ({ job_id: 'sidecar-job-1', health: { ...queryHealthResult().health, silent_windows: 0, busy_no_output_windows: 0, grace_active: true } }),
  }), {}, { agents: [agent] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1', label: 'booting-job' })
  await until(() => registry._store.get(id).health !== null, { label: 'first health sample' })
  source.state.events = [eventRow(1, 'startup_no_progress', {
    job_id: 'sidecar-job-1', fencing_token: 6, startup_grace_ms: 300_000, elapsed_ms: 301_000,
    health: { state: 'working', silent_windows: 0, busy_no_output_windows: 0, wct_note: 'wct: walked 0/0 thread(s) (batch 0, cursor 0), no cycle' },
    tail_excerpt: 'still booting',
  })]
  await waitDelivered(agent, 1)
  const text = agent.followups[0].content[0].text
  assert.ok(text.includes(id))
  assert.match(text, /booting-job/)
  assert.match(text, /Startup grace elapsed/)
  assert.match(text, /300000 ms/)
  assert.match(text, /301000 ms/)
  assert.match(text, /suspected_stall/)
  assert.match(text, /will not be renewed automatically/)
  assert.match(text, /still booting/)
  assert.match(text, /job_kill/)
  assert.equal(registry._store.get(id).wireState, 'suspected_stall')
  assert.equal(registry.get(id, 's1').status, 'running')
  await stop()
})

test('checkin: no_output_hint is a hint only, updates health and suggests a contract', async () => {
  const agent = fakeAgent('s1')
  const source = eventSource()
  const hintHealth = {
    ...queryHealthResult().health,
    state: 'working',
    silent_windows: 0,
    busy_no_output_windows: 4,
    wct_note: 'wct: walked 8/8 thread(s) (batch 1, cursor 8), no cycle',
  }
  const { sidecar, registry, stop } = await compose(idleHandlers({
    ...source.handlers,
    query_health: () => ({ job_id: 'sidecar-job-1', health: { ...queryHealthResult().health, wct_note: 'wct: walked 0/0 thread(s) (batch 0, cursor 0), no cycle' } }),
  }), {}, { agents: [agent] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1', label: 'compile-job' })
  source.state.events = [eventRow(1, 'no_output_hint', {
    job_id: 'sidecar-job-1', fencing_token: 7, busy_no_output_windows: 4, threshold: 4,
    health: hintHealth, tail_excerpt: 'cc1 compiling',
  })]
  await waitDelivered(agent, 1)
  const text = agent.followups[0].content[0].text
  assert.ok(text.includes(id))
  assert.match(text, /compile-job/)
  assert.match(text, /No-output hint/)
  assert.match(text, /no progress contract/)
  assert.match(text, /busy_no_output_windows=4/)
  assert.match(text, /threshold=4/)
  assert.match(text, /Hint only: no state change/)
  assert.match(text, /cc1 compiling/)
  assert.match(text, /progress_contract/)
  assert.equal(registry._store.get(id).wireState, 'working', 'a hint never changes state')
  assert.equal(registry.get(id, 's1').status, 'running')
  assert.equal(registry._store.get(id).health.busy_no_output_windows, 4, 'the payload health is adopted')
  await stop()
})

test('checkin: suspected_spin escalation delivers a notice while keeping the seam event and reviewer path', async () => {
  const agent = fakeAgent('s1')
  const source = eventSource()
  const { sidecar, registry, stop } = await compose(idleHandlers({
    ...source.handlers,
    start_job: () => startJobResult(),
  }), { progressContractFor: () => ({ files: ['out.bin'], log_patterns: ['epoch'] }) }, { agents: [agent] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1', label: 'spin-job' })
  const seen = []
  registry.events.subscribe({ owners: 'all' }, event => seen.push(event))
  const reviewed = []
  registry.watchdogReviewer = async context => { reviewed.push(context); return undefined }
  source.state.events = [eventRow(1, 'watchdog_escalation', {
    reason: 'suspected_spin',
    health: { state: 'working', silent_windows: 0, busy_no_output_windows: 4, wct_note: 'wct: walked 8/8 thread(s) (batch 1, cursor 8), no cycle' },
    tail_excerpt: 'spinning',
  })]
  await waitDelivered(agent, 1)
  await until(() => reviewed.length === 1, { label: 'reviewer invoked' })
  assert.equal(agent.followups.length, 1)
  const text = agent.followups[0].content[0].text
  assert.ok(text.includes(id))
  assert.match(text, /spin-job/)
  assert.match(text, /Suspected spin/)
  assert.match(text, /out\.bin/)
  assert.match(text, /job_health/)
  assert.match(text, /job_kill/)
  const escalation = seen.find(event => event.type === 'watchdog_escalation')
  assert.ok(escalation !== undefined, 'the existing seam event is still relayed')
  assert.equal(escalation.reason, 'suspected_spin')
  assert.equal(reviewed[0].jobId, id)
  await stop()
})

test('checkin: a non-suspected watchdog escalation delivers no model notice', async () => {
  const agent = fakeAgent('s1')
  const source = eventSource()
  const { sidecar, registry, stop } = await compose(idleHandlers({ ...source.handlers }), {}, { agents: [agent] })
  registry.attachController('test')
  await startJob(registry, sidecar, { owner: 's1' })
  registry.watchdogReviewer = async () => undefined
  source.state.events = [eventRow(1, 'watchdog_escalation', { reason: 'silent_windows_and_lease_expired', health: { state: 'working' }, tail_excerpt: 'quiet' })]
  await new Promise(resolve => setTimeout(resolve, 80))
  assert.equal(delivered(agent), 0)
  await stop()
})

test('checkin: busy owners get inject and quiet delivery always injects', async () => {
  const busy = fakeAgent('s1', 'busy')
  const source = eventSource()
  const first = await compose(idleHandlers({ ...source.handlers }), {}, { agents: [busy] })
  first.registry.attachController('test')
  await startJob(first.registry, first.sidecar, { owner: 's1' })
  source.state.events = [eventRow(1, 'checkin_due', { job_id: 'sidecar-job-1', due_at_ms: 100, fired_at_ms: 110, check_every_ms: 1000, missed_periods: 1, next_check_due_ms: 1200, state: 'working' })]
  await waitDelivered(busy, 1)
  assert.equal(busy.followups.length, 0, 'a busy owner is never woken')
  assert.equal(busy.injected.length, 1)
  await first.stop()

  const idle = fakeAgent('s1', 'idle')
  const quietSource = eventSource()
  const second = await compose(idleHandlers({ ...quietSource.handlers }), { checkinDelivery: 'quiet' }, { agents: [idle] })
  second.registry.attachController('test')
  await startJob(second.registry, second.sidecar, { owner: 's1' })
  quietSource.state.events = [eventRow(1, 'checkin_deadline', { job_id: 'sidecar-job-1', deadline_at_ms: 100, fired_at_ms: 110, expected_max_ms: 100, state: 'working' })]
  await waitDelivered(idle, 1)
  assert.equal(idle.followups.length, 0, 'quiet delivery never opens a turn')
  assert.equal(idle.injected.length, 1)
  await second.stop()
})

test('checkin: the wake budget covers checkin_due and no_output_hint per owner; deadline and grace always wake', async () => {
  const s1 = fakeAgent('s1')
  const s2 = fakeAgent('s2')
  const source = eventSource()
  const { sidecar, registry, stop } = await compose(idleHandlers({
    ...source.handlers,
    start_job: params => startJobResult({ job_id: params.session_id === 's2' ? 'sidecar-job-2' : 'sidecar-job-1' }),
  }), { maxCheckinWakes: 2 }, { agents: [s1, s2] })
  registry.attachController('test')
  const id1 = await startJob(registry, sidecar, { owner: 's1', label: 'job-one' })
  const id2 = await startJob(registry, sidecar, { owner: 's2', label: 'job-two' })
  const push = (seq, kind, payload, jobId = 'sidecar-job-1') => {
    source.state.events.push({ ...eventRow(seq, kind, { job_id: jobId, ...payload }), job_id: jobId })
  }
  push(1, 'checkin_due', { due_at_ms: 10, fired_at_ms: 11, check_every_ms: 1000, missed_periods: 1, next_check_due_ms: 1010, state: 'working' })
  await waitDelivered(s1, 1)
  assert.equal(s1.followups.length, 1)
  push(2, 'checkin_due', { due_at_ms: 1010, fired_at_ms: 1011, check_every_ms: 1000, missed_periods: 1, next_check_due_ms: 2010, state: 'working' })
  await waitDelivered(s1, 2)
  assert.equal(s1.followups.length, 2, 'the second periodic wake spends the budget')
  push(3, 'checkin_due', { due_at_ms: 2010, fired_at_ms: 2011, check_every_ms: 1000, missed_periods: 1, next_check_due_ms: 3010, state: 'working' })
  await waitDelivered(s1, 3)
  assert.equal(s1.followups.length, 2, 'the third periodic notice is injected, not woken')
  assert.equal(s1.injected.length, 1)
  push(4, 'no_output_hint', { busy_no_output_windows: 4, threshold: 4, health: { state: 'working' }, tail_excerpt: 'spin' })
  await waitDelivered(s1, 4)
  assert.equal(s1.followups.length, 2, 'no_output_hint shares the spent budget')
  assert.equal(s1.injected.length, 2)
  push(5, 'checkin_deadline', { deadline_at_ms: 5000, fired_at_ms: 5010, expected_max_ms: 5000, state: 'working' })
  await waitDelivered(s1, 5)
  assert.equal(s1.followups.length, 3, 'the deadline always wakes an idle owner')
  push(6, 'startup_no_progress', { startup_grace_ms: 300000, elapsed_ms: 301000, health: { state: 'working' }, tail_excerpt: 'boot' })
  await waitDelivered(s1, 6)
  assert.equal(s1.followups.length, 4, 'startup_no_progress always wakes an idle owner')
  // A second owner has its own budget.
  push(7, 'checkin_due', { due_at_ms: 10, fired_at_ms: 11, check_every_ms: 1000, missed_periods: 1, next_check_due_ms: 1010, state: 'working' }, 'sidecar-job-2')
  await waitDelivered(s2, 1)
  assert.equal(s2.followups.length, 1, 'the wake budget is per owner')
  assert.ok(id1 !== id2)
  await stop()
})

test('checkin: coalesces multiple checkin_due events of one batch into one notice with the missed total', async () => {
  const agent = fakeAgent('s1')
  const source = eventSource()
  const { sidecar, registry, stop } = await compose(idleHandlers({ ...source.handlers }), {}, { agents: [agent] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1', label: 'coalesce-job' })
  source.state.events = [
    eventRow(1, 'checkin_due', { job_id: 'sidecar-job-1', due_at_ms: 1000, fired_at_ms: 1110, check_every_ms: 100, missed_periods: 2, next_check_due_ms: 1200, deadline_at_ms: 9000, state: 'working' }),
    eventRow(2, 'checkin_due', { job_id: 'sidecar-job-1', due_at_ms: 1200, fired_at_ms: 1310, check_every_ms: 100, missed_periods: 3, next_check_due_ms: 1400, deadline_at_ms: 9000, state: 'suspected_stall' }),
  ]
  await waitDelivered(agent, 1)
  await new Promise(resolve => setTimeout(resolve, 60))
  assert.equal(agent.followups.length, 1, 'two due events in one batch produce one notice')
  const text = agent.followups[0].content[0].text
  assert.match(text, /missed_periods=5/)
  assert.match(text, /Coalesced 5 missed periods/)
  assert.ok(text.includes(formatCheckinTime(1000)), 'the first missed due time is reported')
  assert.ok(text.includes(id))
  assert.equal(registry.get(id, 's1').nextCheckDueAt, 1400, 'the mirror keeps the latest next due time')
  assert.equal(registry.get(id, 's1').deadlineAt, 9000)
  await stop()
})

test('checkin: notices for a job terminal at flush time are dropped (early completion cancels both timers)', async () => {
  const agent = fakeAgent('s1')
  const source = eventSource()
  const { sidecar, registry, stop } = await compose(idleHandlers({
    ...source.handlers,
    set_checkin: params => statefulCheckin(1).handler(params),
  }), { checkEveryMs: 1000, expectedMaxMs: 5000 }, { agents: [agent] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1', label: 'early-done' })
  const seen = []
  registry.events.subscribe({ owners: 'all' }, event => seen.push(event))
  await registry.watch(id, { owner: 's1', checkEveryMs: 1000, expectedMaxMs: 5000 })
  source.state.events = [
    eventRow(1, 'checkin_due', { job_id: 'sidecar-job-1', due_at_ms: 10, fired_at_ms: 20, check_every_ms: 1000, missed_periods: 1, next_check_due_ms: 1020, deadline_at_ms: 5010, state: 'working' }),
    eventRow(2, 'settled', { state: 'completed', exit_code: 0 }),
  ]
  await until(() => registry.get(id, 's1').status === 'completed', { label: 'settled replay' })
  await new Promise(resolve => setTimeout(resolve, 80))
  assert.equal(delivered(agent), 0, 'a checkin notice queued before the settlement is dropped')
  const settled = seen.find(event => event.type === 'settled')
  assert.ok(settled !== undefined, 'the completion path still emits settled for tool-jobs')
  const view = registry.get(id, 's1')
  assert.equal(view.checkEveryMs, null)
  assert.equal(view.expectedMaxMs, null)
  assert.equal(view.nextCheckDueAt, null)
  assert.equal(view.deadlineAt, null)
  assert.equal(registry._pendingNotices.size, 0)
  await stop()
})

test('checkin: a checkin event reporting a terminal state is applied but delivers nothing', async () => {
  const agent = fakeAgent('s1')
  const source = eventSource()
  const { sidecar, registry, stop } = await compose(idleHandlers({ ...source.handlers }), { checkEveryMs: 1000 }, { agents: [agent] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1' })
  source.state.events = [
    eventRow(1, 'checkin_due', { job_id: 'sidecar-job-1', due_at_ms: 10, fired_at_ms: 20, check_every_ms: 1000, missed_periods: 1, next_check_due_ms: 1020, state: 'working' }),
    eventRow(2, 'checkin_due', { job_id: 'sidecar-job-1', due_at_ms: 1020, fired_at_ms: 1030, check_every_ms: 1000, missed_periods: 1, next_check_due_ms: 2020, state: 'cancelled' }),
  ]
  await until(() => registry.get(id, 's1').status === 'killed', { label: 'terminal checkin state settles' })
  await new Promise(resolve => setTimeout(resolve, 80))
  assert.equal(delivered(agent), 0)
  assert.equal(registry._pendingNotices.size, 0)
  await stop()
})

test('checkin: a missing owner agent logs and drops the notice; unowned jobs also log', async () => {
  const agent = fakeAgent('s1')
  const source = eventSource()
  const { sidecar, registry, agents, logs, stop } = await compose(idleHandlers({ ...source.handlers }), {}, { agents: [agent] })
  registry.attachController('test')
  const id = await startJob(registry, sidecar, { owner: 's1' })
  agents.delete('s1')
  source.state.events = [eventRow(1, 'checkin_due', { job_id: 'sidecar-job-1', due_at_ms: 10, fired_at_ms: 20, check_every_ms: 1000, missed_periods: 1, next_check_due_ms: 1020, state: 'working' })]
  await until(() => logs.some(line => /no live agent/.test(line)), { label: 'missing-agent log' })
  const dropped = logs.find(line => /no live agent/.test(line))
  assert.ok(dropped.includes(id), 'the log names the job')
  assert.match(dropped, /checkin_due/)
  assert.equal(delivered(agent), 0)
  await stop()

  const unownedSource = eventSource()
  const second = await compose(idleHandlers({ ...unownedSource.handlers }))
  second.registry.attachController('test')
  await startJob(second.registry, second.sidecar, { label: 'unowned-job' })
  unownedSource.state.events = [eventRow(1, 'checkin_due', { job_id: 'sidecar-job-1', due_at_ms: 10, fired_at_ms: 20, check_every_ms: 1000, missed_periods: 1, next_check_due_ms: 1020, state: 'working' })]
  await until(() => second.logs.some(line => /no live agent/.test(line)), { label: 'unowned log' })
  assert.match(second.logs.find(line => /no live agent/.test(line)), /\(unowned\)/)
  await second.stop()
})

test('checkin: createUserMessage hook replaces the default builder without changing the source kind', async () => {
  const agent = fakeAgent('s1')
  const source = eventSource()
  const hookCalls = []
  const { sidecar, registry, stop } = await compose(idleHandlers({ ...source.handlers }), {
    createUserMessage: input => {
      hookCalls.push(input)
      return { id: 'host-built', role: 'user', content: input.content, source: input.source, extra: true }
    },
  }, { agents: [agent] })
  registry.attachController('test')
  await startJob(registry, sidecar, { owner: 's1', label: 'hook-job' })
  source.state.events = [eventRow(1, 'checkin_due', { job_id: 'sidecar-job-1', due_at_ms: 10, fired_at_ms: 20, check_every_ms: 1000, missed_periods: 1, next_check_due_ms: 1020, state: 'working' })]
  await waitDelivered(agent, 1)
  assert.equal(hookCalls.length, 1)
  assert.equal(hookCalls[0].source.kind, CHECKIN_SOURCE_KIND)
  assert.equal(hookCalls[0].source.form, 'notice')
  assert.equal(hookCalls[0].content[0].type, 'text')
  assert.equal(agent.followups[0].id, 'host-built')
  assert.equal(agent.followups[0].extra, true)
  await stop()
})

test('checkin: a throwing createUserMessage hook is contained and logged', async () => {
  const agent = fakeAgent('s1')
  const source = eventSource()
  const { sidecar, registry, logs, stop } = await compose(idleHandlers({ ...source.handlers }), {
    createUserMessage: () => { throw new Error('hook exploded') },
  }, { agents: [agent] })
  registry.attachController('test')
  await startJob(registry, sidecar, { owner: 's1' })
  source.state.events = [eventRow(1, 'checkin_due', { job_id: 'sidecar-job-1', due_at_ms: 10, fired_at_ms: 20, check_every_ms: 1000, missed_periods: 1, next_check_due_ms: 1020, state: 'working' })]
  await until(() => logs.some(line => /hook exploded/.test(line)), { label: 'hook failure logged' })
  assert.equal(delivered(agent), 0)
  await stop()
})

// ---------------------------------------------------------------------------
// Model tool factory (host-free)
// ---------------------------------------------------------------------------

function makeTools(jobOverrides = {}) {
  const calls = { watch: [], health: [] }
  const jobs = {
    async watch(jobId, options) {
      calls.watch.push({ jobId, options })
      return { job_id: 'sidecar-job-1', fencing_token: 7, check_every_ms: options.checkEveryMs, next_check_due_ms: 100 }
    },
    async health(jobId, options) {
      calls.health.push({ jobId, options })
      return { job_id: 'sidecar-job-1', health: { state: 'working', output_progress: false } }
    },
    ...jobOverrides,
  }
  const tools = createCheckinTools({ defineTool: definition => definition, getJobs: () => jobs, now: () => 42 })
  const watchTool = tools.find(tool => tool.name === 'job_watch')
  const healthTool = tools.find(tool => tool.name === 'job_health')
  return { tools, watchTool, healthTool, jobs, calls }
}

test('checkin: createCheckinTools returns job_watch and job_health definitions with teaching descriptions', () => {
  const { tools, watchTool, healthTool } = makeTools()
  assert.equal(tools.length, 2)
  assert.deepEqual(tools.map(tool => tool.name), ['job_watch', 'job_health'])
  assert.equal(watchTool.parameters.job_id.required, true)
  assert.equal(watchTool.parameters.job_id.type, 'string')
  assert.equal(watchTool.parameters.clear.type, 'boolean')
  assert.equal(watchTool.parameters.progress_contract.type, 'object')
  assert.equal(watchTool.parameters.progress_contract.additionalProperties, false)
  assert.equal(watchTool.parameters.progress_contract.properties.log_patterns.type, 'array')
  assert.equal(healthTool.parameters.job_id.required, true)
  assert.equal(healthTool.parameters.memory.type, 'boolean')
  assert.equal(healthTool.parameters.files.type, 'array')
  assert.match(watchTool.description, /estimate the maximum duration/i)
  assert.match(watchTool.description, /expected_max_ms/)
  assert.match(watchTool.description, /check_every_ms/)
  assert.match(watchTool.description, /progress_contract/)
  assert.match(watchTool.description, /cancelled automatically/i)
  assert.match(watchTool.description, /job id, kind, label and state/)
  assert.match(watchTool.description, /health highlights/i)
  assert.match(watchTool.description, /120000/)
  assert.match(watchTool.description, /1800000/)
  assert.match(watchTool.description, /job_output/)
  assert.match(watchTool.description, /job_health/)
  assert.match(watchTool.description, /job_kill/)
  assert.match(watchTool.parameters.job_id.description, /job id, kind, label and state/)
  assert.match(watchTool.parameters.expected_max_ms.description, /checkin_deadline/)
  assert.match(watchTool.parameters.expected_max_ms.description, /1800000/)
  assert.match(watchTool.parameters.check_every_ms.description, /checkin_due/)
  assert.match(watchTool.parameters.check_every_ms.description, /120000/)
  assert.match(watchTool.parameters.clear.description, /job_kill/)
  assert.match(watchTool.parameters.progress_contract.description, /suspected spin/)
  assert.match(watchTool.parameters.progress_contract.properties.files.description, /job_health/)
  assert.match(watchTool.parameters.progress_contract.properties.log_patterns.description, /job_output/)
  assert.match(healthTool.description, /memory/i)
  assert.match(healthTool.description, /files/)
  assert.match(healthTool.description, /wct_note/)
  assert.match(healthTool.description, /wct_is_cycle/)
  assert.match(healthTool.description, /job_output/)
  assert.match(healthTool.description, /job_watch/)
  assert.match(healthTool.description, /job_kill/)
  assert.match(healthTool.parameters.job_id.description, /kind, label and state/)
  assert.match(healthTool.parameters.files.description, /progress-contract file/)
  const rendered = watchTool.output.render({}, { job_id: 'j1', check_every_ms: 5 })
  assert.equal(rendered[0].type, 'text')
  assert.deepEqual(JSON.parse(rendered[0].text), { job_id: 'j1', check_every_ms: 5 })
  assert.equal(typeof watchTool.execute, 'function')
  assert.equal(typeof healthTool.execute, 'function')
})

test('checkin: job_watch maps arguments to registry.watch and forwards the caller owner', async () => {
  const { watchTool, calls } = makeTools()
  const result = await watchTool.execute({
    job_id: 'bash-1',
    expected_max_ms: 60_000,
    check_every_ms: 5_000,
    progress_contract: { files: ['C:/out.bin'], log_patterns: ['DONE'] },
  }, { agent: { id: 's1' } })
  assert.deepEqual(result, { job_id: 'sidecar-job-1', fencing_token: 7, check_every_ms: 5000, next_check_due_ms: 100 })
  assert.deepEqual(calls.watch.at(-1), {
    jobId: 'bash-1',
    options: { owner: 's1', expectedMaxMs: 60_000, checkEveryMs: 5_000, progressContract: { files: ['C:/out.bin'], log_patterns: ['DONE'] } },
  })
  await watchTool.execute({ job_id: 'bash-1', clear: true }, {})
  assert.deepEqual(calls.watch.at(-1), { jobId: 'bash-1', options: { clear: true } })
  await watchTool.execute({ job_id: 'bash-1', check_every_ms: 0, expected_max_ms: 0, progress_contract: {} }, { agent: { id: 's2' } })
  assert.deepEqual(calls.watch.at(-1), { jobId: 'bash-1', options: { owner: 's2', expectedMaxMs: 0, checkEveryMs: 0, progressContract: { files: [], log_patterns: [] } } })
})

test('checkin: job_watch rejects invalid arguments and unavailable providers with clear messages', async () => {
  const { watchTool, calls } = makeTools()
  await assert.rejects(() => watchTool.execute({}, {}), /invalid job_id/)
  await assert.rejects(() => watchTool.execute({ job_id: '' }, {}), /invalid job_id/)
  await assert.rejects(() => watchTool.execute({ job_id: 'j1', expected_max_ms: -1 }, {}), /invalid expected_max_ms/)
  await assert.rejects(() => watchTool.execute({ job_id: 'j1', check_every_ms: 1.5 }, {}), /invalid check_every_ms/)
  await assert.rejects(() => watchTool.execute({ job_id: 'j1', clear: 'yes' }, {}), /invalid clear/)
  await assert.rejects(() => watchTool.execute({ job_id: 'j1', clear: true, check_every_ms: 10 }, {}), /clear requires/)
  await assert.rejects(() => watchTool.execute({ job_id: 'j1', progress_contract: { files: 'x' } }, {}), /progress_contract\.files/)
  await assert.rejects(() => watchTool.execute({ job_id: 'j1', progress_contract: { other: [] } }, {}), /unknown field/)
  assert.equal(calls.watch.length, 0)

  const missing = createCheckinTools({ defineTool: d => d, getJobs: () => undefined })
  const missingWatch = missing.find(tool => tool.name === 'job_watch')
  await assert.rejects(() => missingWatch.execute({ job_id: 'j1' }, {}), /job_watch is unavailable: no active jobs provider/)
  const local = createCheckinTools({ defineTool: d => d, getJobs: () => ({ start() {}, list() {} }) })
  const localWatch = local.find(tool => tool.name === 'job_watch')
  const localHealth = local.find(tool => tool.name === 'job_health')
  await assert.rejects(() => localWatch.execute({ job_id: 'j1' }, {}), /does not expose watch\(\)/)
  await assert.rejects(() => localHealth.execute({ job_id: 'j1' }, {}), /does not expose health\(\)/)
  const throwing = createCheckinTools({ defineTool: d => d, getJobs: () => { throw new Error('no service') } })
  await assert.rejects(() => throwing.find(tool => tool.name === 'job_watch').execute({ job_id: 'j1' }, {}), /job_watch is unavailable: no service/)
  const watchThrows = createCheckinTools({ defineTool: d => d, getJobs: () => ({ watch: async () => { throw new Error('JOB_FOREIGN_SESSION') }, health: async () => ({}) }) })
  await assert.rejects(() => watchThrows.find(tool => tool.name === 'job_watch').execute({ job_id: 'j1' }, {}), /JOB_FOREIGN_SESSION/)
  assert.throws(() => createCheckinTools({}), /defineTool must be a function/)
  assert.throws(() => createCheckinTools({ defineTool: d => d }), /getJobs must be a function/)
})

test('checkin: job_health forwards probes and the caller owner, and rejects invalid probes', async () => {
  const { healthTool, calls } = makeTools()
  const result = await healthTool.execute({ job_id: 'bash-1', memory: true, files: ['C:/a.bin'] }, { agent: { id: 's1' } })
  assert.deepEqual(result, { job_id: 'sidecar-job-1', health: { state: 'working', output_progress: false } })
  assert.deepEqual(calls.health.at(-1), { jobId: 'bash-1', options: { owner: 's1', probes: { memory: true, files: ['C:/a.bin'] } } })
  await healthTool.execute({ job_id: 'bash-1' }, {})
  assert.deepEqual(calls.health.at(-1), { jobId: 'bash-1', options: {} })
  await healthTool.execute({ job_id: 'bash-1', memory: false }, { agent: { id: 's1' } })
  assert.deepEqual(calls.health.at(-1), { jobId: 'bash-1', options: { owner: 's1', probes: { memory: false } } })
  const before = calls.health.length
  await assert.rejects(() => healthTool.execute({ job_id: 'bash-1', memory: 'yes' }, {}), /invalid memory/)
  await assert.rejects(() => healthTool.execute({ job_id: 'bash-1', files: [''] }, {}), /invalid files/)
  await assert.rejects(() => healthTool.execute({ job_id: 'bash-1', files: [2] }, {}), /invalid files/)
  await assert.rejects(() => healthTool.execute({ job_id: 7 }, {}), /invalid job_id/)
  assert.equal(calls.health.length, before)
  const rendered = healthTool.output.render({}, result)
  assert.deepEqual(JSON.parse(rendered[0].text), result)
})
