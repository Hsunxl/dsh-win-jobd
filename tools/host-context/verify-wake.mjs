/**
 * Host-context verification for wake notices (Wave 4 item 6).
 *
 * Proves that a check-in notice delivered by our WinJobdRegistry adapter over
 * the REAL host wake interface enters the messages sent to the LLM, not just
 * the adapter's own event subscribers.
 *
 * Real in-process host pieces (installed @deepseek-ai/dsh 0.3.0-rc.1):
 *   cordis, dsh-llm (LlmRuntime), dsh-session-store,
 *   dsh-session-data-persisted (in-memory: no persistence service mounted),
 *   dsh-session-projection, dsh-system-prompt, dsh-tools,
 *   dsh-tool-registry-native, dsh-agent (AgentRegistry), dsh-agent-loop
 *   (AgentLoop), and the real createUserMessage from dsh-llm.
 *
 * Fake pieces (by design, documented in docs/HOST_CONTEXT_VERIFICATION.md):
 *   - the LLM provider: a recording LlmAdapter subclass that stores every
 *     GenerateOptions request and returns scripted replies;
 *   - the sidecar transport: FakeSidecar answers RPCs in memory and supplies
 *     wire-shaped RegistryEvent records through `attach_events`;
 *   - the job process: reported as a running job by the FakeSidecar.
 *
 * Checks:
 *   1. host-control: a direct user message reaches the model request.
 *   2. idle check-in: adapter checkin_due -> idle owner followup -> next model
 *      request carries the notice (source kind win-jobd-checkin, form notice)
 *      and its text names the job, label, state and tools.
 *   3. busy check-in: adapter checkin_due -> busy owner inject -> notice lands
 *      in the next step of the active turn (same turn, second step).
 *   4. missing agent: adapter logs a warning only; no model request is opened.
 *
 * Usage: node tools/host-context/verify-wake.mjs
 * Exit 0 only when every check passes.
 * @module tools/host-context/verify-wake
 */

import assert from 'node:assert/strict'
import { existsSync, mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import {
  bootHost,
  brandString,
  createUserMessage,
  hostPackageUrl,
  hostVersions,
  installRoot,
} from './host-stack.mjs'
import { runningJobSidecar } from './fake-sidecar.mjs'

// The adapter resolves its ctx.jobs seam at import time from this URL.
process.env.DSH_JOBS_SEAM_URL = hostPackageUrl('dsh-jobs')
const { WinJobdRegistry } = await import('../../packages/dsh-win-jobd/src/registry.mjs')

const DEFAULT_POLL_MS = 10
const DEFAULT_CHECK_EVERY_MS = 60_000
const DEFAULT_EXPECTED_MAX_MS = 600_000

/** Resolve after `ms` milliseconds. */
function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms))
}

/**
 * Poll a predicate until it holds or the timeout expires.
 * @param {() => boolean | Promise<boolean>} predicate - condition to reach.
 * @param {{ timeoutMs?: number, intervalMs?: number, label?: string }} [options] - bounds.
 * @returns {Promise<void>} resolves once the predicate is true.
 */
async function until(predicate, options = {}) {
  const timeoutMs = options.timeoutMs ?? 5000
  const intervalMs = options.intervalMs ?? 5
  const started = Date.now()
  while (!(await predicate())) {
    if (Date.now() - started > timeoutMs) {
      throw new Error(`timed out after ${timeoutMs}ms waiting for ${options.label ?? 'predicate'}`)
    }
    await sleep(intervalMs)
  }
}

/**
 * Remove one temp dir with retries (Windows can briefly hold handles).
 * @param {string} dir - directory to remove.
 * @returns {Promise<void>} resolves once the directory is gone.
 */
async function cleanupTempDir(dir) {
  let lastError
  for (let attempt = 0; attempt < 20; attempt += 1) {
    try {
      rmSync(dir, { recursive: true, force: true, maxRetries: 1, retryDelay: 20 })
    } catch (error) {
      lastError = error
    }
    if (!existsSync(dir)) return
    await sleep(25)
  }
  throw new Error(`temp dir was not removed: ${dir} (${String(lastError)})`)
}

/**
 * Render recorded messages compactly for evidence output.
 * @param {{ messages: Array<{ role: string, source: any, texts: string[] }> }} call - recorded model call.
 * @returns {string} one line per message.
 */
function formatMessages(call) {
  return call.messages.map((message, index) => {
    const source = message.source === null ? 'null' : JSON.stringify(message.source)
    return `  [${index}] ${message.role} source=${source} text=${JSON.stringify(message.texts.join('\n'))}`
  }).join('\n')
}

/**
 * Compose the real host stack, our WinJobdRegistry adapter on a scripted
 * sidecar, and a temp workspace; returns a close() that disposes the host and
 * removes the temp directory.
 * @param {{ respond: Function, config?: Record<string, unknown> }} options - fake LLM script and extra adapter config.
 * @returns {Promise<object>} the composed fixture.
 */
async function composeAdapterHost(options) {
  const tempDir = mkdtempSync(join(tmpdir(), 'dsh-host-context-'))
  const logs = []
  const sidecar = runningJobSidecar()
  let host
  try {
    host = await bootHost({ respond: options.respond })
    const adapterFiber = host.ctx.plugin(WinJobdRegistry, {
      transport: sidecar,
      pollMs: DEFAULT_POLL_MS,
      logDir: tempDir,
      cwdFor: () => tempDir,
      maxConcurrentJobs: 0,
      log: line => logs.push(String(line)),
      ...options.config,
    })
    await adapterFiber
    const registry = host.ctx.jobs
    assert.ok(registry instanceof WinJobdRegistry, 'ctx.jobs is registered by our WinJobdRegistry plugin')
    assert.ok(host.ctx.get('agents') !== undefined, 'real ctx.agents service is live')
    const detach = registry.attachController('host-context')
    return {
      host,
      registry,
      sidecar,
      logs,
      tempDir,
      async close() {
        try {
          detach()
        } catch {
          /* already detached */
        }
        await host.dispose()
        await cleanupTempDir(tempDir)
        assert.equal(existsSync(tempDir), false, 'temp dir removed')
      },
    }
  } catch (error) {
    // Setup failed before the fixture was returned: still tear down and clean up.
    try {
      await host?.dispose()
    } catch {
      /* primary error wins */
    }
    await cleanupTempDir(tempDir).catch(() => {})
    throw error
  }
}

/**
 * Start one job owned by a live session and wait until the mirror adopted it.
 * @param {object} fixture - composed fixture.
 * @param {string} ownerSession - owning session/agent id.
 * @param {string} label - job command label.
 * @returns {Promise<string>} the registry-issued job id.
 */
async function startOwnedJob(fixture, ownerSession, label) {
  const jobId = fixture.registry.start({ kind: 'bash', label, owner: ownerSession })
  await until(
    () => fixture.sidecar.count('start_job') === 1 && fixture.registry.get(jobId, ownerSession)?.status === 'running',
    { label: 'job adopted from start_job reply' },
  )
  assert.equal(fixture.registry.get(jobId, ownerSession).owner, ownerSession, 'job is owned by the agent session')
  assert.equal(fixture.sidecar.last('start_job').params.session_id, ownerSession, 'start_job carries the owner session id')
  return jobId
}

/**
 * Queue one wire-shaped checkin_due RegistryEvent (payload per crates/jobd-proto).
 * @param {object} sidecar - fake sidecar with an event queue.
 * @param {{ checkEveryMs?: number }} [options] - cadence echoed in the event.
 * @returns {{ seq: number, payload: Record<string, unknown> }} queued event info.
 */
function queueCheckinDue(sidecar, options = {}) {
  const checkEveryMs = options.checkEveryMs ?? DEFAULT_CHECK_EVERY_MS
  const now = Date.now()
  const payload = {
    job_id: sidecar.state.jobId,
    fencing_token: sidecar.state.fencingToken,
    due_at_ms: now - 5,
    fired_at_ms: now,
    check_every_ms: checkEveryMs,
    missed_periods: 1,
    next_check_due_ms: now + checkEveryMs,
    state: 'working',
  }
  const seq = sidecar.queueEvent({
    jobId: sidecar.state.jobId,
    kind: 'checkin_due',
    fencingToken: sidecar.state.fencingToken,
    payload,
  })
  return { seq, payload }
}

/**
 * Assert one model request carries exactly one win-jobd-checkin notice with
 * actionable text for the given job.
 * @param {object} call - recorded model call.
 * @param {{ jobId: string, label: string }} expected - job identity.
 * @returns {{ notice: { role: string, source: any, texts: string[] }, text: string }} the notice message.
 */
function assertCheckinNotice(call, expected) {
  const notices = call.messages.filter(message => message.role === 'user' && message.source?.kind === 'win-jobd-checkin')
  assert.equal(notices.length, 1, `expected exactly one win-jobd-checkin user message, got:
${formatMessages(call)}`)
  const notice = notices[0]
  const rawNotice = (call.options?.messages ?? []).find(message => message.role === 'user' && message.source?.kind === 'win-jobd-checkin')
  assert.ok(rawNotice, 'the raw GenerateOptions.messages entry carries the win-jobd-checkin source')
  assert.equal(typeof rawNotice.id, 'string', 'notice is an identified host user message')
  assert.ok(rawNotice.id.length > 0, 'notice message id is non-empty')
  assert.equal(notice.source.form, 'notice', 'notice source form is notice')
  assert.equal(typeof notice.source.summary, 'string', 'notice source carries a summary string')
  assert.ok(notice.source.summary.length > 0, 'notice source summary is non-empty')
  const text = notice.texts.join('\n')
  assert.ok(text.includes(expected.jobId), `notice text names the job id "${expected.jobId}": ${text}`)
  assert.ok(text.includes(expected.label), `notice text names the job label "${expected.label}": ${text}`)
  assert.match(text, /running|working/iu, 'notice text names the job state')
  for (const tool of ['job_output', 'job_health', 'job_watch']) {
    assert.ok(text.includes(tool), `notice text tells the model to use ${tool}: ${text}`)
  }
  return { notice, text }
}

/** Check 1: the real host loop delivers a direct user message into the model request. */
async function checkHostControl(evidence) {
  const host = await bootHost({ respond: () => 'host control reply' })
  try {
    const handle = await host.createAgent('host-control-session')
    const agent = handle.agent
    assert.equal(agent.status, 'idle', 'fresh real agent starts idle')
    agent.followup(createUserMessage({ content: [{ type: 'text', text: 'HOST CONTROL PING' }], source: { kind: 'user' } }))
    await until(() => host.adapter.calls.length === 1 && agent.status === 'idle', { label: 'control turn settled' })
    const call = host.adapter.calls[0]
    const user = call.messages.find(message => message.role === 'user')
    assert.ok(user, 'model request has a user message')
    assert.deepEqual(user.source, { kind: 'user' })
    assert.equal(user.texts.join(''), 'HOST CONTROL PING')
    evidence.details.push(`requests=${host.adapter.calls.length}`)
    evidence.details.push(`request messages:
${formatMessages(call)}`)
    await handle.dispose()
  } finally {
    await host.dispose()
  }
}

/** Check 2: idle owner receive checkin_due -> followup -> notice in next model request. */
async function checkIdleCheckin(evidence) {
  const sessionId = 'idle-checkin-session'
  const label = 'node long-task.js'
  const fixture = await composeAdapterHost({ respond: () => 'check-in acknowledged' })
  try {
    const handle = await fixture.host.createAgent(sessionId)
    const agent = handle.agent
    const jobId = await startOwnedJob(fixture, sessionId, label)
    const watched = await fixture.registry.watch(jobId, {
      owner: sessionId,
      checkEveryMs: DEFAULT_CHECK_EVERY_MS,
      expectedMaxMs: DEFAULT_EXPECTED_MAX_MS,
    })
    evidence.details.push(`jobId=${jobId} sidecarJobId=${fixture.sidecar.state.jobId} owner=${sessionId}`)
    evidence.details.push(`watch result=${JSON.stringify(watched)}`)
    evidence.details.push(`set_checkin params=${JSON.stringify(fixture.sidecar.last('set_checkin')?.params)}`)

    const queued = queueCheckinDue(fixture.sidecar)
    evidence.details.push(`queued checkin_due seq=${queued.seq} payload=${JSON.stringify(queued.payload)}`)

    await until(() => fixture.host.adapter.calls.length >= 1, { label: 'idle followup opened a model request' })
    await until(() => agent.status === 'idle' && fixture.host.adapter.calls.length === 1, { label: 'idle wake turn settled' })

    const call = fixture.host.adapter.calls[0]
    assert.equal(call.messages[0]?.role, 'system', 'request leads with the rendered system prompt')
    const { notice, text } = assertCheckinNotice(call, { jobId, label })

    const events = agent.session.snapshotEvents()
    const turnStarts = events.filter(event => event.type === 'turn/start')
    const userEvents = events.filter(event => event.type === 'user/message')
    assert.equal(turnStarts.length, 1, 'followup on the idle owner opened exactly one turn')
    assert.ok(
      userEvents.some(event => event.data?.source?.kind === 'win-jobd-checkin'),
      'the notice was admitted as a durable user/message event',
    )
    assert.equal(fixture.host.adapter.calls.length, 1, 'idle check-in produced exactly one model request')

    evidence.details.push(`requests=1 notice.source=${JSON.stringify(notice.source)}`)
    evidence.details.push(`notice text:
${text}`)
    evidence.details.push(`request messages:
${formatMessages(call)}`)
    evidence.details.push(`session events: turn/start=${turnStarts.length} step/start=${events.filter(event => event.type === 'step/start').length} user/message kinds=${JSON.stringify(userEvents.map(event => event.data?.source?.kind))}`)
    await handle.dispose()
  } finally {
    await fixture.close()
  }
}

/** Check 3: busy owner receive checkin_due -> inject -> notice in the next step of the active turn. */
async function checkBusyInject(evidence) {
  const sessionId = 'busy-checkin-session'
  const label = 'node busy-task.js'
  const releaseFirst = Promise.withResolvers()
  const fixture = await composeAdapterHost({
    respond: async ({ index }) => {
      if (index === 0) {
        await releaseFirst.promise
        return 'first-step reply'
      }
      return 'second-step reply'
    },
  })
  try {
    const handle = await fixture.host.createAgent(sessionId)
    const agent = handle.agent
    const jobId = await startOwnedJob(fixture, sessionId, label)
    await fixture.registry.watch(jobId, {
      owner: sessionId,
      checkEveryMs: DEFAULT_CHECK_EVERY_MS,
      expectedMaxMs: DEFAULT_EXPECTED_MAX_MS,
    })

    agent.followup(createUserMessage({ content: [{ type: 'text', text: 'start a foreground turn' }], source: { kind: 'user' } }))
    await until(
      () => fixture.host.adapter.calls.length === 1 && agent.status === 'running',
      { label: 'first model call in flight with running owner' },
    )
    evidence.details.push(`owner status before delivery=${agent.status}, requests in flight=${fixture.host.adapter.calls.length}`)

    const queued = queueCheckinDue(fixture.sidecar)
    evidence.details.push(`queued checkin_due seq=${queued.seq} while owner is ${agent.status}`)

    await until(
      () => agent.inbox.nextStep.some(message => message.source?.kind === 'win-jobd-checkin'),
      { label: 'inject parks the notice in the next-step inbox' },
    )
    const parked = agent.inbox.nextStep.filter(message => message.source?.kind === 'win-jobd-checkin')
    assert.equal(parked.length, 1, 'one notice parked in next-step')
    assert.equal(agent.inbox.nextTurn.length, 0, 'busy owner uses inject, not followup')
    evidence.details.push(`while running: nextStep=${agent.inbox.nextStep.length} nextTurn=${agent.inbox.nextTurn.length} parked.kind=${JSON.stringify(parked.map(message => message.source))}`)

    releaseFirst.resolve()
    await until(
      () => fixture.host.adapter.calls.length >= 2 && agent.status === 'idle',
      { label: 'second step ran and the turn settled' },
    )
    assert.equal(fixture.host.adapter.calls.length, 2, 'busy check-in produced exactly one extra model request')
    const first = fixture.host.adapter.calls[0]
    const second = fixture.host.adapter.calls[1]
    assert.equal(
      first.messages.some(message => message.source?.kind === 'win-jobd-checkin'),
      false,
      'the first request predates the check-in delivery',
    )
    const { notice, text } = assertCheckinNotice(second, { jobId, label })

    const events = agent.session.snapshotEvents()
    const turnStarts = events.filter(event => event.type === 'turn/start')
    const stepStarts = events.filter(event => event.type === 'step/start')
    const userEvents = events.filter(event => event.type === 'user/message')
    assert.equal(turnStarts.length, 1, 'inject landed in the active turn (no second turn opened)')
    assert.equal(stepStarts.length, 2, 'two steps inside the active turn')
    assert.deepEqual(
      userEvents.map(event => event.data?.source?.kind),
      ['user', 'win-jobd-checkin'],
      'durable user messages are the opening prompt followed by the injected notice',
    )

    evidence.details.push(`requests=2 notice.source=${JSON.stringify(notice.source)}`)
    evidence.details.push(`notice text:
${text}`)
    evidence.details.push(`request[0] messages:
${formatMessages(first)}`)
    evidence.details.push(`request[1] messages:
${formatMessages(second)}`)
    evidence.details.push(`session events: turn/start=${turnStarts.length} step/start=${stepStarts.length} user/message kinds=${JSON.stringify(userEvents.map(event => event.data?.source?.kind))}`)
    await handle.dispose()
  } finally {
    releaseFirst.resolve()
    await fixture.close()
  }
}

/** Check 4: missing owner agent -> log warning only, no model request. */
async function checkMissingAgent(evidence) {
  const sessionId = 'missing-agent-session'
  const label = 'node orphan-task.js'
  const fixture = await composeAdapterHost({ respond: () => 'must not be called' })
  try {
    const handle = await fixture.host.createAgent(sessionId)
    const jobId = await startOwnedJob(fixture, sessionId, label)
    await fixture.registry.watch(jobId, {
      owner: sessionId,
      checkEveryMs: DEFAULT_CHECK_EVERY_MS,
      expectedMaxMs: DEFAULT_EXPECTED_MAX_MS,
    })
    await handle.dispose()
    await until(() => fixture.host.ctx.agents.get(brandString(sessionId)) === undefined, { label: 'agent removed from ctx.agents' })

    const queued = queueCheckinDue(fixture.sidecar)
    evidence.details.push(`queued checkin_due seq=${queued.seq} for owner=${sessionId} after agent disposal`)
    const isMissingAgentWarning = line => /agent/iu.test(line) && /(no live|missing|not live|unavailable|dropped|orphan)/iu.test(line)
    await until(() => fixture.logs.some(isMissingAgentWarning), { label: 'adapter logged the missing-agent warning' })
    const warning = fixture.logs.find(isMissingAgentWarning)
    assert.ok(warning.includes(jobId), 'missing-agent warning names the job id')
    assert.ok(warning.includes(sessionId), 'missing-agent warning names the missing owner session')
    // Give the pump one more interval to prove no request appears.
    await sleep(DEFAULT_POLL_MS * 15)
    assert.equal(fixture.host.adapter.calls.length, 0, 'missing owner must not open a model turn')
    const jobStatus = fixture.registry.get(jobId, sessionId).status
    assert.equal(jobStatus, 'running', 'job mirror stays live, only the notice is dropped')
    evidence.details.push(`warning=${JSON.stringify(warning)}`)
    evidence.details.push(`requests=${fixture.host.adapter.calls.length} jobStatus=${jobStatus}`)
  } finally {
    await fixture.close()
  }
}

const CHECKS = [
  ['host-control', checkHostControl],
  ['idle-checkin-followup', checkIdleCheckin],
  ['busy-checkin-inject', checkBusyInject],
  ['missing-agent-fallback', checkMissingAgent],
]

const results = []
for (const [name, fn] of CHECKS) {
  const evidence = { name, details: [] }
  try {
    await fn(evidence)
    evidence.status = 'PASS'
  } catch (error) {
    evidence.status = 'FAIL'
    evidence.error = error?.stack ?? String(error)
  }
  results.push(evidence)
}

console.log('== Host-context wake verification ==')
console.log(`node: ${process.version} platform: ${process.platform}`)
console.log(`install root: ${installRoot()}`)
console.log(`host packages: ${JSON.stringify(hostVersions())}`)
console.log(`adapter: packages/dsh-win-jobd/src/registry.mjs (WinJobdRegistry)`)
console.log('fake pieces: RecordingAdapter (LLM), runningJobSidecar (wire), synthetic checkin_due event')
console.log('')
for (const evidence of results) {
  console.log(`[${evidence.status}] ${evidence.name}`)
  for (const detail of evidence.details) {
    console.log(detail.split('\n').map(line => `  ${line}`).join('\n'))
  }
  if (evidence.error !== undefined) console.log(`  ERROR: ${evidence.error}`)
  console.log('')
}
const failed = results.filter(evidence => evidence.status === 'FAIL')
if (failed.length > 0) {
  console.log(`RESULT: FAIL (${failed.length}/${results.length} checks failed)`)
  process.exit(1)
}
console.log(`RESULT: PASS (${results.length}/${results.length} checks; wake notices entered the model context)`)
