/**
 * Host-context verification for the supervision tool plugin (Wave 5 §7).
 *
 * Proves that `dsh-win-jobd/tool` mounts `job_watch` and `job_health` on the
 * REAL host tool runtime, that an agent turn receives their schemas in
 * GenerateOptions, and that executing them through the real tool pipeline
 * reaches the sidecar wire (`set_checkin`, `query_health` with probes).
 *
 * Real in-process host pieces (installed @deepseek-ai/dsh 0.3.0-rc.1):
 *   cordis, dsh-llm (LlmRuntime), dsh-session-store,
 *   dsh-session-data-persisted (in-memory: no persistence service mounted),
 *   dsh-session-projection, dsh-system-prompt, dsh-tools (ToolsService,
 *   defineTool), dsh-tool-registry-native, dsh-agent (AgentRegistry),
 *   dsh-agent-loop (AgentLoop), dsh-jobs (seam) and dsh-jobs-local (second
 *   real jobs provider without watch()/health()).
 *
 * Our real adapter and plugin in the working tree:
 *   packages/dsh-win-jobd/src/registry.mjs (WinJobdRegistry) on FakeSidecar,
 *   packages/dsh-win-jobd/src/tool.mjs (win-jobd-tool) and checkin-tool.mjs.
 *   The plugin imports its peer `@deepseek-ai/dsh-tools`; host-resolve-hook.mjs
 *   maps that bare specifier to the installed host package URL through
 *   `module.registerHooks()` so the production import is exercised unchanged.
 *
 * Fake pieces (by design):
 *   - the LLM provider: a recording LlmAdapter that returns scripted tool-call
 *     stream chunks and text replies;
 *   - the sidecar transport: FakeSidecar answers RPCs in memory and echoes
 *     requested health probes per CONTRACT_V1 §8.
 *
 * Checks:
 *   1. plugin-registers-tools: job_watch/job_health mount on ctx.tools with
 *      descriptions and parameter schemas; a real turn's GenerateOptions
 *      carries both schemas equal to the registered definitions.
 *   2. tool-runtime-path: a real turn calls job_watch and job_health through
 *      ctx.tools; set_checkin receives the expected params, query_health gets
 *      the optional probes, both results reach the next model request, and the
 *      timer state / health payload come back through the tool output.
 *   3. inert-without-watch-health: beside the real dsh-jobs-local provider
 *      (no watch()/health()) the plugin registers nothing, no turn sees the
 *      tools, and no tools/change event fires.
 *   4. provider-swap-activates: disposing the local provider and mounting
 *      WinJobdRegistry in the same context re-runs ctx.inject and registers
 *      both tools.
 *
 * Usage: node tools/host-context/verify-tools.mjs
 * Exit 0 only when every check passes.
 * @module tools/host-context/verify-tools
 */

import assert from 'node:assert/strict'
import { existsSync, mkdtempSync, rmSync } from 'node:fs'
import { registerHooks } from 'node:module'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import {
  bootHost,
  brandString,
  createUserMessage,
  hostPackageUrl,
  hostPackageVersion,
  hostVersions,
  installRoot,
} from './host-stack.mjs'
import { runningJobSidecar } from './fake-sidecar.mjs'
import { createHostToolsResolveHook } from './host-resolve-hook.mjs'

// Map the plugin's peer import before loading our production modules.
registerHooks(createHostToolsResolveHook(hostPackageUrl('dsh-tools')))
// The adapter resolves its ctx.jobs seam at import time from this URL.
process.env.DSH_JOBS_SEAM_URL = hostPackageUrl('dsh-jobs')
const { WinJobdRegistry } = await import('../../packages/dsh-win-jobd/src/registry.mjs')
const toolModule = await import('../../packages/dsh-win-jobd/src/tool.mjs')
const { default: LocalJobRegistry } = await import(hostPackageUrl('dsh-jobs-local'))

const POLL_MS = 10
const WATCH_TOOL = 'job_watch'
const HEALTH_TOOL = 'job_health'
const WATCH_PROPERTIES = ['job_id', 'expected_max_ms', 'check_every_ms', 'clear', 'progress_contract']
const HEALTH_PROPERTIES = ['job_id', 'memory', 'files']
const MEMORY_WORKING_SET_BYTES = 50_331_648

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
 * Build the StreamChunk sequence for one scripted model tool call.
 * @param {string} id - provider call id.
 * @param {string} name - tool name.
 * @param {Record<string, unknown>} args - tool arguments.
 * @returns {Array<Record<string, unknown>>} ordered chunks.
 */
function toolCallChunks(id, name, args) {
  const serialized = JSON.stringify(args)
  return [
    { type: 'block-start', index: 0, blockType: 'tool-call' },
    { type: 'tool-call-delta', index: 0, id, name, argumentsDelta: serialized },
    { type: 'block-end', index: 0, block: { type: 'tool-call', id, name, arguments: serialized } },
    { type: 'usage', usage: { inputTokens: 10, outputTokens: 5 } },
    { type: 'finish', reason: { kind: 'tool-calls' } },
  ]
}

/** Compact human-readable type for one parameter schema node. */
function describeSchemaType(property) {
  if (property === null || typeof property !== 'object') return '?'
  if (property.type === 'array') return `array<${property.items?.type ?? '?'}>`
  if (property.type === 'object' && property.properties !== undefined) {
    const inner = Object.entries(property.properties)
      .map(([key, value]) => `${key}:${describeSchemaType(value)}`)
      .join(',')
    return `object{${inner}}`
  }
  return String(property.type ?? '?')
}

/** One-line evidence summary of a registered tool schema. */
function summarizeTool(definition) {
  const schema = definition.parameters ?? {}
  const required = Array.isArray(schema.required) ? schema.required : []
  const properties = Object.entries(schema.properties ?? {})
    .map(([name, property]) => `${name}:${describeSchemaType(property)}`)
    .join(', ')
  return `${definition.name} required=${JSON.stringify(required)} properties=[${properties}]`
}

/**
 * Assert one registered definition has a description and the expected parameter set.
 * @param {any} definition - registered ToolDefinition.
 * @param {{ name: string, properties: string[] }} expected - name and property set.
 * @returns {void}
 */
function assertToolDefinition(definition, expected) {
  assert.ok(definition, `ctx.tools registers ${expected.name}`)
  assert.equal(definition.name, expected.name, 'registered name matches')
  assert.equal(typeof definition.description, 'string', `${expected.name} description is a string`)
  assert.ok(definition.description.length > 0, `${expected.name} description is non-empty`)
  assert.equal(typeof definition.execute, 'function', `${expected.name} has an execute body`)
  const schema = definition.parameters
  assert.ok(schema !== null && typeof schema === 'object', `${expected.name} has a parameter schema`)
  assert.equal(schema.type, 'object', `${expected.name} parameter schema is an object`)
  assert.deepEqual(schema.required, ['job_id'], `${expected.name} requires job_id`)
  assert.deepEqual(
    Object.keys(schema.properties ?? {}).sort(),
    [...expected.properties].sort(),
    `${expected.name} exposes the expected parameter names`,
  )
}

/**
 * Assert one wire ToolSchema equals its registered definition and leaks no callbacks.
 * @param {any} defined - registered definition.
 * @param {any} wire - ToolSchema from GenerateOptions.tools.
 * @returns {void}
 */
function assertWireSchema(defined, wire) {
  assert.ok(wire, `GenerateOptions.tools carries ${defined.name}`)
  assert.equal(wire.name, defined.name)
  assert.equal(wire.description, defined.description)
  assert.deepEqual(wire.parameters, defined.parameters)
  for (const key of ['execute', 'output', 'presentCall', 'presentResult', 'isConcurrencySafe', 'host', 'guidance']) {
    assert.equal(Object.hasOwn(wire, key), false, `${defined.name} wire schema omits ${key}`)
  }
}

/**
 * Find the tool result message addressed to one call id.
 * @param {{ messages: Array<{ role: string, source: any, texts: string[] }> }} call - recorded model call.
 * @param {string} callId - correlation id.
 * @returns {{ role: string, source: any, texts: string[] } | undefined} the message.
 */
function toolResultMessage(call, callId) {
  return call.messages.find(message => message.role === 'tool' && message.source?.callId === callId)
}

/** Compose the real host stack, WinJobdRegistry on FakeSidecar, and the tool plugin. */
async function composeToolHost(options) {
  const tempDir = mkdtempSync(join(tmpdir(), 'dsh-host-context-'))
  const logs = []
  const sidecar = runningJobSidecar()
  let host
  let detach
  try {
    host = await bootHost({ respond: options.respond })
    const adapterFiber = host.ctx.plugin(WinJobdRegistry, {
      transport: sidecar,
      pollMs: POLL_MS,
      logDir: tempDir,
      cwdFor: () => tempDir,
      maxConcurrentJobs: 0,
      log: line => logs.push(String(line)),
    })
    await adapterFiber
    const registry = host.ctx.jobs
    assert.ok(registry instanceof WinJobdRegistry, 'ctx.jobs is registered by WinJobdRegistry')
    detach = registry.attachController('host-context')
    const toolFiber = host.ctx.plugin(toolModule)
    await toolFiber
    return {
      host,
      registry,
      sidecar,
      logs,
      tempDir,
      async close() {
        try {
          detach?.()
        } catch {
          /* already detached */
        }
        await host.dispose()
        await cleanupTempDir(tempDir)
        assert.equal(existsSync(tempDir), false, 'temp dir removed')
      },
    }
  } catch (error) {
    try {
      detach?.()
    } catch {
      /* primary error wins */
    }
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

/** Check 1: plugin registers both tools and a real turn sees their schemas. */
async function checkPluginRegisters(evidence) {
  const sessionId = 'tools-schema-session'
  const fixture = await composeToolHost({ respond: () => 'schema reply' })
  try {
    await until(
      () => fixture.host.ctx.tools.get(WATCH_TOOL) !== undefined && fixture.host.ctx.tools.get(HEALTH_TOOL) !== undefined,
      { label: 'job_watch/job_health registered on real ctx.tools' },
    )
    const watch = fixture.host.ctx.tools.get(WATCH_TOOL)
    const health = fixture.host.ctx.tools.get(HEALTH_TOOL)
    assertToolDefinition(watch, { name: WATCH_TOOL, properties: WATCH_PROPERTIES })
    assertToolDefinition(health, { name: HEALTH_TOOL, properties: HEALTH_PROPERTIES })
    const names = fixture.host.ctx.tools.getAll().map(definition => definition.name).sort()
    assert.deepEqual(names, [HEALTH_TOOL, WATCH_TOOL], 'ctx.tools lists exactly the two supervision tools')
    evidence.details.push(`ctx.tools.getAll() names=${JSON.stringify(names)}`)
    evidence.details.push(`registered ${summarizeTool(watch)}`)
    evidence.details.push(`registered ${summarizeTool(health)}`)

    const handle = await fixture.host.createAgent(sessionId)
    const agent = handle.agent
    agent.followup(createUserMessage({
      content: [{ type: 'text', text: 'announce your supervision tools' }],
      source: { kind: 'user' },
    }))
    await until(
      () => fixture.host.adapter.calls.length === 1 && agent.status === 'idle',
      { label: 'schema turn settled' },
    )
    const call = fixture.host.adapter.calls[0]
    const wired = call.options.tools ?? []
    assert.equal(call.messages[0]?.role, 'system', 'request leads with the rendered system prompt')
    assertWireSchema(watch, wired.find(tool => tool.name === WATCH_TOOL))
    assertWireSchema(health, wired.find(tool => tool.name === HEALTH_TOOL))
    evidence.details.push(`requests=1 request messages: ${call.messages.map(message => message.role).join(', ')}`)
    evidence.details.push(`GenerateOptions.tools (${wired.length}): ${wired.map(tool => `${tool.name} required=${JSON.stringify(tool.parameters?.required ?? [])} properties=[${Object.keys(tool.parameters?.properties ?? {}).join(', ')}]`).join('; ')}`)
    evidence.details.push('wire schemas equal registered definitions (name/description/parameters): job_watch, job_health; no callbacks leaked')
    await handle.dispose()
  } finally {
    await fixture.close()
  }
}

/** Check 2: real agent turn executes both tools through ctx.tools to FakeSidecar. */
async function checkToolRuntimePath(evidence) {
  const sessionId = 'tool-path-session'
  const label = 'node long-task.js'
  const probeFiles = ['C:/tmp/out.log', 'C:/tmp/metrics.json']
  let jobId
  const fixture = await composeToolHost({
    respond: ({ index }) => {
      if (index === 0) {
        return toolCallChunks('call-watch-1', WATCH_TOOL, {
          job_id: jobId,
          check_every_ms: 60_000,
          expected_max_ms: 300_000,
          progress_contract: { files: [], log_patterns: ['DONE'] },
        })
      }
      if (index === 1) {
        return toolCallChunks('call-health-1', HEALTH_TOOL, {
          job_id: jobId,
          memory: true,
          files: probeFiles,
        })
      }
      return 'supervision tools done'
    },
  })
  try {
    const handle = await fixture.host.createAgent(sessionId)
    const agent = handle.agent
    assert.equal(agent.id, sessionId, 'real agent id is the session id forwarded as the tool owner')
    jobId = await startOwnedJob(fixture, sessionId, label)
    await until(
      () => fixture.sidecar.count('query_health') >= 1,
      { label: 'mirror pump issued its first plain query_health' },
    )
    const initialHealthCalls = fixture.sidecar.calls.filter(call => call.method === 'query_health')
    assert.ok(
      initialHealthCalls.every(call => !Object.hasOwn(call.params, 'probes')),
      'the periodic path never asks for probes',
    )
    evidence.details.push(`jobId=${jobId} sidecarJobId=${fixture.sidecar.state.jobId} owner=${sessionId} agent.id=${agent.id}`)
    evidence.details.push(`periodic query_health probes before tool call: none (calls=${initialHealthCalls.length}, sample=${JSON.stringify(initialHealthCalls[initialHealthCalls.length - 1]?.params)})`)

    agent.followup(createUserMessage({
      content: [{ type: 'text', text: 'watch the job and sample its health' }],
      source: { kind: 'user' },
    }))
    await until(
      () => fixture.host.adapter.calls.length >= 3 && agent.status === 'idle',
      { timeoutMs: 10_000, label: 'tool-call turn settled after 3 model requests' },
    )
    assert.equal(fixture.host.adapter.calls.length, 3, 'two tool calls and one final reply = three model requests')

    const events = agent.session.snapshotEvents()
    const turnStarts = events.filter(event => event.type === 'turn/start')
    const stepStarts = events.filter(event => event.type === 'step/start')
    const toolCalls = events.filter(event => event.type === 'tool/call').map(event => event.data)
    const toolResults = events.filter(event => event.type === 'tool/result').map(event => event.data)
    assert.equal(turnStarts.length, 1, 'the tool calls ran inside one turn')
    assert.equal(stepStarts.length, 3, 'three steps: two tool steps and the final reply')
    assert.deepEqual(toolCalls.map(call => call.name), [WATCH_TOOL, HEALTH_TOOL], 'both tools were dispatched in order')
    assert.equal(toolResults.length, 2, 'both tool calls settled')
    assert.ok(toolResults.every(result => result.message.isError === false), 'both tool calls succeeded')
    evidence.details.push(`requests=3 turn/start=${turnStarts.length} step/start=${stepStarts.length} tool/call=${JSON.stringify(toolCalls.map(call => call.name))} tool/result=${toolResults.length} errors=0`)

    const setCheckinCalls = fixture.sidecar.calls.filter(call => call.method === 'set_checkin')
    assert.equal(setCheckinCalls.length, 1, 'job_watch issued exactly one set_checkin')
    const setCheckinParams = setCheckinCalls[0].params
    assert.deepEqual(setCheckinParams, {
      job_id: fixture.sidecar.state.jobId,
      expected_fencing_token: fixture.sidecar.state.fencingToken,
      check_every_ms: 60_000,
      expected_max_ms: 300_000,
      progress_contract: { files: [], log_patterns: ['DONE'] },
    }, 'set_checkin carries the tool arguments and the sidecar job/fencing token')
    evidence.details.push(`set_checkin params=${JSON.stringify(setCheckinParams)}`)

    const firstRequest = fixture.host.adapter.calls[0]
    const secondRequest = fixture.host.adapter.calls[1]
    const thirdRequest = fixture.host.adapter.calls[2]
    assert.equal(firstRequest.messages.some(message => message.role === 'tool'), false, 'no tool result reaches the first request')
    const watchMessage = toolResultMessage(secondRequest, 'call-watch-1')
    assert.ok(watchMessage, 'the job_watch result reaches the next model request')
    assert.equal(toolResultMessage(thirdRequest, 'call-watch-1') !== undefined, true, 'the job_watch result stays in history')
    assert.equal(toolResultMessage(thirdRequest, 'call-health-1') !== undefined, true, 'the job_health result reaches the next model request')
    const watchResult = JSON.parse(watchMessage.texts.join('\n'))
    assert.equal(watchResult.job_id, fixture.sidecar.state.jobId)
    assert.equal(watchResult.fencing_token, fixture.sidecar.state.fencingToken)
    assert.equal(watchResult.check_every_ms, 60_000)
    assert.equal(watchResult.expected_max_ms, 300_000)
    assert.ok(Number.isSafeInteger(watchResult.next_check_due_ms), 'next_check_due_ms is a millisecond timestamp')
    assert.ok(Number.isSafeInteger(watchResult.deadline_at_ms), 'deadline_at_ms is a millisecond timestamp')
    assert.ok(watchResult.deadline_at_ms > watchResult.next_check_due_ms, 'the deadline outlives the periodic timer')
    assert.deepEqual(watchResult.progress_contract, { files: [], log_patterns: ['DONE'] }, 'the progress contract is echoed in force')
    const view = fixture.registry.get(jobId, sessionId)
    assert.equal(view.checkEveryMs, 60_000, 'mirror adopted check_every_ms')
    assert.equal(view.expectedMaxMs, 300_000, 'mirror adopted expected_max_ms')
    assert.equal(view.nextCheckDueAt, watchResult.next_check_due_ms, 'mirror adopted next_check_due_ms')
    assert.equal(view.deadlineAt, watchResult.deadline_at_ms, 'mirror adopted deadline_at_ms')
    assert.deepEqual(view.progressContract, watchResult.progress_contract, 'mirror adopted the progress contract')
    evidence.details.push(`watch result=${JSON.stringify(watchResult)}`)

    const healthCalls = fixture.sidecar.calls.filter(call => call.method === 'query_health')
    const probedCalls = healthCalls.filter(call => Object.hasOwn(call.params, 'probes'))
    assert.equal(probedCalls.length, 1, 'job_health issued exactly one probed query_health')
    assert.deepEqual(probedCalls[0].params, {
      job_id: fixture.sidecar.state.jobId,
      probes: { memory: true, files: probeFiles },
    }, 'query_health carries the optional probes')
    const periodicCalls = healthCalls.filter(call => !Object.hasOwn(call.params, 'probes'))
    assert.ok(periodicCalls.length >= 1, 'the mirror pump still sampled health')
    assert.ok(periodicCalls.every(call => call.params.probes === undefined), 'periodic health calls carry no probes')
    evidence.details.push(`query_health calls: total=${healthCalls.length} periodic(no probes)=${periodicCalls.length} probed=${probedCalls.length}`)
    evidence.details.push(`probed query_health params=${JSON.stringify(probedCalls[0].params)}`)

    const healthMessage = toolResultMessage(thirdRequest, 'call-health-1')
    assert.ok(healthMessage, 'the job_health result reaches the next model request')
    const healthResult = JSON.parse(healthMessage.texts.join('\n'))
    const health = healthResult.health
    assert.equal(healthResult.job_id, fixture.sidecar.state.jobId)
    assert.equal(health.state, 'working', 'health payload reports the job state')
    assert.equal(health.active_processes, 1)
    assert.equal(health.checkin.check_every_ms, 60_000, 'health echoes the armed check-in cadence')
    assert.equal(health.checkin.expected_max_ms, 300_000, 'health echoes the armed deadline')
    assert.equal(health.checkin.next_check_due_ms, watchResult.next_check_due_ms, 'health echoes next_check_due_ms')
    assert.equal(health.checkin.deadline_at_ms, watchResult.deadline_at_ms, 'health echoes deadline_at_ms')
    assert.equal(health.memory.working_set_bytes, MEMORY_WORKING_SET_BYTES, 'memory probe result is included')
    assert.deepEqual(health.memory.processes, [{ pid: fixture.sidecar.state.rootPid, working_set_bytes: MEMORY_WORKING_SET_BYTES }], 'memory probe lists the process tree')
    assert.deepEqual(health.files.map(file => file.path), probeFiles, 'file probe results list the requested paths')
    assert.ok(health.files.every(file => file.exists === true && file.size_bytes === 4096 && Number.isSafeInteger(file.modified_at_ms)), 'file probe results carry existence, size and mtime')
    const healthSummary = {
      job_id: healthResult.job_id,
      health: {
        state: health.state,
        active_processes: health.active_processes,
        output_progress: health.output_progress,
        has_progress_contract: health.has_progress_contract,
        checkin: health.checkin,
        memory: health.memory,
        files: health.files,
      },
    }
    evidence.details.push(`health result=${JSON.stringify(healthSummary)}`)
    evidence.details.push('tool result messages: request[1] callId=call-watch-1 (JSON timer state); request[2] callId=call-health-1 (JSON health payload)')
    await handle.dispose()
  } finally {
    await fixture.close()
  }
}

/** Check 3: a real jobs provider without watch()/health() leaves the plugin inert. */
async function checkInertProvider(evidence) {
  const sessionId = 'inert-session'
  const host = await bootHost({ respond: () => 'inert reply' })
  try {
    const localFiber = host.ctx.plugin(LocalJobRegistry)
    await localFiber
    const jobs = host.ctx.get('jobs')
    assert.ok(jobs, 'dsh-jobs-local registers ctx.jobs')
    assert.equal(typeof jobs.watch, 'undefined', 'the local provider exposes no watch()')
    assert.equal(typeof jobs.health, 'undefined', 'the local provider exposes no health()')
    let changes = 0
    const off = host.ctx.on('tools/change', () => { changes += 1 })
    const toolFiber = host.ctx.plugin(toolModule)
    await toolFiber
    // Negative check: keep observing for a short window; nothing may register.
    let appeared = []
    const deadline = Date.now() + 150
    while (Date.now() < deadline) {
      appeared = host.ctx.tools.getAll()
        .map(definition => definition.name)
        .filter(name => name === WATCH_TOOL || name === HEALTH_TOOL)
      if (appeared.length > 0) break
      await sleep(10)
    }
    assert.deepEqual(appeared, [], 'the plugin registers nothing beside a provider without watch()/health()')
    assert.equal(host.ctx.tools.get(WATCH_TOOL), undefined)
    assert.equal(host.ctx.tools.get(HEALTH_TOOL), undefined)
    if (typeof off === 'function') off()
    evidence.details.push(`jobs provider: @deepseek-ai/dsh-jobs-local (LocalJobRegistry) watch=undefined health=undefined`)
    evidence.details.push(`registered job tools after 150 ms: [] (tools/change events=${changes})`)

    const handle = await host.createAgent(sessionId)
    const agent = handle.agent
    agent.followup(createUserMessage({
      content: [{ type: 'text', text: 'no supervision tools expected' }],
      source: { kind: 'user' },
    }))
    await until(
      () => host.adapter.calls.length === 1 && agent.status === 'idle',
      { label: 'inert agent turn settled' },
    )
    const call = host.adapter.calls[0]
    const wireNames = (call.options.tools ?? []).map(tool => tool.name)
    assert.equal(wireNames.includes(WATCH_TOOL) || wireNames.includes(HEALTH_TOOL), false, 'GenerateOptions carries no supervision tool schemas')
    evidence.details.push(`GenerateOptions.tools=${JSON.stringify(call.options.tools)} requests=1`)
    await handle.dispose()
  } finally {
    await host.dispose()
  }
}

/** Check 4: swapping to WinJobdRegistry in the same context re-runs registration. */
async function checkProviderSwap(evidence) {
  const sessionId = 'swap-session'
  const host = await bootHost({ respond: () => 'swap reply' })
  try {
    const localFiber = host.ctx.plugin(LocalJobRegistry)
    await localFiber
    const toolFiber = host.ctx.plugin(toolModule)
    await toolFiber
    await sleep(50)
    assert.equal(
      host.ctx.tools.getAll().some(definition => definition.name === WATCH_TOOL || definition.name === HEALTH_TOOL),
      false,
      'inert beside the local provider before the swap',
    )
    evidence.details.push('before swap: ctx.jobs=LocalJobRegistry job tools=[]')
    await localFiber.dispose()
    const sidecar = runningJobSidecar()
    const winFiber = host.ctx.plugin(WinJobdRegistry, {
      transport: sidecar,
      pollMs: POLL_MS,
      log: () => {},
      maxConcurrentJobs: 0,
    })
    await winFiber
    await until(
      () => host.ctx.tools.get(WATCH_TOOL) !== undefined && host.ctx.tools.get(HEALTH_TOOL) !== undefined,
      { label: 'job_watch/job_health registered after jobs provider swap' },
    )
    const names = host.ctx.tools.getAll().map(definition => definition.name).sort()
    assert.deepEqual(names, [HEALTH_TOOL, WATCH_TOOL], 'both tools appear after the provider swap')
    const handle = await host.createAgent(sessionId)
    const agent = handle.agent
    agent.followup(createUserMessage({
      content: [{ type: 'text', text: 'confirm the swapped provider tools' }],
      source: { kind: 'user' },
    }))
    await until(
      () => host.adapter.calls.length === 1 && agent.status === 'idle',
      { label: 'swap agent turn settled' },
    )
    const wired = host.adapter.calls[0].options.tools ?? []
    assert.deepEqual(wired.map(tool => tool.name).sort(), [HEALTH_TOOL, WATCH_TOOL], 'the merged turn carries both schemas')
    evidence.details.push(`after swap: ctx.jobs=WinJobdRegistry job tools=${JSON.stringify(names)}`)
    evidence.details.push(`GenerateOptions.tools=${JSON.stringify(wired.map(tool => tool.name))} requests=1`)
    await handle.dispose()
  } finally {
    await host.dispose()
  }
}

const CHECKS = [
  ['plugin-registers-tools', checkPluginRegisters],
  ['tool-runtime-path', checkToolRuntimePath],
  ['inert-without-watch-health', checkInertProvider],
  ['provider-swap-activates', checkProviderSwap],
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

console.log('== Host-context tool plugin verification ==')
console.log(`node: ${process.version} platform: ${process.platform}`)
console.log(`install root: ${installRoot()}`)
console.log(`host packages: ${JSON.stringify({ ...hostVersions(), 'dsh-jobs-local': hostPackageVersion('dsh-jobs-local') })}`)
console.log('plugin: packages/dsh-win-jobd/src/tool.mjs (win-jobd-tool) via @deepseek-ai/dsh-tools -> installed host package (module.registerHooks)')
console.log('adapter: packages/dsh-win-jobd/src/registry.mjs (WinJobdRegistry) on FakeSidecar')
console.log('fake pieces: RecordingAdapter (LLM), runningJobSidecar (wire + probe echo), scripted tool-call stream chunks')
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
console.log(`RESULT: PASS (${results.length}/${results.length} checks; job_watch/job_health mount on the real tool registry and run through the real tool runtime)`)
