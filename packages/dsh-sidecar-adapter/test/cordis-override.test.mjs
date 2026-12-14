/**
 * Composition-layer override evidence, entirely in memory.
 *
 * Nothing here reads or writes a profile directory: the contexts are
 * throwaway `new Context()` instances, the composition tree is a plain array,
 * and the patch parser is the same one the profile loader runs. Package
 * imports are absolute `file:` URLs of the installed harness packages, so the
 * test exercises the real `JobRegistry` class rather than a copy of it.
 */
import assert from 'node:assert/strict'
import test from 'node:test'
import { FakeSidecar, cordisUrl, includeUrl, jobSeamUrl, packageUrl } from './_fixture.mjs'

process.env.DSH_JOBS_SEAM_URL = jobSeamUrl()

const { Context } = await import(cordisUrl())
const { applyEntryPatches } = await import(includeUrl())
const { JobRegistry } = await import(jobSeamUrl())
const { default: LocalJobRegistry } = await import(packageUrl('dsh-jobs-local'))
const { default: SidecarJobRegistry } = await import('../src/index.mjs')

/** A sidecar that keeps every job alive and silent, so loading is all that matters. */
function silentSidecar() {
  return new FakeSidecar({
    start_job: () => ({ job_id: 'job-1', state: 'working', root_pid: 1, process_seq: 1, creation_time_100ns: 1, fencing_token: 1, lease_expires_at_ms: Date.now() + 60_000 }),
    read_output: () => ({ data_b64: '', offset_bytes: 0, next_offset: 0, total_written: 0, truncated: false, rotated: false, state: 'working' }),
    query_health: () => ({ job_id: 'job-1', health: { state: 'working', active_processes: 1, cpu_time_100ns: 0, io: { read_operations: 0, write_operations: 0, other_operations: 0, read_bytes: 0, write_bytes: 0, other_bytes: 0 }, listening_ports: [], sampled_at_ms: Date.now() } }),
    stop_job: () => ({ state: 'cancelled', active_processes_after: 0, stages: [] }),
    remove_job: () => ({ removed: true }),
    list_jobs: () => ({ jobs: [] }),
    attach_events: () => ({ events: [] }),
    renew_lease: () => ({ fencing_token: 2, lease_expires_at_ms: Date.now() + 60_000 }),
    reconcile: () => ({ reconciled: [], quarantined_cwd: [] }),
    diagnose_lock: () => ({ supported: true, holders: [], notes: [] }),
  })
}

/**
 * Load one plugin and await its fiber, so a refused load arrives as a
 * rejected promise (cordis' plugin() itself returns a thenable Fiber).
 */
async function load(ctx, plugin, config) {
  await ctx.plugin(plugin, config)
}

/** Compose the adapter in a throwaway context. */
async function composeAdapter() {
  const ctx = new Context()
  const fiber = ctx.plugin(SidecarJobRegistry, { transport: silentSidecar(), log: () => {}, pollMs: 5 })
  await fiber
  return { ctx, fiber }
}

test('override: this package registers itself as ctx.jobs', async () => {
  const { ctx, fiber } = await composeAdapter()
  assert.ok(ctx.jobs instanceof SidecarJobRegistry)
  assert.equal(ctx.jobs.name, 'jobs')
  for (const member of ['start', 'list', 'get', 'read', 'readAt', 'kill', 'wait', 'remove', 'attachController']) {
    assert.equal(typeof ctx.jobs[member], 'function', `ctx.jobs.${member} is present`)
  }
  assert.equal(typeof ctx.jobs.events.subscribe, 'function')
  await fiber.dispose()
})

test('override: a second implementation in the same context is refused by cordis', async () => {
  const { ctx, fiber } = await composeAdapter()
  const first = ctx.jobs
  await assert.rejects(load(ctx, SidecarJobRegistry, { transport: silentSidecar(), log: () => {} }), (error) => {
    assert.match(error.message, /service "jobs" has been registered at/)
    return true
  })
  await assert.rejects(load(ctx, LocalJobRegistry), (error) => {
    assert.match(error.message, /service "jobs" has been registered at/)
    return true
  })
  assert.ok(ctx.jobs instanceof SidecarJobRegistry, 'the first provider still serves ctx.jobs')
  assert.equal(ctx.jobs.name, first.name)
  await fiber.dispose()
})

test('override: the reverse order refuses the adapter too, so no provider silently shadows another', async () => {
  const ctx = new Context()
  const fiber = ctx.plugin(LocalJobRegistry)
  await fiber
  assert.ok(ctx.jobs instanceof LocalJobRegistry)
  await assert.rejects(load(ctx, SidecarJobRegistry, { transport: silentSidecar(), log: () => {} }), (error) => {
    assert.match(error.message, /service "jobs" has been registered at/)
    return true
  })
  assert.ok(ctx.jobs instanceof LocalJobRegistry)
  await fiber.dispose()
})

test('override: the abstract seam refuses to be loaded as a composition row', async () => {
  const ctx = new Context()
  await assert.rejects(load(ctx, JobRegistry), /abstract job registry seam/)
})

test('override: after the first provider unloads, the adapter takes over the same context', async () => {
  const ctx = new Context()
  const localFiber = ctx.plugin(LocalJobRegistry)
  await localFiber
  assert.ok(ctx.jobs instanceof LocalJobRegistry)
  await localFiber.dispose()
  const adapterFiber = ctx.plugin(SidecarJobRegistry, { transport: silentSidecar(), log: () => {}, pollMs: 5 })
  await adapterFiber
  assert.ok(ctx.jobs instanceof SidecarJobRegistry, 'service provisioning is fiber-scoped, so a reload swaps implementations')
  await adapterFiber.dispose()
})

test('override: an id-targeted disable plus an insert replaces the default row at composition time', () => {
  const tree = [
    { id: 'jobs', name: '@deepseek-ai/dsh-jobs-local' },
    { id: 'subprocess', name: '@deepseek-ai/dsh-subprocess-local' },
  ]
  const warnings = []
  const patched = applyEntryPatches(tree, [
    { id: 'jobs', disabled: true },
    { insert: [{ id: 'jobs-sidecar', name: 'dsh-sidecar-adapter' }] },
  ], (format, ...args) => warnings.push([format, ...args].join(' ')))

  assert.deepEqual(warnings, [], 'the patch applies without a warning')
  const jobs = patched.data.find(entry => entry.id === 'jobs')
  assert.equal(jobs.disabled, true, 'the default row is disabled by id')
  assert.equal(jobs.name, '@deepseek-ai/dsh-jobs-local', 'disabling does not rewrite the plugin name')
  const inserted = patched.data.find(entry => entry.id === 'jobs-sidecar')
  assert.equal(inserted.name, 'dsh-sidecar-adapter', 'the adapter is inserted as a separate row')
  assert.equal(tree[0].disabled, undefined, 'the composed file is cloned, never mutated in place')
  assert.equal(patched.data.filter(entry => entry.id === 'jobs').length, 1)
})

test('override: rewriting a row name in place is refused, so override must go through disable plus insert', () => {
  const tree = [{ id: 'jobs', name: '@deepseek-ai/dsh-jobs-local' }]
  const warnings = []
  const patched = applyEntryPatches(tree, [{ id: 'jobs', name: 'dsh-sidecar-adapter' }], (format, ...args) => {
    warnings.push([format, ...args].join(' '))
  })
  assert.equal(warnings.length, 1)
  assert.match(warnings[0], /patch: name mismatch/)
  assert.match(warnings[0], /skipping/)
  assert.equal(patched.data[0].name, '@deepseek-ai/dsh-jobs-local', 'the name is an assertion, not an override')
})

test('override: disabling without an insert leaves no ctx.jobs provider', async () => {
  const tree = [{ id: 'jobs', name: '@deepseek-ai/dsh-jobs-local' }]
  const patched = applyEntryPatches(tree, [{ id: 'jobs', disabled: true }], () => {})
  const enabled = patched.data.filter(entry => entry.disabled !== true)
  assert.equal(enabled.length, 0, 'the composed tree holds no enabled jobs row')
})

test('override: an insert targeting an unknown id warns instead of silently dropping the row', () => {
  const tree = [{ id: 'jobs', name: '@deepseek-ai/dsh-jobs-local' }]
  const warnings = []
  applyEntryPatches(tree, [{ id: 'no-such-group', insert: [{ id: 'jobs-sidecar', name: 'dsh-sidecar-adapter' }] }], (format, ...args) => {
    warnings.push([format, ...args].join(' '))
  })
  assert.equal(warnings.length, 1)
  assert.match(warnings[0], /patch insert: entry %C not found|patch insert: entry .* not found/)
})