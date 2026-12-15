/**
 * Host-free factory for the two supervision tools mounted by `dsh-win-jobd/tool`.
 *
 * `createCheckinTools` returns tool definitions shaped like the host's
 * `defineTool()` output (`name`, `description`, `parameters`, `output`,
 * `execute(args, exec)`, `presentCall`); tests inject `defineTool: (def) => def`
 * and a fake jobs provider, so nothing here imports a host package.
 * @module dsh-win-jobd/checkin-tool
 */

import { MAX_CHECKIN_MS, normalizeProgressContract } from './checkin.mjs'

const JOB_WATCH_DESCRIPTION = [
  'Set or clear the check-in timers and progress contract of one background job.',
  'Right after starting a background job, estimate the maximum duration and call job_watch with expected_max_ms;',
  'set check_every_ms when you want a periodic check-in notice while it runs (120000 ms is a practical cadence;',
  '1800000 ms is a practical deadline for long jobs).',
  'Each check-in notice names the job id, kind, label and state, quotes the timers and health highlights',
  '(silent_windows, busy_no_output_windows, active_processes, output_progress, contract_satisfied, wct_note),',
  'and names the concrete next tool call: job_output to read new output, job_health to sample on-demand probes,',
  'job_watch to adjust timers or the progress contract, or job_kill to stop a stuck job.',
  'Declare progress_contract when CPU-heavy work produces little output: files whose length/mtime change',
  'and literal log_patterns in new output count as real progress, so a stuck job can escalate as suspected spin.',
  'Both timers are cancelled automatically when the job finishes early (or is removed), so nothing fires after settlement.',
  'Omit a field to keep it unchanged, pass 0 to remove that timer, or pass clear: true to remove both;',
  'an empty progress_contract (or { files: [], log_patterns: [] }) clears a stored contract.',
  'Returns the check-in state in force as JSON.',
].join(' ' )

const JOB_HEALTH_DESCRIPTION = [
  'Sample on-demand health for one background job, optionally with probes that never run on the periodic path:',
  'memory: true adds the working set of the live process tree (one sample per process);',
  'files lists absolute paths whose existence, size and modification time are reported.',
  'Returns the health record as JSON with highlights such as state, active_processes, silent_windows,',
  'busy_no_output_windows, output_progress, contract_satisfied, grace_active, wct_is_cycle and wct_note.',
  'After a check-in notice (which names the job id, kind, label and state), use it before deciding the next action:',
  'read new output with job_output, extend the deadline or adjust the progress contract with job_watch, or stop',
  'the job with job_kill.',
].join(' ')

const OUTPUT = Object.freeze({
  schema: { type: 'json' },
  render: (_args, value) => [{ type: 'text', text: JSON.stringify(value ?? null) }],
})

/** Validate the required job id parameter. */
function requireJobId(value, tool) {
  if (typeof value !== 'string' || value.length === 0) {
    throw new Error(`${tool}: invalid job_id: expected a non-empty string, got ${JSON.stringify(value)}`)
  }
  return value
}

/** Validate one timer duration argument (integer in 0..MAX_CHECKIN_MS). */
function requireMs(value, name, tool) {
  if (!Number.isSafeInteger(value) || value < 0 || value > MAX_CHECKIN_MS) {
    throw new Error(`${tool}: invalid ${name}: expected an integer in 0..${MAX_CHECKIN_MS} milliseconds, got ${JSON.stringify(value)}`)
  }
  return value
}

/** Resolve the active jobs provider and assert it exposes the needed methods. */
function requireJobs(getJobs, tool, methods) {
  let jobs
  try {
    jobs = getJobs()
  } catch (failure) {
    throw new Error(`${tool} is unavailable: ${failure instanceof Error ? failure.message : String(failure)}`)
  }
  if (jobs === undefined || jobs === null) {
    throw new Error(`${tool} is unavailable: no active jobs provider is mounted; mount the dsh-win-jobd registry instead of the local jobs provider`)
  }
  for (const method of methods) {
    if (typeof jobs[method] !== 'function') {
      throw new Error(`${tool} is unavailable: the active jobs provider does not expose ${method}(); mount the dsh-win-jobd registry instead of the local jobs provider`)
    }
  }
  return jobs
}

/** Reject unknown fields inside a progress_contract argument. */
function assertContractFields(value, tool) {
  if (value === null || value === undefined) return
  if (typeof value !== 'object' || Array.isArray(value)) return
  for (const key of Object.keys(value)) {
    if (key !== 'files' && key !== 'log_patterns') {
      throw new Error(`${tool}: invalid progress_contract: unknown field ${JSON.stringify(key)}; expected files and log_patterns`)
    }
  }
}

/** Validate the optional probes of job_health. */
function normalizeHealthArgs(args, tool) {
  if (args.memory !== undefined && typeof args.memory !== 'boolean') {
    throw new Error(`${tool}: invalid memory: expected a boolean, got ${JSON.stringify(args.memory)}`)
  }
  if (args.files !== undefined) {
    if (!Array.isArray(args.files) || args.files.some(file => typeof file !== 'string' || file.length === 0)) {
      throw new Error(`${tool}: invalid files: expected an array of non-empty path strings`)
    }
  }
  if (args.memory === undefined && args.files === undefined) return undefined
  return {
    ...(args.memory === undefined ? {} : { memory: args.memory }),
    ...(args.files === undefined ? {} : { files: [...args.files] }),
  }
}

/**
 * Build the two supervision tool definitions.
 * @param {{ defineTool: Function, getJobs: () => any, now?: () => number }} options - injected tool factory and provider lookup.
 * @returns {Array<Record<string, any>>} definitions for `job_watch` and `job_health`, in that order.
 */
export function createCheckinTools({ defineTool, getJobs } = {}) {
  if (typeof defineTool !== 'function') throw new TypeError('createCheckinTools: defineTool must be a function')
  if (typeof getJobs !== 'function') throw new TypeError('createCheckinTools: getJobs must be a function')

  const jobWatch = defineTool({
    name: 'job_watch',
    host: 'independent',
    description: JOB_WATCH_DESCRIPTION,
    parameters: {
      job_id: {
        type: 'string',
        required: true,
        description: 'Id of the background job (the job id returned by the start tool; check-in notice headers name the job id, kind, label and state).',
      },
      expected_max_ms: {
        type: 'integer',
        description: `Estimated maximum duration in milliseconds (1..${MAX_CHECKIN_MS}); 0 removes the deadline timer; omit to keep it unchanged. On expiry one checkin_deadline notice fires; 1800000 (30 min) is a practical value for long jobs.`,
      },
      check_every_ms: {
        type: 'integer',
        description: `Periodic check-in period in milliseconds (1..${MAX_CHECKIN_MS}); 0 removes the periodic timer; omit to keep it unchanged. Each period fires a checkin_due notice; 120000 (2 min) is a practical cadence.`,
      },
      clear: {
        type: 'boolean',
        description: 'true removes both timers (expected_max_ms and check_every_ms must then be omitted); omit for false. Clearing timers does not stop the job; use job_kill for that.',
      },
      progress_contract: {
        type: 'object',
        additionalProperties: false,
        description: 'Declares what counts as output progress; an empty object clears the stored contract; omit to keep it unchanged. With a contract, busy CPU/IO without progress escalates as suspected spin; job_health and job_output show why.',
        properties: {
          files: {
            type: 'array',
            items: { type: 'string' },
            description: 'Absolute file paths whose length or mtime change counts as progress; confirm they advance with job_health({ job_id, files: [...] }).',
          },
          log_patterns: {
            type: 'array',
            items: { type: 'string' },
            description: 'Literal substrings; a match in newly appended output counts as progress; read new output with job_output to confirm.',
          },
        },
      },
    },
    output: OUTPUT,
    presentCall: args => ({
      card: 'generic',
      title: `Watch background job ${args.job_id}`,
      kind: 'other',
      rawInput: args.job_id,
    }),
    async execute(args, exec) {
      const jobId = requireJobId(args?.job_id, 'job_watch')
      const jobs = requireJobs(getJobs, 'job_watch', ['watch'])
      const options = {}
      const owner = exec?.agent?.id
      if (owner !== undefined) options.owner = owner
      if (args.expected_max_ms !== undefined) options.expectedMaxMs = requireMs(args.expected_max_ms, 'expected_max_ms', 'job_watch')
      if (args.check_every_ms !== undefined) options.checkEveryMs = requireMs(args.check_every_ms, 'check_every_ms', 'job_watch')
      if (args.clear !== undefined) {
        if (typeof args.clear !== 'boolean') {
          throw new Error(`job_watch: invalid clear: expected a boolean, got ${JSON.stringify(args.clear)}`)
        }
        options.clear = args.clear
      }
      if (options.clear === true && (args.expected_max_ms !== undefined || args.check_every_ms !== undefined)) {
        throw new Error('job_watch: clear requires expected_max_ms and check_every_ms to be absent')
      }
      if (args.progress_contract !== undefined && args.progress_contract !== null) {
        assertContractFields(args.progress_contract, 'job_watch')
        options.progressContract = normalizeProgressContract(args.progress_contract, 'progress_contract')
      }
      return await jobs.watch(jobId, options)
    },
  })

  const jobHealth = defineTool({
    name: 'job_health',
    host: 'independent',
    description: JOB_HEALTH_DESCRIPTION,
    parameters: {
      job_id: {
        type: 'string',
        required: true,
        description: 'Id of the background job (the job id returned by the start tool; check-in notice headers name the job id, kind, label and state).',
      },
      memory: {
        type: 'boolean',
        description: 'true samples the working set of every live process in the job tree and adds working_set_bytes to the returned health; never sampled on the periodic path.',
      },
      files: {
        type: 'array',
        items: { type: 'string' },
        description: 'Absolute file paths to stat (existence, size, modification time); never sampled on the periodic path. Use them to confirm that a progress-contract file is actually advancing.',
      },
    },
    output: OUTPUT,
    isConcurrencySafe: () => true,
    presentCall: args => ({
      card: 'generic',
      title: `Health of background job ${args.job_id}`,
      kind: 'read',
      rawInput: args.job_id,
    }),
    async execute(args, exec) {
      const jobId = requireJobId(args?.job_id, 'job_health')
      const jobs = requireJobs(getJobs, 'job_health', ['health'])
      const options = {}
      const owner = exec?.agent?.id
      if (owner !== undefined) options.owner = owner
      const probes = normalizeHealthArgs(args ?? {}, 'job_health')
      if (probes !== undefined) options.probes = probes
      return await jobs.health(jobId, options)
    },
  })

  return [jobWatch, jobHealth]
}
