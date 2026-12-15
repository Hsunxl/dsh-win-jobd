/**
 * Check-in supervision helpers: constants, notice texts, and the default
 * model-facing user message for a delivered check-in notice.
 *
 * Pure ESM whose only dependency is `node:crypto`: the registry, the model-tool
 * factory and host-free tests share one implementation. Timers are owned by the
 * sidecar; this module only turns a due event into an actionable notice and
 * builds the frozen `role: 'user'` message the host agents accept.
 * @module dsh-win-jobd/checkin
 */

import { randomUUID } from 'node:crypto'

/** `source.kind` every check-in notice carries in the host message log. */
export const CHECKIN_SOURCE_KIND = 'win-jobd-checkin'

/** Delivery policies: `wakeup` opens a turn on an idle owner, `quiet` always injects. */
export const CHECKIN_DELIVERY = Object.freeze({ WAKEUP: 'wakeup', QUIET: 'quiet' })

/** Default per-owner budget of idle wakes caused by periodic check-ins and hints. */
export const DEFAULT_MAX_CHECKIN_WAKES = 12

/** Longest accepted timer (`30 days`), matching `MAX_CHECKIN_MS` in the crate. */
export const MAX_CHECKIN_MS = 30 * 24 * 60 * 60 * 1000

/** Maximum characters in a notice summary (matches the host's `boundContextSummary`). */
const SUMMARY_MAX_CHARS = 120

/** Maximum characters of a label or tail excerpt a notice quotes. */
const QUOTE_MAX_CHARS = 300

/** Notice kinds that may be delivered to the model. */
export const CHECKIN_NOTICE_KINDS = Object.freeze([
  'checkin_due',
  'checkin_deadline',
  'startup_no_progress',
  'no_output_hint',
  'suspected_spin',
])

const KIND_TITLES = Object.freeze({
  checkin_due: 'check-in due',
  checkin_deadline: 'check-in deadline',
  startup_no_progress: 'startup no progress',
  no_output_hint: 'no output hint',
  suspected_spin: 'suspected spin',
})

/**
 * Validate a check-in duration in milliseconds.
 * @param {unknown} value - candidate value (`null`/`undefined` stays unset).
 * @param {string} name - config or parameter name for the error message.
 * @returns {number|null} the validated value, or `null`.
 */
export function validateCheckinMs(value, name) {
  if (value === null || value === undefined) return null
  if (!Number.isSafeInteger(value) || value < 0 || value > MAX_CHECKIN_MS) {
    throw new Error(`invalid ${name}: expected an integer in 0..${MAX_CHECKIN_MS} milliseconds (or null), got ${JSON.stringify(value)}`)
  }
  return value
}

/**
 * Normalize one `ProgressContract` to its wire shape.
 *
 * Accepts `log_patterns` (wire) and `logPatterns` (JS-friendly) spellings;
 * `null`/`undefined` stay `null`. An empty contract stays
 * `{ files: [], log_patterns: [] }` because `set_checkin` uses it to clear a
 * stored contract; callers deciding whether to send one use
 * {@link isEmptyProgressContract}.
 * @param {unknown} value - candidate contract.
 * @param {string} [label] - field name for the error message.
 * @returns {{ files: string[], log_patterns: string[] }|null} normalized contract.
 */
export function normalizeProgressContract(value, label = 'progress_contract') {
  if (value === null || value === undefined) return null
  if (typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError(`invalid ${label}: expected an object with files and log_patterns, got ${JSON.stringify(value)}`)
  }
  const files = value.files ?? []
  const patterns = value.log_patterns ?? value.logPatterns ?? []
  if (!Array.isArray(files) || files.some(entry => typeof entry !== 'string')) {
    throw new TypeError(`invalid ${label}.files: expected an array of strings, got ${JSON.stringify(files)}`)
  }
  if (!Array.isArray(patterns) || patterns.some(entry => typeof entry !== 'string')) {
    throw new TypeError(`invalid ${label}.log_patterns: expected an array of strings, got ${JSON.stringify(patterns)}`)
  }
  return { files: [...files], log_patterns: [...patterns] }
}

/**
 * Whether a normalized contract declares nothing (the wire meaning of "no contract").
 * @param {{ files?: string[], log_patterns?: string[] }|null|undefined} contract - candidate contract.
 * @returns {boolean} true when both lists are empty or the contract is absent.
 */
export function isEmptyProgressContract(contract) {
  if (contract === null || contract === undefined) return true
  const files = Array.isArray(contract.files) ? contract.files : []
  const patterns = Array.isArray(contract.log_patterns) ? contract.log_patterns : []
  return files.length === 0 && patterns.length === 0
}

/** Bound a notice summary to one line of at most {@link SUMMARY_MAX_CHARS} characters. */
export function boundCheckinSummary(summary) {
  const oneLine = String(summary).replace(/\s+/g, ' ').trim()
  return oneLine.length <= SUMMARY_MAX_CHARS ? oneLine : `${oneLine.slice(0, SUMMARY_MAX_CHARS - 1)}…`
}

/** Collapse and bound a quoted label or tail excerpt. */
function quote(text, maxChars = QUOTE_MAX_CHARS) {
  const cleaned = String(text ?? '').replace(/\r?\n/g, ' ').replace(/\s+/g, ' ').trim()
  return cleaned.length <= maxChars ? cleaned : `${cleaned.slice(0, maxChars - 1)}…`
}

/**
 * Render an absolute Unix-millisecond time as ISO plus the raw value.
 * @param {number} ms - Unix milliseconds.
 * @returns {string} a model-readable time string.
 */
export function formatCheckinTime(ms) {
  if (!Number.isFinite(ms)) return 'unknown time'
  const date = new Date(ms)
  const iso = Number.isNaN(date.getTime()) ? `epoch ${ms}` : date.toISOString()
  return `${iso} (${ms} ms)`
}

/**
 * Health highlights a notice quotes: the supervision counters and the WCT walk note.
 * @param {unknown} health - latest health record, when available.
 * @returns {string} one `Health: ...` line.
 */
export function formatHealthHighlights(health) {
  const parts = []
  if (health !== null && typeof health === 'object') {
    if (Number.isFinite(health.silent_windows)) parts.push(`silent_windows=${health.silent_windows}`)
    if (Number.isFinite(health.busy_no_output_windows)) parts.push(`busy_no_output_windows=${health.busy_no_output_windows}`)
    if (Number.isFinite(health.active_processes)) parts.push(`active_processes=${health.active_processes}`)
    if (typeof health.grace_active === 'boolean') parts.push(`grace_active=${health.grace_active}`)
    if (typeof health.output_progress === 'boolean') parts.push(`output_progress=${health.output_progress}`)
    if (typeof health.contract_satisfied === 'boolean') parts.push(`contract_satisfied=${health.contract_satisfied}`)
    if (typeof health.wct_is_cycle === 'boolean') parts.push(`wct_is_cycle=${health.wct_is_cycle}`)
    else if (typeof health.wct_cycle === 'boolean') parts.push(`wct_cycle=${health.wct_cycle}`)
    if (typeof health.wct_note === 'string' && health.wct_note.trim().length > 0) parts.push(`wct_note=${quote(health.wct_note, 200)}`)
  }
  return parts.length === 0 ? 'Health: (no highlights available).' : `Health: ${parts.join(', ')}.`
}

/**
 * One-line account for the message source's `summary`.
 * @param {string} kind - notice kind.
 * @param {{ id: string, kind: string, label: string, state: string }} job - job identity.
 * @returns {string} bounded one-line summary.
 */
export function checkinNoticeSummary(kind, job) {
  const title = KIND_TITLES[kind] ?? kind
  return boundCheckinSummary(`${title}: job ${job.id} (kind: ${job.kind}, label: ${quote(job.label, 60)}) [state: ${job.state}]`)
}

/** Render the job identity every notice header names. */
function jobHeader(job) {
  return `background job ${job.id} (kind: ${job.kind}, label: ${quote(job.label)}) [state: ${job.state}]`
}

/** Render one concrete recommended tool call, naming the job id. */
function recommendedCall(tool, jobId, extra = '') {
  return `${tool}({ job_id: ${JSON.stringify(jobId)}${extra} })`
}

/** Render the optional tail excerpt line. */
function tailLine(tailExcerpt) {
  if (typeof tailExcerpt !== 'string' || tailExcerpt.trim().length === 0) return undefined
  return `Tail excerpt: ${quote(tailExcerpt, 200)}`
}

/**
 * Build the actionable notice text for one check-in event.
 * @param {{ job: { id: string, kind: string, label: string, state: string },
 *   notice: Record<string, any>, health?: unknown }} input - job identity, event descriptor and health.
 * @returns {string} the model-facing notice text.
 */
export function buildCheckinNoticeText({ job, notice, health = null }) {
  const header = jobHeader(job)
  const healthText = formatHealthHighlights(health)
  const tailText = tailLine(notice.tailExcerpt)
  const call = (tool, extra = '') => recommendedCall(tool, job.id, extra)
  switch (notice.kind) {
    case 'checkin_due': {
      const missedTotal = Number.isSafeInteger(notice.missedPeriods) && notice.missedPeriods > 0 ? notice.missedPeriods : 1
      const missed = missedTotal > 1
        ? ` Coalesced ${missedTotal} missed periods (first missed due ${formatCheckinTime(notice.dueAtMs)}).`
        : ''
      const deadline = Number.isFinite(notice.deadlineAtMs)
        ? `Deadline timer armed at ${formatCheckinTime(notice.deadlineAtMs)}.`
        : 'No deadline timer is armed.'
      const cadence = Number.isFinite(notice.checkEveryMs) ? `every ${notice.checkEveryMs} ms` : 'periodic'
      return [
        `Periodic check-in for ${header}.`,
        healthText,
        `Next check-in due at ${formatCheckinTime(notice.nextCheckDueMs)} (${cadence}; missed_periods=${missedTotal}).${missed}`,
        deadline,
        `Suggested actions: call ${call('job_output')} to read output since your last read; ${call('job_health', ', memory: true')} for a fresh health sample (files: [...] is optional); or ${call('job_watch', ', check_every_ms, expected_max_ms, progress_contract')} to adjust the timers or declare a contract. Continue other work while the job is healthy; if it is stuck, stop it with ${call('job_kill')}.`,
      ].join('\n')
    }
    case 'checkin_deadline': {
      const cadence = Number.isFinite(notice.checkEveryMs)
        ? ` Periodic check-in remains armed every ${notice.checkEveryMs} ms.`
        : ' No periodic check-in is armed.'
      return [
        `Estimated maximum duration reached for ${header}.`,
        `Deadline ${formatCheckinTime(notice.deadlineAtMs)} elapsed (expected_max_ms=${notice.expectedMaxMs ?? 'unknown'}); the deadline timer is now disarmed.${cadence}`,
        healthText,
        `Suggested actions: sample health now with ${call('job_health', ', memory: true')} (add files: [...] when useful); extend the deadline with ${call('job_watch', ', expected_max_ms')}; stop the job with ${call('job_kill')}; or do nothing if it has already settled.`,
      ].join('\n')
    }
    case 'startup_no_progress': {
      return [
        `Startup grace elapsed with zero output progress for ${header}.`,
        `Startup grace window ${notice.startupGraceMs ?? 'unknown'} ms elapsed after ${notice.elapsedMs ?? 'unknown'} ms; the job is suspected_stall, and its state lease will not be renewed automatically until output progress returns.`,
        healthText,
        ...(tailText === undefined ? [] : [tailText]),
        `Suggested actions: inspect with ${call('job_output')} and ${call('job_health', ', memory: true')}; change the method or parameters (smaller step, different flags) instead of waiting; declare what real progress looks like with ${call('job_watch', ', progress_contract: { files: [...], log_patterns: [...] }')}; or stop the job with ${call('job_kill')}.`,
      ].join('\n')
    }
    case 'no_output_hint': {
      return [
        `No-output hint for ${header}: busy CPU/IO without output progress and no progress contract declared.`,
        `busy_no_output_windows=${notice.busyNoOutputWindows ?? 'unknown'} reached threshold=${notice.threshold ?? 'unknown'}. Hint only: no state change and the lease keeps renewing.`,
        healthText,
        ...(tailText === undefined ? [] : [tailText]),
        `Suggested actions: call ${call('job_output')} and ${call('job_health', ', memory: true')} to check whether the work is productive (compile/training burns CPU with little output); ignore this hint if output appears later; otherwise declare a progress contract with ${call('job_watch', ', progress_contract: { files: [...], log_patterns: [...] }')} so real progress is recognized and a stuck job escalates as suspected spin.`,
      ].join('\n')
    }
    case 'suspected_spin': {
      const contract = notice.progressContract !== null && notice.progressContract !== undefined
        ? `progress_contract=${JSON.stringify(notice.progressContract)}`
        : 'progress_contract=(not mirrored)'
      return [
        `Suspected spin for ${header}: busy CPU/IO without output progress despite a declared progress contract.`,
        `${contract}. The job is suspected_stall and its lease is no longer auto-renewed as progress.`,
        healthText,
        ...(tailText === undefined ? [] : [tailText]),
        `Suggested actions: inspect with ${call('job_health', ', memory: true')} and ${call('job_output')}; if the work is genuinely productive, adjust the progress contract with ${call('job_watch', ', progress_contract')} or extend the deadline with ${call('job_watch', ', expected_max_ms')}; if it is spinning, stop the job with ${call('job_kill')}.`,
      ].join('\n')
    }
    default:
      return [
        `Check-in notice (${notice.kind}) for ${header}.`,
        healthText,
        `Suggested actions: call ${call('job_output')} or ${call('job_health')} to inspect the job, then ${call('job_watch')} to adjust timers or ${call('job_kill')} to stop it.`,
      ].join('\n')
  }
}

/**
 * Deep-freeze a plain message tree (arrays and plain objects).
 * @template T
 * @param {T} value - value to freeze in place.
 * @returns {T} the same value, frozen.
 */
export function deepFreeze(value) {
  if (value === null || typeof value !== 'object' || Object.isFrozen(value)) return value
  Object.freeze(value)
  for (const key of Object.keys(value)) deepFreeze(value[key])
  return value
}

/**
 * Default host-compatible user message builder: a frozen
 * `{ id, role: 'user', content, source }` object with a fresh UUID.
 * @param {{ content?: any[], source?: Record<string, any> }} input - content blocks and message source.
 * @returns {Record<string, any>} frozen user message.
 */
export function defaultCreateUserMessage(input) {
  const content = Array.isArray(input?.content) ? input.content.map(block => ({ ...block })) : []
  const source = { ...(input?.source ?? {}) }
  return deepFreeze({ id: randomUUID(), role: 'user', content, source })
}

/**
 * Build one check-in notice message, honoring the optional `createUserMessage` hook.
 * @param {{ createUserMessage?: Function|null, text: string, summary: string }} input - hook and payload.
 * @returns {Record<string, any>} the user message handed to the owner agent.
 */
export function createCheckinUserMessage({ createUserMessage, text, summary }) {
  const payload = {
    content: [{ type: 'text', text }],
    source: { kind: CHECKIN_SOURCE_KIND, form: 'notice', summary: boundCheckinSummary(summary) },
  }
  if (typeof createUserMessage === 'function') return createUserMessage(payload)
  return defaultCreateUserMessage(payload)
}
