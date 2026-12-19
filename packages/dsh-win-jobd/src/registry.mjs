/**
 * `ctx.jobs` implementation backed by the Windows background-job sidecar.
 *
 * Division of labour, which is the whole point of the package: the sidecar
 * owns process creation, the Job object, the lease/fencing table, and the
 * durable registry; this registry owns nothing but the seam's synchronous
 * surface. The seam is synchronous for reads while the wire is asynchronous,
 * so the registry keeps a bounded mirror — projections plus an output ring —
 * that the pump refreshes from `read_output`/`query_health`, and it serialises
 * every mutation through one ordered outbox.
 *
 * Two contract deviations follow from that split and are deliberate:
 * 1. {@link WinJobdRegistry.start} does **not** call `spec.run`. The
 *    producer is the sidecar, not the calling process; a spec's `run` would
 *    spawn a second, unmanaged copy. `config.commandFor(spec)` supplies the
 *    command line (it defaults to `spec.label`, which the seam documents as
 *    the command for shell producers).
 * 2. Registration commits locally and the `start_job` round trip finishes
 *    afterwards, so a sidecar refusal settles the record `failed` instead of
 *    throwing from `start`. A synchronous seam cannot both return an id and
 *    await a remote spawn; the record carries the reason either way.
 * @module dsh-win-jobd/registry
 */

import { randomUUID } from 'node:crypto'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { SidecarClient } from './client.mjs'
import { SidecarRpcError, toJobFailure } from './errors.mjs'
import { launchSidecar } from './launch.mjs'
import { OutputRing } from './ring.mjs'
import { jobSeam } from './seam.mjs'
import { PipeTransport } from './transport.mjs'
import {
  SUSPECTED_SPIN_REASON,
  assertWatchdogVerdict,
  isCheckinEventKind,
  isStaleFencingToken,
  isWatchdogEventKind,
  parseCheckinPayload,
  parseEventPayload,
} from './watchdog.mjs'
import {
  CHECKIN_DELIVERY,
  DEFAULT_MAX_CHECKIN_WAKES,
  buildCheckinNoticeText,
  checkinNoticeSummary,
  createCheckinUserMessage,
  isEmptyProgressContract,
  normalizeProgressContract,
  validateCheckinMs,
} from './checkin.mjs'

const { JobRegistry, JobError } = jobSeam

/** Lifecycle states of protocol v1, snake_case exactly as the crate sends them. */
export const SIDECAR_JOB_STATE = Object.freeze({
  SPAWNING: 'spawning',
  WORKING: 'working',
  SUSPECTED_STALL: 'suspected_stall',
  INPUT_REQUIRED: 'input_required',
  STOPPING: 'stopping',
  COMPLETED: 'completed',
  FAILED: 'failed',
  CANCELLED: 'cancelled',
  UNCERTAIN: 'uncertain',
})

/** Execution modes of protocol v1. */
export const SIDECAR_JOB_MODE = Object.freeze({ PIPE: 'pipe', CONPTY: 'conpty' })

/** Seam statuses that admit no further transition. */
const TERMINAL_SEAM = new Set(['completed', 'killed', 'failed'])

/** Sidecar states that admit no further transition, including `cancelled`. */
const TERMINAL_SIDECAR = new Set(['completed', 'failed', 'cancelled'])

/**
 * Sidecar states that describe a job still doing its work.
 *
 * Used to refuse a regression out of `stopping`/`uncertain`: once a stop owns the row, a running
 * sample (taken before the signal, or served by a probe that has not seen it yet) may not revive it.
 */
const RUNNING_SIDECAR = new Set(['spawning', 'working', 'suspected_stall', 'input_required'])

/**
 * Attempts one `renew_lease` may spend when the fencing CAS keeps refusing it.
 *
 * The daemon's own probe loop auto-renews the lease and bumps `fencing_token` on
 * every window, so a renewal from this mirror can legitimately lose the CAS to the
 * daemon itself. Contract §2 says a `-32009` carries the current token and the
 * caller must retry with it; three attempts tolerate two consecutive probe bumps
 * before the failure is logged and the next drain tick tries again.
 */
const RENEW_ATTEMPTS = 3

/**
 * Attempts one `set_checkin` may spend when the fencing CAS keeps refusing it.
 *
 * Same recovery as {@link RENEW_ATTEMPTS}: the daemon's probe loop bumps
 * `fencing_token` on every window, so a check-in update from this mirror can
 * lose the CAS to the daemon; the `-32009` reply carries the current token and
 * three attempts tolerate two consecutive probe bumps before the failure
 * surfaces to the caller.
 */
const CHECKIN_ATTEMPTS = 3

/**
 * Project one wire state onto the seam's three-way lifecycle.
 *
 * `uncertain` is the detached-disposer state and is **not** terminal (contract
 * §6): the process tree may still be dying while the row is quarantined, so the
 * seam sees `stopping` and the record carries `quarantined: true`. Settling it
 * `failed` here would announce an outcome the sidecar has not reached yet, and
 * the later `reconciled`/`cancelled` settlement would be dropped as a rewrite.
 * @param {string} state - one {@link SIDECAR_JOB_STATE} value.
 * @returns {'running'|'stopping'|'completed'|'killed'|'failed'} the seam status.
 */
export function seamStatusFor(state) {
  switch (state) {
    case SIDECAR_JOB_STATE.STOPPING:
    case SIDECAR_JOB_STATE.UNCERTAIN:
      return 'stopping'
    case SIDECAR_JOB_STATE.COMPLETED:
      return 'completed'
    case SIDECAR_JOB_STATE.CANCELLED:
      return 'killed'
    case SIDECAR_JOB_STATE.FAILED:
    case SIDECAR_JOB_STATE.UNCERTAIN:
      return 'failed'
    default:
      return 'running'
  }
}

/** True for the three terminal seam statuses. */
function isTerminalStatus(status) {
  return TERMINAL_SEAM.has(status)
}

/** First non-empty string among the candidates, or undefined. */
function firstNonEmptyString(...values) {
  for (const value of values) {
    if (typeof value === 'string' && value.length > 0) return value
  }
  return undefined
}

/** Safe integer or `null`. */
function safeIntOrNull(value) {
  return Number.isSafeInteger(value) ? value : null
}

/** Positive safe integer or `null` (a disarmed timer has no duration). */
function positiveIntOrNull(value) {
  return Number.isSafeInteger(value) && value > 0 ? value : null
}

/**
 * Default wire size of one `read_output` pull during the mirror drain.
 */
export const DEFAULT_DRAIN_BYTES = 256 * 1024

/**
 * Default registry configuration; every key is optional at the composition site.
 * @type {Readonly<Record<string, unknown>>}
 */
export const DEFAULT_CONFIG = Object.freeze({
  /** Diagnostic client name sent in `hello`. */
  clientName: 'dsh-win-jobd',
  /** Session id recorded for work registered without an owner. */
  sessionUnowned: 'unowned',
  /** Wire execution mode for every spawned job. */
  mode: SIDECAR_JOB_MODE.PIPE,
  /** Directory for job logs; the sidecar creates missing parents. */
  logDir: null,
  /** Lease requested for each job, in milliseconds. */
  leaseMs: 60_000,
  /** Mirror drain cadence, in milliseconds. */
  pollMs: 150,
  /** Retained output bytes while a job is live. */
  retainBytes: 256 * 1024,
  /** Retained output bytes once a job settles. */
  settledRetainBytes: 16 * 1024,
  /** Bytes requested per `read_output` drain. */
  drainBytes: DEFAULT_DRAIN_BYTES,
  /** Active-job ceiling per owner bucket; `0` disables the check. */
  maxConcurrentJobs: 10,
  /** Settled records kept in the mirror; the oldest are evicted past it, `0` keeps every record. */
  maxRecords: 256,
  /** Transport reconnect policy. */
  reconnect: undefined,
  /** Per-call RPC timeout passed to the transport. */
  requestTimeoutMs: undefined,
  /** Launch configuration for {@link WinJobdRegistry.ensureSidecar}; `null` keeps the transport injected. */
  sidecar: null,
  /** Launcher used by `ensureSidecar`; tests inject a stand-in. */
  launchSidecar: null,
  /** Transport factory used for a launched sidecar; tests inject a stand-in. */
  transportForSidecar: null,
  /** Default periodic check-in cadence forwarded as `check_every_ms`; `null` arms none. */
  checkEveryMs: null,
  /** Default estimated maximum duration forwarded as `expected_max_ms`; `null` arms none. */
  expectedMaxMs: null,
  /** Per-job check-in override hook: `(spec) => ({ checkEveryMs?, expectedMaxMs?, progressContract? }) | null`. */
  checkinFor: null,
  /** Per-job progress contract hook: `(spec) => ProgressContract | null`. */
  progressContractFor: null,
  /** Default startup grace forwarded as `startup_grace_ms`; `null` lets the daemon default apply. */
  startupGraceMs: null,
  /** Per-job startup grace hook: `(spec) => number | null`. */
  startupGraceMsFor: null,
  /** `wakeup` opens a turn on an idle owner; `quiet` always injects. */
  checkinDelivery: CHECKIN_DELIVERY.WAKEUP,
  /** Per-owner budget of idle wakes caused by `checkin_due` and `no_output_hint` notices. */
  maxCheckinWakes: DEFAULT_MAX_CHECKIN_WAKES,
  /** Optional user-message builder hook `({ content, source }) => message`; `null` uses the frozen local builder. */
  createUserMessage: null,
})

/** One locally minted registry record. */
class JobRecord {
  /** @param {object} init - record fields. */
  constructor(init) {
    /** @type {string} registry-issued id, also the seam's JobId. */
    this.id = init.id
    /** @type {string|null} sidecar-assigned id, null until `start_job` replies. */
    this.sidecarId = null
    /** @type {string} producer kind. */
    this.kind = init.kind
    /** @type {string} one-line label. */
    this.label = init.label
    /** @type {string|undefined} owning session id. */
    this.owner = init.owner
    /** @type {string|undefined} creating tool invocation, retained for the session log. */
    this.toolCall = init.toolCall
    /** @type {number|undefined} producer cap for model-facing reads. */
    this.outputLimitBytes = init.outputLimitBytes
    /** @type {string} current seam status. */
    this.status = 'running'
    /** @type {string} last wire state seen. */
    this.wireState = SIDECAR_JOB_STATE.SPAWNING
    /** @type {string|undefined} live progress line. */
    this.progress = undefined
    /** @type {string|undefined} terminal reason. */
    this.detail = undefined
    /** @type {number|undefined} root pid once known. */
    this.rootPid = undefined
    /** @type {number|undefined} process sequence number once known. */
    this.processSeq = undefined
    /** @type {number|undefined} exit code once settled. */
    this.exitCode = undefined
    /** @type {number} fencing token the sidecar issued or last renewed. */
    this.fencingToken = 0
    /** @type {number} absolute lease deadline in Unix milliseconds. */
    this.leaseExpiresAtMs = 0
    /** @type {number} registration time in Unix milliseconds. */
    this.startedAt = init.startedAt
    /** @type {number|undefined} settlement time in Unix milliseconds. */
    this.finishedAt = undefined
    /** @type {string|undefined} recorded kill reason. */
    this.killReason = undefined
    /** @type {string|undefined} settlement cause reported to subscribers. */
    this.settleCause = undefined
    /** @type {boolean} whether the producer result was handed to the model. */
    this.resultDelivered = false
    /** @type {string|undefined} producer result text, when the sidecar reports one. */
    this.result = undefined
    /** @type {OutputRing} bounded mirror of the job log. */
    this.ring = new OutputRing()
    /** @type {number} model-consuming cursor. */
    this.modelCursor = 0
    /** @type {number} wire offset the drain resumes from. */
    this.readCursor = 0
    /** @type {TextDecoder} streaming decoder, so a split UTF-8 code point survives the frame boundary. */
    this.decoder = new TextDecoder('utf-8')
    /** @type {boolean} true when a byte range was observed to be missing. */
    this.gapPending = false
    /** @type {any} last `query_health` sample. */
    this.health = null
    /** @type {boolean} true while the sidecar reports `uncertain` (contract §6 quarantine). */
    this.quarantined = false
    /** @type {Set<() => void>} waiters released at settlement. */
    this.waiters = new Set()
    /** @type {string|undefined} sidecar `log_path` recorded for diagnostics. */
    this.logPath = init.logPath
    /** @type {string|undefined} failure class reported by a watchdog verdict. */
    this.failureClass = undefined
    /** @type {number|null} periodic check-in cadence in milliseconds, when armed. */
    this.checkEveryMs = null
    /** @type {number|null} estimated maximum duration in milliseconds, when armed. */
    this.expectedMaxMs = null
    /** @type {number|null} next periodic check-in due time in Unix milliseconds. */
    this.nextCheckDueAt = null
    /** @type {number|null} deadline timer absolute time in Unix milliseconds. */
    this.deadlineAt = null
    /** @type {{ files: string[], log_patterns: string[] }|null} declared progress contract. */
    this.progressContract = null
  }
}

/**
 * The sidecar-backed `ctx.jobs` registry.
 *
 * Loading this class as a plugin registers `ctx.jobs`; loading a second
 * implementation in the same context is cordis' duplicate-service error.
 */
export class WinJobdRegistry extends JobRegistry {
  // Members are underscore-prefixed plain properties, not `#private` slots: cordis
  // hands callers a proxy of the service instance, and a method invoked through that
  // proxy cannot read a `#` slot declared by this class. The seam implementation in
  // `dsh-jobs-local` uses compile-time `private` for the same reason.
  /** @type {Map<string, JobRecord>} */
  _store = new Map()
  /** `sidecarId -> record` index, so a replayed event or listing row is an O(1) lookup. */
  _bySidecarId = new Map()
  /** @type {Set<symbol>} attached controllers; every one serves every owner. */
  _controllers = new Set()
  /** @type {Array<{ filter: any, listener: (event: any) => void }>} */
  _subscribers = []
  /** @type {SidecarClient|null} */
  _client = null
  /** @type {Promise<void>} ordered mutation queue. */
  _outbox = Promise.resolve()
  /** @type {boolean} */
  _closed = false
  /** @type {boolean} */
  _pumping = false
  /** @type {number} highest registry-event sequence applied. */
  _eventSeq = 0
  /** @type {string|null} identity of the retention gap already warned about. */
  _retentionGapKey = null
  /** @type {number} consecutive drain failures, used to space out retries. */
  _drainFailures = 0
  /** @type {any} handle from `ensureSidecar`, when this registry launched the sidecar. */
  _sidecar = null
  /** @type {Map<string, { record: JobRecord, notices: any[] }>} notices collected while applying an event batch. */
  _pendingNotices = new Map()
  /** @type {number} nesting depth of the notice batch being applied; flush happens at zero. */
  _noticeBatchDepth = 0
  /** @type {Map<string, number>} idle wakes already spent per owner by budgeted notices. */
  _checkinWakes = new Map()
  /**
   * Pluggable reviewer called on a watchdog escalation.
   *
   * It receives `{ jobId, health, tail }` and returns `undefined` (no opinion) or
   * one of the four verdicts. The registry applies a returned verdict through
   * `apply_watchdog_verdict` with the fencing token it holds at that moment, so
   * a reviewer never talks to the sidecar itself and can never act on a job
   * whose lease moved on: that refusal is the sidecar's compare-and-swap, not
   * the hook's discipline.
   * @type {null | ((context: { jobId: string, health: any, tail: string }) => Promise<string|undefined>)}
   */
  watchdogReviewer = null
  _config
  _log

  /**
   * Register as `ctx.jobs`.
   *
   * `JobRegistry` binds the service name itself (`dsh-jobs/src/index.ts:97`),
   * so the constructor only forwards the context; passing a second positional
   * argument here would be dead code the seam already applied.
   * @param {import('@deepseek-ai/cordis').Context} ctx - registering context.
   * @param {Record<string, unknown>} [config] - {@link DEFAULT_CONFIG} overrides plus the injection points below.
   */
  constructor(ctx, config = {}) {
    super(ctx)
    this._config = { ...DEFAULT_CONFIG, ...config }
    this._validateConfig(this._config)
    this._log = typeof config.log === 'function' ? config.log : (message) => { ctx.logger?.warn?.(message) }
    const transport = config.transport ?? (typeof config.createTransport === 'function' ? config.createTransport() : null)
    if (transport !== null && transport !== undefined) {
      this._client = new SidecarClient(transport, {
        healthPollMs: this._config.pollMs,
        ...(typeof config.sleep === 'function' ? { sleep: config.sleep } : {}),
        ...(typeof config.now === 'function' ? { now: config.now } : {}),
      })
    }
    ctx.effect(() => async () => { await this._dispose() }, 'sidecar jobs teardown')
  }

  /**
   * Validate the check-in config additions before any job can be started.
   * @param {Record<string, any>} config - merged configuration.
   * @returns {void}
   * @throws {Error} on an invalid delivery mode, budget, duration or hook.
   */
  _validateConfig(config) {
    for (const key of ['checkinFor', 'progressContractFor', 'startupGraceMsFor', 'createUserMessage']) {
      const hook = config[key]
      if (hook !== null && hook !== undefined && typeof hook !== 'function') {
        throw new Error(`invalid ${key}: expected a function or null, got ${JSON.stringify(hook)}`)
      }
    }
    if (config.checkinDelivery !== CHECKIN_DELIVERY.WAKEUP && config.checkinDelivery !== CHECKIN_DELIVERY.QUIET) {
      throw new Error(`invalid checkinDelivery: expected "wakeup" or "quiet", got ${JSON.stringify(config.checkinDelivery)}`)
    }
    if (!Number.isSafeInteger(config.maxCheckinWakes) || config.maxCheckinWakes < 0) {
      throw new Error(`invalid maxCheckinWakes: expected a non-negative safe integer, got ${JSON.stringify(config.maxCheckinWakes)}`)
    }
    if (!Number.isSafeInteger(config.maxRecords) || config.maxRecords < 0) {
      throw new Error(`invalid maxRecords: expected a non-negative safe integer, got ${JSON.stringify(config.maxRecords)}`)
    }
    validateCheckinMs(config.checkEveryMs, 'checkEveryMs')
    validateCheckinMs(config.expectedMaxMs, 'expectedMaxMs')
    validateCheckinMs(config.startupGraceMs, 'startupGraceMs')
  }

  /**
   * Resolve the per-job check-in parameters for one `start_job` call.
   *
   * Precedence is per-spec hook value, then config default, then `null` (unset;
   * for `startupGraceMs` that lets the daemon default apply). Hooks may return
   * `0` to disable a timer explicitly, and an empty progress contract means
   * "no contract".
   * @param {import('@deepseek-ai/dsh-jobs').JobSpec} spec - job being started.
   * @returns {{ startupGraceMs: number|null, checkEveryMs: number|null,
   *   expectedMaxMs: number|null, progressContract: { files: string[], log_patterns: string[] }|null }} resolved values.
   */
  _resolveCheckin(spec) {
    const config = this._config
    const fromHook = typeof config.checkinFor === 'function' ? config.checkinFor(spec) : null
    if (fromHook !== null && fromHook !== undefined && (typeof fromHook !== 'object' || Array.isArray(fromHook))) {
      throw new Error(`invalid checkinFor result: expected an object or null, got ${JSON.stringify(fromHook)}`)
    }
    const decision = fromHook ?? {}
    const checkEveryMs = validateCheckinMs(decision.checkEveryMs ?? config.checkEveryMs ?? null, 'checkEveryMs')
    const expectedMaxMs = validateCheckinMs(decision.expectedMaxMs ?? config.expectedMaxMs ?? null, 'expectedMaxMs')
    let contractSource = decision.progressContract
    if (contractSource === undefined || contractSource === null) {
      contractSource = typeof config.progressContractFor === 'function' ? config.progressContractFor(spec) : null
    }
    let progressContract = normalizeProgressContract(contractSource, 'progressContract')
    if (progressContract !== null && isEmptyProgressContract(progressContract)) progressContract = null
    let startupSource = typeof config.startupGraceMsFor === 'function' ? config.startupGraceMsFor(spec) : null
    startupSource = startupSource ?? config.startupGraceMs ?? null
    const startupGraceMs = validateCheckinMs(startupSource, 'startupGraceMs')
    return { startupGraceMs, checkEveryMs, expectedMaxMs, progressContract }
  }

  /** Configured log directory, resolved lazily so the config object stays plain. */
  _logDir() {
    return this._config.logDir ?? join(tmpdir(), 'dsh-win-jobd')
  }

  /** The seam's event stream, filtered per subscription. */
  get events() {
    return {
      subscribe: (filter, listener) => {
        const entry = { filter, listener }
        this._subscribers.push(entry)
        this._ensurePump()
        return () => {
          const index = this._subscribers.indexOf(entry)
          if (index >= 0) this._subscribers.splice(index, 1)
        }
      },
    }
  }

  /** The protocol client, once a transport was configured. */
  get client() {
    return this._client
  }

  /**
   * Register one job and schedule its `start_job` call.
   *
   * Preflight runs synchronously and leaves nothing registered when it
   * rejects; once the record is in the store the only way out is a settlement.
   * @param {import('@deepseek-ai/dsh-jobs').JobSpec} spec - job identity and metadata.
   * @returns {string} the registry-issued id.
   */
  start(spec) {
    if (this._closed) throw new Error('sidecar jobs registry is disposed')
    const owner = this._resolveOwner(spec?.owner)
    this._assertController(owner)
    if (typeof spec?.kind !== 'string' || spec.kind.length === 0) {
      throw new Error('invalid job kind: expected a non-empty string')
    }
    if (typeof spec?.label !== 'string' || spec.label.length === 0) {
      throw new Error('invalid job label: expected a non-empty string')
    }
    if (spec.outputLimitBytes !== undefined
      && (!Number.isSafeInteger(spec.outputLimitBytes) || spec.outputLimitBytes <= 0)) {
      throw new Error(`invalid outputLimitBytes: expected a positive safe integer, got ${JSON.stringify(spec.outputLimitBytes)}`)
    }
    this._assertCapacity(owner)
    const checkin = this._resolveCheckin(spec)

    const id = `${spec.kind}-${randomUUID().replaceAll('-', '').slice(0, 16)}`
    const logPath = this._config.logPathFor?.(spec, id) ?? join(this._logDir(), `${id}.log`)
    const record = new JobRecord({
      id,
      kind: spec.kind,
      label: spec.label,
      owner,
      toolCall: spec.toolCall,
      outputLimitBytes: spec.outputLimitBytes,
      startedAt: Date.now(),
      logPath,
    })
    record.checkEveryMs = checkin.checkEveryMs !== null && checkin.checkEveryMs > 0 ? checkin.checkEveryMs : null
    record.expectedMaxMs = checkin.expectedMaxMs !== null && checkin.expectedMaxMs > 0 ? checkin.expectedMaxMs : null
    record.progressContract = checkin.progressContract
    this._store.set(id, record)
    this._recordSessionEvent(record, false)
    this._emit({ type: 'registered', job: this._view(record) }, owner)
    this._enqueue(async () => {
      const client = this._requireClient('start_job')
      const command = this._config.commandFor?.(spec) ?? spec.label
      const cwd = this._config.cwdFor?.(spec) ?? process.cwd()
      const params = {
        session_id: owner ?? this._config.sessionUnowned,
        command,
        cwd,
        done_condition: this._config.doneConditionFor?.(spec) ?? '',
        mode: this._config.mode,
        log_path: logPath,
        lease_ms: this._config.leaseMs,
      }
      if (spec.outputLimitBytes !== undefined) params.output_bytes_cap = spec.outputLimitBytes
      const env = this._config.envFor?.(spec)
      if (env !== undefined) params.env = env
      if (checkin.startupGraceMs !== null) params.startup_grace_ms = checkin.startupGraceMs
      if (checkin.checkEveryMs !== null) params.check_every_ms = checkin.checkEveryMs
      if (checkin.expectedMaxMs !== null) params.expected_max_ms = checkin.expectedMaxMs
      if (checkin.progressContract !== null) params.progress_contract = checkin.progressContract
      try {
        const result = await client.startJob(params)
        record.sidecarId = result.job_id
        this._bySidecarId.set(result.job_id, record)
        record.rootPid = result.root_pid
        record.processSeq = result.process_seq
        record.fencingToken = result.fencing_token
        record.leaseExpiresAtMs = result.lease_expires_at_ms
        this._adoptStartResultCheckin(record, result)
        this._applyWireState(record, result.state)
        // A stop or removal may have landed while start_job was in flight.
        if (isTerminalStatus(record.status)) {
          await client.stopJob({ job_id: record.sidecarId, force_user_stop: true, reason: 'stopped before spawn confirmation' })
          return
        }
        this._ensurePump()
      } catch (failure) {
        this._settle(record, 'failed', `start_job refused: ${this._describe(failure)}`, 'producer')
      }
    })
    return id
  }

  /**
   * List caller-visible jobs from the mirror.
   * @param {string} [caller] - reading session.
   * @returns {Array<Record<string, unknown>>} fresh projections.
   */
  list(caller) {
    return [...this._store.values()]
      .filter(record => record.owner === undefined || record.owner === caller)
      .map(record => this._view(record))
  }

  /**
   * Project one job without changing any cursor.
   * @param {string} id - job to look up.
   * @param {string} [caller] - reading session checked against the owner.
   * @returns {Record<string, unknown>} a fresh projection.
   */
  get(id, caller) {
    return this._view(this._expect(id, caller))
  }

  /**
   * Consume the mirror from the model cursor.
   * @param {string} id - job to read.
   * @param {string} [caller] - reading session checked against the owner.
   * @returns {{ chunks: any[], lossy: boolean, result?: string, job: any }} chunks since the cursor plus the post-read projection.
   */
  read(id, caller) {
    const record = this._expect(id, caller)
    const read = record.ring.readFrom(record.modelCursor)
    record.modelCursor = record.ring.total
    const result = isTerminalStatus(record.status) && !record.resultDelivered ? record.result : undefined
    if (result !== undefined) record.resultDelivered = true
    if (isTerminalStatus(record.status)) record.ring.trim(this._config.settledRetainBytes)
    const out = { chunks: read.chunks, lossy: read.lossy, job: this._view(record) }
    if (result !== undefined) out.result = result
    return out
  }

  /**
   * Read the mirror at an absolute offset without moving the model cursor.
   * @param {string} id - job to read.
   * @param {number} from - absolute byte offset to read from.
   * @param {string} [caller] - reading session checked against the owner.
   * @returns {{ chunks: any[], next: number, lossy: boolean }} retained chunks, the resume offset, and the lossy flag.
   */
  readAt(id, from, caller) {
    const record = this._expect(id, caller)
    if (!Number.isSafeInteger(from) || from < 0) {
      throw new Error(`invalid output read offset: expected a non-negative safe integer, got ${JSON.stringify(from)}`)
    }
    return record.ring.readFrom(from)
  }

  /**
   * Request a stop and mark the job stopping.
   * @param {string} id - job to stop.
   * @param {string} [caller] - killing session checked against the owner.
   * @param {string} [reason] - cancellation reason forwarded verbatim.
   * @returns {'requested'|'already-finished'} the admission verdict.
   */
  kill(id, caller, reason) {
    const record = this._expect(id, caller)
    if (isTerminalStatus(record.status)) return 'already-finished'
    record.status = 'stopping'
    record.settleCause = 'kill'
    if (reason !== undefined) record.killReason = reason
    this._emit({ type: 'stopping', job: this._view(record) }, record.owner)
    this._enqueue(async () => {
      if (record.sidecarId === null) {
        this._log(`sidecar jobs: job ${record.id} never reached the sidecar; nothing to stop`)
        this._settle(record, 'killed', record.killReason ?? 'stopped before spawn completed', 'kill')
        return
      }
      const client = this._requireClient('stop_job')
      try {
        const result = await client.stopJob({
          job_id: record.sidecarId,
          force_user_stop: true,
          expected_fencing_token: record.fencingToken,
          ...(reason === undefined ? {} : { reason }),
        })
        this._applyWireState(record, result.state)
      } catch (failure) {
        this._log(`sidecar jobs: stop_job for ${record.id} failed: ${this._describe(failure)}`)
        if (failure instanceof SidecarRpcError && failure.jobCode === 'JOB_NOT_FOUND') {
          this._settle(record, 'killed', record.killReason ?? 'the sidecar no longer knows this job', 'kill')
        }
      }
    })
    return 'requested'
  }

  /**
   * Wait for settlement or timeout without cancelling the job.
   * @param {string} id - job to wait for.
   * @param {number} timeoutMs - positive finite wait bound.
   * @param {string} [caller] - waiting session checked against the owner.
   * @param {AbortSignal} [signal] - cancellation of the wait itself.
   * @returns {Promise<Record<string, unknown>>} the projection at settlement or timeout.
   */
  async wait(id, timeoutMs, caller, signal) {
    const record = this._expect(id, caller)
    if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
      throw new Error(`invalid wait timeout: expected a positive number of milliseconds, got ${JSON.stringify(timeoutMs)}`)
    }
    if (isTerminalStatus(record.status)) return this._view(record)
    if (signal?.aborted) throw new Error(`wait for job ${id} aborted before it settled`)
    await new Promise((resolve) => {
      let done = false
      const finish = () => {
        if (done) return
        done = true
        clearTimeout(timer)
        signal?.removeEventListener('abort', onAbort)
        record.waiters.delete(finish)
        resolve()
      }
      const onAbort = () => finish()
      // Stay referenced: while a caller awaits `wait()`, the wait bound is the only thing that
      // guarantees the projection is returned (or the timeout error thrown) instead of the
      // process exiting underneath the promise.
      const timer = setTimeout(finish, timeoutMs)
      record.waiters.add(finish)
      signal?.addEventListener('abort', onAbort, { once: true })
    })
    if (!isTerminalStatus(record.status) && signal?.aborted) {
      throw new Error(`wait for job ${id} aborted before it settled`)
    }
    return this._view(record)
  }

  /**
   * Drop one settled record from the visible set and announce `removed`.
   * @param {string} id - settled job to drop.
   * @param {string} [caller] - removing session checked against the owner.
   * @returns {void}
   */
  remove(id, caller) {
    const record = this._expect(id, caller)
    if (!isTerminalStatus(record.status)) {
      throw new Error(`job ${id} is still ${record.status}; kill it and wait for settlement before removing it`)
    }
    this._pendingNotices.delete(record.id)
    record.checkEveryMs = null
    record.expectedMaxMs = null
    record.nextCheckDueAt = null
    record.deadlineAt = null
    this._store.delete(record.id)
    if (record.sidecarId !== null) this._bySidecarId.delete(record.sidecarId)
    this._emit({ type: 'removed', job: this._view(record) }, record.owner)
    this._enqueue(async () => {
      if (record.sidecarId === null) return
      const client = this._requireClient('remove_job')
      try {
        await client.removeJob(record.sidecarId, record.fencingToken)
      } catch (failure) {
        if (failure instanceof SidecarRpcError && failure.jobCode === 'JOB_NOT_FOUND') return
        this._log(`sidecar jobs: remove_job for ${record.id} failed: ${this._describe(failure)}`)
      }
    })
  }

  /**
   * Attach an effect-scoped controller and start the pump that relays events.
   * @param {string} name - diagnostic label; duplicate labels stay independent.
   * @returns {() => void} disposer detaching this controller.
   */
  attachController(name) {
    const token = Symbol(name)
    this._controllers.add(token)
    this._ensurePump()
    return () => {
      this._controllers.delete(token)
    }
  }

  /**
   * Re-read the sidecar's whole job table into the mirror.
   *
   * `list_jobs` is the only method that can rebuild state after a transport
   * outage, so it is exposed rather than only used at attach time.
   * @param {string} [sessionId] - restrict the refresh to one owning session.
   * @returns {Promise<void>} resolves once the mirror absorbed the listing.
   */
  async refresh(sessionId) {
    await this._enqueue(async () => {
      const client = this._requireClient('list_jobs')
      const listing = await client.listJobs(sessionId)
      this._applyListing(listing.jobs ?? [])
    })
  }

  /**
   * Ask the sidecar for lock holders on one path.
   * @param {string} path - path to inspect.
   * @returns {Promise<any>} holders plus backend notes.
   */
  async diagnoseLock(path) {
    return await this._requireClient('diagnose_lock').diagnoseLock(path)
  }

  /**
   * Run boot-time reconciliation and adopt the quarantined cwd prefixes.
   * @returns {Promise<any>} per-job verdicts and quarantined prefixes.
   */
  async reconcile() {
    return await this._requireClient('reconcile').reconcile()
  }

  /**
   * Launch the sidecar and adopt a pipe client, when no transport was injected.
   *
   * This is the package's only native process action, and it exists so a host
   * can treat the sidecar as an implementation detail. The launcher hides the
   * console window and never detaches: a detached sidecar would outlive the
   * host that owns its jobs and its registry lock, and the next host start would
   * find a live pipe it cannot account for.
   * @param {Record<string, unknown>} [options] - overrides merged over `config.sidecar`.
   * @returns {Promise<any>} the launch handle, or `null` when a transport already exists.
   */
  async ensureSidecar(options = {}) {
    if (this._client !== null) return this._sidecar
    const launcher = this._config.launchSidecar ?? launchSidecar
    const configuration = { ...(this._config.sidecar ?? null), ...options }
    if (typeof configuration.exe !== 'string' || configuration.exe.length === 0) {
      throw new JobError('sidecar jobs: ensureSidecar needs a sidecar exe (config.sidecar.exe or an injected launcher)', 'JOB_CONTROLLER_UNAVAILABLE')
    }
    const handle = await launcher(configuration)
    const transportFactory = this._config.transportForSidecar ?? (launched => new PipeTransport({
      pipePath: launched.pipe,
      token: launched.token,
      clientName: this._config.clientName,
      ...(this._config.reconnect === undefined ? {} : { reconnect: this._config.reconnect }),
      ...(this._config.requestTimeoutMs === undefined ? {} : { requestTimeoutMs: this._config.requestTimeoutMs }),
    }))
    this._sidecar = handle
    this._client = new SidecarClient(transportFactory(handle), {
      healthPollMs: this._config.pollMs,
      ...(typeof this._config.sleep === 'function' ? { sleep: this._config.sleep } : {}),
      ...(typeof this._config.now === 'function' ? { now: this._config.now } : {}),
    })
    return handle
  }

  /**
   * `monitor_job`: wait for one log line, one state, or the bound.
   *
   * The wait happens inside the sidecar, which wakes it from the log sink and
   * from every registry transition; the adapter adds one round trip and nothing
   * else. A match advances nothing locally: `nextOffset` is the wire offset the
   * mirror should resume from, so a caller can hand it to `readAt` without
   * losing bytes.
   * @param {string} jobId - registry-issued job id.
   * @param {{ fromOffset?: number, regexPattern?: string, wakeStates?: string[], timeoutMs: number }} options - wake conditions and bound.
   * @returns {Promise<{ matched: boolean, reason: string, matchedLine?: string, nextOffset: number,
   *   state: string, fencingToken: number }>} the monitor verdict.
   */
  async monitor(jobId, options = {}) {
    const record = this._expectSpawned(jobId, 'monitor_job')
    const params = { job_id: record.sidecarId, timeout_ms: options.timeoutMs }
    if (options.fromOffset !== undefined) params.from_offset = options.fromOffset
    if (options.regexPattern !== undefined) params.regex_pattern = options.regexPattern
    if (options.wakeStates !== undefined) params.wake_states = options.wakeStates
    const result = await this._requireClient('monitor_job').monitorJob(params)
    if (Number.isSafeInteger(result?.fencing_token)) record.fencingToken = result.fencing_token
    this._applyWireState(record, result?.state)
    const out = {
      matched: result?.matched === true,
      reason: result?.reason,
      nextOffset: result?.next_offset,
      state: result?.state,
      fencingToken: result?.fencing_token,
    }
    if (typeof result?.matched_line === 'string') out.matchedLine = result.matched_line
    return out
  }

  /**
   * `set_checkin`: arm, replace or clear one job's check-in timers and contract.
   *
   * The call goes through the serialized outbox and retries a stale fencing CAS
   * with the token from the `-32009` reply (up to {@link CHECKIN_ATTEMPTS}),
   * exactly like the lease heartbeat. The result is the sidecar's
   * `SetCheckinResult` (wire field names) and also refreshes the mirror fields.
   * @param {string} jobId - registry-issued job id.
   * @param {{ owner?: string, checkEveryMs?: number|null, expectedMaxMs?: number|null,
   *   clear?: boolean, progressContract?: { files?: string[], log_patterns?: string[], logPatterns?: string[] }|null }} [options] - check-in changes.
   * @returns {Promise<Record<string, any>>} the `set_checkin` result.
   */
  async watch(jobId, options = {}) {
    const record = this._expectSpawned(jobId, 'set_checkin', options?.owner)
    const params = {}
    if (options?.checkEveryMs !== undefined && options?.checkEveryMs !== null) {
      params.check_every_ms = validateCheckinMs(options.checkEveryMs, 'checkEveryMs')
    }
    if (options?.expectedMaxMs !== undefined && options?.expectedMaxMs !== null) {
      params.expected_max_ms = validateCheckinMs(options.expectedMaxMs, 'expectedMaxMs')
    }
    if (options?.clear !== undefined) {
      if (typeof options.clear !== 'boolean') {
        throw new TypeError(`set_checkin: clear must be a boolean, got ${JSON.stringify(options.clear)}`)
      }
      if (options.clear) params.clear = true
    }
    if (params.clear === true && (params.check_every_ms !== undefined || params.expected_max_ms !== undefined)) {
      throw new TypeError('set_checkin: clear requires check_every_ms and expected_max_ms to be absent')
    }
    if (options?.progressContract !== undefined && options?.progressContract !== null) {
      params.progress_contract = normalizeProgressContract(options.progressContract, 'progressContract')
    }
    return await this._enqueueResult(async () => await this._setCheckin(record, params))
  }

  /**
   * Clear both check-in timers of one job.
   * @param {string} jobId - registry-issued job id.
   * @param {{ owner?: string }} [options] - ownership fence.
   * @returns {Promise<Record<string, any>>} the `set_checkin` result with no timers.
   */
  async unwatch(jobId, options = {}) {
    return await this.watch(jobId, { ...(options?.owner === undefined ? {} : { owner: options.owner }), clear: true })
  }

  /**
   * `query_health`: sample health, optionally with on-demand memory/file probes.
   * @param {string} jobId - registry-issued job id.
   * @param {{ owner?: string, probes?: { memory?: boolean, files?: string[] } }} [options] - ownership fence and probes.
   * @returns {Promise<Record<string, any>>} the `query_health` result.
   */
  async health(jobId, options = {}) {
    const record = this._expectSpawned(jobId, 'query_health', options?.owner)
    const result = await this._requireClient('query_health').queryHealth(record.sidecarId, options?.probes)
    this._adoptHealthToken(record, result)
    if (result?.health !== null && typeof result?.health === 'object') {
      record.health = result.health
      const active = result.health.active_processes
      if (Number.isInteger(active)) record.progress = `${active} process${active === 1 ? '' : 'es'}`
      this._applyWireState(record, result.health.state)
    }
    return result
  }

  /**
   * Send one `set_checkin` under fencing CAS, retrying stale tokens like `_renew`.
   * @param {JobRecord} record - spawned job.
   * @param {Record<string, any>} params - wire fields besides `job_id` and `expected_fencing_token`.
   * @returns {Promise<Record<string, any>>} the `set_checkin` result.
   */
  async _setCheckin(record, params) {
    const client = this._requireClient('set_checkin')
    for (let attempt = 1; attempt <= CHECKIN_ATTEMPTS; attempt += 1) {
      try {
        const result = await client.setCheckin({
          job_id: record.sidecarId,
          expected_fencing_token: record.fencingToken,
          ...params,
        })
        this._adoptCheckinState(record, result)
        return result
      } catch (failure) {
        if (!isStaleFencingToken(failure)) throw failure
        const data = failure.data
        const current = data?.current_fencing_token
        if (Number.isSafeInteger(current) && current > 0) {
          record.fencingToken = Math.max(record.fencingToken, current)
        }
        // The row already settled: the daemon refuses timers; surface the refusal.
        if (typeof data?.state === 'string' && TERMINAL_SIDECAR.has(data.state)) throw failure
        if (!Number.isSafeInteger(current) || current <= 0) throw failure
        if (this._closed || isTerminalStatus(record.status)) throw failure
        if (attempt === CHECKIN_ATTEMPTS) {
          this._log(`sidecar jobs: set_checkin for ${record.id} kept losing the CAS after ${attempt} attempts`)
          throw failure
        }
        this._log(`sidecar jobs: set_checkin for ${record.id} lost the CAS; retrying with the current fencing token`)
      }
    }
    /* c8 ignore next */
    throw new Error(`set_checkin for ${record.id} exhausted its attempts`)
  }

  /**
   * Adopt one `SetCheckinResult` into the mirror record.
   *
   * The result is the complete state in force, so absent optional fields mean
   * "disarmed" / "no contract" and clear the mirrored values.
   * @param {JobRecord} record - job to update.
   * @param {Record<string, any>} result - `SetCheckinResult` wire reply.
   * @returns {void}
   */
  _adoptCheckinState(record, result) {
    if (result === null || typeof result !== 'object') return
    if (Number.isSafeInteger(result.fencing_token)) {
      record.fencingToken = Math.max(record.fencingToken, result.fencing_token)
    }
    record.checkEveryMs = positiveIntOrNull(result.check_every_ms)
    record.expectedMaxMs = positiveIntOrNull(result.expected_max_ms)
    record.nextCheckDueAt = safeIntOrNull(result.next_check_due_ms)
    record.deadlineAt = safeIntOrNull(result.deadline_at_ms)
    record.progressContract = this._contractFromWire(result.progress_contract)
  }

  /**
   * Adopt the fencing token carried by a `query_health` reply.
   *
   * `fencing_token` is additive to the v1 wire (omitted by a sidecar that does not send it), so a
   * mirror talking to an older daemon simply keeps its own value. Keeping it fresh is what lets
   * the next renewal, check-in or verdict quote the token the daemon actually holds instead of
   * earning `ERR_STALE_FENCING_TOKEN` first.
   * @param {JobRecord} record - job whose health was sampled.
   * @param {Record<string, any>} result - `query_health` result.
   * @returns {void}
   */
  _adoptHealthToken(record, result) {
    if (Number.isSafeInteger(result?.fencing_token)) {
      record.fencingToken = Math.max(record.fencingToken, result.fencing_token)
    }
  }

  /**
   * Normalize one wire progress contract, mapping an empty contract to `null`.
   * @param {unknown} value - `progress_contract` member from a wire reply or row.
   * @returns {{ files: string[], log_patterns: string[] }|null} the contract in force, or `null`.
   */
  _contractFromWire(value) {
    const contract = normalizeProgressContract(value, 'progress_contract')
    return contract === null || isEmptyProgressContract(contract) ? null : contract
  }

  /**
   * Adopt the check-in members of one `start_job` reply into the mirror.
   * @param {JobRecord} record - freshly spawned job.
   * @param {Record<string, any>} result - `StartJobResult` wire reply.
   * @returns {void}
   */
  _adoptStartResultCheckin(record, result) {
    record.nextCheckDueAt = safeIntOrNull(result?.next_check_due_ms)
    record.deadlineAt = safeIntOrNull(result?.deadline_at_ms)
    if (Number.isSafeInteger(result?.check_every_ms)) record.checkEveryMs = positiveIntOrNull(result.check_every_ms)
    if (Number.isSafeInteger(result?.expected_max_ms)) record.expectedMaxMs = positiveIntOrNull(result.expected_max_ms)
    if (result?.progress_contract !== undefined) {
      record.progressContract = this._contractFromWire(result.progress_contract)
    }
  }

  /**
   * `write_stdin`: answer a prompt, or feed a job that reads standard input.
   *
   * ConPTY-only: a pipe-mode job (the default) is spawned with its stdin write end closed, so the
   * sidecar refuses the call with `ERR_INVALID_STATE` and a detail naming the mode.
   * @param {string} jobId - registry-issued job id.
   * @param {string|Uint8Array} data - text or raw bytes; encoded as base64 on the wire.
   * @param {{ expectedFencingToken?: number }} [options] - CAS token, when the caller holds one.
   * @returns {Promise<{ bytesWritten: number, state: string, fencingToken: number }>} the write outcome.
   */
  async writeStdin(jobId, data, options = {}) {
    const record = this._expectSpawned(jobId, 'write_stdin')
    const bytes = typeof data === 'string' ? Buffer.from(data, 'utf8') : Buffer.from(data ?? [])
    if (bytes.length === 0) throw new Error('write_stdin: data must be a non-empty string or byte array')
    const params = { job_id: record.sidecarId, data_b64: bytes.toString('base64') }
    if (options.expectedFencingToken !== undefined) params.expected_fencing_token = options.expectedFencingToken
    const result = await this._requireClient('write_stdin').writeStdin(params)
    if (Number.isSafeInteger(result?.fencing_token)) record.fencingToken = result.fencing_token
    this._applyWireState(record, result?.state)
    return { bytesWritten: result?.bytes_written, state: result?.state, fencingToken: result?.fencing_token }
  }

  /**
   * `apply_watchdog_verdict`: act on one verdict under fencing CAS.
   *
   * A verdict carries the token the caller believes it owns; the sidecar refuses
   * the call with `ERR_STALE_FENCING_TOKEN` when that belief is wrong. A caller
   * that supplies its own `expectedFencingToken` gets that refusal back unchanged
   * so it can re-read the state and decide again; a verdict built from the mirror's
   * own token is retried with the token carried by the refusal (see
   * {@link _applyVerdict}), because nothing was written and the decision is the same.
   * @param {string} jobId - registry-issued job id.
   * @param {{ expectedFencingToken?: number, verdict: string, extendMs?: number,
   *   promptExcerpt?: string, reason?: string }} options - verdict and its parameters.
   * @returns {Promise<{ verdict: string, state: string, fencingToken: number, leaseExpiresAtMs?: number,
   *   stopped: boolean, failureClass?: string }>} the applied outcome.
   */
  async applyWatchdogVerdict(jobId, options = {}) {
    const record = this._expectSpawned(jobId, 'apply_watchdog_verdict')
    assertWatchdogVerdict(options.verdict)
    const params = {
      job_id: record.sidecarId,
      expected_fencing_token: options.expectedFencingToken ?? record.fencingToken,
      verdict: options.verdict,
      reason: options.reason ?? `adapter verdict ${options.verdict}`,
    }
    if (options.extendMs !== undefined) params.extend_ms = options.extendMs
    if (options.promptExcerpt !== undefined) params.prompt_excerpt = options.promptExcerpt
    return await this._applyVerdict(record, params, { retryOnStale: options.expectedFencingToken === undefined })
  }

  /**
   * Run the reviewer for one job on demand, and apply what it returns.
   *
   * The same path the escalation event uses, exposed so a host can review on its
   * own cadence without waiting for the sidecar to escalate first.
   * @param {string} jobId - registry-issued job id.
   * @returns {Promise<{ verdict: string|undefined, applied: boolean }>} what the reviewer said.
   */
  async reviewWatchdog(jobId) {
    const record = this._expect(jobId)
    const verdict = await this._reviewerVerdict(record, {})
    if (verdict === undefined) return { verdict: undefined, applied: false }
    if (record.sidecarId === null) return { verdict, applied: false }
    await this._applyVerdict(record, {
      job_id: record.sidecarId,
      expected_fencing_token: record.fencingToken,
      verdict,
      reason: 'watchdog reviewer',
    })
    return { verdict, applied: true }
  }

  /**
   * Ask the reviewer about one record.
   * @param {JobRecord} record - job under review.
   * @param {Record<string, any>} payload - decoded watchdog event payload.
   * @returns {Promise<string|undefined>} the verdict, or undefined for no opinion.
   */
  async _reviewerVerdict(record, payload) {
    const reviewer = this.watchdogReviewer
    if (typeof reviewer !== 'function') return undefined
    const context = {
      jobId: record.id,
      // The escalation carries the sample that triggered it; that is the one the
      // reviewer has to reason about, not a later probe of a job that may have moved.
      health: payload?.health ?? record.health ?? null,
      tail: typeof payload?.tail_excerpt === 'string' ? payload.tail_excerpt : this._tail(record),
    }
    const verdict = await reviewer(context)
    if (verdict === undefined || verdict === null) return undefined
    return assertWatchdogVerdict(verdict)
  }

  /**
   * Send one verdict and adopt the sidecar's answer.
   *
   * A verdict refused with `ERR_STALE_FENCING_TOKEN` wrote nothing, so sending the same verdict
   * again with the token carried by the refusal is the same decision, not a second one: the mirror
   * lost the CAS only because the daemon's probe loop bumped the token after our last drain (the
   * health drain now adopts `query_health.fencing_token`, but a bump can still land in between).
   * Recovery matches `_setCheckin` / `_renew`, up to {@link CHECKIN_ATTEMPTS} attempts.
   * @param {JobRecord} record - target job.
   * @param {Record<string, any>} params - complete `apply_watchdog_verdict` request.
   * @param {{ retryOnStale?: boolean }} [options] - `false` keeps the refusal for a caller that
   *   supplied its own token: it asked to act under that token, and a silent retry would decide
   *   under another one.
   * @returns {Promise<Record<string, any>>} the applied outcome.
   */
  async _applyVerdict(record, params, options = {}) {
    const retryOnStale = options.retryOnStale !== false
    const client = this._requireClient('apply_watchdog_verdict')
    const attempts = retryOnStale ? CHECKIN_ATTEMPTS : 1
    for (let attempt = 1; attempt <= attempts; attempt += 1) {
      try {
        const result = await client.applyWatchdogVerdict(
          attempt === 1 ? params : { ...params, expected_fencing_token: record.fencingToken },
        )
        if (Number.isSafeInteger(result?.fencing_token)) record.fencingToken = result.fencing_token
        if (Number.isSafeInteger(result?.lease_expires_at_ms)) record.leaseExpiresAtMs = result.lease_expires_at_ms
        if (typeof result?.failure_class === 'string') record.failureClass = result.failure_class
        this._applyWireState(record, result?.state)
        const out = {
          verdict: result?.verdict,
          state: result?.state,
          fencingToken: result?.fencing_token,
          stopped: result?.stopped === true,
        }
        if (Number.isSafeInteger(result?.lease_expires_at_ms)) out.leaseExpiresAtMs = result.lease_expires_at_ms
        if (typeof result?.failure_class === 'string') out.failureClass = result.failure_class
        return out
      } catch (failure) {
        if (!retryOnStale || !isStaleFencingToken(failure)) throw failure
        const data = failure.data
        const current = data?.current_fencing_token
        if (Number.isSafeInteger(current) && current > 0) {
          record.fencingToken = Math.max(record.fencingToken, current)
        }
        // The row already settled: the verdict has nothing left to act on.
        if (typeof data?.state === 'string' && TERMINAL_SIDECAR.has(data.state)) throw failure
        if (!Number.isSafeInteger(current) || current <= 0) throw failure
        if (this._closed || isTerminalStatus(record.status)) throw failure
        if (attempt === attempts) {
          this._log(`sidecar jobs: apply_watchdog_verdict for ${record.id} kept losing the CAS after ${attempt} attempts`)
          throw failure
        }
        this._log(`sidecar jobs: apply_watchdog_verdict for ${record.id} lost the CAS; retrying with the current fencing token`)
      }
    }
    /* c8 ignore next */
    throw new Error(`apply_watchdog_verdict for ${record.id} exhausted its attempts`)
  }

  /**
   * The last bytes of one job's log, for a reviewer that needs to see the reason.
   * @param {JobRecord} record - job to excerpt.
   * @param {number} [limitBytes] - excerpt budget in UTF-8 bytes.
   * @returns {string} the tail text.
   */
  _tail(record, limitBytes = 2048) {
    const from = Math.max(record.ring.earliest, record.ring.total - limitBytes)
    return record.ring.readFrom(from).chunks.map(chunk => chunk.text).join('')
  }

  /** Enqueue one mutation on the ordered outbox. */
  _enqueue(task) {
    const run = this._outbox.then(task).catch((failure) => {
      this._log(`sidecar jobs: queued operation failed: ${this._describe(failure)}`)
    })
    this._outbox = run
    return run
  }

  /**
   * Enqueue one operation on the ordered outbox and surface its result or failure to the caller.
   *
   * Unlike {@link _enqueue}, a rejection is not swallowed: the caller of
   * `watch`/`unwatch` needs the wire refusal, while the outbox chain itself
   * always settles so later mutations still run.
   * @param {() => Promise<any>} task - queued operation.
   * @returns {Promise<any>} the operation result.
   */
  _enqueueResult(task) {
    const run = this._outbox.then(task)
    this._outbox = run.then(() => undefined, () => undefined)
    return run
  }

  /** Ensure a client exists, naming the method that needed it. */
  _requireClient(method) {
    if (this._client === null) {
      throw new JobError(
        `sidecar jobs: no transport is configured, so ${method} cannot be served`,
        'JOB_CONTROLLER_UNAVAILABLE',
      )
    }
    return this._client
  }

  /**
   * Resolve a spec owner to a live agent, mirroring the seam's ownership rule.
   * @param {string} session - owning session id.
   * @returns {string|undefined} the session id, or undefined for unowned work.
   */
  _resolveOwner(session) {
    if (session === undefined) return undefined
    const agents = this.ctx.get?.('agents')
    if (agents === undefined) {
      throw new JobError(
        'background job ownership requires the agent registry (load @deepseek-ai/dsh-agent)',
        'JOB_OWNER_REGISTRY_UNAVAILABLE',
      )
    }
    const owner = agents.get?.(session)
    if (owner === undefined) {
      throw new JobError(`session "${session}" has no live agent (background job owner must be live)`, 'JOB_OWNER_NOT_LIVE')
    }
    return session
  }

  /** Refuse work no attached controller could collect or stop. */
  _assertController(owner) {
    if (this._controllers.size === 0) {
      throw new JobError(
        'background jobs unavailable: no sidecar job controller is attached (call attachController first)',
        'JOB_CONTROLLER_UNAVAILABLE',
      )
    }
  }

  /** Enforce the per-owner active ceiling when one is configured. */
  _assertCapacity(owner) {
    const limit = this._config.maxConcurrentJobs
    if (!Number.isSafeInteger(limit) || limit <= 0) return
    let active = 0
    for (const record of this._store.values()) {
      if (record.owner === owner && !isTerminalStatus(record.status)) active += 1
    }
    if (active >= limit) {
      throw new JobError(
        `background job limit reached for this owner (limit: ${limit}); stop an unneeded job and wait for it to settle, then retry`,
        'JOB_LIMIT_REACHED',
      )
    }
  }

  /** Resolve one record and enforce the owner fence. */
  _expect(id, caller) {
    const record = this._store.get(id)
    if (record === undefined) throw new JobError(`unknown job ${id}`, 'JOB_NOT_FOUND')
    if (record.owner !== undefined && record.owner !== caller) {
      throw new JobError(`job ${record.id} belongs to another session`, 'JOB_FOREIGN_SESSION')
    }
    return record
  }

  /**
   * Resolve one record that already reached the sidecar.
   *
   * A job registers locally before `start_job` answers, so the wire id can still
   * be missing; a wire call then has no target and reports the controller as
   * unavailable rather than inventing an id.
   * @param {string} id - registry-issued job id.
   * @param {string} method - wire method the caller wants to use, for the message.
   * @returns {JobRecord} the record.
   */
  _expectSpawned(id, method, caller) {
    const record = this._expect(id, caller)
    if (record.sidecarId === null) {
      throw new JobError(
        `sidecar jobs: ${method} needs a job the sidecar has accepted; ${record.id} is still registering`,
        'JOB_CONTROLLER_UNAVAILABLE',
      )
    }
    return record
  }

  /** Project a fresh, immutable view. */
  _view(record) {
    const view = {
      id: record.id,
      kind: record.kind,
      label: record.label,
      status: record.status,
      startedAt: record.startedAt,
      output: { total: record.ring.total, earliest: record.ring.earliest },
    }
    if (record.owner !== undefined) view.owner = record.owner
    if (record.outputLimitBytes !== undefined) view.outputLimitBytes = record.outputLimitBytes
    if (record.progress !== undefined) view.progress = record.progress
    if (record.detail !== undefined) view.detail = record.detail
    if (record.exitCode !== undefined) view.exitCode = record.exitCode
    if (record.finishedAt !== undefined) view.finishedAt = record.finishedAt
    if (record.quarantined) view.quarantined = true
    if (record.logPath !== undefined) view.logPath = record.logPath
    view.checkEveryMs = record.checkEveryMs
    view.expectedMaxMs = record.expectedMaxMs
    view.nextCheckDueAt = record.nextCheckDueAt
    view.deadlineAt = record.deadlineAt
    view.progressContract = record.progressContract === null
      ? null
      : { files: [...record.progressContract.files], log_patterns: [...record.progressContract.log_patterns] }
    return view
  }

  /** Deliver one event to every matching subscriber, contained. */
  _emit(event, owner) {
    for (const { filter, listener } of [...this._subscribers]) {
      if (!this._matches(filter, owner)) continue
      try {
        listener(event)
      } catch (failure) {
        this._log(`sidecar jobs: event listener threw: ${this._describe(failure)}`)
      }
    }
  }

  /** Whether one subscription filter hears an event owned by `owner`. */
  _matches(filter, owner) {
    if (filter === null || typeof filter !== 'object') return false
    if (filter.owners === 'all' || filter.owners === 'scope') return true
    if ('owner' in filter) return filter.owner === owner || owner === undefined
    return false
  }

  /** Append the durable `job/registered` or `job/settled` session event, when an owner session exists. */
  _recordSessionEvent(record, settled) {
    if (record.owner === undefined) return
    const agents = this.ctx.get?.('agents')
    const session = agents?.get?.(record.owner)?.session
    if (session === undefined || typeof session.append !== 'function') return
    const data = {
      jobId: record.id,
      owner: record.owner,
      kind: record.kind,
      label: record.label,
      startedAt: record.startedAt,
    }
    if (record.toolCall !== undefined) data.toolCall = record.toolCall
    try {
      if (!settled) {
        session.append('job/registered', data)
        return
      }
      session.append('job/settled', {
        ...data,
        finishedAt: record.finishedAt,
        status: record.status,
        cause: record.settleCause ?? 'producer',
        producerReported: true,
        ...(record.detail === undefined ? {} : { detail: record.detail }),
      })
    } catch (failure) {
      this._log(`sidecar jobs: failed to record lifecycle for ${record.id}: ${this._describe(failure)}`)
    }
  }

  /**
   * Adopt a wire state, settling the record only when the wire state is terminal.
   *
   * A projection may only move a record forward. Two regressions are refused:
   * - a settled record keeps the state it settled with, because `read_output`, `list_jobs` and
   *   `query_health` can still be in flight when the settle lands and a late answer must not
   *   rewrite the evidence (`settledAt`, `detail`, the terminal seam status);
   * - a record already `stopping`/`uncertain` (a stop owns it) is not moved back to a running
   *   wire state by a sample taken before the signal.
   * @param {JobRecord} record - record to update.
   * @param {string} state - one {@link SIDECAR_JOB_STATE} value.
   * @param {number} [exitCode] - exit code carried by the same projection.
   * @returns {void}
   */
  _applyWireState(record, state, exitCode) {
    if (typeof state !== 'string') return
    if (isTerminalStatus(record.status)) return
    if (RUNNING_SIDECAR.has(state) && (record.wireState === SIDECAR_JOB_STATE.STOPPING || record.wireState === SIDECAR_JOB_STATE.UNCERTAIN)) {
      return
    }
    record.wireState = state
    if (typeof exitCode === 'number') record.exitCode = exitCode
    // `uncertain` is non-terminal (contract §6): the row is quarantined while the detached
    // disposer keeps gating the tree, and the sidecar settles it later. The mirror keeps
    // draining and any `wait()` keeps waiting, so the real outcome still lands.
    record.quarantined = state === SIDECAR_JOB_STATE.UNCERTAIN
    const status = seamStatusFor(state)
    if (!isTerminalStatus(status)) {
      if (!isTerminalStatus(record.status)) record.status = status
      return
    }
    const detail = record.failureClass ?? record.killReason ?? (record.exitCode === undefined ? undefined : `exit code: ${record.exitCode}`)
    this._settle(record, status, detail, record.settleCause ?? 'producer')
  }

  /** Record the first terminal outcome, release waiters, then announce it. */
  _settle(record, status, detail, cause) {
    if (isTerminalStatus(record.status)) return
    record.status = status
    record.finishedAt = Date.now()
    record.settleCause = cause
    if (status === 'killed' && record.killReason !== undefined) {
      record.detail = detail === undefined ? record.killReason : `${detail}; ${record.killReason}`
    } else if (detail !== undefined) {
      record.detail = detail
    }
    record.progress = undefined
    record.quarantined = false
    this._pendingNotices.delete(record.id)
    record.checkEveryMs = null
    record.expectedMaxMs = null
    record.nextCheckDueAt = null
    record.deadlineAt = null
    record.ring.trim(Math.max(this._config.settledRetainBytes, record.ring.total - record.modelCursor))
    const waiters = [...record.waiters]
    record.waiters.clear()
    for (const release of waiters) release()
    this._recordSessionEvent(record, true)
    this._emit({ type: 'settled', job: this._view(record), cause, awaited: waiters.length > 0 }, record.owner)
    this._emit({ type: 'output', id: record.id, ...(record.owner === undefined ? {} : { owner: record.owner }), total: record.ring.total }, record.owner)
    this._evictSettledRecords()
  }

  /**
   * Drop the oldest settled records once the mirror exceeds `maxRecords`.
   *
   * A settled record trims its ring (`settledRetainBytes`), but the record object with its pending
   * notices and waiters was only released by `remove()`, so a long session grew the mirror without
   * bound. Live work is never evicted: only terminal records are dropped, oldest insertion first,
   * and `0` disables the ceiling. An evicted id reads as `unknown job` to `get`/`read`, exactly like
   * a `remove()`d one.
   * @returns {void}
   */
  _evictSettledRecords() {
    const limit = this._config.maxRecords
    if (!Number.isSafeInteger(limit) || limit <= 0) return
    if (this._store.size <= limit) return
    for (const record of [...this._store.values()]) {
      if (this._store.size <= limit) return
      if (!isTerminalStatus(record.status)) continue
      this._pendingNotices.delete(record.id)
      record.waiters.clear()
      this._store.delete(record.id)
      if (record.sidecarId !== null) this._bySidecarId.delete(record.sidecarId)
    }
  }

  /** Start the mirror pump when live work or an event consumer exists. */
  _ensurePump() {
    if (this._pumping || this._closed) return
    this._pumping = true
    void this._pumpLoop()
  }

  /** Whether a controller or seam subscriber is attached to receive registry events. */
  _hasEventConsumer() {
    return this._controllers.size > 0 || this._subscribers.length > 0
  }

  /**
   * Drain every live job and replay registry events, then sleep for one poll interval.
   *
   * The pump stays alive while an event consumer (controller or seam subscriber)
   * is attached, even with zero locally non-terminal jobs, so watchdog, check-in,
   * settle and reconcile events keep being relayed. It exits only when closed, or
   * when there is neither live work nor an event consumer.
   */
  async _pumpLoop() {
    while (!this._closed) {
      const live = [...this._store.values()].filter(record => record.sidecarId !== null && !isTerminalStatus(record.status))
      if (live.length === 0 && !this._hasEventConsumer()) {
        this._pumping = false
        return
      }
      // One listing per owner bucket per tick tells the pump which logs actually advanced, so a
      // quiet job costs a `list_jobs` row instead of a `read_output` round trip. A failed listing
      // yields `null` and every live job is read, which is the pre-existing behaviour.
      const rows = await this._wireRowsBySidecar()
      for (const record of live) {
        try {
          await this._drain(record, rows === null ? undefined : rows.get(record.sidecarId))
          this._drainFailures = 0
        } catch (failure) {
          this._drainFailures += 1
          this._log(`sidecar jobs: drain of ${record.id} failed (#${this._drainFailures}): ${this._describe(failure)}`)
        }
      }
      // Escalations and nudges are registry events, not responses, so the pump is
      // also the relay: one replay per tick keeps a live job's push surface as
      // fresh as its output mirror, and keeps an attached consumer informed
      // about settles and reconciles with zero live jobs in the mirror.
      try {
        await this._replayEvents()
      } catch (failure) {
        this._log(`sidecar jobs: event replay failed: ${this._describe(failure)}`)
      }
      // A transport outage must not freeze the mirror: back off, then keep draining.
      const interval = this._config.pollMs * (this._drainFailures === 0 ? 1 : 2 ** Math.min(this._drainFailures, 5))
      await new Promise(resolve => {
        const timer = setTimeout(resolve, interval)
        timer.unref?.()
      })
    }
    this._pumping = false
  }

  /**
   * `sidecarId -> list_jobs row` for every job of every owner bucket, or `null` when the listing
   * failed.
   *
   * Owner-scoped on purpose: `list_jobs` is a session view, so one call per distinct owner is the
   * only correct form while the mirror serves several sessions. The whole row is kept (not just
   * `output_bytes_written`) because its `state` is what tells the pump whether a settlement is
   * waiting: a job whose last write was its final line produces no new bytes before it exits, and a
   * log-driven decision alone would skip the one `read_output` that carries `exit_code`.
   * @returns {Promise<Map<string, any>|null>} the projections keyed by sidecar id.
   */
  async _wireRowsBySidecar() {
    if (this._client === null) return null
    const owners = new Set()
    for (const record of this._store.values()) {
      if (record.sidecarId === null || isTerminalStatus(record.status)) continue
      owners.add(record.owner)
    }
    if (owners.size === 0) return new Map()
    const rows = new Map()
    try {
      for (const owner of owners) {
        const page = await this._requireClient('list_jobs').listJobs(owner)
        for (const row of page?.jobs ?? []) {
          if (typeof row?.job_id === 'string') rows.set(row.job_id, row)
        }
      }
    } catch (failure) {
      this._log(`sidecar jobs: listing for the pump failed, reading every live job: ${this._describe(failure)}`)
      return null
    }
    return rows
  }

  /** Append the bytes the sidecar wrote since the cursor, adopting its state and offsets. */
  async _readNewOutput(record, client) {
    const read = await client.readOutput({
      job_id: record.sidecarId,
      offset_bytes: record.readCursor,
      max_bytes: this._config.drainBytes,
      ...(record.owner === undefined ? {} : { session_id: record.owner }),
    })
    // A read that starts past the mirrored total means the sidecar rotated or trimmed
    // bytes we never saw; the next chunk carries a gap marker instead of a silent splice.
    if (read.offset_bytes > record.ring.total || read.truncated === true) record.gapPending = true
    if (typeof read.data_b64 === 'string' && read.data_b64.length > 0) {
      const text = record.decoder.decode(Buffer.from(read.data_b64, 'base64'), { stream: true })
      if (text.length > 0) {
        const appended = record.ring.append(text, {
          cap: this._config.retainBytes,
          ...(record.gapPending ? { gapBefore: true } : {}),
        })
        record.gapPending = false
        if (appended) this._emit({ type: 'output', id: record.id, ...(record.owner === undefined ? {} : { owner: record.owner }), total: record.ring.total }, record.owner)
      }
    }
    if (Number.isSafeInteger(read.next_offset)) record.readCursor = read.next_offset
    this._applyWireState(record, read.state, read.exit_code)
  }

  /** Pull new log bytes and refresh one job's health and state. */
  async _drain(record, row) {
    const client = this._requireClient('read_output')
    // A row is `undefined` when there was no listing this tick or the job was absent from it; that
    // keeps the old read-every-tick behaviour. A row whose state moved away from the mirrored one
    // is read even when the log did not grow: the final `read_output` is what carries `exit_code`
    // for the settlement, so a job that exits silently would otherwise settle with no exit code.
    const bytesMoved = row === undefined
      || !Number.isSafeInteger(row.output_bytes_written)
      || row.output_bytes_written > record.readCursor
    const stateMoved = row !== undefined && typeof row.state === 'string' && row.state !== record.wireState
    const readHappened = bytesMoved || stateMoved || record.gapPending
    if (readHappened) {
      await this._readNewOutput(record, client)
    } else if (Number.isSafeInteger(row.exit_code)) {
      // The log held still, so nothing was read; the projection still carries the settled code.
      record.exitCode = row.exit_code
    }
    const health = await client.queryHealth(record.sidecarId)
    this._adoptHealthToken(record, health)
    if (health?.health !== null && typeof health?.health === 'object') {
      record.health = health.health
      const active = health.health.active_processes
      record.progress = Number.isInteger(active) ? `${active} process${active === 1 ? '' : 'es'}` : record.progress
      // `read_output.state` is the row projection and outranks the health sample: the sample is a
      // separate, older record that can still name the state before a transition. It is only
      // consulted when this tick did not read the row at all.
      if (!readHappened) this._applyWireState(record, health.health.state)
    }
    // A row that just settled has no lease to extend; renewing it would only earn an
    // `ERR_STALE_FENCING_TOKEN` or `ERR_INVALID_STATE` for a job that is already done.
    if (!isTerminalStatus(record.status) && this._leaseExpired(record)) await this._renew(record)
  }

  /** Whether the recorded lease is past half its lifetime. */
  _leaseExpired(record) {
    const leaseMs = this._config.leaseMs
    if (!Number.isSafeInteger(leaseMs) || leaseMs <= 0) return false
    return record.leaseExpiresAtMs - Date.now() < leaseMs / 2
  }

  /**
   * Extend one lease under fencing CAS.
   *
   * The daemon's probe loop auto-renews the lease and bumps `fencing_token` on every
   * window, so a renewal from this mirror can race the daemon and be refused with
   * `ERR_STALE_FENCING_TOKEN`. Contract §2 prescribes the recovery: the error carries
   * `{ current_fencing_token, state }` and the caller retries with that value. A stale
   * renewal is never proof the job died (the old code settled a healthy job `failed`
   * as `lease lost`); a terminal state needs no renewal at all because the next drain
   * reads it and settles the record from `read_output`.
   * @param {JobRecord} record - live job whose lease is past half its lifetime.
   * @returns {Promise<void>} resolves once the lease is extended or the failure was contained.
   */
  async _renew(record) {
    const client = this._requireClient('renew_lease')
    for (let attempt = 1; attempt <= RENEW_ATTEMPTS; attempt += 1) {
      try {
        const renewed = await client.renewLease({
          job_id: record.sidecarId,
          expected_fencing_token: record.fencingToken,
          lease_ms: this._config.leaseMs,
        })
        if (Number.isSafeInteger(renewed?.fencing_token)) {
          record.fencingToken = Math.max(record.fencingToken, renewed.fencing_token)
        }
        if (Number.isSafeInteger(renewed?.lease_expires_at_ms)) {
          record.leaseExpiresAtMs = renewed.lease_expires_at_ms
        }
        return
      } catch (failure) {
        if (!(failure instanceof SidecarRpcError) || !isStaleFencingToken(failure)) {
          this._log(`sidecar jobs: renew_lease for ${record.id} failed: ${this._describe(failure)}`)
          return
        }
        const data = failure.data
        const current = data?.current_fencing_token
        if (Number.isSafeInteger(current) && current > 0) {
          record.fencingToken = Math.max(record.fencingToken, current)
        }
        // The row already settled: the next drain picks the terminal state up cleanly.
        if (typeof data?.state === 'string' && TERMINAL_SIDECAR.has(data.state)) return
        if (!Number.isSafeInteger(current) || current <= 0) {
          this._log(`sidecar jobs: renew_lease for ${record.id} lost the CAS without a current token: ${this._describe(failure)}`)
          return
        }
        if (this._closed || isTerminalStatus(record.status)) return
        if (attempt === RENEW_ATTEMPTS) {
          this._log(`sidecar jobs: renew_lease for ${record.id} kept losing the CAS after ${attempt} attempts`)
          return
        }
        this._log(`sidecar jobs: renew_lease for ${record.id} lost the CAS; retrying with the current fencing token`)
      }
    }
  }

  /** Replay registry events after the highest applied sequence. */
  async _replayEvents() {
    if (this._client === null) return
    const client = this._requireClient('attach_events')
    const replay = await client.attachEvents(this._eventSeq)
    const events = Array.isArray(replay?.events) ? replay.events : []
    if (replay?.truncated === true) {
      this._warnRetentionGap(replay, events)
      // A truncated page with nothing to apply still advances past the pruned
      // window, so the pump never re-requests the same gap forever.
      if (events.length === 0 && Number.isSafeInteger(replay.latest_seq) && replay.latest_seq > this._eventSeq) {
        this._eventSeq = replay.latest_seq
      }
    } else {
      this._retentionGapKey = null
    }
    this._noticeBatchDepth += 1
    try {
      for (const event of events) this._applyEvent(event)
    } finally {
      this._noticeBatchDepth -= 1
      if (this._noticeBatchDepth === 0) this._flushCheckinNotices()
    }
  }

  /**
   * Log one warning for a truncated replay page, naming the pruned range.
   *
   * `truncated: true` means at least one event after the adapter cursor was
   * pruned; the returned page is still applied and the cursor advances to its
   * highest seq. A repeated report of the same retained window is logged once.
   * @param {{ earliest_seq?: number, latest_seq?: number }} replay - the `attach_events` result.
   * @param {any[]} events - events in the returned page.
   * @returns {void}
   */
  _warnRetentionGap(replay, events) {
    const firstEventSeq = Number.isSafeInteger(events[0]?.seq) ? events[0].seq : undefined
    const earliest = Number.isSafeInteger(replay.earliest_seq) ? replay.earliest_seq : firstEventSeq
    const latest = Number.isSafeInteger(replay.latest_seq) ? replay.latest_seq : undefined
    const key = `${earliest ?? ''}:${latest ?? ''}:${firstEventSeq ?? ''}`
    if (this._retentionGapKey === key) return
    this._retentionGapKey = key
    const skippedFrom = this._eventSeq + 1
    const skippedTo = earliest === undefined ? latest : earliest - 1
    const range = skippedTo !== undefined && skippedTo >= skippedFrom
      ? `skipped seq ${skippedFrom}..${skippedTo}`
      : `skipped events after seq ${this._eventSeq}`
    const resume = earliest === undefined
      ? 'continuing from the returned events'
      : `continuing from seq ${earliest}`
    this._log(`sidecar jobs: attach_events truncated: ${range}; ${resume}`)
  }

  /**
   * Apply one replayed registry event to the mirror and to the seam's subscribers.
   *
   * The three watchdog-facing kinds are the only push surface protocol v1 has, so
   * they are relayed verbatim plus a job projection; `settled` and `reconciled`
   * both run the settle path from their payload's terminal `state`/`exit_code`/
   * `failure_class`, with the pre-wave-5 fallback when those are absent. An
   * event whose job left the mirror is dropped rather than re-registered: the
   * mirror is the seam's truth, not the wire's.
   * @param {{ seq?: number, job_id?: string, ts_ms?: number, fencing_token?: number, kind?: string, payload_json?: string }} event - one replayed event.
   * @returns {void}
   */
  _applyEvent(event) {
    this._noticeBatchDepth += 1
    try {
      this._applyOneEvent(event)
    } finally {
      this._noticeBatchDepth -= 1
      if (this._noticeBatchDepth === 0) this._flushCheckinNotices()
    }
  }

  /**
   * Apply one event to the mirror and queue any model notice it produces.
   * @param {{ seq?: number, job_id?: string, ts_ms?: number, fencing_token?: number, kind?: string, payload_json?: string }} event - one replayed event.
   * @returns {void}
   */
  _applyOneEvent(event) {
    // The wire promises "after since_seq", but a replay that repeats is only
    // cheap if it is also skipped here: relaying one escalation twice would call
    // the reviewer twice for one stall.
    if (Number.isSafeInteger(event?.seq)) {
      if (event.seq <= this._eventSeq) return
      this._eventSeq = event.seq
    }
    const record = this._bySidecarId.get(event?.job_id)
    if (record === undefined) return
    const payload = parseEventPayload(event.payload_json)
    // `RegistryEvent.fencing_token` is the token at emission time; only some payloads
    // repeat it and `auto_renewed` (the daemon's lease heartbeat) never does. Fencing
    // tokens only increase, and a replayed event can arrive after an RPC reply that
    // already saw a newer token, so the mirror adopts the highest token observed.
    const eventToken = Number.isSafeInteger(event?.fencing_token) ? event.fencing_token : 0
    const payloadToken = Number.isSafeInteger(payload.fencing_token) ? payload.fencing_token : 0
    const observedToken = Math.max(eventToken, payloadToken)
    if (observedToken > record.fencingToken) record.fencingToken = observedToken
    if (event.kind === 'settled') {
      this._applySettleEvent(record, payload, record.status === 'stopping' ? 'killed' : 'completed')
      return
    }
    if (event.kind === 'reconciled') {
      const previous = typeof payload.previous_state === 'string' ? payload.previous_state : undefined
      const legacyStatus = previous === SIDECAR_JOB_STATE.STOPPING || previous === SIDECAR_JOB_STATE.UNCERTAIN
        ? 'killed'
        : 'failed'
      this._applySettleEvent(record, payload, legacyStatus)
      return
    }
    if (isTerminalStatus(record.status)) return
    if (isCheckinEventKind(event.kind)) {
      this._applyCheckinEvent(record, event.kind, event.payload_json)
      return
    }
    if (!isWatchdogEventKind(event.kind)) return
    if (event.kind === 'input_required') {
      this._applyWireState(record, SIDECAR_JOB_STATE.INPUT_REQUIRED)
      this._emit({
        type: 'input_required',
        job: this._view(record),
        fencingToken: record.fencingToken,
        promptExcerpt: payload.prompt_excerpt,
        reason: payload.reason,
      }, record.owner)
      return
    }
    if (event.kind === 'foreground_nudge') {
      this._emit({
        type: 'foreground_nudge',
        job: this._view(record),
        fencingToken: record.fencingToken,
        reason: payload.reason,
      }, record.owner)
      return
    }
    const escalationTail = typeof payload.tail_excerpt === 'string' ? payload.tail_excerpt : this._tail(record)
    this._emit({
      type: 'watchdog_escalation',
      job: this._view(record),
      fencingToken: record.fencingToken,
      reason: payload.reason,
      health: payload.health ?? record.health,
      tailExcerpt: escalationTail,
    }, record.owner)
    if (payload.reason === SUSPECTED_SPIN_REASON) {
      this._queueCheckinNotice(record, {
        kind: 'suspected_spin',
        state: typeof payload.state === 'string' ? payload.state : record.wireState,
        health: payload.health ?? record.health,
        tailExcerpt: escalationTail,
        progressContract: record.progressContract,
      })
    }
    this._enqueue(async () => this._reviewEscalation(record, payload))
  }

  /**
   * Project one settle-kind event (`settled` or `reconciled`) onto the mirror.
   *
   * The payload's terminal `state` maps through the same wire->seam table a drain
   * uses; `exit_code` is adopted when numeric and the detail comes from
   * `failure_class` (else `detail` / `notes`). A payload with no known state
   * (an older daemon, or a legacy `reconciled` row) keeps the pre-wave-5
   * derivation passed as `legacyStatus`. An already terminal record is never
   * regressed, and the record settles through the normal path (timers/notices
   * cleared, `settled` seam event emitted).
   * @param {JobRecord} record - job the event belongs to.
   * @param {Record<string, any>} payload - decoded `payload_json`.
   * @param {string} legacyStatus - seam status used when `payload.state` is absent or unknown.
   * @returns {void}
   */
  _applySettleEvent(record, payload, legacyStatus) {
    if (isTerminalStatus(record.status)) return
    const wireState = typeof payload.state === 'string' && TERMINAL_SIDECAR.has(payload.state)
      ? payload.state
      : undefined
    const status = wireState === undefined ? legacyStatus : seamStatusFor(wireState)
    const detail = firstNonEmptyString(payload.failure_class, payload.detail, payload.notes) ?? record.detail
    if (wireState !== undefined) {
      record.wireState = wireState
      if (typeof payload.exit_code === 'number' && Number.isFinite(payload.exit_code)) record.exitCode = payload.exit_code
      if (typeof payload.failure_class === 'string' && payload.failure_class.length > 0) record.failureClass = payload.failure_class
    }
    this._settle(record, status, detail, 'producer')
  }

  /**
   * Apply one check-in event to the mirror and queue its model notice.
   * @param {JobRecord} record - job the event belongs to.
   * @param {string} kind - one `checkin_due`/`checkin_deadline`/`startup_no_progress`/`no_output_hint`.
   * @param {unknown} payloadJson - raw `payload_json`.
   * @returns {void}
   */
  _applyCheckinEvent(record, kind, payloadJson) {
    const parsed = parseCheckinPayload(kind, payloadJson)
    if (parsed === null) return
    if (parsed.state !== undefined) this._applyWireState(record, parsed.state)
    if (isTerminalStatus(record.status)) return
    const baseState = parsed.state ?? record.wireState
    if (kind === 'checkin_due') {
      if (parsed.checkEveryMs !== undefined) record.checkEveryMs = positiveIntOrNull(parsed.checkEveryMs)
      if (parsed.nextCheckDueMs !== undefined) record.nextCheckDueAt = parsed.nextCheckDueMs
      record.deadlineAt = parsed.deadlineAtMs ?? null
      this._queueCheckinNotice(record, {
        kind,
        state: baseState,
        dueAtMs: parsed.dueAtMs,
        firedAtMs: parsed.firedAtMs,
        checkEveryMs: parsed.checkEveryMs ?? record.checkEveryMs ?? undefined,
        missedPeriods: parsed.missedPeriods,
        nextCheckDueMs: parsed.nextCheckDueMs ?? record.nextCheckDueAt ?? undefined,
        deadlineAtMs: parsed.deadlineAtMs ?? null,
        health: record.health,
      })
      return
    }
    if (kind === 'checkin_deadline') {
      if (parsed.expectedMaxMs !== undefined) record.expectedMaxMs = positiveIntOrNull(parsed.expectedMaxMs)
      record.deadlineAt = null
      this._queueCheckinNotice(record, {
        kind,
        state: baseState,
        deadlineAtMs: parsed.deadlineAtMs,
        firedAtMs: parsed.firedAtMs,
        expectedMaxMs: parsed.expectedMaxMs,
        checkEveryMs: parsed.checkEveryMs ?? record.checkEveryMs ?? undefined,
        health: record.health,
      })
      return
    }
    if (kind === 'startup_no_progress') {
      if (parsed.health !== undefined) record.health = parsed.health
      this._applyWireState(record, SIDECAR_JOB_STATE.SUSPECTED_STALL)
      if (isTerminalStatus(record.status)) return
      this._queueCheckinNotice(record, {
        kind,
        state: SIDECAR_JOB_STATE.SUSPECTED_STALL,
        startupGraceMs: parsed.startupGraceMs,
        elapsedMs: parsed.elapsedMs,
        health: parsed.health ?? record.health,
        tailExcerpt: parsed.tailExcerpt,
      })
      return
    }
    // no_output_hint: busy CPU/IO without output progress and no declared contract.
    if (parsed.health !== undefined) record.health = parsed.health
    this._queueCheckinNotice(record, {
      kind,
      state: parsed.health?.state ?? baseState,
      busyNoOutputWindows: parsed.busyNoOutputWindows,
      threshold: parsed.threshold,
      health: parsed.health ?? record.health,
      tailExcerpt: parsed.tailExcerpt,
    })
  }

  /**
   * Collect one notice while an event batch is being applied.
   *
   * Repeated `checkin_due` events for the same job coalesce into one notice
   * whose `missedPeriods` is the sum; every other kind keeps its own notice.
   * @param {JobRecord} record - live job.
   * @param {Record<string, any>} notice - notice descriptor.
   * @returns {void}
   */
  _queueCheckinNotice(record, notice) {
    if (isTerminalStatus(record.status) || !this._store.has(record.id)) return
    let pending = this._pendingNotices.get(record.id)
    if (pending === undefined) {
      pending = { record, notices: [] }
      this._pendingNotices.set(record.id, pending)
    }
    if (notice.kind === 'checkin_due') {
      const existing = pending.notices.find(entry => entry.kind === 'checkin_due')
      if (existing !== undefined) {
        existing.missedPeriods = (existing.missedPeriods ?? 1) + (notice.missedPeriods ?? 1)
        if (Number.isSafeInteger(notice.dueAtMs)) {
          existing.dueAtMs = Number.isSafeInteger(existing.dueAtMs) ? Math.min(existing.dueAtMs, notice.dueAtMs) : notice.dueAtMs
        }
        existing.firedAtMs = notice.firedAtMs ?? existing.firedAtMs
        existing.nextCheckDueMs = notice.nextCheckDueMs ?? existing.nextCheckDueMs
        existing.deadlineAtMs = notice.deadlineAtMs ?? existing.deadlineAtMs
        existing.checkEveryMs = notice.checkEveryMs ?? existing.checkEveryMs
        existing.state = notice.state ?? existing.state
        existing.health = notice.health ?? existing.health
        return
      }
    }
    pending.notices.push({ ...notice })
  }

  /**
   * Deliver every notice collected during the applied batch.
   *
   * Notices for a job that is terminal or removed in the mirror by flush time
   * are dropped: the completion notice from `tool-jobs` owns that job.
   * @returns {void}
   */
  _flushCheckinNotices() {
    if (this._pendingNotices.size === 0) return
    const batches = [...this._pendingNotices.values()]
    this._pendingNotices.clear()
    for (const { record, notices } of batches) {
      if (this._closed || isTerminalStatus(record.status) || !this._store.has(record.id)) continue
      for (const notice of notices) {
        if (isTerminalStatus(record.status) || !this._store.has(record.id)) break
        this._deliverCheckinNotice(record, notice)
      }
    }
  }

  /**
   * Deliver one check-in notice through the owner agent: `followup` on an idle
   * owner when delivery is `wakeup`, otherwise `inject`.
   *
   * `checkin_due` and `no_output_hint` share the per-owner
   * `maxCheckinWakes` idle-wake budget; once spent, or in `quiet` mode, the
   * notice is injected instead. A job whose owner agent is missing is logged
   * and dropped.
   * @param {JobRecord} record - job the notice belongs to.
   * @param {Record<string, any>} notice - notice descriptor.
   * @returns {void}
   */
  _deliverCheckinNotice(record, notice) {
    const owner = record.owner
    const agent = owner === undefined ? undefined : this.ctx.get?.('agents')?.get?.(owner)
    if (agent === undefined || agent === null) {
      this._log(`sidecar jobs: dropped ${notice.kind} notice for ${record.id}: no live agent for owner ${owner === undefined ? '(unowned)' : JSON.stringify(owner)}`)
      return
    }
    const health = notice.health ?? record.health ?? null
    const job = {
      id: record.id,
      kind: record.kind,
      label: record.label,
      state: notice.state ?? record.wireState ?? record.status,
    }
    let message
    try {
      message = createCheckinUserMessage({
        createUserMessage: this._config.createUserMessage,
        text: buildCheckinNoticeText({ job, notice, health }),
        summary: checkinNoticeSummary(notice.kind, job),
      })
    } catch (failure) {
      this._log(`sidecar jobs: failed to build ${notice.kind} notice for ${record.id}: ${this._describe(failure)}`)
      return
    }
    const wakeup = this._config.checkinDelivery === CHECKIN_DELIVERY.WAKEUP && agent.status === 'idle'
    const budgeted = notice.kind === 'checkin_due' || notice.kind === 'no_output_hint'
    if (wakeup && typeof agent.followup === 'function') {
      if (!budgeted) {
        try {
          agent.followup(message)
        } catch (failure) {
          this._log(`sidecar jobs: failed to wake owner for ${notice.kind} notice of ${record.id}: ${this._describe(failure)}`)
        }
        return
      }
      const spent = this._checkinWakes.get(owner) ?? 0
      if (spent < this._config.maxCheckinWakes) {
        this._checkinWakes.set(owner, spent + 1)
        try {
          agent.followup(message)
        } catch (failure) {
          this._log(`sidecar jobs: failed to wake owner for ${notice.kind} notice of ${record.id}: ${this._describe(failure)}`)
        }
        return
      }
    }
    if (typeof agent.inject !== 'function') {
      this._log(`sidecar jobs: dropped ${notice.kind} notice for ${record.id}: owner agent exposes neither followup nor inject`)
      return
    }
    try {
      agent.inject(message)
    } catch (failure) {
      this._log(`sidecar jobs: failed to inject ${notice.kind} notice for ${record.id}: ${this._describe(failure)}`)
    }
  }

  /**
   * Hand one escalation to the reviewer and apply the verdict it returns.
   *
   * The hook runs inside the ordered outbox, so a verdict cannot interleave with
   * a stop the caller issued at the same moment: whichever reaches the sidecar
   * first wins the fencing CAS and the other is refused. A throwing reviewer is
   * contained here; a watchdog that dies of its own exception would leave the
   * job running with nobody watching it.
   * @param {JobRecord} record - escalated job.
   * @param {Record<string, any>} payload - decoded escalation payload.
   * @returns {Promise<void>} resolves after the verdict was applied or skipped.
   */
  async _reviewEscalation(record, payload) {
    let verdict
    try {
      verdict = await this._reviewerVerdict(record, payload)
    } catch (failure) {
      this._log(`sidecar jobs: watchdog reviewer for ${record.id} failed: ${this._describe(failure)}`)
      return
    }
    if (verdict === undefined || record.sidecarId === null || isTerminalStatus(record.status)) return
    try {
      await this._applyVerdict(record, {
        job_id: record.sidecarId,
        expected_fencing_token: record.fencingToken,
        verdict,
        reason: 'watchdog reviewer',
      })
    } catch (failure) {
      this._log(`sidecar jobs: verdict ${verdict} for ${record.id} was refused: ${this._describe(failure)}`)
    }
  }

  /** Adopt one `list_jobs` projection into the mirror. */
  _applyListing(rows) {
    for (const row of rows) {
      const record = this._bySidecarId.get(row.job_id)
      if (record === undefined) continue
      if (typeof row.output_bytes_written === 'number' && row.output_bytes_written > record.readCursor) {
        this._ensurePump()
      }
      if (Number.isSafeInteger(row.fencing_token)) record.fencingToken = row.fencing_token
      if (Number.isSafeInteger(row.lease_expires_at_ms)) record.leaseExpiresAtMs = row.lease_expires_at_ms
      record.checkEveryMs = positiveIntOrNull(row.check_every_ms)
      record.expectedMaxMs = positiveIntOrNull(row.expected_max_ms)
      record.nextCheckDueAt = safeIntOrNull(row.next_check_due_ms)
      record.deadlineAt = safeIntOrNull(row.deadline_at_ms)
      record.progressContract = this._contractFromWire(row.progress_contract)
      this._applyWireState(record, row.state, row.exit_code)
    }
  }

  /** Describe one failure without leaking payloads. */
  _describe(failure) {
    if (failure instanceof SidecarRpcError) return `${failure.symbolicName} (${failure.message})`
    return failure instanceof Error ? failure.message : String(failure)
  }

  /** Stop timers, cancel live work, and await the outbox. */
  async _dispose() {
    if (this._closed) return
    this._closed = true
    const live = [...this._store.values()].filter(record => !isTerminalStatus(record.status))
    if (this._client !== null) {
      await this._enqueue(async () => {
        const client = this._requireClient('stop_job')
        for (const record of live) {
          if (record.sidecarId === null) continue
          try {
            await client.stopJob({ job_id: record.sidecarId, force_user_stop: true, reason: 'jobs service disposed' })
          } catch (failure) {
            this._log(`sidecar jobs: teardown stop for ${record.id} failed: ${this._describe(failure)}`)
          }
        }
      })
    }
    await this._outbox
    if (this._sidecar !== null && typeof this._sidecar.stop === 'function') {
      try {
        await this._sidecar.stop()
      } catch (failure) {
        this._log(`sidecar jobs: sidecar shutdown failed: ${this._describe(failure)}`)
      }
      this._sidecar = null
    }
    this._store.clear()
    this._subscribers = []
    this._controllers.clear()
    this._pendingNotices.clear()
    this._checkinWakes.clear()
  }
}

export default WinJobdRegistry
