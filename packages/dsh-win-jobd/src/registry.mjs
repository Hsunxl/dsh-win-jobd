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
import { assertWatchdogVerdict, isStaleFencingToken, isWatchdogEventKind, parseEventPayload } from './watchdog.mjs'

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
 * Project one wire state onto the seam's three-way lifecycle.
 *
 * `uncertain` is the detached-disposer state: the process tree may still be
 * dying, so the seam sees a terminal `failed` whose detail names the reason.
 * @param {string} state - one {@link SIDECAR_JOB_STATE} value.
 * @returns {'running'|'stopping'|'completed'|'killed'|'failed'} the seam status.
 */
export function seamStatusFor(state) {
  switch (state) {
    case SIDECAR_JOB_STATE.STOPPING:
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
    /** @type {Set<() => void>} waiters released at settlement. */
    this.waiters = new Set()
    /** @type {string|undefined} sidecar `log_path` recorded for diagnostics. */
    this.logPath = init.logPath
    /** @type {string|undefined} failure class reported by a watchdog verdict. */
    this.failureClass = undefined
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
  /** @type {number} consecutive drain failures, used to space out retries. */
  _drainFailures = 0
  /** @type {any} handle from `ensureSidecar`, when this registry launched the sidecar. */
  _sidecar = null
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
      try {
        const result = await client.startJob(params)
        record.sidecarId = result.job_id
        record.rootPid = result.root_pid
        record.processSeq = result.process_seq
        record.fencingToken = result.fencing_token
        record.leaseExpiresAtMs = result.lease_expires_at_ms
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
      const timer = setTimeout(finish, timeoutMs)
      timer.unref?.()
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
    this._store.delete(record.id)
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
   * Attach an effect-scoped controller and start the event replay.
   * @param {string} name - diagnostic label; duplicate labels stay independent.
   * @returns {() => void} disposer detaching this controller.
   */
  attachController(name) {
    const token = Symbol(name)
    this._controllers.add(token)
    this._enqueue(async () => this._replayEvents())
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
   * `write_stdin`: answer a prompt, or feed a job that reads standard input.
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
   * the call with `ERR_STALE_FENCING_TOKEN` when that belief is wrong, and the
   * refusal surfaces to the caller unchanged so it can re-read the state and
   * decide again. Nothing is retried here: a retried verdict would be a second
   * decision, not the same one.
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
    return await this._applyVerdict(record, params)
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
   * @param {JobRecord} record - target job.
   * @param {Record<string, any>} params - complete `apply_watchdog_verdict` request.
   * @returns {Promise<Record<string, any>>} the applied outcome.
   */
  async _applyVerdict(record, params) {
    const result = await this._requireClient('apply_watchdog_verdict').applyWatchdogVerdict(params)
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
  _expectSpawned(id, method) {
    const record = this._expect(id)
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
    if (record.logPath !== undefined) view.logPath = record.logPath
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

  /** Adopt a wire state, settling the record when it is terminal. */
  _applyWireState(record, state, exitCode) {
    if (typeof state !== 'string') return
    record.wireState = state
    if (typeof exitCode === 'number') record.exitCode = exitCode
    const status = seamStatusFor(state)
    if (!isTerminalStatus(status)) {
      if (!isTerminalStatus(record.status)) record.status = status
      return
    }
    const detail = state === SIDECAR_JOB_STATE.UNCERTAIN
      ? 'the sidecar teardown budget expired; a detached disposer owns the remaining tree'
      : record.failureClass ?? record.killReason ?? (record.exitCode === undefined ? undefined : `exit code: ${record.exitCode}`)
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
    record.ring.trim(Math.max(this._config.settledRetainBytes, record.ring.total - record.modelCursor))
    const waiters = [...record.waiters]
    record.waiters.clear()
    for (const release of waiters) release()
    this._recordSessionEvent(record, true)
    this._emit({ type: 'settled', job: this._view(record), cause, awaited: waiters.length > 0 }, record.owner)
    this._emit({ type: 'output', id: record.id, ...(record.owner === undefined ? {} : { owner: record.owner }), total: record.ring.total }, record.owner)
  }

  /** Start the mirror pump when live work exists. */
  _ensurePump() {
    if (this._pumping || this._closed) return
    this._pumping = true
    void this._pumpLoop()
  }

  /** Drain every live job, then sleep for one poll interval. */
  async _pumpLoop() {
    while (!this._closed) {
      const live = [...this._store.values()].filter(record => record.sidecarId !== null && !isTerminalStatus(record.status))
      if (live.length === 0) {
        this._pumping = false
        return
      }
      for (const record of live) {
        try {
          await this._drain(record)
          this._drainFailures = 0
        } catch (failure) {
          this._drainFailures += 1
          this._log(`sidecar jobs: drain of ${record.id} failed (#${this._drainFailures}): ${this._describe(failure)}`)
        }
      }
      // Escalations and nudges are registry events, not responses, so the pump is
      // also the relay: one replay per tick keeps a live job's push surface as
      // fresh as its output mirror.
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

  /** Pull new log bytes and refresh one job's health and state. */
  async _drain(record) {
    const client = this._requireClient('read_output')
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
    const health = await client.queryHealth(record.sidecarId)
    if (health?.health !== null && typeof health?.health === 'object') {
      record.health = health.health
      const active = health.health.active_processes
      record.progress = Number.isInteger(active) ? `${active} process${active === 1 ? '' : 'es'}` : record.progress
    }
    this._applyWireState(record, read.state, read.exit_code)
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
    for (const event of replay.events ?? []) this._applyEvent(event)
  }

  /**
   * Apply one replayed registry event to the mirror and to the seam's subscribers.
   *
   * The three watchdog-facing kinds are the only push surface protocol v1 has, so
   * they are relayed verbatim plus a job projection; `settled` keeps mapping onto
   * the settle path it always used. An event whose job left the mirror is dropped
   * rather than re-registered: the mirror is the seam's truth, not the wire's.
   * @param {{ seq?: number, job_id?: string, ts_ms?: number, fencing_token?: number, kind?: string, payload_json?: string }} event - one replayed event.
   * @returns {void}
   */
  _applyEvent(event) {
    // The wire promises "after since_seq", but a replay that repeats is only
    // cheap if it is also skipped here: relaying one escalation twice would call
    // the reviewer twice for one stall.
    if (Number.isSafeInteger(event?.seq)) {
      if (event.seq <= this._eventSeq) return
      this._eventSeq = event.seq
    }
    const record = [...this._store.values()].find(candidate => candidate.sidecarId === event?.job_id)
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
      this._settle(record, record.status === 'stopping' ? 'killed' : 'completed', record.detail, 'producer')
      return
    }
    if (!isWatchdogEventKind(event.kind) || isTerminalStatus(record.status)) return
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
    this._emit({
      type: 'watchdog_escalation',
      job: this._view(record),
      fencingToken: record.fencingToken,
      reason: payload.reason,
      health: payload.health ?? record.health,
      tailExcerpt: typeof payload.tail_excerpt === 'string' ? payload.tail_excerpt : this._tail(record),
    }, record.owner)
    this._enqueue(async () => this._reviewEscalation(record, payload))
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
      const record = [...this._store.values()].find(candidate => candidate.sidecarId === row.job_id)
      if (record === undefined) continue
      if (typeof row.output_bytes_written === 'number' && row.output_bytes_written > record.readCursor) {
        this._ensurePump()
      }
      if (Number.isSafeInteger(row.fencing_token)) record.fencingToken = row.fencing_token
      if (Number.isSafeInteger(row.lease_expires_at_ms)) record.leaseExpiresAtMs = row.lease_expires_at_ms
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
  }
}

export default WinJobdRegistry
