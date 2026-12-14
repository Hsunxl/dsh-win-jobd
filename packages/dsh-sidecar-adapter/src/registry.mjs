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
 * 1. {@link SidecarJobRegistry.start} does **not** call `spec.run`. The
 *    producer is the sidecar, not the calling process; a spec's `run` would
 *    spawn a second, unmanaged copy. `config.commandFor(spec)` supplies the
 *    command line (it defaults to `spec.label`, which the seam documents as
 *    the command for shell producers).
 * 2. Registration commits locally and the `start_job` round trip finishes
 *    afterwards, so a sidecar refusal settles the record `failed` instead of
 *    throwing from `start`. A synchronous seam cannot both return an id and
 *    await a remote spawn; the record carries the reason either way.
 * @module dsh-sidecar-adapter/registry
 */

import { randomUUID } from 'node:crypto'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { SidecarClient } from './client.mjs'
import { SidecarRpcError, toJobFailure } from './errors.mjs'
import { OutputRing } from './ring.mjs'
import { jobSeam } from './seam.mjs'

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
  clientName: 'dsh-sidecar-adapter',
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
  }
}

/**
 * The sidecar-backed `ctx.jobs` registry.
 *
 * Loading this class as a plugin registers `ctx.jobs`; loading a second
 * implementation in the same context is cordis' duplicate-service error.
 */
export class SidecarJobRegistry extends JobRegistry {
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
    return this._config.logDir ?? join(tmpdir(), 'dsh-sidecar-adapter')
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
      : record.killReason ?? (record.exitCode === undefined ? undefined : `exit code: ${record.exitCode}`)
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
    if (this._leaseExpired(record)) await this._renew(record)
  }

  /** Whether the recorded lease is past half its lifetime. */
  _leaseExpired(record) {
    const leaseMs = this._config.leaseMs
    if (!Number.isSafeInteger(leaseMs) || leaseMs <= 0) return false
    return record.leaseExpiresAtMs - Date.now() < leaseMs / 2
  }

  /** Extend one lease under fencing CAS. */
  async _renew(record) {
    const client = this._requireClient('renew_lease')
    try {
      const renewed = await client.renewLease({
        job_id: record.sidecarId,
        expected_fencing_token: record.fencingToken,
        lease_ms: this._config.leaseMs,
      })
      record.fencingToken = renewed.fencing_token
      record.leaseExpiresAtMs = renewed.lease_expires_at_ms
    } catch (failure) {
      this._log(`sidecar jobs: renew_lease for ${record.id} failed: ${this._describe(failure)}`)
      if (failure instanceof SidecarRpcError && failure.jobCode === 'JOB_OWNER_NOT_LIVE') {
        this._settle(record, 'failed', `lease lost: ${failure.symbolicName}`, 'producer')
      }
    }
  }

  /** Replay registry events after the highest applied sequence. */
  async _replayEvents() {
    if (this._client === null) return
    const client = this._requireClient('attach_events')
    const replay = await client.attachEvents(this._eventSeq)
    for (const event of replay.events ?? []) {
      if (Number.isSafeInteger(event.seq) && event.seq > this._eventSeq) this._eventSeq = event.seq
      const record = [...this._store.values()].find(candidate => candidate.sidecarId === event.job_id)
      if (record === undefined) continue
      if (event.kind === 'settled') {
        this._settle(record, record.status === 'stopping' ? 'killed' : 'completed', record.detail, 'producer')
      }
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
    this._store.clear()
    this._subscribers = []
    this._controllers.clear()
  }
}

export default SidecarJobRegistry