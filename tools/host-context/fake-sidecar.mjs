/**
 * In-memory stand-in for the sidecar wire (the transport `call(method, params)`
 * surface consumed by SidecarClient).
 *
 * It is deliberately below the protocol client: the adapter still runs its real
 * mirror, outbox, pump, event replay and notice delivery. Only the sidecar
 * process, the named pipe and the job process are scripted. Events are handed
 * to the adapter through the same `attach_events` replay call the pump uses in
 * production; the caller queues wire-shaped RegistryEvent records.
 * @module tools/host-context/fake-sidecar
 */

/**
 * A scripted transport answering JSON-RPC methods from handlers, recording
 * every call in order.
 */
export class FakeSidecar {
  /** @type {Array<{ method: string, params: any }>} */
  calls = []
  /** @type {Map<string, (params: any) => any>} */
  handlers = new Map()
  /** @type {Array<{ seq: number, job_id: string, ts_ms: number, fencing_token: number, kind: string, payload_json: string }>} */
  events = []
  #seq = 0

  /**
   * @param {Record<string, (params: any) => any>} [handlers] - per-method responders.
   */
  constructor(handlers = {}) {
    for (const [method, handler] of Object.entries(handlers)) this.handlers.set(method, handler)
  }

  /**
   * Answer one wire method.
   * @param {string} method - wire method name.
   * @param {any} params - request parameters.
   * @returns {Promise<any>} the handler result.
   */
  async call(method, params) {
    this.calls.push({ method, params })
    const handler = this.handlers.get(method)
    if (handler === undefined) throw new Error(`fake sidecar: no handler for ${method}`)
    return await handler(params)
  }

  /** @returns {string[]} every recorded method name, in call order. */
  methodNames() {
    return this.calls.map(call => call.method)
  }

  /**
   * @param {string} method - wire method name.
   * @returns {{ method: string, params: any } | undefined} last recorded call for the method.
   */
  last(method) {
    for (let index = this.calls.length - 1; index >= 0; index -= 1) {
      if (this.calls[index].method === method) return this.calls[index]
    }
    return undefined
  }

  /**
   * @param {string} method - wire method name.
   * @returns {number} number of recorded calls for the method.
   */
  count(method) {
    return this.calls.filter(call => call.method === method).length
  }

  /**
   * Queue one registry event for the adapter's next `attach_events` replay.
   * @param {{ jobId: string, kind: string, fencingToken?: number, payload?: Record<string, unknown>, tsMs?: number }} event - event fields.
   * @returns {number} the assigned monotonic sequence.
   */
  queueEvent(event) {
    const seq = ++this.#seq
    this.events.push({
      seq,
      job_id: event.jobId,
      ts_ms: event.tsMs ?? Date.now(),
      fencing_token: event.fencingToken ?? 1,
      kind: event.kind,
      payload_json: JSON.stringify(event.payload ?? {}),
    })
    return seq
  }
}

/**
 * Sidecar script that keeps one job alive and silent, with wave-4 check-in
 * state and a replayable registry-event queue.
 *
 * The returned sidecar carries `state` (the current check-in timers) so a
 * scenario can inspect what the adapter sent.
 *
 * @param {{ sidecarJobId?: string, rootPid?: number, fencingToken?: number, activeProcesses?: number }} [options] - job identity.
 * @returns {FakeSidecar & { state: Record<string, any> }} the scripted sidecar.
 */
export function runningJobSidecar(options = {}) {
  const state = {
    jobId: options.sidecarJobId ?? 'sidecar-job-1',
    rootPid: options.rootPid ?? 4242,
    sessionId: null,
    fencingToken: options.fencingToken ?? 1,
    checkEveryMs: null,
    expectedMaxMs: null,
    nextCheckDueMs: null,
    deadlineAtMs: null,
    progressContract: null,
  }
  /** @type {FakeSidecar} */
  let sidecar
  const now = () => Date.now()
  const handlers = {
    start_job(params) {
      state.sessionId = params.session_id
      const result = {
        job_id: state.jobId,
        state: 'working',
        root_pid: state.rootPid,
        process_seq: 17,
        creation_time_100ns: 133_000_000_000_000_000,
        fencing_token: state.fencingToken,
        lease_expires_at_ms: now() + 60_000,
      }
      if (state.nextCheckDueMs !== null) result.next_check_due_ms = state.nextCheckDueMs
      if (state.deadlineAtMs !== null) result.deadline_at_ms = state.deadlineAtMs
      return result
    },
    read_output() {
      return {
        data_b64: '',
        offset_bytes: 0,
        next_offset: 0,
        total_written: 0,
        truncated: false,
        rotated: false,
        state: 'working',
      }
    },
    query_health(params) {
      const health = {
        state: 'working',
        active_processes: options.activeProcesses ?? 1,
        cpu_time_100ns: 1000,
        io: { read_operations: 1, write_operations: 2, other_operations: 0, read_bytes: 10, write_bytes: 20, other_bytes: 0 },
        listening_ports: [],
        sampled_at_ms: now(),
        output_progress: false,
        resource_activity: true,
        silent_windows: 0,
        busy_no_output_windows: 0,
        grace_active: false,
        grace_expires_at_ms: 0,
        has_progress_contract: state.progressContract !== null,
        contract_satisfied: false,
        checkin: {
          check_every_ms: state.checkEveryMs,
          expected_max_ms: state.expectedMaxMs,
          next_check_due_ms: state.nextCheckDueMs,
          deadline_at_ms: state.deadlineAtMs,
        },
      }
      // On-demand probes mirror CONTRACT_V1 §8: present only when requested, so
      // the periodic path (no `probes` param) keeps the default sampled record.
      const probes = params?.probes
      if (probes?.memory === true) {
        const workingSetBytes = 50_331_648
        health.memory = {
          working_set_bytes: workingSetBytes,
          processes: [{ pid: state.rootPid, working_set_bytes: workingSetBytes }],
        }
      }
      if (Array.isArray(probes?.files) && probes.files.length > 0) {
        health.files = probes.files.map(path => ({
          path,
          exists: true,
          size_bytes: 4096,
          modified_at_ms: now(),
        }))
      }
      return { job_id: state.jobId, health }
    },
    set_checkin(params) {
      const clear = params.clear === true
      const applyTimer = (current, incoming) => {
        if (clear || incoming === 0) return null
        if (incoming === undefined) return current
        return incoming
      }
      state.checkEveryMs = applyTimer(state.checkEveryMs, params.check_every_ms)
      state.expectedMaxMs = applyTimer(state.expectedMaxMs, params.expected_max_ms)
      state.nextCheckDueMs = state.checkEveryMs === null ? null : now() + state.checkEveryMs
      state.deadlineAtMs = state.expectedMaxMs === null ? null : now() + state.expectedMaxMs
      if (clear || params.progress_contract !== undefined) {
        const contract = clear ? null : params.progress_contract
        state.progressContract = contract === null || contract === undefined
          ? null
          : {
              files: Array.isArray(contract.files) ? contract.files : [],
              log_patterns: Array.isArray(contract.log_patterns) ? contract.log_patterns : [],
            }
      }
      const result = { job_id: state.jobId, fencing_token: state.fencingToken }
      if (state.checkEveryMs !== null) result.check_every_ms = state.checkEveryMs
      if (state.expectedMaxMs !== null) result.expected_max_ms = state.expectedMaxMs
      if (state.nextCheckDueMs !== null) result.next_check_due_ms = state.nextCheckDueMs
      if (state.deadlineAtMs !== null) result.deadline_at_ms = state.deadlineAtMs
      if (state.progressContract !== null) result.progress_contract = state.progressContract
      return result
    },
    stop_job() {
      return { state: 'cancelled', active_processes_after: 0, stages: [] }
    },
    remove_job() {
      return { removed: true }
    },
    list_jobs() {
      return { jobs: [] }
    },
    attach_events(params) {
      const since = Number.isInteger(params?.since_seq) ? params.since_seq : 0
      return { events: sidecar.events.filter(event => event.seq > since) }
    },
    renew_lease() {
      return { fencing_token: state.fencingToken, lease_expires_at_ms: now() + 60_000 }
    },
    reconcile() {
      return { reconciled: [], quarantined_cwd: [] }
    },
    diagnose_lock() {
      return { supported: true, holders: [], notes: [] }
    },
  }
  sidecar = new FakeSidecar(handlers)
  sidecar.state = state
  return sidecar
}
