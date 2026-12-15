#!/usr/bin/env node
/**
 * P0 gate client + orchestrator for the Windows background-job sidecar.
 *
 * Wire contract (never drift from it):
 *   - framing: u32 LE byte length prefix + UTF-8 JSON-RPC 2.0 payload, payload <= 4 MiB
 *     (crates/jobd-proto/src/frame.rs)
 *   - method names, params and error codes: crates/jobd-proto/src/types.rs and
 *     crates/jobd-proto/src/errors.rs
 *   - transport: named pipe, docs/CONTRACT_V1.md section 1
 *   - startup banner: docs/JOBD_CLI.md
 *
 * Exports:
 *   connect({ pipe, token, clientName })      -> GateClient with hello already done
 *   client.rpc(method, params, { timeoutMs }) -> parsed JSON-RPC result
 *   client.close()
 *   rpc({ pipe, token }, method, params)    -> one-shot connect/call/close helper
 *   launchSidecar({ exe, stateDir, ... })     -> sidecar process handle
 *   handleCount(pid) / childProcesses(pid)    -> real handle and process facts for the broker gate
 *   runGate(name, { exe, keep })              -> { gate, status, duration_ms, detail, samples }
 *
 * CLI:
 *   node tools/gate-client.mjs <gate> [--exe <binary-or-'node script.mjs'>] [--keep]
 *   node tools/gate-client.mjs --as-client      internal: the G2 crash child
 */
import net from 'node:net';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import crypto from 'node:crypto';
import { spawn, execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

export const PROTO_VERSION = 1;
export const MAX_FRAME_BYTES = 4 * 1024 * 1024;
export const DEFAULT_CALL_TIMEOUT_MS = 15000;
export const TERMINAL_STATES = new Set(['completed', 'failed', 'cancelled']);
/** A job is still alive: working, or flipped to suspected_stall by a watchdog window. */
export const ALIVE_STATES = new Set(['working', 'suspected_stall', 'input_required']);
export const GATES = [
  'G1_50_CONCURRENT_EOF_BROKER',
  'G2_CRASH_RECONCILE_STOP',
  'G3_OUTPUT_QUOTA_BOMB',
  'G4_TREE_IMMEDIATE_RMDIR',
  'G5_CONPTY_LIVE_RPC',
  'G6_QUIET_CPU_AUTO_RENEW',
  'G7_STALL_WATCHDOG_FENCING_CAS',
  'G8_LIVELOCK_AND_PUSH_MONITOR',
  'G9_EXIT_CODE_CUSTODY',
  'G10_EVENT_STREAM_INTEGRITY',
  'G11_SUPERVISION_TIMERS',
  'G12_WCT_ROTATION_CYCLE',
];
/**
 * Per-gate start-up flags, exactly as docs/WAVE2_CONTRACT.md section 4 spells them.
 *
 * A gate that needs a short lease must not shorten it by calling `renew_lease`
 * itself: the claim under test is that the *sidecar's* renewal loop keeps a quiet
 * job alive, so the lease has to be the server's configuration.
 */
export const GATE_LAUNCH_ARGS = {
  // Wave 4 gives every job a 5-minute startup grace window by default. These legacy gates were
  // written against the pre-grace escalation clock (lease expiry measured in hundreds of ms), so
  // they disable the grace explicitly; G11 covers the grace behaviour itself.
  G6_QUIET_CPU_AUTO_RENEW: ['--lease-ms', '400', '--probe-interval-ms', '150', '--startup-grace-ms', '0'],
  G7_STALL_WATCHDOG_FENCING_CAS: ['--lease-ms', '400', '--probe-interval-ms', '150', '--startup-grace-ms', '0'],
  G8_LIVELOCK_AND_PUSH_MONITOR: ['--probe-interval-ms', '150', '--startup-grace-ms', '0'],
  G10_EVENT_STREAM_INTEGRITY: ['--lease-ms', '400', '--probe-interval-ms', '150', '--startup-grace-ms', '0'],
  // G11 launches with the grace off at the server level and arms per-job grace in its grace phase.
  G11_SUPERVISION_TIMERS: ['--lease-ms', '400', '--probe-interval-ms', '150', '--startup-grace-ms', '0'],
  // G12 runs both phases on the fast probe clock with the grace off server-side and per-job, so a
  // quiet job is walked from its first probe window.
  G12_WCT_ROTATION_CYCLE: ['--lease-ms', '400', '--probe-interval-ms', '150', '--startup-grace-ms', '0'],
};

/**
 * Extra environment for gates that have to force a timing window instead of waiting for it.
 *
 * G9 sets `DSH_JOBD_TEST_OPEN_DELAY_MS` so the daemon's pid fallback runs after a fast child has
 * already gone: without the handed-over process handle that is exactly the failure mode recorded in
 * `docs/FINDING_EXIT_CODE_OBSERVABILITY.md`.
 */
export const GATE_ENV = {
  G9_EXIT_CODE_CUSTODY: { DSH_JOBD_TEST_OPEN_DELAY_MS: '120' },
};

export const GATE_BUDGET_MS = {
  G1_50_CONCURRENT_EOF_BROKER: 120000,
  G2_CRASH_RECONCILE_STOP: 120000,
  G3_OUTPUT_QUOTA_BOMB: 90000,
  G4_TREE_IMMEDIATE_RMDIR: 120000,
  G5_CONPTY_LIVE_RPC: 90000,
  G6_QUIET_CPU_AUTO_RENEW: 90000,
  G7_STALL_WATCHDOG_FENCING_CAS: 120000,
  G8_LIVELOCK_AND_PUSH_MONITOR: 150000,
  G9_EXIT_CODE_CUSTODY: 120000,
  G10_EVENT_STREAM_INTEGRITY: 120000,
  G11_SUPERVISION_TIMERS: 120000,
  G12_WCT_ROTATION_CYCLE: 120000,
};

// ---------------------------------------------------------------- errors ---

export class GateError extends Error {
  constructor(code, message, extra = {}) {
    super(message);
    this.name = 'GateError';
    this.code = code;
    for (const [k, v] of Object.entries(extra)) if (v !== undefined) this[k] = v;
  }
}

export class RpcError extends Error {
  constructor(rpcCode, rpcMessage, data) {
    super('jsonrpc ' + rpcCode + ' ' + rpcMessage);
    this.name = 'RpcError';
    this.rpcCode = rpcCode;
    this.rpcMessage = rpcMessage;
    this.data = data;
  }
}

export class StartupError extends Error {
  constructor(message, extra = {}) {
    super(message);
    this.name = 'StartupError';
    this.code = 'startup_failure';
    if (extra.stderr !== undefined) this.stderr = extra.stderr;
    if (extra.exitCode !== undefined) this.exitCode = extra.exitCode;
    if (extra.signal !== undefined) this.signal = extra.signal;
  }
}

export class TimeoutError extends Error {
  constructor(label, ms) {
    super(label + ' did not answer within ' + ms + 'ms');
    this.name = 'TimeoutError';
    this.code = 'timeout';
    this.label = label;
    this.timeoutMs = ms;
  }
}

export function safeJson(value, max = 600) {
  let text;
  try { text = JSON.stringify(value); } catch (err) { text = String(value); }
  if (text === undefined) text = String(value);
  return text.length > max ? text.slice(0, max) + '...' : text;
}

/** Flatten an error into one line that always carries code / errno / rpc code. */
export function describeError(err) {
  if (!err) return 'unknown_error';
  if (err instanceof RpcError) {
    return 'jsonrpc ' + err.rpcCode + ' ' + err.rpcMessage + (err.data === undefined ? '' : ' data=' + safeJson(err.data, 400));
  }
  const bits = [err.name || 'Error'];
  if (err.code !== undefined && err.code !== null) bits.push('code=' + err.code);
  if (err.errno !== undefined && err.errno !== null) bits.push('errno=' + err.errno);
  if (err.syscall) bits.push('syscall=' + err.syscall);
  if (err.path) bits.push('path=' + err.path);
  if (err.rpcCode !== undefined) bits.push('rpc=' + err.rpcCode);
  bits.push('message=' + String(err.message === undefined ? err : err.message));
  return bits.join(' ');
}

// --------------------------------------------------------------- framing ---

/** Wrap one JSON-RPC object in a u32 LE length-prefixed frame. */
export function encodeFrame(value) {
  const payload = Buffer.from(JSON.stringify(value), 'utf8');
  if (payload.length === 0) throw new GateError('empty_frame', 'refusing to send an empty frame');
  if (payload.length > MAX_FRAME_BYTES) {
    throw new GateError('frame_too_large', 'payload ' + payload.length + ' bytes exceeds ' + MAX_FRAME_BYTES);
  }
  const head = Buffer.allocUnsafe(4);
  head.writeUInt32LE(payload.length, 0);
  return Buffer.concat([head, payload]);
}

export class FrameDecoder {
  constructor() { this.buf = Buffer.alloc(0); }
  push(chunk) { this.buf = this.buf.length === 0 ? chunk : Buffer.concat([this.buf, chunk]); }
  /** Next complete payload, or null when more bytes are needed. Throws on framing violation. */
  next() {
    if (this.buf.length < 4) return null;
    const declared = this.buf.readUInt32LE(0);
    if (declared === 0) throw new GateError('empty_frame', 'peer sent a zero-length frame');
    if (declared > MAX_FRAME_BYTES) throw new GateError('frame_too_large', 'peer declared ' + declared + ' bytes');
    if (this.buf.length < 4 + declared) return null;
    const payload = this.buf.subarray(4, 4 + declared);
    this.buf = this.buf.subarray(4 + declared);
    return payload;
  }
}

// ---------------------------------------------------------------- client ---

/** One-shot helper that mirrors the connect/rpc/close triple for a single call. */
export async function rpc({ pipe, token, clientName } = {}, method, params = {}, callOpts = {}) {
  const client = await connect({ pipe, token, clientName });
  try {
    return await client.rpc(method, params, callOpts);
  } finally {
    await client.close();
  }
}

export class GateClient {
  #socket;
  #decoder = new FrameDecoder();
  #nextId = 1;
  #pending = new Map();
  #closed = false;
  #closeReason = null;
  #helloResult = null;

  constructor(socket, { clientName = 'dsh-gate-client' } = {}) {
    this.#socket = socket;
    this.clientName = clientName;
    socket.on('data', (chunk) => this.#onData(chunk));
    socket.on('error', (err) => this.#fail('socket_error:' + (err.code || err.message)));
    socket.on('close', () => this.#fail('socket_closed'));
  }

  get closed() { return this.#closed; }
  get closeReason() { return this.#closeReason; }
  get helloResult() { return this.#helloResult; }

  #onData(chunk) {
    this.#decoder.push(chunk);
    for (;;) {
      let payload;
      try { payload = this.#decoder.next(); } catch (err) { this.#fail('framing_error:' + err.message); return; }
      if (payload === null) return;
      let msg;
      try { msg = JSON.parse(payload.toString('utf8')); } catch (err) { this.#fail('parse_error:' + err.message); return; }
      this.#dispatch(msg);
    }
  }

  #dispatch(msg) {
    if (!msg || typeof msg !== 'object') return;
    const id = msg.id;
    if (id === null || id === undefined) return;
    const entry = this.#pending.get(id);
    if (!entry) return;
    this.#pending.delete(id);
    clearTimeout(entry.timer);
    if (msg.error) entry.reject(new RpcError(msg.error.code, msg.error.message, msg.error.data));
    else entry.resolve(msg.result);
  }

  #fail(reason) {
    if (this.#closed) return;
    this.#closed = true;
    this.#closeReason = reason;
    for (const entry of this.#pending.values()) {
      clearTimeout(entry.timer);
      entry.reject(new GateError('connection_closed', reason));
    }
    this.#pending.clear();
  }

  /** One JSON-RPC call. Always settles: resolves the result or rejects with RpcError/GateError/TimeoutError. */
  rpc(method, params = {}, opts = {}) {
    const timeoutMs = opts.timeoutMs === undefined ? DEFAULT_CALL_TIMEOUT_MS : opts.timeoutMs;
    if (this.#closed) {
      return Promise.reject(new GateError('connection_closed', method + ': ' + (this.#closeReason || 'closed')));
    }
    const id = this.#nextId++;
    let frame;
    try { frame = encodeFrame({ jsonrpc: '2.0', id, method, params }); } catch (err) { return Promise.reject(err); }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.#pending.delete(id);
        reject(new TimeoutError(method + '#' + id, timeoutMs));
      }, timeoutMs);
      this.#pending.set(id, { resolve, reject, timer });
      this.#socket.write(frame, (err) => {
        if (!err) return;
        const entry = this.#pending.get(id);
        if (!entry) return;
        clearTimeout(entry.timer);
        this.#pending.delete(id);
        reject(new GateError('write_failed', method + ': ' + (err.code || err.message)));
      });
    });
  }

  async hello(token, opts = {}) {
    if (!token) throw new GateError('bad_args', 'hello: token is required');
    const result = await this.rpc('hello', { token, client_name: this.clientName, proto_version: PROTO_VERSION }, opts);
    this.#helloResult = result;
    return result;
  }

  startJob(params, opts = {}) { return this.rpc('start_job', params, opts); }

  readOutput(jobId, offsetBytes, maxBytes, opts = {}) {
    const params = { job_id: jobId, offset_bytes: offsetBytes, max_bytes: maxBytes };
    if (opts.sessionId) params.session_id = opts.sessionId;
    return this.rpc('read_output', params, opts);
  }

  queryHealth(jobId, opts = {}) {
    const params = { job_id: jobId };
    if (opts.probes !== undefined) params.probes = opts.probes;
    return this.rpc('query_health', params, opts);
  }

  setCheckin(jobId, opts = {}) {
    const params = { job_id: jobId, expected_fencing_token: opts.expectedFencingToken };
    if (opts.checkEveryMs !== undefined) params.check_every_ms = opts.checkEveryMs;
    if (opts.expectedMaxMs !== undefined) params.expected_max_ms = opts.expectedMaxMs;
    if (opts.clear !== undefined) params.clear = opts.clear;
    if (opts.progressContract !== undefined) params.progress_contract = opts.progressContract;
    return this.rpc('set_checkin', params, opts);
  }

  stopJob(jobId, opts = {}) {
    const params = { job_id: jobId, force_user_stop: opts.force === true };
    if (opts.expectedFencingToken !== undefined) params.expected_fencing_token = opts.expectedFencingToken;
    if (opts.reason !== undefined) params.reason = opts.reason;
    return this.rpc('stop_job', params, opts);
  }

  renewLease(jobId, expectedFencingToken, leaseMs, opts = {}) {
    return this.rpc('renew_lease', { job_id: jobId, expected_fencing_token: expectedFencingToken, lease_ms: leaseMs }, opts);
  }

  writeStdin(jobId, data, opts = {}) {
    const params = { job_id: jobId, data_b64: Buffer.from(data, 'utf8').toString('base64') };
    if (opts.expectedFencingToken !== undefined) params.expected_fencing_token = opts.expectedFencingToken;
    return this.rpc('write_stdin', params, opts);
  }

  applyWatchdogVerdict(jobId, opts = {}) {
    const params = {
      job_id: jobId,
      expected_fencing_token: opts.expectedFencingToken,
      verdict: opts.verdict,
      reason: opts.reason === undefined ? 'gate verdict' : opts.reason,
    };
    if (opts.extendMs !== undefined) params.extend_ms = opts.extendMs;
    if (opts.promptExcerpt !== undefined) params.prompt_excerpt = opts.promptExcerpt;
    return this.rpc('apply_watchdog_verdict', params, opts);
  }

  monitorJob(jobId, opts = {}) {
    const params = { job_id: jobId, timeout_ms: opts.timeoutMs };
    if (opts.fromOffset !== undefined) params.from_offset = opts.fromOffset;
    if (opts.regexPattern !== undefined) params.regex_pattern = opts.regexPattern;
    if (opts.wakeStates !== undefined) params.wake_states = opts.wakeStates;
    // Keep the caller's own budget above the server-side wait, so a monitor that
    // times out on the sidecar still answers instead of racing the client timer.
    const callOpts = Object.assign({}, opts);
    callOpts.timeoutMs = (opts.timeoutMs === undefined ? DEFAULT_CALL_TIMEOUT_MS : opts.timeoutMs) + 5000;
    return this.rpc('monitor_job', params, callOpts);
  }

  listJobs(sessionId, opts = {}) {
    return this.rpc('list_jobs', sessionId ? { session_id: sessionId } : {}, opts);
  }

  removeJob(jobId, opts = {}) {
    const params = { job_id: jobId };
    if (opts.expectedFencingToken !== undefined) params.expected_fencing_token = opts.expectedFencingToken;
    return this.rpc('remove_job', params, opts);
  }

  reconcile(opts = {}) { return this.rpc('reconcile', {}, opts); }

  attachEvents(sinceSeq, opts = {}) {
    return this.rpc('attach_events', { since_seq: sinceSeq, limit: opts.limit === undefined ? 1000 : opts.limit }, opts);
  }

  close() {
    if (this.#closed) return Promise.resolve();
    const socket = this.#socket;
    return new Promise((resolve) => {
      let done = false;
      const finish = () => { if (done) return; done = true; clearTimeout(timer); resolve(); };
      const timer = setTimeout(() => { try { socket.destroy(); } catch (err) { /* already gone */ } finish(); }, 750);
      socket.once('close', finish);
      try { socket.end(); } catch (err) { try { socket.destroy(); } catch (e2) { /* already gone */ } finish(); }
    });
  }
}

export function connect({ pipe, token, clientName, timeoutMs = DEFAULT_CALL_TIMEOUT_MS } = {}) {
  if (!pipe) return Promise.reject(new GateError('bad_args', 'connect: pipe is required'));
  if (!token) return Promise.reject(new GateError('bad_args', 'connect: token is required'));
  return new Promise((resolve, reject) => {
    let settled = false;
    const socket = net.connect({ path: pipe });
    const client = new GateClient(socket, { clientName });
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      try { socket.destroy(); } catch (err) { /* ignore */ }
      reject(new TimeoutError('connect(' + pipe + ')', timeoutMs));
    }, timeoutMs);
    socket.once('error', (err) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try { socket.destroy(); } catch (e2) { /* ignore */ }
      reject(new GateError('connect_failed', pipe + ' -> ' + (err && (err.code || err.message))));
    });
    socket.once('connect', () => {
      client.hello(token, { timeoutMs }).then((res) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve(client);
      }, (err) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        try { socket.destroy(); } catch (e2) { /* ignore */ }
        reject(err);
      });
    });
  });
}

// ---------------------------------------------------------- sidecar boot ---

/** `--exe` accepts either one binary path or 'node path/to/mock-sidecar.mjs'. */
export function resolveExe(spec) {
  const text = spec === undefined || spec === null ? '' : String(spec).trim();
  if (text.length === 0) {
    throw new StartupError('startup_failure: no sidecar executable given (use --exe <path> or DSH_JOBD_EXE)');
  }
  if (fs.existsSync(text)) return { cmd: text, args: [] };
  const parts = text.split(' ').filter((part) => part.length > 0);
  if (parts.length >= 2) return { cmd: parts[0], args: parts.slice(1) };
  return { cmd: text, args: [] };
}

/** Lock file fallback: CONTRACT_V1 section 2 stores token_hex, JOBD_CLI prints token. */
export function readLockToken(lockPath) {
  const candidates = [lockPath, lockPath + '.json'];
  for (const candidate of candidates) {
    let raw;
    try { raw = fs.readFileSync(candidate, 'utf8'); } catch (err) { continue; }
    let parsed;
    try { parsed = JSON.parse(raw); } catch (err) { continue; }
    for (const key of ['token_hex', 'token']) {
      if (typeof parsed[key] === 'string' && parsed[key].length > 0) return parsed[key];
    }
  }
  return null;
}

export function killTree(pid) {
  if (!pid) return;
  try {
    execFileSync('taskkill', ['/F', '/T', '/PID', String(pid)], { stdio: 'ignore', windowsHide: true, timeout: 20000 });
  } catch (err) { /* already dead, or no taskkill: nothing left to do */ }
}

export function sleep(ms) { return new Promise((resolve) => setTimeout(resolve, ms)); }

/**
 * Read one process's handle count from the operating system.
 *
 * Handle counts are the cheapest honest evidence that a teardown actually
 * released kernel objects: a reader that never closed its pipe, or a Job handle
 * kept per job, shows up as growth that no amount of "state is terminal" claims
 * can hide. The PowerShell shim is used because Node exposes no handle table.
 * @param {number} pid - process id to sample.
 * @returns {{ count: number|null, error: string|null }} the handle count or why it could not be read.
 */
export function handleCount(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return { count: null, error: 'invalid_pid' };
  try {
    const out = execFileSync('powershell', [
      '-NoProfile', '-NonInteractive', '-Command',
      '(Get-Process -Id ' + pid + ' -ErrorAction SilentlyContinue).HandleCount',
    ], { encoding: 'utf8', timeout: 20000, windowsHide: true }).trim();
    if (out.length === 0) return { count: null, error: 'process_gone' };
    const count = Number.parseInt(out, 10);
    return Number.isInteger(count) ? { count, error: null } : { count: null, error: 'unparsable: ' + out.slice(0, 80) };
  } catch (err) {
    return { count: null, error: describeError(err) };
  }
}

/**
 * List one process's direct children with their command lines.
 *
 * The Helper Broker is a child of the server with its own process id, so the
 * only way to measure it is to find it: a gate that assumed a fixed pid would
 * silently measure the server twice.
 * @param {number} pid - parent process id.
 * @returns {Array<{ ProcessId: number, CommandLine: string }>} direct children, or an empty list.
 */
export function childProcesses(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return [];
  try {
    const out = execFileSync('powershell', [
      '-NoProfile', '-NonInteractive', '-Command',
      'Get-CimInstance Win32_Process -Filter "ParentProcessId=' + pid + '" | Select-Object ProcessId,CommandLine | ConvertTo-Json -Compress',
    ], { encoding: 'utf8', timeout: 25000, windowsHide: true }).trim();
    if (out.length === 0) return [];
    const parsed = JSON.parse(out);
    const rows = Array.isArray(parsed) ? parsed : [parsed];
    return rows.map(row => ({ ProcessId: row.ProcessId, CommandLine: String(row.CommandLine || '') }));
  } catch (err) {
    return [];
  }
}

/**
 * Find the Helper Broker under one server process, by its internal mode flag.
 * @param {number} pid - server process id.
 * @returns {number|null} the broker pid, or null when the server did not spawn one.
 */
export function findBroker(pid) {
  const child = childProcesses(pid).find(row => row.CommandLine.includes('--broker-worker'));
  return child === undefined ? null : child.ProcessId;
}


export function sleepSync(ms) {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

/** Launch `dsh-win-jobd --serve ...` and wait for the one-line startup banner. */
export async function launchSidecar(opts = {}) {
  const exeSpec = opts.exe === undefined ? process.env.DSH_JOBD_EXE : opts.exe;
  const { cmd, args } = resolveExe(exeSpec);
  const ownsStateDir = !opts.stateDir;
  const stateDir = opts.stateDir ? path.resolve(String(opts.stateDir)) : fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-gate-state-'));
  fs.mkdirSync(stateDir, { recursive: true });
  const startupTimeoutMs = opts.startupTimeoutMs === undefined ? 30000 : opts.startupTimeoutMs;
  const argv = args.concat(['--serve', '--state-dir', stateDir]);
  if (opts.pipe) argv.push('--pipe', String(opts.pipe));
  if (opts.tokenFile) argv.push('--token-file', String(opts.tokenFile));
  if (opts.logLevel) argv.push('--log-level', String(opts.logLevel));
  // Gate 6 and 7 need the lease/probe knobs on the command line exactly as
  // docs/WAVE2_CONTRACT.md section 4 spells them; a sidecar that does not know
  // them fails at startup, which is the honest outcome for an unlanded flag.
  if (Array.isArray(opts.extraArgs)) {
    for (const argument of opts.extraArgs) argv.push(String(argument));
  }

  let proc;
  try {
    proc = spawn(cmd, argv, {
      cwd: process.cwd(),
      windowsHide: true,
      stdio: ['ignore', 'pipe', 'pipe'],
      env: Object.assign({}, process.env, opts.env || {}),
    });
  } catch (err) {
    throw new StartupError('startup_failure: spawn ' + cmd + ' threw: ' + describeError(err), { stderr: '' });
  }

  let stdoutBuf = '';
  let stderrBuf = '';
  let banner = null;
  let exitInfo = null;
  let bannerSettled = false;
  let settleBanner = null;
  let failBanner = null;
  const bannerPromise = new Promise((resolve, reject) => { settleBanner = resolve; failBanner = reject; });
  const resolveBanner = (value) => {
    if (bannerSettled) return;
    bannerSettled = true;
    clearTimeout(startupTimer);
    settleBanner(value);
  };
  const rejectBanner = (err) => {
    if (bannerSettled) return;
    bannerSettled = true;
    clearTimeout(startupTimer);
    failBanner(err);
  };
  const startupTimer = setTimeout(() => {
    rejectBanner(new StartupError('startup_failure: no startup banner within ' + startupTimeoutMs + 'ms for ' + cmd + ' ' + argv.join(' '), { stderr: stderrBuf }));
  }, startupTimeoutMs);

  proc.stdout.setEncoding('utf8');
  proc.stdout.on('data', (chunk) => {
    stdoutBuf += chunk;
    if (banner) return;
    const nl = stdoutBuf.indexOf('\n');
    // Tolerate a banner without a trailing newline: a complete JSON object is enough.
    const line = (nl < 0 ? (stdoutBuf.trim().endsWith('}') ? stdoutBuf : '') : stdoutBuf.slice(0, nl)).trim();
    if (line.length === 0) return;
    let parsed;
    try { parsed = JSON.parse(line); } catch (err) { return; }
    if (!parsed || typeof parsed.pipe !== 'string' || parsed.pipe.length === 0) return;
    banner = parsed;
    resolveBanner(parsed);
  });
  proc.stderr.setEncoding('utf8');
  proc.stderr.on('data', (chunk) => {
    stderrBuf += chunk;
    if (stderrBuf.length > 65536) stderrBuf = stderrBuf.slice(-65536);
  });
  proc.once('error', (err) => {
    rejectBanner(new StartupError('startup_failure: cannot launch ' + cmd + ': ' + describeError(err), { stderr: stderrBuf }));
  });
  proc.once('exit', (code, signal) => { exitInfo = { code, signal }; });
  // 'close' (not 'exit') so the stderr tail is already flushed into the failure report.
  proc.once('close', (code, signal) => {
    exitInfo = { code, signal };
    rejectBanner(new StartupError('startup_failure: sidecar exited rc=' + code + ' signal=' + signal + ' before printing the banner', { stderr: stderrBuf, exitCode: code, signal }));
  });

  let ready;
  try {
    ready = await bannerPromise;
  } catch (err) {
    try { proc.kill('SIGKILL'); } catch (e2) { /* ignore */ }
    killTree(proc.pid);
    if (ownsStateDir) removeDirHard(stateDir);
    throw err;
  }

  const lockPath = typeof ready.lock === 'string' && ready.lock.length > 0 ? ready.lock : path.join(stateDir, 'jobd.lock.json');
  let token = typeof ready.token === 'string' && ready.token.length > 0 ? ready.token : null;
  if (!token) token = readLockToken(lockPath);
  if (!token) {
    try { proc.kill('SIGKILL'); } catch (err) { /* ignore */ }
    killTree(proc.pid);
    if (ownsStateDir) removeDirHard(stateDir);
    throw new StartupError('startup_failure: banner carried no token and ' + lockPath + ' has no token_hex/token field', { stderr: stderrBuf });
  }

  const handle = {
    cmd,
    argv,
    stateDir,
    pipe: ready.pipe,
    token,
    lockPath,
    pid: typeof ready.pid === 'number' ? ready.pid : proc.pid,
    protoVersion: typeof ready.proto_version === 'number' ? ready.proto_version : null,
    banner: ready,
    proc,
    stderrText: () => stderrBuf,
    stdoutText: () => stdoutBuf,
    exitInfo: () => exitInfo,
    async stop(stopOpts = {}) {
      const graceMs = stopOpts.timeoutMs === undefined ? 5000 : stopOpts.timeoutMs;
      if (exitInfo) return exitInfo;
      const exitPromise = new Promise((resolve) => {
        if (exitInfo) { resolve(exitInfo); return; }
        proc.once('exit', (code, signal) => { exitInfo = { code, signal }; resolve(exitInfo); });
      });
      try { proc.kill('SIGTERM'); } catch (err) { /* already gone */ }
      const graceful = await Promise.race([exitPromise, sleep(graceMs).then(() => null)]);
      if (graceful) return graceful;
      killTree(proc.pid);
      const forced = await Promise.race([exitPromise, sleep(4000).then(() => null)]);
      if (forced) return forced;
      try { proc.kill('SIGKILL'); } catch (err) { /* ignore */ }
      const last = await Promise.race([exitPromise, sleep(2000).then(() => null)]);
      if (last) return last;
      throw new GateError('shutdown_timeout', 'sidecar pid ' + proc.pid + ' survived TERM, tree-kill and SIGKILL');
    },
  };
  return handle;
}

export async function openSidecar(opts = {}) {
  const handle = await launchSidecar(opts);
  try {
    const client = await connect({
      pipe: handle.pipe,
      token: handle.token,
      clientName: opts.clientName || 'dsh-gate-client',
      timeoutMs: opts.connectTimeoutMs === undefined ? 20000 : opts.connectTimeoutMs,
    });
    return { handle, client };
  } catch (err) {
    await handle.stop().catch(() => null);
    throw new StartupError('startup_failure: pipe answered the banner but hello/connect failed: ' + describeError(err), {
      stderr: handle.stderrText(),
      exitCode: handle.exitInfo() ? handle.exitInfo().code : undefined,
    });
  }
}

// ------------------------------------------------------------- temp dirs ---

export function makeTempRoot(label) {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-gates-' + label.toLowerCase() + '-'));
}

/** Delete a temp tree; Windows keeps handles briefly, so retry a few times. */
export function removeDirHard(dir, opts = {}) {
  if (!dir) return { ok: true, attempts: 0 };
  const attempts = opts.attempts === undefined ? 12 : opts.attempts;
  const delayMs = opts.delayMs === undefined ? 120 : opts.delayMs;
  let lastError = null;
  for (let i = 0; i < attempts; i += 1) {
    try {
      fs.rmSync(dir, { recursive: true, force: true, maxRetries: 1, retryDelay: 50 });
    } catch (err) {
      lastError = err;
    }
    if (!fs.existsSync(dir)) return { ok: true, attempts: i + 1, lastError: lastError ? describeError(lastError) : null };
    sleepSync(delayMs);
  }
  return { ok: !fs.existsSync(dir), attempts, lastError: lastError ? describeError(lastError) : 'still present' };
}

// -------------------------------------------------------- gate plumbing ---

export function selfPath() { return fileURLToPath(import.meta.url); }

function pushCheck(checks, name, ok, observed) {
  checks.push({ name, ok: ok === true, observed: observed === undefined ? null : observed });
  return ok === true;
}

export function summarize(checks, extra = '') {
  const failed = checks.filter((c) => !c.ok);
  const tail = extra ? '; ' + extra : '';
  if (failed.length === 0) return 'all ' + checks.length + ' checks passed' + tail;
  return failed.map((c) => c.name + ' -> observed=' + safeJson(c.observed, 500)).join('; ') + tail;
}

function resultOf(checks, extra, samples) {
  return {
    status: checks.every((c) => c.ok) ? 'PASS' : 'FAIL',
    detail: summarize(checks, extra),
    checks,
    samples: samples === undefined ? [] : samples,
  };
}

function jobParams(ctx, extra) {
  return Object.assign({ session_id: ctx.sessionId, mode: 'pipe' }, extra);
}

/** Read until the job reports a terminal state; every read is bounded by its own timeout. */
async function drainJob(ctx, jobId, deadlineMs) {
  const windowMs = Math.max(0, deadlineMs - Date.now());
  const record = { job_id: jobId, reads: 0, max_read_ms: 0, offset: 0, state: null, exit_code: null, total_written: 0, error: null };
  let offset = 0;
  while (Date.now() < deadlineMs) {
    const t0 = Date.now();
    let r;
    try {
      r = await ctx.client.readOutput(jobId, offset, 65536, { timeoutMs: 5000 });
    } catch (err) {
      record.error = describeError(err);
      break;
    }
    const dt = Date.now() - t0;
    record.reads += 1;
    if (dt > record.max_read_ms) record.max_read_ms = dt;
    if (typeof r.next_offset === 'number') offset = r.next_offset;
    if (typeof r.total_written === 'number') record.total_written = r.total_written;
    if (TERMINAL_STATES.has(r.state)) {
      record.state = r.state;
      record.exit_code = r.exit_code === undefined ? null : r.exit_code;
      break;
    }
    await sleep(25);
  }
  record.offset = offset;
  if (record.state === null && record.error === null) {
    record.error = 'read_deadline: no terminal state within the ' + Math.round(windowMs / 1000) + 's read window';
  }
  return record;
}

// ---------------------------------------------------------------- gate 1 ---

/**
 * Sample the handle facts a broker gate needs: one process handle count per
 * participant, plus the broker pid the server actually spawned.
 * @param {number} serverPid - sidecar server pid.
 * @returns {{ at_ms: number, server_pid: number, broker_pid: number|null, server: any, broker: any }} the facts.
 */
function sampleHandleFacts(serverPid) {
  const brokerPid = findBroker(serverPid);
  return {
    at_ms: Date.now(),
    server_pid: serverPid,
    broker_pid: brokerPid,
    server: handleCount(serverPid),
    broker: brokerPid === null ? { count: null, error: 'no_broker_child' } : handleCount(brokerPid),
  };
}

/**
 * G1: 50 concurrent short `git status` jobs plus 2 background jobs through one
 * `--serve` instance with its Helper Broker; 50/50 exit 0, no read hang, and the
 * burst leaves no handle growth behind in either the server or the broker.
 */
async function gateG1(ctx) {
  const checks = [];
  const startedAt = Date.now();
  const samples = [];
  const repo = path.join(ctx.tmpRoot, 'repo');
  fs.mkdirSync(repo, { recursive: true });
  try {
    execFileSync('git', ['init', '-q'], { cwd: repo, stdio: ['ignore', 'pipe', 'pipe'], timeout: 30000, windowsHide: true });
    fs.writeFileSync(path.join(repo, 'README.md'), '# gate repo\n');
  } catch (err) {
    pushCheck(checks, 'git_init', false, describeError(err) + ' stderr=' + safeJson(String(err.stderr || ''), 400));
    return resultOf(checks, 'cannot build the temp git repo', samples);
  }

  // Warm up before the baseline: the first job of a server allocates the per-connection buffers
  // and starts the broker, and those handles must not be charged to the burst. Without this the
  // delta sits exactly on the contract bound and the gate is flaky at the edge.
  let warmupError = null;
  try {
    const warm = await ctx.client.startJob(jobParams(ctx, {
      command: 'cmd /c exit 0',
      cwd: repo,
      done_condition: 'process.exit==0',
      log_path: path.join(ctx.logsDir, 'g1-warmup.log'),
      lease_ms: 30000,
      output_bytes_cap: 65536,
    }), { timeoutMs: 20000 });
    await ctx.client.stopJob(warm.job_id, { timeoutMs: 20000 });
  } catch (err) {
    warmupError = describeError(err);
  }
  if (warmupError !== null) samples.push({ step: 'warmup', error: warmupError });

  // Taken before the burst so the delta is attributable to the burst alone: one connection, two
  // long jobs and fifty short ones all opened and closed through the same server and broker.
  const preBurst = sampleHandleFacts(ctx.handle.pid);

  const specs = [];
  for (let i = 0; i < 50; i += 1) {
    specs.push({
      kind: 'short',
      params: jobParams(ctx, {
        command: 'git status',
        cwd: repo,
        done_condition: 'process.exit==0',
        log_path: path.join(ctx.logsDir, 'g1-short-' + i + '.log'),
        lease_ms: 60000,
        output_bytes_cap: 8388608,
        // Parallel `git status` must not fight over .git/index.lock; this is git's own opt-out.
        env: { GIT_OPTIONAL_LOCKS: '0' },
      }),
    });
  }
  for (let i = 0; i < 2; i += 1) {
    specs.push({
      kind: 'long',
      params: jobParams(ctx, {
        command: 'cmd /c ping -n 30 127.0.0.1 >nul',
        cwd: repo,
        done_condition: 'manual',
        log_path: path.join(ctx.logsDir, 'g1-long-' + i + '.log'),
        lease_ms: 180000,
        output_bytes_cap: 1048576,
      }),
    });
  }

  const startT0 = Date.now();
  const started = await Promise.all(specs.map(async (spec) => {
    try {
      const job = await ctx.client.startJob(spec.params, { timeoutMs: 25000 });
      return { kind: spec.kind, ok: true, job };
    } catch (err) {
      return { kind: spec.kind, ok: false, error: describeError(err) };
    }
  }));
  const startMs = Date.now() - startT0;
  const failedStarts = started.filter((s) => !s.ok);
  pushCheck(checks, 'start_job_52_accepted', failedStarts.length === 0, failedStarts.length === 0
    ? '52/52 accepted in ' + startMs + 'ms'
    : failedStarts.slice(0, 5).map((s) => s.error));
  samples.push({ step: 'start_burst', accepted: started.length - failedStarts.length, elapsed_ms: startMs });

  // The broker is spawned on demand, so the baseline that includes it has to wait
  // for it: a delta against a pid that did not exist yet proves nothing.
  let brokerBaseline = null;
  const brokerDeadline = Date.now() + 10000;
  while (Date.now() < brokerDeadline && brokerBaseline === null) {
    const sample = sampleHandleFacts(ctx.handle.pid);
    if (sample.broker_pid !== null && sample.broker.count !== null) brokerBaseline = sample;
    else await sleep(100);
  }
  const baseline = brokerBaseline ?? sampleHandleFacts(ctx.handle.pid);
  if (failedStarts.length === started.length) {
    return resultOf(checks, 'every start_job failed; nothing to observe', samples);
  }

  const shorts = started.filter((s) => s.kind === 'short' && s.ok);
  const longs = started.filter((s) => s.kind === 'long' && s.ok);
  const readDeadline = Date.now() + 60000;
  const drains = await Promise.all(shorts.map((s) => drainJob(ctx, s.job.job_id, readDeadline)));

  const settled = drains.filter((d) => d.state !== null).length;
  const exit0 = drains.filter((d) => d.state === 'completed' && d.exit_code === 0).length;
  const readHangs = drains.filter((d) => d.error !== null);
  const readSummary = drains.map((d) => ({
    job_id: d.job_id, state: d.state, exit_code: d.exit_code, reads: d.reads, max_read_ms: d.max_read_ms, error: d.error,
  }));

  pushCheck(checks, 'short_jobs_settled', settled === shorts.length, settled + '/' + shorts.length + ' settled');
  pushCheck(checks, 'short_jobs_exit0', exit0 === 50 && shorts.length === 50, exit0 + '/50 exit 0'
    + (exit0 === 50 ? '' : ' states=' + safeJson(readSummary.filter((r) => !(r.state === 'completed' && r.exit_code === 0)).slice(0, 6), 700)));
  pushCheck(checks, 'no_read_hang', readHangs.length === 0, readHangs.length === 0
    ? 'reads=' + drains.reduce((a, d) => a + d.reads, 0) + ' max_read_ms=' + Math.max(0, ...drains.map((d) => d.max_read_ms))
    : readHangs.slice(0, 5).map((d) => ({ job_id: d.job_id, error: d.error })));

  const healthSamples = [];
  for (const s of longs) {
    try {
      const h = await ctx.client.queryHealth(s.job.job_id, { timeoutMs: 10000 });
      healthSamples.push({
        job_id: s.job.job_id,
        state: h && h.health ? h.health.state : null,
        active_processes: h && h.health ? h.health.active_processes : null,
      });
    } catch (err) {
      healthSamples.push({ job_id: s.job.job_id, error: describeError(err) });
    }
  }
  pushCheck(checks, 'long_jobs_still_alive', longs.length === 2 && healthSamples.every((h) => ALIVE_STATES.has(h.state)), healthSamples);

  const stopSamples = [];
  for (const s of longs) {
    try {
      const r = await ctx.client.stopJob(s.job.job_id, { force: true, reason: 'gate G1 shutdown', timeoutMs: 30000 });
      stopSamples.push({ job_id: s.job.job_id, state: r.state, active_processes_after: r.active_processes_after, stages: r.stages });
    } catch (err) {
      stopSamples.push({ job_id: s.job.job_id, error: describeError(err) });
    }
  }
  pushCheck(checks, 'long_jobs_stoppable', longs.length === 2 && stopSamples.every((s) => s.state === 'cancelled'), stopSamples);

  // Teardown is asynchronous by design: give the server one settle window before
  // the final handle sample, then compare against the pre-burst baseline.
  await sleep(500);
  const final = sampleHandleFacts(ctx.handle.pid);
  const serverDelta = final.server.count !== null && preBurst.server.count !== null
    ? final.server.count - preBurst.server.count
    : null;
  const brokerDelta = final.broker.count !== null && baseline.broker.count !== null
    ? final.broker.count - baseline.broker.count
    : null;
  const brokerPid = baseline.broker_pid !== null ? baseline.broker_pid : final.broker_pid;
  pushCheck(checks, 'helper_broker_live', brokerPid !== null && baseline.broker_pid !== null, {
    baseline_broker_pid: baseline.broker_pid,
    final_broker_pid: final.broker_pid,
    children: childProcesses(ctx.handle.pid).map(row => row.CommandLine.slice(0, 120)),
  });
  pushCheck(checks, 'handle_delta_within_8', serverDelta !== null && serverDelta <= 8
    && (brokerDelta === null || brokerDelta <= 8), {
    server_baseline: preBurst.server.count,
    server_final: final.server.count,
    server_delta: serverDelta,
    broker_baseline: baseline.broker.count,
    broker_final: final.broker.count,
    broker_delta: brokerDelta,
  });
  samples.push({ step: 'handle_delta', pre_burst: preBurst, baseline, final, server_delta: serverDelta, broker_delta: brokerDelta });

  const elapsed = Date.now() - startedAt;
  pushCheck(checks, 'within_120s_budget', elapsed <= 120000, elapsed + 'ms');
  samples.push(...readSummary, { step: 'long_health', health: healthSamples }, { step: 'long_stop', stop: stopSamples });
  return resultOf(checks, 'elapsed=' + elapsed + 'ms broker=' + String(brokerPid) + ' server_delta=' + String(serverDelta), samples);
}

// ---------------------------------------------------------------- gate 2 ---

/** G2: a child client dies mid-job; reattach, reconcile must prove the job alive, stop must reach 0 procs. */
async function gateG2(ctx) {
  const checks = [];
  const samples = [];
  const cwd = path.join(ctx.tmpRoot, 'g2-cwd');
  fs.mkdirSync(cwd, { recursive: true });
  const outFile = path.join(ctx.tmpRoot, 'g2-child-job.json');
  const logPath = path.join(ctx.logsDir, 'g2-long.log');
  const env = Object.assign({}, process.env, {
    DSH_GATE_PIPE: ctx.handle.pipe,
    DSH_GATE_TOKEN: ctx.handle.token,
    DSH_GATE_SESSION: ctx.sessionId,
    DSH_GATE_CWD: cwd,
    DSH_GATE_LOG: logPath,
    DSH_GATE_OUT: outFile,
  });
  const child = spawn(process.execPath, [selfPath(), '--as-client'], {
    cwd: process.cwd(), windowsHide: true, stdio: ['ignore', 'pipe', 'pipe'], env,
  });
  let childStdout = '';
  let childStderr = '';
  child.stdout.setEncoding('utf8');
  child.stdout.on('data', (chunk) => { childStdout += chunk; });
  child.stderr.setEncoding('utf8');
  child.stderr.on('data', (chunk) => { childStderr += chunk; });

  const exit = await new Promise((resolve) => {
    const timer = setTimeout(() => {
      killTree(child.pid);
      resolve({ code: null, signal: null, timedOut: true });
    }, 30000);
    child.once('exit', (code, signal) => { clearTimeout(timer); resolve({ code, signal, timedOut: false }); });
    child.once('error', (err) => { clearTimeout(timer); resolve({ code: null, signal: null, timedOut: false, error: describeError(err) }); });
  });
  samples.push({ step: 'crash_child', exit, stdout: childStdout.slice(0, 300), stderr: childStderr.slice(-400) });

  if (exit.timedOut) {
    pushCheck(checks, 'crash_child_died', false, 'still running after 30s, tree-killed by the harness');
    return resultOf(checks, 'the crash child never self-terminated', samples);
  }
  pushCheck(checks, 'crash_child_died', exit.code !== 0 || exit.signal !== null, { code: exit.code, signal: exit.signal });

  let payload = null;
  let payloadError = null;
  try { payload = JSON.parse(fs.readFileSync(outFile, 'utf8')); } catch (err) { payloadError = describeError(err); }
  pushCheck(checks, 'crash_child_started_job', !!(payload && payload.job_id), payload || payloadError || childStderr.slice(-300));
  if (!payload || !payload.job_id) {
    return resultOf(checks, 'the crashed child left no job id, cannot reconcile', samples);
  }
  const jobId = payload.job_id;

  let reattachError = null;
  try { await ctx.reconnect(); } catch (err) { reattachError = describeError(err); }
  pushCheck(checks, 'reattach_after_crash', reattachError === null, reattachError || 'new connection authenticated');
  if (reattachError) return resultOf(checks, 'cannot inspect the job without a live connection', samples);

  const rec = await ctx.client.reconcile({ timeoutMs: 30000 });
  const entry = (rec.reconciled || []).find((r) => r.job_id === jobId) || null;
  samples.push({ step: 'reconcile', entry, reconciled_count: (rec.reconciled || []).length, quarantined_cwd: rec.quarantined_cwd || [] });
  pushCheck(checks, 'reconcile_reports_job', !!entry, entry || 'job_id ' + jobId + ' missing from reconcile.reconciled');
  pushCheck(checks, 'process_seq_matched', !!entry && entry.process_seq_matched === true, entry ? entry.process_seq_matched : null);
  pushCheck(checks, 'verdict_alive', !!entry && entry.verdict === 'alive', entry ? entry.verdict : null);

  let healthBefore = null;
  try { healthBefore = await ctx.client.queryHealth(jobId, { timeoutMs: 15000 }); } catch (err) { healthBefore = { error: describeError(err) }; }
  samples.push({ step: 'health_before_stop', healthBefore });

  let stop = null;
  let stopError = null;
  try {
    stop = await ctx.client.stopJob(jobId, { force: true, reason: 'gate G2 crash reconcile', timeoutMs: 60000 });
  } catch (err) {
    stopError = describeError(err);
  }
  samples.push({ step: 'stop', stop, stopError });
  pushCheck(checks, 'stop_returns_cancelled', !!stop && stop.state === 'cancelled', stop ? stop.state : stopError);
  pushCheck(checks, 'active_processes_after_zero', !!stop && stop.active_processes_after === 0, stop ? stop.active_processes_after : stopError);

  let healthAfter = null;
  try { healthAfter = await ctx.client.queryHealth(jobId, { timeoutMs: 15000 }); } catch (err) { healthAfter = { error: describeError(err) }; }
  samples.push({ step: 'health_after_stop', healthAfter });
  return resultOf(checks, 'job=' + jobId, samples);
}

// ---------------------------------------------------------------- gate 3 ---

/** Heuristic: drop path-shaped strings so a temp path cannot fake a quota keyword match. */
function looksLikePath(text) {
  return text.length > 3 && (text.includes('\\') || text.includes('/')) && !text.includes(' ');
}

/** G3: a log flood must hit output_bytes_cap, settle itself, and stay on disk under cap + 1 MiB. */
/** Collect failure-ish strings (failure_class / notes / message / kind) from an event payload. */
function collectFailureText(node, out, depth = 0) {
  if (depth > 5 || node === null || node === undefined) return;
  if (typeof node === 'string') {
    if (!looksLikePath(node)) out.push(node);
    return;
  }
  if (Array.isArray(node)) {
    for (const item of node) collectFailureText(item, out, depth + 1);
    return;
  }
  if (typeof node === 'object') {
    for (const [key, value] of Object.entries(node)) {
      if (typeof value === 'string') {
        if (/failure|note|error|reason|class|state|kind|message/i.test(key) && !looksLikePath(value)) out.push(value);
      } else if (value !== null && typeof value === 'object') {
        collectFailureText(value, out, depth + 1);
      }
    }
  }
}

async function gateG3(ctx) {
  const checks = [];
  const samples = [];
  const startedAt = Date.now();
  const cap = 16 * 1024 * 1024;
  const slack = 1024 * 1024;
  const cwd = path.join(ctx.tmpRoot, 'g3-cwd');
  fs.mkdirSync(cwd, { recursive: true });
  const logPath = path.join(ctx.logsDir, 'g3-flood.log');
  const command = 'cmd /c for /L %i in (1,1,100000000) do @echo 0123456789012345678901234567890123456789';
  let job;
  try {
    job = await ctx.client.startJob(jobParams(ctx, {
      command, cwd, done_condition: 'log cap reached', log_path: logPath, output_bytes_cap: cap, lease_ms: 120000,
    }), { timeoutMs: 25000 });
  } catch (err) {
    pushCheck(checks, 'flood_job_started', false, describeError(err));
    return resultOf(checks, 'cannot start the flood job', samples);
  }
  const jobId = job.job_id;
  pushCheck(checks, 'flood_job_started', true, { job_id: jobId, state: job.state, cap });

  const deadline = Date.now() + 80000;
  let view = null;
  let logSize = 0;
  let peakLogSize = 0;
  let polls = 0;
  let lastState = null;
  let terminal = null;
  while (Date.now() < deadline) {
    polls += 1;
    await sleep(150);
    try {
      const list = await ctx.client.listJobs(ctx.sessionId, { timeoutMs: 10000 });
      const found = (list.jobs || []).find((j) => j.job_id === jobId);
      if (found) view = found;
    } catch (err) {
      samples.push({ step: 'list_jobs_error', error: describeError(err) });
    }
    try { logSize = fs.statSync(logPath).size; } catch (err) {
      if (err.code !== 'ENOENT') samples.push({ step: 'log_stat_error', error: describeError(err) });
    }
    if (logSize > peakLogSize) peakLogSize = logSize;
    if (view && view.state !== lastState) {
      lastState = view.state;
      samples.push({ step: 'state', polls, at_ms: Date.now() - startedAt, state: view.state, log_size: logSize, output_bytes_written: view.output_bytes_written });
    }
    if (view && TERMINAL_STATES.has(view.state)) { terminal = view; break; }
  }
  samples.push({ step: 'poll_summary', polls, peak_log_size: peakLogSize, final_log_size: logSize, terminal_state: terminal ? terminal.state : null });

  let events = [];
  try {
    const replay = await ctx.client.attachEvents(-1, { limit: 1000, timeoutMs: 20000 });
    events = (replay.events || []).filter((e) => e.job_id === jobId);
  } catch (err) {
    samples.push({ step: 'attach_events_error', error: describeError(err) });
  }
  const evidence = [];
  for (const event of events) {
    if (typeof event.kind === 'string') evidence.push(event.kind);
    try { collectFailureText(JSON.parse(event.payload_json || '{}'), evidence); } catch (err) { evidence.push(String(event.payload_json || '')); }
  }
  for (const key of ['failure_class', 'error', 'notes', 'reason', 'message']) {
    if (terminal && typeof terminal[key] === 'string') evidence.push(terminal[key]);
  }
  const quotaPattern = /quota|output|cap|byte|limit|oversize|truncat/i;
  const matched = evidence.filter((text) => quotaPattern.test(text)).slice(0, 8);
  samples.push({ step: 'evidence', event_count: events.length, matched, sample: evidence.slice(0, 12) });

  const finalState = terminal ? terminal.state : null;
  pushCheck(checks, 'settled_within_budget', terminal !== null, terminal ? finalState + ' after ' + (Date.now() - startedAt) + 'ms' : 'still ' + String(view && view.state) + ' after 80s of polling');
  pushCheck(checks, 'terminal_state_is_quota_like', finalState === 'cancelled' || finalState === 'failed', finalState);
  pushCheck(checks, 'failure_evidence_names_quota_or_output', matched.length > 0, matched.length > 0 ? matched : { searched: evidence.slice(0, 10) });
  pushCheck(checks, 'log_on_disk_within_cap_plus_1MiB', logSize <= cap + slack && peakLogSize <= cap + slack, { final_log_size: logSize, peak_log_size: peakLogSize, cap, slack });
  pushCheck(checks, 'flood_actually_reached_cap', peakLogSize >= Math.floor(cap * 0.9), 'peak=' + peakLogSize + ' (>=90% of ' + cap + ' expected)');
  return resultOf(checks, 'job=' + jobId + ' peak_log=' + peakLogSize + ' final_log=' + logSize, samples);
}

// ---------------------------------------------------------------- gate 4 ---

/** G4: a 3-level tree holds the cwd; right after stop_job returns cancelled the directory must delete. */
async function gateG4(ctx) {
  const checks = [];
  const samples = [];
  const cwd = path.join(ctx.tmpRoot, 'g4-cwd');
  fs.mkdirSync(cwd, { recursive: true });
  const holdPath = path.join(cwd, 'hold.txt');
  const logPath = path.join(ctx.logsDir, 'g4-tree.log');
  const inner = "const fs=require('fs');const fd=fs.openSync('hold.txt','w');fs.writeSync(fd,'held');setInterval(()=>{},1000)";
  const command = 'cmd /c cmd /c node -e "' + inner + '"';
  let job;
  try {
    job = await ctx.client.startJob(jobParams(ctx, {
      command, cwd, done_condition: 'manual', log_path: logPath, lease_ms: 120000, output_bytes_cap: 1048576,
    }), { timeoutMs: 25000 });
  } catch (err) {
    pushCheck(checks, 'tree_job_started', false, describeError(err));
    return resultOf(checks, 'cannot start the tree job', samples);
  }
  const jobId = job.job_id;
  const deadline = Date.now() + 25000;
  const holdWaitDeadline = Date.now() + 10000;
  let health = null;
  let state = job.state;
  let holdSeen = fs.existsSync(holdPath);
  while (Date.now() < deadline) {
    await sleep(100);
    try {
      const h = await ctx.client.queryHealth(jobId, { timeoutMs: 10000 });
      health = h.health;
      state = health.state;
    } catch (err) {
      samples.push({ step: 'health_error', error: describeError(err) });
    }
    if (fs.existsSync(holdPath)) holdSeen = true;
    if (holdSeen && state === 'working') break;
    // A sidecar that never creates the file cannot pass; fail fast instead of burning 25s.
    if (!holdSeen && state !== null && Date.now() > holdWaitDeadline) break;
  }
  samples.push({ step: 'tree_ready', state, active_processes: health ? health.active_processes : null, hold_file: holdSeen, command });
  pushCheck(checks, 'tree_started_working', state === 'working', state);
  pushCheck(checks, 'tree_opened_file_in_cwd', holdSeen, holdSeen ? holdPath.replace(ctx.tmpRoot, '<tmp>') : 'hold.txt never appeared in the job cwd');

  let stop = null;
  let stopError = null;
  const stopT0 = Date.now();
  try {
    stop = await ctx.client.stopJob(jobId, { force: true, reason: 'gate G4 immediate rmdir', timeoutMs: 60000 });
  } catch (err) {
    stopError = describeError(err);
  }
  const stopMs = Date.now() - stopT0;
  pushCheck(checks, 'stop_returns_cancelled', !!stop && stop.state === 'cancelled', stop ? stop.state : stopError);

  const rmT0 = Date.now();
  const delayAfterStopMs = rmT0 - (stopT0 + stopMs);
  let rmError = null;
  let rmOk = false;
  try {
    fs.rmSync(cwd, { recursive: true, force: true });
    rmOk = !fs.existsSync(cwd);
  } catch (err) {
    rmError = err;
    rmOk = false;
  }
  const rmMs = Date.now() - rmT0;
  samples.push({
    step: 'rmdir',
    stop_ms: stopMs,
    delay_after_stop_ms: delayAfterStopMs,
    rm_ms: rmMs,
    rm_ok: rmOk,
    rm_error: rmError ? { code: rmError.code, errno: rmError.errno, syscall: rmError.syscall, path: String(rmError.path || '').replace(ctx.tmpRoot, '<tmp>') } : null,
    stop: stop ? { state: stop.state, active_processes_after: stop.active_processes_after, stages: stop.stages } : null,
  });
  pushCheck(checks, 'immediate_rmdir_succeeded', rmOk && rmError === null, rmError
    ? describeError(rmError)
    : 'removed in ' + rmMs + 'ms, ' + delayAfterStopMs + 'ms after stop_job returned');
  pushCheck(checks, 'no_busy_eperm_sharing_violation', rmError === null, rmError ? { code: rmError.code, errno: rmError.errno } : 'none');
  return resultOf(checks, 'job=' + jobId + ' stop_ms=' + stopMs + ' rm_ms=' + rmMs, samples);
}

// ---------------------------------------------------------------- gate 5 ---

/**
 * Replay registry events until one matches, or the deadline passes.
 *
 * `attach_events` is a replay, not a subscription, so a gate that wants to prove
 * a push event was really emitted has to keep replaying from the retained head
 * and stop at the first match.
 * @param {any} ctx - gate context.
 * @param {string} jobId - job whose events matter.
 * @param {(event: { kind: string, payload: any }) => boolean} predicate - match test.
 * @param {number} deadlineMs - absolute deadline.
 * @returns {Promise<{ kind: string, payload: any }|null>} the first matching event.
 */
async function waitForEvent(ctx, jobId, predicate, deadlineMs) {
  while (Date.now() < deadlineMs) {
    try {
      const replay = await ctx.client.attachEvents(-1, { limit: 1000, timeoutMs: 10000 });
      for (const event of replay.events || []) {
        if (event.job_id !== jobId) continue;
        let payload = {};
        try { payload = JSON.parse(event.payload_json || '{}'); } catch (err) { payload = {}; }
        const candidate = { kind: String(event.kind || ''), payload };
        if (predicate(candidate)) return candidate;
      }
    } catch (err) {
      /* a replay during a transition can race the registry; retry until the deadline */
    }
    await sleep(100);
  }
  return null;
}

/**
 * Read one job row from `list_jobs`, with the live fencing token and state.
 * @param {any} ctx - gate context.
 * @param {string} jobId - job to find.
 * @returns {Promise<Record<string, any>|null>} the row, or null.
 */
async function jobRow(ctx, jobId) {
  try {
    const list = await ctx.client.listJobs(ctx.sessionId, { timeoutMs: 10000 });
    return (list.jobs || []).find((row) => row.job_id === jobId) || null;
  } catch (err) {
    return null;
  }
}

/** G5: a ConPTY job produces console output over JSON-RPC and stops on the 0x03 path. */
async function gateG5(ctx) {
  const checks = [];
  const samples = [];
  const startedAt = Date.now();
  const cwd = path.join(ctx.tmpRoot, 'g5-cwd');
  fs.mkdirSync(cwd, { recursive: true });
  const marker = 'CONPTY_LIVE_READY';
  let job;
  try {
    job = await ctx.client.startJob(jobParams(ctx, {
      mode: 'conpty',
      command: 'cmd /c echo ' + marker + ' & ping -n 60 127.0.0.1 >nul',
      cwd,
      done_condition: 'manual',
      log_path: path.join(ctx.logsDir, 'g5-conpty.log'),
      lease_ms: 120000,
      output_bytes_cap: 1048576,
    }), { timeoutMs: 25000 });
  } catch (err) {
    pushCheck(checks, 'conpty_job_started', false, describeError(err));
    return resultOf(checks, 'cannot start the ConPTY job', samples);
  }
  const jobId = job.job_id;
  pushCheck(checks, 'conpty_job_started', true, { job_id: jobId, mode: 'conpty', state: job.state });

  // Console bytes travel the same read_output path as a pipe job's log; a mode
  // that silently falls back to pipes would still pass "state working", so the
  // marker in the byte stream is the actual evidence.
  let offset = 0;
  let text = '';
  let observedAt = null;
  const deadline = Date.now() + 25000;
  while (Date.now() < deadline) {
    let read;
    try {
      read = await ctx.client.readOutput(jobId, offset, 65536, { timeoutMs: 5000 });
    } catch (err) {
      samples.push({ step: 'read_error', error: describeError(err) });
      break;
    }
    if (typeof read.data_b64 === 'string' && read.data_b64.length > 0) {
      text += Buffer.from(read.data_b64, 'base64').toString('utf8');
    }
    if (typeof read.next_offset === 'number') offset = read.next_offset;
    if (text.includes(marker)) { observedAt = Date.now(); break; }
    if (TERMINAL_STATES.has(read.state)) break;
    await sleep(25);
  }
  samples.push({ step: 'console_output', bytes: text.length, sample: text.slice(0, 240), at_ms: observedAt === null ? null : observedAt - startedAt });
  pushCheck(checks, 'console_output_observed', observedAt !== null, observedAt !== null
    ? marker + ' at ' + (observedAt - startedAt) + 'ms, ' + text.length + ' bytes'
    : { bytes: text.length, sample: text.slice(0, 200) });

  let stop = null;
  let stopError = null;
  const stopT0 = Date.now();
  try {
    stop = await ctx.client.stopJob(jobId, { force: true, reason: 'gate G5 ConPTY 0x03', timeoutMs: 45000 });
  } catch (err) {
    stopError = describeError(err);
  }
  const stopMs = Date.now() - stopT0;
  samples.push({ step: 'stop', stop_ms: stopMs, stop: stop === null ? null : { state: stop.state, active_processes_after: stop.active_processes_after, stages: stop.stages }, stopError });
  pushCheck(checks, 'stop_returns_cancelled', stop !== null && stop.state === 'cancelled', stop === null ? stopError : stop.state);
  pushCheck(checks, 'active_processes_after_zero', stop !== null && stop.active_processes_after === 0, stop === null ? stopError : stop.active_processes_after);
  return resultOf(checks, 'job=' + jobId + ' stop_ms=' + stopMs, samples);
}

// ---------------------------------------------------------------- gate 6 ---

/** G6: a silent CPU/disk worker is auto-renewed past its lease and completes (R8). */
async function gateG6(ctx) {
  const checks = [];
  const samples = [];
  const startedAt = Date.now();
  const cwd = path.join(ctx.tmpRoot, 'g6-cwd');
  fs.mkdirSync(cwd, { recursive: true });
  // Silent for its whole life: no output, no CPU spin, no disk. A watchdog that
  // keys on silence would kill it; the lease renewal loop must keep it alive.
  const command = 'node -e "setTimeout(function () {}, 1500)"';
  let job;
  try {
    job = await ctx.client.startJob(jobParams(ctx, {
      command,
      cwd,
      done_condition: 'process.exit==0',
      log_path: path.join(ctx.logsDir, 'g6-quiet.log'),
      lease_ms: 400,
      output_bytes_cap: 1048576,
    }), { timeoutMs: 25000 });
  } catch (err) {
    pushCheck(checks, 'quiet_job_started', false, describeError(err));
    return resultOf(checks, 'cannot start the quiet job', samples);
  }
  const jobId = job.job_id;
  pushCheck(checks, 'quiet_job_started', true, { job_id: jobId, lease_ms: 400 });

  const tokens = [startingToken(job)];
  const states = [];
  let terminal = null;
  const deadline = Date.now() + 25000;
  while (Date.now() < deadline) {
    const row = await jobRow(ctx, jobId);
    if (row !== null) {
      if (typeof row.state === 'string' && row.state !== states[states.length - 1]) states.push(row.state);
      if (Number.isSafeInteger(row.fencing_token)) tokens.push(row.fencing_token);
      if (TERMINAL_STATES.has(row.state)) { terminal = row; break; }
    }
    await sleep(100);
  }
  const maxToken = Math.max(...tokens.filter(Number.isSafeInteger));
  const distinct = [...new Set(tokens.filter(Number.isSafeInteger))].length;
  samples.push({ step: 'lease_history', tokens, distinct_tokens: distinct, states, terminal_state: terminal === null ? null : terminal.state, at_ms: Date.now() - startedAt });
  pushCheck(checks, 'job_terminated_by_itself', terminal !== null, terminal === null ? 'still ' + String(states[states.length - 1]) + ' after 25s' : terminal.state);
  pushCheck(checks, 'ended_completed', terminal !== null && terminal.state === 'completed', terminal === null ? null : { state: terminal.state, exit_code: terminal.exit_code });
  pushCheck(checks, 'lease_renewed_at_least_4_times', maxToken >= 4, { max_token: maxToken, distinct_tokens: distinct, tokens });
  // R8 says a quiet job is never killed for being quiet. A transient
  // `suspected_stall` is the watchdog doing its job before the renewal verdict
  // lands, so it is recorded rather than forbidden; being killed is not.
  pushCheck(checks, 'quiet_job_never_killed', !states.includes('cancelled')
    && (terminal === null || terminal.failure_class !== 'watchdog_terminated'),
    { states, failure_class: terminal === null ? null : terminal.failure_class });
  return resultOf(checks, 'job=' + jobId + ' max_token=' + maxToken + ' states=' + states.join('>'), samples);
}

/** The fencing token a `start_job` result carried, for the first sample. */
function startingToken(job) {
  return Number.isSafeInteger(job && job.fencing_token) ? job.fencing_token : 0;
}

// ---------------------------------------------------------------- gate 7 ---

/** G7: a 0-CPU/0-IO sleeper stalls, escalates, refuses a stale verdict, and stops on a fresh one. */
async function gateG7(ctx) {
  const checks = [];
  const samples = [];
  const startedAt = Date.now();
  const cwd = path.join(ctx.tmpRoot, 'g7-cwd');
  fs.mkdirSync(cwd, { recursive: true });
  // A sleeper consumes no CPU and touches no disk, which is what a stall probe
  // can actually see; a busy-wait would look like work.
  const command = 'node -e "setTimeout(function () {}, 60000)"';
  let job;
  try {
    job = await ctx.client.startJob(jobParams(ctx, {
      command,
      cwd,
      done_condition: 'manual',
      log_path: path.join(ctx.logsDir, 'g7-sleeper.log'),
      lease_ms: 400,
      output_bytes_cap: 1048576,
    }), { timeoutMs: 25000 });
  } catch (err) {
    pushCheck(checks, 'sleeper_started', false, describeError(err));
    return resultOf(checks, 'cannot start the sleeper', samples);
  }
  const jobId = job.job_id;
  pushCheck(checks, 'sleeper_started', true, { job_id: jobId, lease_ms: 400 });

  const stallDeadline = Date.now() + 30000;
  let stallRow = null;
  let stallStates = [];
  while (Date.now() < stallDeadline) {
    const row = await jobRow(ctx, jobId);
    if (row !== null) {
      if (row.state !== stallStates[stallStates.length - 1]) stallStates.push(row.state);
      if (row.state === 'suspected_stall') { stallRow = row; break; }
      if (TERMINAL_STATES.has(row.state)) break;
    }
    await sleep(100);
  }
  pushCheck(checks, 'state_becomes_suspected_stall', stallRow !== null, { states: stallStates, at_ms: Date.now() - startedAt });

  const escalation = stallRow === null ? null : await waitForEvent(ctx, jobId,
    event => event.kind === 'watchdog_escalation', Date.now() + 15000);
  pushCheck(checks, 'watchdog_escalation_event', escalation !== null, escalation === null ? 'no watchdog_escalation event for ' + jobId : escalation.payload);
  samples.push({ step: 'escalation', event: escalation, states: stallStates });
  if (stallRow === null) return resultOf(checks, 'job never reached suspected_stall', samples);

  // A verdict minted against the previous token must be refused: that refusal is
  // the whole reason the verdict carries a token.
  const current = Number.isSafeInteger(stallRow.fencing_token) ? stallRow.fencing_token : 1;
  const staleToken = Math.max(0, current - 1);
  let staleError = null;
  try {
    await ctx.client.applyWatchdogVerdict(jobId, { expectedFencingToken: staleToken, verdict: 'RENEW_LEASE', reason: 'gate stale CAS', timeoutMs: 20000 });
  } catch (err) {
    staleError = err;
  }
  samples.push({ step: 'stale_verdict', expected: staleToken, current, error: staleError === null ? null : describeError(staleError), data: staleError && staleError.data });
  pushCheck(checks, 'stale_verdict_refused_with_32009', staleError !== null && staleError.rpcCode === -32009,
    staleError === null ? 'the stale verdict was accepted' : { rpc_code: staleError.rpcCode, data: staleError.data });
  pushCheck(checks, 'stale_error_carries_current_token', staleError !== null && staleError.data !== undefined
    && Number.isSafeInteger(staleError.data.current_fencing_token), staleError === null ? null : staleError.data);

  // The fresh verdict is the only one allowed to stop a job; a token race means
  // re-reading and retrying with the live token, which is what the CAS demands.
  let stop = null;
  let stopError = null;
  for (let attempt = 0; attempt < 3 && stop === null; attempt += 1) {
    const row = await jobRow(ctx, jobId);
    const token = row !== null && Number.isSafeInteger(row.fencing_token) ? row.fencing_token : current;
    try {
      stop = await ctx.client.applyWatchdogVerdict(jobId, {
        expectedFencingToken: token,
        verdict: 'TERMINATE_AND_POSTMORTEM',
        reason: 'gate G7 watchdog terminated',
        timeoutMs: 60000,
      });
    } catch (err) {
      stopError = describeError(err);
      if (err.rpcCode !== -32009) break;
    }
  }
  samples.push({ step: 'terminate_verdict', stop, stopError });
  pushCheck(checks, 'verdict_stops_the_job', stop !== null && stop.stopped === true, stop === null ? stopError : { state: stop.state, stopped: stop.stopped });
  pushCheck(checks, 'failure_class_is_watchdog_terminated', stop !== null && stop.failure_class === 'watchdog_terminated', stop === null ? stopError : stop.failure_class);
  pushCheck(checks, 'terminal_state_cancelled', stop !== null && stop.state === 'cancelled', stop === null ? stopError : stop.state);

  let health = null;
  try { health = await ctx.client.queryHealth(jobId, { timeoutMs: 15000 }); } catch (err) { health = { error: describeError(err) }; }
  samples.push({ step: 'health_after_stop', health });
  pushCheck(checks, 'active_processes_after_zero', health !== null && health.health !== undefined
    && health.health.active_processes === 0, health === null ? null : health.health);
  return resultOf(checks, 'job=' + jobId + ' token=' + current, samples);
}

// ---------------------------------------------------------------- gate 8 ---

/** G8: repetitive error spam escalates as a livelock, and a log monitor wakes in under 150 ms. */
async function gateG8(ctx) {
  const checks = [];
  const samples = [];
  const startedAt = Date.now();
  const cwd = path.join(ctx.tmpRoot, 'g8-cwd');
  fs.mkdirSync(cwd, { recursive: true });

  // Part 1: the same line forever. Template novelty collapses, which is what a
  // livelock looks like from the outside; the job must be escalated, not killed.
  let spam;
  try {
    spam = await ctx.client.startJob(jobParams(ctx, {
      command: 'cmd /c for /L %i in (1,1,20000000) do @echo ERROR identical failure line',
      cwd,
      done_condition: 'log cap reached',
      log_path: path.join(ctx.logsDir, 'g8-spam.log'),
      lease_ms: 120000,
      output_bytes_cap: 8388608,
    }), { timeoutMs: 25000 });
  } catch (err) {
    pushCheck(checks, 'spam_job_started', false, describeError(err));
    return resultOf(checks, 'cannot start the spam job', samples);
  }
  const spamId = spam.job_id;
  pushCheck(checks, 'spam_job_started', true, { job_id: spamId });

  let livelockSeen = null;
  const livelockDeadline = Date.now() + 40000;
  while (Date.now() < livelockDeadline) {
    let health = null;
    try { health = await ctx.client.queryHealth(spamId, { timeoutMs: 8000 }); } catch (err) { /* retry */ }
    const sample = health === null ? null : health.health;
    if (sample !== null && sample !== undefined && sample.drain3_livelock === true) {
      livelockSeen = sample;
      break;
    }
    const row = await jobRow(ctx, spamId);
    if (row !== null && TERMINAL_STATES.has(row.state)) break;
    await sleep(100);
  }
  const livelockEvent = livelockSeen === null ? await waitForEvent(ctx, spamId,
    event => event.kind === 'watchdog_escalation', Date.now() + 5000) : null;
  samples.push({ step: 'livelock', health: livelockSeen, event: livelockEvent });
  pushCheck(checks, 'drain3_livelock_detected', livelockSeen !== null || livelockEvent !== null,
    livelockSeen !== null ? livelockSeen : (livelockEvent === null ? 'no livelock signal within 40s' : livelockEvent.payload));
  try { await ctx.client.stopJob(spamId, { force: true, reason: 'gate G8 livelock', timeoutMs: 45000 }); } catch (err) { samples.push({ step: 'spam_stop_error', error: describeError(err) }); }

  // Part 2: a monitor must be woken by the log sink, not by its own timer.
  const marker = 'WAKE_MARK_OK';
  let markerJob;
  try {
    markerJob = await ctx.client.startJob(jobParams(ctx, {
      command: 'cmd /c ping -n 3 127.0.0.1 >nul & echo ' + marker,
      cwd,
      done_condition: 'process.exit==0',
      log_path: path.join(ctx.logsDir, 'g8-marker.log'),
      lease_ms: 120000,
      output_bytes_cap: 1048576,
    }), { timeoutMs: 25000 });
  } catch (err) {
    pushCheck(checks, 'marker_job_started', false, describeError(err));
    return resultOf(checks, 'cannot start the marker job', samples);
  }
  const markerId = markerJob.job_id;
  pushCheck(checks, 'marker_job_started', true, { job_id: markerId });

  // A competing reader timestamps when the marker bytes became visible; the
  // monitor must beat it by less than 150 ms, which is the contract's bound.
  let markerSeenAt = null;
  let readerOffset = 0;
  let readerText = '';
  const reader = (async () => {
    const readerDeadline = Date.now() + 20000;
    while (Date.now() < readerDeadline && markerSeenAt === null) {
      try {
        const read = await ctx.client.readOutput(markerId, readerOffset, 65536, { timeoutMs: 5000 });
        if (typeof read.data_b64 === 'string' && read.data_b64.length > 0) {
          readerText += Buffer.from(read.data_b64, 'base64').toString('utf8');
        }
        if (typeof read.next_offset === 'number') readerOffset = read.next_offset;
        if (readerText.includes(marker)) markerSeenAt = Date.now();
      } catch (err) {
        /* retry until the reader deadline */
      }
      await sleep(5);
    }
  })();

  const monitorT0 = Date.now();
  let monitor = null;
  let monitorError = null;
  try {
    monitor = await ctx.client.monitorJob(markerId, { regexPattern: marker, fromOffset: 0, timeoutMs: 15000 });
  } catch (err) {
    monitorError = describeError(err);
  }
  const monitorMs = Date.now() - monitorT0;
  await reader;
  // Clock alignment between the reader loop and this frame can make the raw difference a hair
  // negative, so clamp at zero; the contract bound is 100 ms and a poll-based implementation
  // would drift past it.
  let wakeLatencyMs = markerSeenAt === null ? null : monitorMs - (markerSeenAt - monitorT0);
  if (wakeLatencyMs !== null && wakeLatencyMs < 0) wakeLatencyMs = 0;
  samples.push({ step: 'monitor', monitor, monitorError, monitor_ms: monitorMs, marker_seen_ms: markerSeenAt === null ? null : markerSeenAt - monitorT0, wake_latency_ms: wakeLatencyMs });
  pushCheck(checks, 'monitor_matched_the_log_line', monitor !== null && monitor.matched === true && monitor.reason === 'regex_match',
    monitor === null ? monitorError : { matched: monitor.matched, reason: monitor.reason, line: monitor.matched_line });
  pushCheck(checks, 'monitor_woke_under_100ms', wakeLatencyMs !== null && wakeLatencyMs < 100,
    { wake_latency_ms: wakeLatencyMs, monitor_ms: monitorMs });
  return resultOf(checks, 'spam=' + spamId + ' monitor=' + String(wakeLatencyMs) + 'ms', samples);
}

/**
 * G9: a child that exits immediately still reports its exit code.
 *
 * The helper used to drop its process handle as soon as the spawn reply was written, so a child that
 * exited first took the process object with it: `OpenProcess` by pid then failed with
 * `ERROR_INVALID_PARAMETER` and the job settled `failed` with `exit_code: null` although it had
 * exited 0 (`docs/FINDING_EXIT_CODE_OBSERVABILITY.md`). The reply now carries a handle duplicated
 * into the caller, so two waves of sixty immediate exits must every one land as `completed`/0.
 */
async function gateG9(ctx) {
  const checks = [];
  const samples = [];
  const cwd = path.join(ctx.tmpRoot, 'g9-cwd');
  fs.mkdirSync(cwd, { recursive: true });
  const waves = 2;
  const perWave = 60;
  const total = waves * perWave;
  const bad = [];
  let exit0Total = 0;
  for (let wave = 0; wave < waves; wave += 1) {
    const started = await Promise.all(Array.from({ length: perWave }, async (_unused, index) => {
      try {
        const job = await ctx.client.startJob(jobParams(ctx, {
          command: 'cmd /c exit 0',
          cwd,
          done_condition: 'process.exit==0',
          log_path: path.join(ctx.logsDir, 'g9-w' + wave + '-' + index + '.log'),
          lease_ms: 60000,
          output_bytes_cap: 65536,
        }), { timeoutMs: 25000 });
        return { ok: true, job };
      } catch (err) {
        return { ok: false, error: describeError(err) };
      }
    }));
    const accepted = started.filter((s) => s.ok);
    const rejected = started.filter((s) => !s.ok);
    if (rejected.length !== 0) {
      bad.push({ wave, stage: 'start', errors: rejected.slice(0, 3).map((s) => s.error) });
    }
    const deadline = Date.now() + 40000;
    const drains = await Promise.all(accepted.map((s) => drainJob(ctx, s.job.job_id, deadline)));
    const settled = drains.filter((d) => d.state !== null).length;
    const exit0 = drains.filter((d) => d.state === 'completed' && d.exit_code === 0).length;
    exit0Total += exit0;
    if (exit0 !== perWave || settled !== perWave) {
      bad.push({
        wave,
        stage: 'settle',
        settled,
        exit0,
        sample: drains
          .filter((d) => !(d.state === 'completed' && d.exit_code === 0))
          .slice(0, 3)
          .map((d) => ({ state: d.state, exit_code: d.exit_code, reads: d.reads, error: d.error })),
      });
    }
    samples.push({ step: 'wave', wave, accepted: accepted.length, settled, exit0 });
  }
  pushCheck(checks, 'every_immediate_exit_reported_zero', exit0Total === total, exit0Total + '/' + total + ' exit 0');
  pushCheck(checks, 'no_job_lost_its_exit_code', bad.length === 0,
    bad.length === 0 ? 'no rejected starts, no unattributed exits' : bad.slice(0, 3));
  return resultOf(checks, exit0Total + '/' + total + ' immediate exits reported exit 0', samples);
}

// --------------------------------------------------------------- gate 10 ---

/**
 * A paging reader for `attach_events` that enforces the replay contract on every page.
 *
 * `seq` is an append-only 1-based integer: each page must continue at exactly `cursor + 1`,
 * carry at most the requested limit, and expose well-formed event rows. A hole, a duplicate,
 * an out-of-order event or a malformed payload fails the gate instead of being smoothed over.
 * @param {number} sinceSeq - first cursor to resume from (-1 or 0 both mean "from the start").
 */
function newEventReader(sinceSeq) {
  return {
    cursor: sinceSeq,
    events: [],
    pages: 0,
    /**
     * Fetch one page and validate it.
     * @param {any} client - connected GateClient.
     * @param {number} limit - requested page bound; the server clamps 0 up to one event.
     * @returns {Promise<number>} events on this page.
     */
    async pump(client, limit) {
      const reply = await client.attachEvents(this.cursor, { limit, timeoutMs: 10000 });
      const events = reply && Array.isArray(reply.events) ? reply.events : null;
      if (events === null) throw new GateError('event_stream_violation', 'attach_events reply carries no events[]: ' + safeJson(reply, 300));
      if (events.length > Math.max(1, limit)) {
        throw new GateError('event_stream_violation', 'attach_events returned ' + events.length + ' events for limit ' + limit);
      }
      if (events.length > 0) this.pages += 1;
      for (const event of events) {
        const expected = this.cursor < 0 ? 1 : this.cursor + 1;
        if (!event || event.seq !== expected) {
          throw new GateError('event_stream_violation', 'attach_events(since_seq=' + this.cursor + ') returned seq ' + String(event && event.seq) + ', expected ' + expected);
        }
        if (!Number.isSafeInteger(event.ts_ms) || event.ts_ms <= 0) {
          throw new GateError('event_stream_violation', 'event seq=' + event.seq + ' has no usable ts_ms: ' + safeJson(event.ts_ms, 60));
        }
        if (!Number.isSafeInteger(event.fencing_token) || event.fencing_token < 1) {
          throw new GateError('event_stream_violation', 'event seq=' + event.seq + ' has no fencing_token: ' + safeJson(event.fencing_token, 60));
        }
        if (typeof event.job_id !== 'string' || event.job_id.length === 0) {
          throw new GateError('event_stream_violation', 'event seq=' + event.seq + ' has no job_id');
        }
        if (typeof event.kind !== 'string' || event.kind.length === 0) {
          throw new GateError('event_stream_violation', 'event seq=' + event.seq + ' has no kind');
        }
        if (typeof event.payload_json !== 'string') {
          throw new GateError('event_stream_violation', 'event seq=' + event.seq + ' has no payload_json string');
        }
        try {
          JSON.parse(event.payload_json);
        } catch (err) {
          throw new GateError('event_stream_violation', 'event seq=' + event.seq + ' payload_json is not JSON: ' + describeError(err));
        }
        this.cursor = event.seq;
        this.events.push(event);
      }
      return events.length;
    },
    /** Page until the daemon returns an empty page. */
    async drain(client, limit) {
      for (;;) {
        const count = await this.pump(client, limit);
        if (count === 0) return;
      }
    },
    /** Page until `predicate(events)` holds or the deadline passes; returns the final predicate value. */
    async waitFor(client, limit, deadlineMs, predicate) {
      for (;;) {
        if (predicate(this.events)) return true;
        const count = await this.pump(client, limit);
        if (count > 0) continue;
        if (Date.now() >= deadlineMs) return predicate(this.events);
        await sleep(20);
      }
    },
  };
}

/** Compare two event rows on the fields the wire contract fixes; returns a mismatch description or null. */
function eventMismatch(left, right) {
  if (!left || !right) return 'missing event row';
  for (const field of ['seq', 'job_id', 'ts_ms', 'fencing_token', 'kind', 'payload_json']) {
    if (left[field] !== right[field]) {
      return 'seq=' + String(left.seq) + ' field ' + field + ': ' + safeJson(left[field], 160) + ' != ' + safeJson(right[field], 160);
    }
  }
  return null;
}

/** Compare two complete histories field by field; returns the first mismatch or null when identical. */
function historyMismatch(left, right) {
  if (left.length !== right.length) return 'length ' + left.length + ' != ' + right.length;
  for (let index = 0; index < left.length; index += 1) {
    const mismatch = eventMismatch(left[index], right[index]);
    if (mismatch !== null) return 'index ' + index + ': ' + mismatch;
  }
  return null;
}

/** Parsed payload of an event row, or {} when the stored JSON cannot be parsed. */
function eventPayload(event) {
  try {
    return JSON.parse(event.payload_json || '{}');
  } catch (err) {
    return {};
  }
}

/** Events of one kind, optionally restricted to one job. */
function eventsOfKind(events, kind, jobId) {
  return events.filter((event) => event.kind === kind && (jobId === undefined || event.job_id === jobId));
}

/** Count events by kind. */
function eventKindCounts(events) {
  const counts = {};
  for (const event of events) counts[event.kind] = (counts[event.kind] || 0) + 1;
  return counts;
}

/** Compact event rows for samples so the JSON report stays readable. */
function sampleEventRows(events) {
  return events.slice(0, 200).map((event) => ({
    seq: event.seq,
    job: String(event.job_id).slice(0, 8),
    kind: event.kind,
    ts_ms: event.ts_ms,
    token: event.fencing_token,
  }));
}

/**
 * Run one fencing-token CAS call against a job, re-reading the row and retrying on -32009.
 *
 * The probe loop bumps the token whenever it renews a quiet job, so a token read before a
 * client call can already be stale by the time the call lands; -32009 carries the current
 * token and the gate retries with it, exactly like a real client would.
 * @param {any} ctx - gate context.
 * @param {string} jobId - job the call applies to.
 * @param {(token: number) => Promise<any>} invoke - sends the RPC with a fresh token.
 * @param {number} attempts - maximum attempts.
 */
async function casWithFreshToken(ctx, jobId, invoke, attempts = 5) {
  let lastError = null;
  for (let attempt = 1; attempt <= attempts; attempt += 1) {
    const row = await jobRow(ctx, jobId);
    const token = row !== null && Number.isSafeInteger(row.fencing_token) ? row.fencing_token : null;
    if (token === null) return { ok: false, attempts: attempt, token: null, error: 'job row ' + jobId + ' missing from list_jobs' };
    try {
      const result = await invoke(token);
      return { ok: true, attempts: attempt, token, state: row.state, result };
    } catch (err) {
      lastError = err;
      if (err.rpcCode !== -32009) return { ok: false, attempts: attempt, token, state: row.state, error: describeError(err) };
    }
  }
  return { ok: false, attempts, token: null, error: lastError === null ? 'no attempt made' : describeError(lastError) };
}

/**
 * G10: the registry event stream is an exact, ordered, replayable log.
 *
 * The daemon runs with a short lease and fast probe (`--lease-ms 400 --probe-interval-ms 150`)
 * so the real probe and watchdog write their own event kinds within seconds; the gate never
 * renews the sleeper it wants to expire. Three phases with a paging reader (limit 2) cover the
 * contract:
 *
 * A. a prompt job that the probe flags `input_required`, a quick `cmd /c exit 0` job, one client
 *    `renew_lease` (`lease_renewed`), one `NUDGE_FOREGROUND` verdict (`foreground_nudge`) and one
 *    `remove_job` (`removed`);
 * B. a quiet sleeper is started, then the only connection is closed. While no client is connected
 *    the lease expires and the watchdog escalates; the next connection resumes from the recorded
 *    cursor and must see `lease_expired` and `watchdog_escalation` first and in order;
 * C. three fresh connections start nine `cmd /c exit 0` jobs concurrently while the reader keeps
 *    paging, then both quiet jobs are force-stopped (`stopping` + `settled`).
 *
 * Every page must continue at cursor + 1 without holes, duplicates, out-of-order rows or
 * malformed payloads, and a full replay from `since_seq = -1` / `0` must equal the merged paged
 * history field for field.
 */
async function gateG10(ctx) {
  const checks = [];
  const samples = [];
  const startedAt = Date.now();
  const cwd = path.join(ctx.tmpRoot, 'g10-cwd');
  fs.mkdirSync(cwd, { recursive: true });
  const pageLimit = 2;
  const replayLimit = 5;
  const promptScript = "console.log('Password:'); setTimeout(function () {}, 30000)";
  const quickParams = (label) => jobParams(ctx, {
    command: 'cmd /c exit 0',
    cwd,
    done_condition: 'process.exit==0',
    log_path: path.join(ctx.logsDir, 'g10-' + label + '.log'),
    lease_ms: 60000,
    output_bytes_cap: 65536,
  });
  const quietParams = (label, command, leaseMs) => jobParams(ctx, {
    command,
    cwd,
    done_condition: 'manual',
    log_path: path.join(ctx.logsDir, 'g10-' + label + '.log'),
    lease_ms: leaseMs,
    output_bytes_cap: 1048576,
  });

  let violation = null;
  let extraClients = [];
  let eventCount = 0;
  let pageCount = 0;
  let offlineCount = null;
  const reader = newEventReader(0);
  try {
    // ---- Phase A: real event kinds, client CAS calls and paged replay ----------------------
    const prompt = await ctx.client.startJob(quietParams('prompt', 'node -e "' + promptScript + '"', 400), { timeoutMs: 25000 });
    const quick = await ctx.client.startJob(quickParams('quick'), { timeoutMs: 25000 });
    await reader.waitFor(ctx.client, pageLimit, Date.now() + 15000, (events) =>
      eventsOfKind(events, 'settled', quick.job_id).length > 0
      && eventsOfKind(events, 'input_required', prompt.job_id).length > 0);

    // Both client CAS calls are read-modify-write against the live row: the token is re-read on
    // -32009 so a probe renewal that lands first is a retry, not a failure.
    const renewed = await casWithFreshToken(ctx, prompt.job_id,
      (token) => ctx.client.renewLease(prompt.job_id, token, 60000, { timeoutMs: 10000 }));
    pushCheck(checks, 'renew_lease_committed', renewed.ok === true && renewed.result.fencing_token === renewed.token + 1,
      renewed.ok ? { token_before: renewed.token, fencing_token: renewed.result.fencing_token, lease_expires_at_ms: renewed.result.lease_expires_at_ms } : renewed.error);
    const nudged = await casWithFreshToken(ctx, prompt.job_id,
      (token) => ctx.client.applyWatchdogVerdict(prompt.job_id, {
        expectedFencingToken: token,
        verdict: 'NUDGE_FOREGROUND',
        reason: 'gate G10 foreground nudge',
        timeoutMs: 15000,
      }));
    // NUDGE_FOREGROUND bumps the token but leaves the row state untouched; the reply is from the
    // same CAS attempt, so its state must equal the row state that attempt read.
    pushCheck(checks, 'nudge_verdict_committed', nudged.ok === true && nudged.result.state === nudged.state,
      nudged.ok ? { state: nudged.result.state, row_state: nudged.state, fencing_token: nudged.result.fencing_token } : nudged.error);
    let removed = null;
    try {
      removed = await ctx.client.removeJob(quick.job_id, { timeoutMs: 10000 });
    } catch (err) {
      removed = { error: describeError(err) };
    }
    pushCheck(checks, 'quick_job_removed', removed !== null && removed.error === undefined,
      removed !== null && removed.error === undefined ? { job_id: quick.job_id, removed: removed.removed } : removed);

    const phaseAKinds = ['registered', 'working', 'settled', 'input_required', 'lease_renewed', 'foreground_nudge', 'removed'];
    await reader.waitFor(ctx.client, pageLimit, Date.now() + 20000,
      (events) => phaseAKinds.every((kind) => eventsOfKind(events, kind).length > 0));
    await reader.drain(ctx.client, pageLimit);
    const phaseA = reader.events.slice();
    const phaseAMissing = phaseAKinds.filter((kind) => eventsOfKind(phaseA, kind).length === 0);
    pushCheck(checks, 'phase_a_event_kinds_observed', phaseAMissing.length === 0,
      phaseAMissing.length === 0 ? eventKindCounts(phaseA) : { missing: phaseAMissing, observed: eventKindCounts(phaseA) });
    const quickSettled = eventsOfKind(phaseA, 'settled', quick.job_id);
    pushCheck(checks, 'quick_settled_reports_exit_zero', quickSettled.length === 1 && eventPayload(quickSettled[0]).exit_code === 0,
      quickSettled.map((event) => eventPayload(event)));
    const pagesPhaseA = reader.pages;
    samples.push({ step: 'phase_a', events: phaseA.length, pages: pagesPhaseA, kinds: eventKindCounts(phaseA) });

    // ---- Phase B: no client connected, events keep landing, resume from the cursor ----------
    const sleeper = await ctx.client.startJob(quietParams('sleeper', 'node -e "setTimeout(function () {}, 30000)"', 400), { timeoutMs: 25000 });
    await reader.drain(ctx.client, pageLimit);
    const disconnectCursor = reader.cursor;
    const disconnectedAtMs = Date.now();
    await ctx.client.close();
    // The quiet job spends its bounded heartbeat budget (auto_renewed + lease_expired pairs) and
    // then one watchdog_escalation; that whole sequence must land with no client connected.
    await sleep(6500);
    const reconnected = await ctx.reconnect();
    const reconnectedAtMs = Date.now();

    const resumeReader = newEventReader(disconnectCursor);
    await resumeReader.waitFor(reconnected, pageLimit, Date.now() + 10000, (events) =>
      eventsOfKind(events, 'lease_expired', sleeper.job_id).length > 0
      && eventsOfKind(events, 'watchdog_escalation', sleeper.job_id).length > 0);
    await resumeReader.drain(reconnected, pageLimit);
    const resumed = resumeReader.events.slice();
    offlineCount = resumed.length;
    const pagesPhaseB = resumeReader.pages;
    const firstResumedSeq = resumed.length === 0 ? null : resumed[0].seq;
    pushCheck(checks, 'resume_starts_at_cursor_plus_one', firstResumedSeq === disconnectCursor + 1,
      { disconnect_cursor: disconnectCursor, first_resumed_seq: firstResumedSeq });
    // The bounded heartbeat budget makes the lease expire more than once before the stall is
    // escalated, so `lease_expired` may repeat; the escalation evidence event is exactly-once.
    // At least one expiry must be stamped inside the no-client window; the escalation is one
    // event in the resumed stream whether it landed before or just after the reconnect.
    const inGap = (event) => event.ts_ms >= disconnectedAtMs - 50 && event.ts_ms <= reconnectedAtMs + 50;
    const offlineExpired = eventsOfKind(resumed, 'lease_expired', sleeper.job_id);
    const offlineEscalated = eventsOfKind(resumed, 'watchdog_escalation', sleeper.job_id);
    const expiredInGap = offlineExpired.filter(inGap);
    pushCheck(checks, 'offline_lease_expired_replayed_from_cursor', expiredInGap.length >= 1,
      { disconnected_at_ms: disconnectedAtMs, reconnected_at_ms: reconnectedAtMs, in_gap: expiredInGap.map((event) => ({ seq: event.seq, ts_ms: event.ts_ms })) });
    pushCheck(checks, 'offline_watchdog_escalation_replayed_exactly_once', offlineEscalated.length === 1,
      { watchdog_escalation: offlineEscalated.map((event) => ({ seq: event.seq, ts_ms: event.ts_ms })), in_gap: offlineEscalated.filter(inGap).length });
    samples.push({
      step: 'offline_window',
      disconnected_at_ms: disconnectedAtMs,
      reconnected_at_ms: reconnectedAtMs,
      window_ms: reconnectedAtMs - disconnectedAtMs,
      disconnect_cursor: disconnectCursor,
      first_resumed_seq: firstResumedSeq,
      resumed_events: resumed.length,
      resumed_kinds: eventKindCounts(resumed),
      lease_expired_in_gap: expiredInGap.length,
      escalation_in_gap: offlineEscalated.filter(inGap).length === 1,
    });

    // ---- Phase C: concurrent appends from several connections while the reader pages --------
    const writers = 3;
    const perWriter = 3;
    const writerClients = [];
    extraClients = writerClients;
    for (let index = 0; index < writers; index += 1) {
      writerClients.push(await connect({
        pipe: ctx.handle.pipe,
        token: ctx.handle.token,
        clientName: 'dsh-gates/' + ctx.name + '-writer-' + index,
        timeoutMs: 20000,
      }));
    }
    const startedIds = [];
    let writerError = null;
    let writersFinished = false;
    const resumedBeforeConcurrent = resumeReader.events.length;
    const pagesBeforeConcurrent = resumeReader.pages;
    const writeJobs = Promise.all(writerClients.map(async (client, writer) => {
      for (let index = 0; index < perWriter; index += 1) {
        try {
          const job = await client.startJob(quickParams('c-' + writer + '-' + index), { timeoutMs: 25000 });
          startedIds.push(job.job_id);
        } catch (err) {
          writerError = describeError(err);
        }
      }
    })).then(() => { writersFinished = true; }, (err) => { writerError = describeError(err); writersFinished = true; });

    const concurrentDeadline = Date.now() + 30000;
    while (Date.now() < concurrentDeadline) {
      await resumeReader.drain(reconnected, pageLimit);
      const allStarted = startedIds.length === writers * perWriter;
      const allSettled = allStarted && startedIds.every((jobId) => eventsOfKind(resumeReader.events, 'settled', jobId).length > 0);
      if (writersFinished && (writerError !== null || allSettled)) break;
      await sleep(10);
    }
    await writeJobs;
    await resumeReader.drain(reconnected, pageLimit);
    const concurrentPages = resumeReader.pages - pagesBeforeConcurrent;
    const concurrentEvents = resumeReader.events.length - resumedBeforeConcurrent;
    pushCheck(checks, 'concurrent_appends_all_accepted', startedIds.length === writers * perWriter && writerError === null,
      writerError === null ? startedIds.length + '/' + (writers * perWriter) + ' accepted' : writerError);

    // Force-stop both quiet jobs so `stopping` and their terminal `settled` events join the stream.
    const pagesBeforeCleanup = resumeReader.pages;
    const stopPrompt = await ctx.client.stopJob(prompt.job_id, { force: true, reason: 'gate G10 cleanup', timeoutMs: 30000 });
    const stopSleeper = await ctx.client.stopJob(sleeper.job_id, { force: true, reason: 'gate G10 cleanup', timeoutMs: 30000 });
    pushCheck(checks, 'live_jobs_stop_cancelled', stopPrompt.state === 'cancelled' && stopSleeper.state === 'cancelled',
      { prompt: { state: stopPrompt.state, active_processes_after: stopPrompt.active_processes_after }, sleeper: { state: stopSleeper.state, active_processes_after: stopSleeper.active_processes_after } });
    await resumeReader.waitFor(reconnected, pageLimit, Date.now() + 15000, (events) =>
      eventsOfKind(events, 'stopping', prompt.job_id).length > 0
      && eventsOfKind(events, 'settled', prompt.job_id).length > 0
      && eventsOfKind(events, 'settled', sleeper.job_id).length > 0);
    await resumeReader.drain(reconnected, pageLimit);
    const cleanupPages = resumeReader.pages - pagesBeforeCleanup;

    // ---- Whole-stream checks: pagination equals full replay, contiguous 1..=N, causal rows ---
    const merged = reader.events.concat(resumeReader.events);
    const replay = newEventReader(-1);
    await replay.drain(reconnected, replayLimit);
    eventCount = replay.events.length;
    pageCount = reader.pages + resumeReader.pages;
    const mismatch = historyMismatch(merged, replay.events);
    pushCheck(checks, 'paged_history_equals_full_replay', mismatch === null,
      mismatch === null ? merged.length + ' events identical' : mismatch);
    let hole = null;
    for (let index = 0; index < replay.events.length; index += 1) {
      if (replay.events[index].seq !== index + 1) {
        hole = 'index ' + index + ' has seq ' + replay.events[index].seq;
        break;
      }
    }
    pushCheck(checks, 'seq_is_contiguous_from_one_exactly_once', hole === null, hole === null ? '1..=' + replay.events.length : hole);
    const replayZero = newEventReader(0);
    await replayZero.drain(reconnected, replayLimit);
    const zeroMismatch = historyMismatch(replay.events, replayZero.events);
    pushCheck(checks, 'since_seq_minus_one_equals_zero', zeroMismatch === null, zeroMismatch === null ? 'identical' : zeroMismatch);

    const lastSeq = replay.events.length === 0 ? 0 : replay.events[replay.events.length - 1].seq;
    const tail = await reconnected.attachEvents(lastSeq, { limit: 10, timeoutMs: 10000 });
    pushCheck(checks, 'tail_cursor_returns_empty_page', Array.isArray(tail.events) && tail.events.length === 0,
      { since_seq: lastSeq, count: tail.events ? tail.events.length : null });
    const clamped = await reconnected.attachEvents(-1, { limit: 0, timeoutMs: 10000 });
    pushCheck(checks, 'limit_zero_is_clamped_to_one_event', Array.isArray(clamped.events) && clamped.events.length === 1,
      { requested_limit: 0, returned: clamped.events ? clamped.events.length : null });

    const requiredKinds = ['registered', 'working', 'settled', 'auto_renewed', 'input_required', 'lease_renewed', 'foreground_nudge', 'removed', 'lease_expired', 'watchdog_escalation', 'stopping'];
    const missingKinds = requiredKinds.filter((kind) => eventsOfKind(replay.events, kind).length === 0);
    pushCheck(checks, 'all_event_kinds_observed', missingKinds.length === 0,
      missingKinds.length === 0 ? eventKindCounts(replay.events) : { missing: missingKinds, observed: eventKindCounts(replay.events) });

    const lifecycleRows = startedIds.map((jobId) => {
      const registered = eventsOfKind(replay.events, 'registered', jobId);
      const working = eventsOfKind(replay.events, 'working', jobId);
      const settled = eventsOfKind(replay.events, 'settled', jobId);
      const payload = settled.length === 1 ? eventPayload(settled[0]) : {};
      const ordered = registered.length === 1 && working.length === 1 && settled.length === 1
        && registered[0].seq < working[0].seq && working[0].seq < settled[0].seq
        && payload.state === 'completed' && payload.exit_code === 0;
      return { job_id: jobId, registered: registered.length, working: working.length, settled: settled.length, state: payload.state, exit_code: payload.exit_code, ordered };
    });
    const badRows = lifecycleRows.filter((row) => !row.ordered);
    pushCheck(checks, 'concurrent_jobs_have_one_ordered_lifecycle', startedIds.length === writers * perWriter && badRows.length === 0,
      badRows.length === 0 ? startedIds.length + ' jobs registered < working < settled(completed, 0)' : badRows.slice(0, 5));

    samples.push({
      step: 'concurrent',
      writers,
      jobs_per_writer: perWriter,
      jobs: startedIds.length,
      events_added: concurrentEvents,
      pages: concurrentPages,
    });
    samples.push({
      step: 'paging',
      page_limit: pageLimit,
      replay_limit: replayLimit,
      phase_a_pages: pagesPhaseA,
      phase_b_pages: pagesPhaseB,
      concurrent_pages: concurrentPages,
      cleanup_pages: cleanupPages,
      total_pages: pageCount,
      events: eventCount,
    });
    samples.push({
      step: 'history',
      count: replay.events.length,
      last_seq: lastSeq,
      kinds: eventKindCounts(replay.events),
      events: sampleEventRows(replay.events),
    });
  } catch (err) {
    violation = describeError(err);
    samples.push({ step: 'violation', error: violation });
  } finally {
    for (const client of extraClients) {
      try { await client.close(); } catch (err) { /* already gone */ }
    }
  }

  pushCheck(checks, 'paged_reads_contiguous_exact_once', violation === null,
    violation === null ? { pages: pageCount, events: eventCount } : violation);
  const elapsed = Date.now() - startedAt;
  pushCheck(checks, 'within_120s_budget', elapsed <= 120000, elapsed + 'ms');
  return resultOf(checks, 'events=' + eventCount + ' offline=' + String(offlineCount) + ' elapsed=' + elapsed + 'ms', samples);
}

// --------------------------------------------------------------- gate 11 ---

/**
 * G11: check-in timers, output-only progress, startup grace and optional probes on a real daemon.
 *
 * The daemon launches with `--startup-grace-ms 0`; the grace phase arms a per-job `startup_grace_ms`.
 * Phases:
 * A. periodic + deadline timers: rolling `checkin_due`, one-shot `checkin_deadline`, periodic survives
 *    the deadline, both cancelled by an early stop (`settled`);
 * B. `set_checkin`: fencing CAS refusal, arm/keep/remove, deadline disarm, `clear`, terminal refusal,
 *    `list_jobs` mirrors timers, on-demand `query_health` memory/files probes only when asked;
 * C. early completion (`cmd /c exit 0`) cancels both timers before they can fire;
 * D. startup grace: quiet renewals, one `startup_no_progress` at expiry, no renewals afterwards;
 * E. busy no output with a progress contract escalates as `suspected_spin`; without a contract it
 *    only gets one `no_output_hint` and stays working; a declared file whose bytes change keeps
 *    renewing as output progress.
 */
async function gateG11(ctx) {
  const checks = [];
  const samples = [];
  const startedAt = Date.now();
  const cwd = path.join(ctx.tmpRoot, 'g11-cwd');
  fs.mkdirSync(cwd, { recursive: true });
  const reader = newEventReader(0);
  const pageLimit = 20;
  const decoded = () => reader.events.map((event) => Object.assign({}, event, { payload: eventPayload(event) }));
  const forJob = (jobId, kind) => decoded().filter((event) => event.job_id === jobId && (kind === undefined || event.kind === kind));
  const pump = async () => reader.pump(ctx.client, pageLimit);
  const waitUntil = async (deadlineMs, predicate) => {
    for (;;) {
      if (predicate(decoded())) return true;
      if ((await pump()) > 0) continue;
      if (Date.now() >= deadlineMs) return predicate(decoded());
      await sleep(30);
    }
  };
  const drain = async (ms) => {
    const until = Date.now() + ms;
    while (Date.now() < until) { await pump(); await sleep(50); }
  };
  const isAbsent = (value) => value === undefined || value === null;
  const freshToken = async (jobId) => {
    const row = await jobRow(ctx, jobId);
    return row !== null && Number.isSafeInteger(row.fencing_token) ? row.fencing_token : null;
  };
  const logPath = (label) => path.join(ctx.logsDir, 'g11-' + label + '.log');
  const tickerScript = "let i=0; setInterval(function(){console.log('tick '+i++)}, 200)";
  const tickerCommand = 'node -e ' + JSON.stringify(tickerScript);
  const sleeperCommand = 'node -e ' + JSON.stringify('setTimeout(function () {}, 60000)');
  const busyCommand = 'node -e ' + JSON.stringify('while (true) {}');
  const setCheckinCas = async (jobId, options) => {
    let lastError = null;
    for (let attempt = 0; attempt < 4; attempt += 1) {
      const token = await freshToken(jobId);
      if (token === null) return { ok: false, error: 'no row for ' + jobId };
      try {
        const result = await ctx.client.setCheckin(jobId, Object.assign({}, options, { expectedFencingToken: token }), { timeoutMs: 10000 });
        return { ok: true, result, token };
      } catch (err) {
        if (err !== null && err !== undefined && err.rpcCode === -32009) { lastError = err; continue; }
        return { ok: false, error: describeError(err), rpcCode: err === null || err === undefined ? null : err.rpcCode };
      }
    }
    return { ok: false, error: describeError(lastError), rpcCode: -32009 };
  };
  const stopJob = async (jobId, reason) => {
    try { await ctx.client.stopJob(jobId, { force: true, reason, timeoutMs: 30000 }); } catch (err) { samples.push({ step: 'stop_error', job: String(jobId).slice(0, 8), error: describeError(err) }); }
  };
  const settledFor = (jobId, deadlineMs) => waitUntil(deadlineMs, (events) => events.some((event) => event.job_id === jobId && event.kind === 'settled'));

  // A. periodic + deadline timers, cancelled by an early stop -------------------------------------
  try {
    const startedMs = Date.now();
    const job = await ctx.client.startJob(jobParams(ctx, {
      command: tickerCommand, cwd, done_condition: 'manual', log_path: logPath('timer'),
      lease_ms: 60000, output_bytes_cap: 1048576, startup_grace_ms: 0,
      check_every_ms: 400, expected_max_ms: 1400,
    }), { timeoutMs: 25000 });
    const jobId = job.job_id;
    pushCheck(checks, 'timer_job_started', true, { job_id: jobId });
    pushCheck(checks, 'start_reply_carries_timers',
      Number.isSafeInteger(job.next_check_due_ms) && Number.isSafeInteger(job.deadline_at_ms)
      && Math.abs(job.deadline_at_ms - (startedMs + 1400)) <= 900,
      { next_check_due_ms: job.next_check_due_ms, deadline_at_ms: job.deadline_at_ms, started_ms: startedMs });
    await waitUntil(Date.now() + 9000, (events) => {
      const due = events.filter((event) => event.job_id === jobId && event.kind === 'checkin_due');
      const deadlines = events.filter((event) => event.job_id === jobId && event.kind === 'checkin_deadline');
      const last = deadlines[deadlines.length - 1];
      return due.length >= 2 && deadlines.length === 1 && last !== undefined && due.some((event) => event.seq > last.seq);
    });
    const due = forJob(jobId, 'checkin_due');
    const deadlines = forJob(jobId, 'checkin_deadline');
    pushCheck(checks, 'periodic_due_events', due.length >= 2 && due.every((event) => event.payload.check_every_ms === 400
      && Number.isSafeInteger(event.payload.due_at_ms) && Number.isSafeInteger(event.payload.fired_at_ms)
      && Number.isSafeInteger(event.payload.next_check_due_ms)
      && event.payload.next_check_due_ms > event.payload.fired_at_ms
      && event.payload.next_check_due_ms === event.payload.due_at_ms + 400 * event.payload.missed_periods
      && event.payload.missed_periods >= 1),
      { count: due.length, first: due.slice(0, 3).map((event) => ({ seq: event.seq, payload: event.payload })) });
    pushCheck(checks, 'deadline_fires_once', deadlines.length === 1
      && deadlines[0].payload.expected_max_ms === 1400
      && Number.isSafeInteger(deadlines[0].payload.deadline_at_ms)
      && Math.abs(deadlines[0].payload.deadline_at_ms - (startedMs + 1400)) <= 900
      && typeof deadlines[0].payload.state === 'string',
      { count: deadlines.length, payload: deadlines[0] === undefined ? null : deadlines[0].payload });
    pushCheck(checks, 'periodic_survives_deadline', deadlines.length === 1
      && due.some((event) => event.payload.due_at_ms > deadlines[0].payload.deadline_at_ms),
      { due_at: due.map((event) => event.payload.due_at_ms), deadline: deadlines[0] === undefined ? null : deadlines[0].payload.deadline_at_ms });
    await stopJob(jobId, 'gate G11 stop timer job');
    const settledSeen = await settledFor(jobId, Date.now() + 8000);
    const settledEvent = forJob(jobId, 'settled')[0];
    await drain(1200);
    const afterSettle = forJob(jobId).filter((event) => (event.kind === 'checkin_due' || event.kind === 'checkin_deadline')
      && settledEvent !== undefined && event.seq > settledEvent.seq);
    pushCheck(checks, 'settle_cancels_checkins', settledSeen && settledEvent !== undefined && afterSettle.length === 0,
      { settled_seq: settledEvent === undefined ? null : settledEvent.seq, after: afterSettle.map((event) => ({ seq: event.seq, kind: event.kind })) });
    samples.push({ step: 'timers', job: jobId, due: due.length, deadlines: deadlines.length, elapsed_ms: Date.now() - startedAt });
  } catch (err) {
    pushCheck(checks, 'timer_phase_completed', false, describeError(err));
  }

  // B. set_checkin: CAS, arm/keep/remove, clear, terminal refusal, probes -------------------------
  try {
    const job = await ctx.client.startJob(jobParams(ctx, {
      command: tickerCommand, cwd, done_condition: 'manual', log_path: logPath('checkin'),
      lease_ms: 60000, output_bytes_cap: 1048576, startup_grace_ms: 0,
    }), { timeoutMs: 25000 });
    const jobId = job.job_id;
    pushCheck(checks, 'start_reply_without_timers', isAbsent(job.next_check_due_ms) && isAbsent(job.deadline_at_ms),
      { next_check_due_ms: job.next_check_due_ms, deadline_at_ms: job.deadline_at_ms });
    const rowBefore = await jobRow(ctx, jobId);
    pushCheck(checks, 'row_without_timers', rowBefore !== null && isAbsent(rowBefore.check_every_ms)
      && isAbsent(rowBefore.expected_max_ms) && isAbsent(rowBefore.next_check_due_ms) && isAbsent(rowBefore.deadline_at_ms),
      rowBefore);
    const token = await freshToken(jobId);
    let stale = null;
    try {
      await ctx.client.setCheckin(jobId, { expectedFencingToken: Math.max(0, token - 1), checkEveryMs: 300 }, { timeoutMs: 10000 });
    } catch (err) { stale = err; }
    pushCheck(checks, 'set_checkin_stale_cas_refused', stale !== null && stale.rpcCode === -32009
      && stale.data !== undefined && stale.data !== null && Number.isSafeInteger(stale.data.current_fencing_token),
      stale === null ? 'stale set_checkin accepted' : { rpc_code: stale.rpcCode, data: stale.data });
    const armed = await setCheckinCas(jobId, { checkEveryMs: 300 });
    pushCheck(checks, 'set_checkin_arms_periodic', armed.ok === true
      && armed.result.check_every_ms === 300 && Number.isSafeInteger(armed.result.next_check_due_ms)
      && isAbsent(armed.result.expected_max_ms) && isAbsent(armed.result.deadline_at_ms),
      armed.ok ? armed.result : armed.error);
    const rowArmed = await jobRow(ctx, jobId);
    pushCheck(checks, 'row_mirrors_periodic', rowArmed !== null && rowArmed.check_every_ms === 300
      && Number.isSafeInteger(rowArmed.next_check_due_ms) && isAbsent(rowArmed.expected_max_ms)
      && isAbsent(rowArmed.deadline_at_ms), rowArmed);
    const dueSeen = await waitUntil(Date.now() + 5000, (events) => events.some((event) => event.job_id === jobId && event.kind === 'checkin_due'));
    pushCheck(checks, 'set_checkin_due_event', dueSeen, { due: forJob(jobId, 'checkin_due').length });
    const replaced = await setCheckinCas(jobId, { checkEveryMs: 0, expectedMaxMs: 600 });
    pushCheck(checks, 'set_checkin_replaces_periodic_with_deadline', replaced.ok === true
      && isAbsent(replaced.result.check_every_ms) && isAbsent(replaced.result.next_check_due_ms)
      && replaced.result.expected_max_ms === 600 && Number.isSafeInteger(replaced.result.deadline_at_ms),
      replaced.ok ? replaced.result : replaced.error);
    const deadlineSeen = await waitUntil(Date.now() + 5000, (events) => events.some((event) => event.job_id === jobId && event.kind === 'checkin_deadline'));
    const deadlineEvent = forJob(jobId, 'checkin_deadline')[0];
    await drain(1000);
    const dueAfterDeadline = forJob(jobId, 'checkin_due').filter((event) => deadlineEvent !== undefined && event.seq > deadlineEvent.seq);
    pushCheck(checks, 'removed_periodic_stays_silent', deadlineSeen && deadlineEvent !== undefined
      && deadlineEvent.payload.expected_max_ms === 600 && dueAfterDeadline.length === 0,
      { deadline: deadlineEvent === undefined ? null : deadlineEvent.payload, due_after: dueAfterDeadline.map((event) => event.seq) });
    const rowAfterDeadline = await jobRow(ctx, jobId);
    pushCheck(checks, 'deadline_disarms_timer', rowAfterDeadline !== null
      && isAbsent(rowAfterDeadline.deadline_at_ms) && isAbsent(rowAfterDeadline.next_check_due_ms),
      rowAfterDeadline);
    const cleared = await setCheckinCas(jobId, { clear: true });
    pushCheck(checks, 'set_checkin_clear', cleared.ok === true && isAbsent(cleared.result.check_every_ms)
      && isAbsent(cleared.result.expected_max_ms) && isAbsent(cleared.result.deadline_at_ms)
      && isAbsent(cleared.result.next_check_due_ms), cleared.ok ? cleared.result : cleared.error);
    const markerFile = path.join(cwd, 'g11-probe.txt');
    fs.writeFileSync(markerFile, 'probe-marker');
    const plain = await ctx.client.queryHealth(jobId, { timeoutMs: 10000 });
    const plainHealth = plain.health === undefined ? null : plain.health;
    pushCheck(checks, 'health_has_checkin_and_no_optional_probes', plainHealth !== null
      && plainHealth.checkin !== undefined && plainHealth.checkin !== null
      && ['check_every_ms', 'expected_max_ms', 'next_check_due_ms', 'deadline_at_ms'].every((key) => isAbsent(plainHealth.checkin[key]))
      && plainHealth.memory === undefined && plainHealth.files === undefined,
      plainHealth === null ? null : { checkin: plainHealth.checkin, memory: plainHealth.memory, files: plainHealth.files });
    const probed = await ctx.client.queryHealth(jobId, { probes: { memory: true, files: [markerFile] }, timeoutMs: 10000 });
    const probedHealth = probed.health === undefined ? null : probed.health;
    const memory = probedHealth === null ? undefined : probedHealth.memory;
    const files = probedHealth === null ? undefined : probedHealth.files;
    pushCheck(checks, 'on_demand_memory_probe', memory !== undefined && Number.isSafeInteger(memory.working_set_bytes)
      && memory.working_set_bytes > 0 && Array.isArray(memory.processes) && memory.processes.length >= 1,
      memory === undefined ? null : { working_set_bytes: memory.working_set_bytes, processes: memory.processes.length });
    pushCheck(checks, 'on_demand_files_probe', Array.isArray(files) && files.length === 1
      && files[0].path === markerFile && files[0].exists === true && files[0].size_bytes === 12,
      files === undefined ? null : files);
    await stopJob(jobId, 'gate G11 stop checkin job');
    await settledFor(jobId, Date.now() + 8000);
    const terminalToken = await freshToken(jobId);
    let terminalError = null;
    try {
      await ctx.client.setCheckin(jobId, { expectedFencingToken: terminalToken, checkEveryMs: 300 }, { timeoutMs: 10000 });
    } catch (err) { terminalError = err; }
    pushCheck(checks, 'set_checkin_refuses_terminal_job', terminalError !== null && terminalError.rpcCode === -32004,
      terminalError === null ? 'terminal job accepted set_checkin' : { rpc_code: terminalError.rpcCode });
  } catch (err) {
    pushCheck(checks, 'checkin_phase_completed', false, describeError(err));
  }

  // C. early completion cancels both timers -------------------------------------------------------
  try {
    const job = await ctx.client.startJob(jobParams(ctx, {
      command: 'cmd /c exit 0', cwd, done_condition: 'process.exit==0', log_path: logPath('early'),
      lease_ms: 60000, output_bytes_cap: 65536, startup_grace_ms: 0,
      check_every_ms: 500, expected_max_ms: 5000,
    }), { timeoutMs: 25000 });
    const jobId = job.job_id;
    pushCheck(checks, 'early_job_start_reply_has_timers', Number.isSafeInteger(job.next_check_due_ms) && Number.isSafeInteger(job.deadline_at_ms),
      { next_check_due_ms: job.next_check_due_ms, deadline_at_ms: job.deadline_at_ms });
    const settled = await settledFor(jobId, Date.now() + 8000);
    await drain(900);
    const checkins = forJob(jobId).filter((event) => event.kind === 'checkin_due' || event.kind === 'checkin_deadline');
    pushCheck(checks, 'early_settle_cancels_timers', settled && checkins.length === 0,
      { settled, checkins: checkins.map((event) => ({ seq: event.seq, kind: event.kind })) });
  } catch (err) {
    pushCheck(checks, 'early_settle_phase_completed', false, describeError(err));
  }

  // D. startup grace: observe quietly, then one startup_no_progress and no more renewals ----------
  try {
    const graceStarted = Date.now();
    const job = await ctx.client.startJob(jobParams(ctx, {
      command: sleeperCommand, cwd, done_condition: 'manual', log_path: logPath('grace'),
      lease_ms: 400, output_bytes_cap: 1048576, startup_grace_ms: 900,
    }), { timeoutMs: 25000 });
    const jobId = job.job_id;
    await waitUntil(Date.now() + 9000, (events) => events.some((event) => event.job_id === jobId
      && (event.kind === 'startup_no_progress' || event.kind === 'watchdog_escalation' || event.kind === 'no_output_hint')));
    const graceEvents = forJob(jobId, 'startup_no_progress');
    const graceEvent = graceEvents[0];
    const renewalsBefore = forJob(jobId, 'auto_renewed').filter((event) => graceEvent !== undefined && event.seq < graceEvent.seq);
    const graceRenewals = renewalsBefore.filter((event) => event.payload.reason === 'startup_grace');
    pushCheck(checks, 'grace_renews_quietly', graceRenewals.length >= 1
      && forJob(jobId, 'watchdog_escalation').length === 0 && forJob(jobId, 'no_output_hint').length === 0,
      { grace_renewals: graceRenewals.length, reasons: renewalsBefore.map((event) => event.payload.reason),
        escalations: forJob(jobId, 'watchdog_escalation').length, hints: forJob(jobId, 'no_output_hint').length });
    pushCheck(checks, 'startup_no_progress_once', graceEvents.length === 1 && graceEvent !== undefined
      && graceEvent.payload.startup_grace_ms === 900 && graceEvent.payload.elapsed_ms >= 900
      && graceEvent.ts_ms - graceStarted >= 700,
      { count: graceEvents.length, payload: graceEvent === undefined ? null : graceEvent.payload,
        offset_ms: graceEvent === undefined ? null : graceEvent.ts_ms - graceStarted });
    const rowAfterGrace = await jobRow(ctx, jobId);
    pushCheck(checks, 'grace_expiry_marks_suspected_stall', rowAfterGrace !== null && rowAfterGrace.state === 'suspected_stall',
      rowAfterGrace === null ? null : rowAfterGrace.state);
    if (graceEvent !== undefined) {
      await drain(1100);
      const renewalsAfter = forJob(jobId, 'auto_renewed').filter((event) => event.seq > graceEvent.seq);
      const escalationsAfter = forJob(jobId, 'watchdog_escalation').filter((event) => event.seq > graceEvent.seq);
      pushCheck(checks, 'grace_stops_renewals', renewalsAfter.length === 0 && escalationsAfter.length === 0,
        { renewals: renewalsAfter.map((event) => ({ seq: event.seq, reason: event.payload.reason })),
          escalations: escalationsAfter.map((event) => ({ seq: event.seq, reason: event.payload.reason })) });
    }
    await stopJob(jobId, 'gate G11 stop grace job');
    await settledFor(jobId, Date.now() + 8000);
  } catch (err) {
    pushCheck(checks, 'grace_phase_completed', false, describeError(err));
  }

  // E. output-only progress: contract -> suspected_spin, no contract -> hint only -----------------
  try {
    const job5 = await ctx.client.startJob(jobParams(ctx, {
      command: busyCommand, cwd, done_condition: 'manual', log_path: logPath('spin-contract'),
      lease_ms: 2000, output_bytes_cap: 1048576, startup_grace_ms: 0,
      progress_contract: { files: [], log_patterns: ['G11_NEVER_PRINTED'] },
    }), { timeoutMs: 25000 });
    const job5Id = job5.job_id;
    const spinSeen = await waitUntil(Date.now() + 9000, (events) => events.some((event) => event.job_id === job5Id
      && event.kind === 'watchdog_escalation' && event.payload.reason === 'suspected_spin'));
    const spinEvents = forJob(job5Id, 'watchdog_escalation').filter((event) => event.payload.reason === 'suspected_spin');
    pushCheck(checks, 'contract_busy_no_output_escalates', spinSeen && spinEvents.length === 1,
      { count: spinEvents.length, payload: spinEvents[0] === undefined ? null : spinEvents[0].payload });
    const row5 = await jobRow(ctx, job5Id);
    pushCheck(checks, 'suspected_spin_marks_suspected_stall', row5 !== null && row5.state === 'suspected_stall',
      row5 === null ? null : row5.state);
    await stopJob(job5Id, 'gate G11 stop spin contract job');
    await settledFor(job5Id, Date.now() + 8000);
    const job6 = await ctx.client.startJob(jobParams(ctx, {
      command: busyCommand, cwd, done_condition: 'manual', log_path: logPath('spin-hint'),
      lease_ms: 400, output_bytes_cap: 1048576, startup_grace_ms: 0,
    }), { timeoutMs: 25000 });
    const job6Id = job6.job_id;
    const hintSeen = await waitUntil(Date.now() + 9000, (events) => events.some((event) => event.job_id === job6Id && event.kind === 'no_output_hint'));
    const hintEvents = forJob(job6Id, 'no_output_hint');
    const livenessRenewals = forJob(job6Id, 'auto_renewed').filter((event) => event.payload.reason === 'liveness_busy_no_output');
    pushCheck(checks, 'no_contract_busy_no_output_hints_only', hintSeen && hintEvents.length === 1
      && hintEvents[0].payload.threshold === 4 && hintEvents[0].payload.busy_no_output_windows >= 4
      && forJob(job6Id, 'watchdog_escalation').filter((event) => event.payload.reason === 'suspected_spin').length === 0
      && livenessRenewals.length >= 1,
      { hints: hintEvents.length, payload: hintEvents[0] === undefined ? null : hintEvents[0].payload, liveness_renewals: livenessRenewals.length });
    await drain(900);
    const row6 = await jobRow(ctx, job6Id);
    pushCheck(checks, 'hint_once_and_no_state_change', forJob(job6Id, 'no_output_hint').length === 1
      && row6 !== null && row6.state === 'working',
      { hints: forJob(job6Id, 'no_output_hint').length, state: row6 === null ? null : row6.state });
    await stopJob(job6Id, 'gate G11 stop spin hint job');
    await settledFor(job6Id, Date.now() + 8000);
    const writerScript = "const fs=require('fs');let i=0;setInterval(function(){fs.writeFileSync('g11-progress.txt',String(i++))},250)";
    const progressFile = path.join(cwd, 'g11-progress.txt');
    const job7 = await ctx.client.startJob(jobParams(ctx, {
      command: 'node -e ' + JSON.stringify(writerScript), cwd, done_condition: 'manual',
      log_path: logPath('file-contract'), lease_ms: 60000, output_bytes_cap: 1048576, startup_grace_ms: 0,
      progress_contract: { files: [progressFile], log_patterns: [] },
    }), { timeoutMs: 25000 });
    const job7Id = job7.job_id;
    await drain(1800);
    const renewals7 = forJob(job7Id, 'auto_renewed');
    const row7 = await jobRow(ctx, job7Id);
    pushCheck(checks, 'contract_file_change_counts_as_progress', renewals7.length >= 1
      && forJob(job7Id, 'watchdog_escalation').length === 0 && forJob(job7Id, 'no_output_hint').length === 0
      && row7 !== null && row7.state === 'working',
      { renewals: renewals7.length, escalations: forJob(job7Id, 'watchdog_escalation').length,
        hints: forJob(job7Id, 'no_output_hint').length, state: row7 === null ? null : row7.state });
    await stopJob(job7Id, 'gate G11 stop file contract job');
    await settledFor(job7Id, Date.now() + 8000);
  } catch (err) {
    pushCheck(checks, 'progress_phase_completed', false, describeError(err));
  }

  const elapsed = Date.now() - startedAt;
  pushCheck(checks, 'within_120s_budget', elapsed <= 120000, elapsed + 'ms');
  return resultOf(checks, 'events=' + reader.events.length + ' elapsed=' + elapsed + 'ms', samples);
}

// --------------------------------------------------------------- gate 12 ---

/** Repository root derived from this script's location (`tools/gate-client.mjs`). */
function repoRoot() {
  return path.resolve(path.dirname(selfPath()), '..');
}

/** Stable, non-user-specific display form of a fixture path for gate reports. */
function displayFixturePath(candidate) {
  const resolved = path.resolve(candidate);
  const relative = path.relative(repoRoot(), resolved);
  if (relative.length > 0 && !relative.startsWith('..') && !path.isAbsolute(relative)) {
    return relative.split(path.sep).join('/');
  }
  return path.basename(resolved);
}

function fixtureIsFile(candidate) {
  try { return fs.statSync(candidate).isFile(); } catch (err) { return false; }
}

/**
 * Resolve the `wct-child.exe` fixture for G12.
 *
 * Precedence (docs/WAVE5_HARDENING.md section 4): `DSH_WCT_CHILD`, then `wct-child.exe` next to
 * the daemon when `--exe` names an `.exe`, then `target/release/wct-child.exe` /
 * `target/debug/wct-child.exe` under the repository root. An explicit `DSH_WCT_CHILD` that names
 * nothing fails instead of silently falling back to a different fixture.
 * @param {string|undefined} exeSpec - the gate's `--exe` / `DSH_JOBD_EXE` value.
 * @returns {{ path: string|null, source: string|null, tried: string[], error: string|null }} resolution.
 */
function resolveWctChild(exeSpec) {
  const tried = [];
  const override = typeof process.env.DSH_WCT_CHILD === 'string' ? process.env.DSH_WCT_CHILD.trim() : '';
  if (override.length > 0) {
    const candidate = path.resolve(override);
    tried.push(displayFixturePath(candidate));
    if (fixtureIsFile(candidate)) return { path: candidate, source: 'DSH_WCT_CHILD', tried, error: null };
    return { path: null, source: 'DSH_WCT_CHILD', tried, error: 'DSH_WCT_CHILD does not name an existing file: ' + displayFixturePath(candidate) };
  }
  let exeCommand = null;
  try { exeCommand = resolveExe(exeSpec).cmd; } catch (err) { exeCommand = null; }
  if (typeof exeCommand === 'string' && path.extname(exeCommand).toLowerCase() === '.exe') {
    const sibling = path.join(path.dirname(path.resolve(exeCommand)), 'wct-child.exe');
    tried.push(displayFixturePath(sibling));
    if (fixtureIsFile(sibling)) return { path: sibling, source: 'sibling_of_exe', tried, error: null };
  }
  for (const profile of ['release', 'debug']) {
    const candidate = path.join(repoRoot(), 'target', profile, 'wct-child.exe');
    tried.push(displayFixturePath(candidate));
    if (fixtureIsFile(candidate)) return { path: candidate, source: 'target/' + profile, tried, error: null };
  }
  return { path: null, source: null, tried, error: 'wct-child.exe not found; tried: ' + tried.join(', ') };
}

/** Replay the retained event log for one job with decoded payloads, in seq order. */
async function replayJobEvents(ctx, jobId) {
  const replay = await ctx.client.attachEvents(-1, { limit: 1000, timeoutMs: 10000 });
  const rows = replay && Array.isArray(replay.events) ? replay.events : [];
  return rows
    .filter((event) => event.job_id === jobId)
    .map((event) => Object.assign({}, event, { payload: eventPayload(event) }));
}

/**
 * Force-stop one G12 job and collect its first `settled` event with the raw payload text.
 *
 * The stop contract (wave 5 section 4) is strict: `stop_job` answers `cancelled` and the settled
 * event carries `state: cancelled` with no exit code and no `exit_code:*` failure class. A log
 * monitor that settles `failed(exit_code: ...)` while the stop is still tearing down is a failure.
 * @param {any} ctx - gate context.
 * @param {string} jobId - job to stop.
 * @param {string} reason - stop reason echoed by the daemon.
 * @returns {Promise<{ stop: any, stop_error: string|null, settled_event: any, settled_payload: any, parse_error: string|null, settled_count: number, timed_out: boolean }>} stop facts.
 */
async function stopAndAwaitSettled(ctx, jobId, reason) {
  const record = {
    stop: null,
    stop_error: null,
    settled_event: null,
    settled_payload: null,
    parse_error: null,
    settled_count: 0,
    timed_out: false,
  };
  try {
    record.stop = await ctx.client.stopJob(jobId, { force: true, reason, timeoutMs: 30000 });
  } catch (err) { record.stop_error = describeError(err); }
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    let events = null;
    try { events = await replayJobEvents(ctx, jobId); } catch (err) { events = null; }
    if (events !== null) {
      const settled = events.filter((event) => event.kind === 'settled');
      record.settled_count = settled.length;
      if (settled.length > 0) {
        record.settled_event = settled[0];
        try { record.settled_payload = JSON.parse(record.settled_event.payload_json || ''); } catch (err) { record.parse_error = describeError(err); }
        break;
      }
    }
    await sleep(20);
  }
  if (record.settled_event === null) record.timed_out = true;
  return record;
}

/** Turn one `stopAndAwaitSettled` record into the strict pass/fail observation. */
function strictStopObservation(record) {
  const payload = record.settled_payload;
  const payloadObject = payload !== null && typeof payload === 'object' && !Array.isArray(payload);
  const exitAbsent = payloadObject && (payload.exit_code === undefined || payload.exit_code === null);
  const failureClass = payloadObject ? payload.failure_class : undefined;
  const noExitFailure = !(typeof failureClass === 'string' && failureClass.startsWith('exit_code:'));
  const ok = record.stop !== null && record.stop.state === 'cancelled'
    && record.settled_event !== null && record.parse_error === null
    && payloadObject && payload.state === 'cancelled' && exitAbsent && noExitFailure;
  return {
    ok,
    observed: {
      stop_state: record.stop === null ? record.stop_error : record.stop.state,
      active_processes_after: record.stop === null ? null : record.stop.active_processes_after,
      settled_count: record.settled_count,
      settled_payload: payload,
      settled_payload_raw: record.settled_event === null ? null : record.settled_event.payload_json,
      parse_error: record.parse_error,
      timed_out: record.timed_out,
    },
  };
}

/**
 * G12: bounded wait-chain walk rotation on a quiet job, then cycle detection escalation.
 *
 * Phase A runs `wct-child threads 12`: the tree exposes more threads than one walk may cover
 * (`wct_total_threads > 8`), a batch scans 1..8 threads, and the rotation advances over at least
 * two distinct batches with a `no cycle` note while the row stays `working`, with no escalation
 * and no `settled` event before the gate stops it.
 *
 * Phase B runs `wct-child deadlock`: the walk finds a real wait-chain cycle, which must produce
 * exactly one `watchdog_escalation` (`reason: wct_is_cycle`) whose payload carries the health
 * verdict (`wct_is_cycle` true, `cycle found` in the note, `output_progress` false,
 * `grace_active` false), a `tail_excerpt`, and row state `suspected_stall` without a `settled`
 * event or a killed tree (R8). A forced stop then settles it `cancelled`.
 */
async function gateG12(ctx) {
  const checks = [];
  const samples = [];
  const startedAt = Date.now();
  const cwd = path.join(ctx.tmpRoot, 'g12-cwd');
  fs.mkdirSync(cwd, { recursive: true });
  const exeSpec = ctx.opts.exe === undefined ? process.env.DSH_JOBD_EXE : ctx.opts.exe;
  const fixture = resolveWctChild(exeSpec);
  pushCheck(checks, 'wct_child_fixture_available', fixture.path !== null,
    fixture.path === null
      ? { error: fixture.error, tried: fixture.tried, hint: 'set DSH_WCT_CHILD or build the win-probes wct-child fixture' }
      : { source: fixture.source, path: displayFixturePath(fixture.path) });
  if (fixture.path === null) {
    return resultOf(checks, 'wct-child fixture missing: ' + fixture.error, samples);
  }
  const fixtureCommand = '"' + fixture.path + '"';
  const startParams = (label, mode) => jobParams(ctx, {
    command: fixtureCommand + ' ' + mode,
    cwd,
    done_condition: 'manual',
    log_path: path.join(ctx.logsDir, 'g12-' + label + '.log'),
    lease_ms: 60000,
    output_bytes_cap: 1048576,
    startup_grace_ms: 0,
  });

  // A. rotation: more threads than one bounded batch, walked across at least two batches -------
  let rotationJobId = null;
  try {
    const job = await ctx.client.startJob(startParams('rotation', 'threads 12'), { timeoutMs: 25000 });
    rotationJobId = job.job_id;
    pushCheck(checks, 'phase_a_job_started', true, { job_id: rotationJobId, state: job.state });
  } catch (err) {
    pushCheck(checks, 'phase_a_job_started', false, describeError(err));
  }
  if (rotationJobId !== null) {
    const cursors = new Set();
    const batches = new Set();
    let lastHealth = null;
    let lastHealthError = null;
    let rotationSatisfied = false;
    let lastRenewAt = 0;
    let renewalsOk = 0;
    let lastRenewError = null;
    const rotationDeadline = Date.now() + 25000;
    while (Date.now() < rotationDeadline) {
      // The probe's liveness heartbeat renews against the server-level 400 ms lease, so a quiet
      // manual job with a declared 60 s lease would still expire after about a second and escalate
      // before two rotation batches complete. Keep the declared lease fresh; this is the client's
      // own renewal, not the server renewal loop G6 proves.
      if (Date.now() - lastRenewAt >= 100) {
        lastRenewAt = Date.now();
        const renewed = await casWithFreshToken(ctx, rotationJobId,
          (token) => ctx.client.renewLease(rotationJobId, token, 60000, { timeoutMs: 5000 }), 3);
        if (renewed.ok) renewalsOk += 1;
        else lastRenewError = renewed.error === undefined ? null : renewed.error;
      }
      try {
        const reply = await ctx.client.queryHealth(rotationJobId, { timeoutMs: 8000 });
        const health = reply && reply.health ? reply.health : null;
        if (health !== null) {
          lastHealth = health;
          lastHealthError = null;
          const total = health.wct_total_threads;
          const scanned = health.wct_scanned_threads;
          const note = typeof health.wct_note === 'string' ? health.wct_note : '';
          const totalOk = Number.isSafeInteger(total) && total > 8;
          const scannedOk = Number.isSafeInteger(scanned) && scanned >= 1 && scanned <= 8;
          if (totalOk && scannedOk && note.startsWith('wct: walked')) {
            if (Number.isSafeInteger(health.wct_cursor)) cursors.add(health.wct_cursor);
            const batchMatch = /\(batch (\d+)/.exec(note);
            if (batchMatch !== null) batches.add(Number.parseInt(batchMatch[1], 10));
          }
          if (totalOk && scannedOk && (batches.size >= 2 || cursors.size >= 2)) {
            rotationSatisfied = true;
            break;
          }
        } else {
          lastHealthError = 'query_health returned no health object';
        }
      } catch (err) {
        lastHealthError = describeError(err);
      }
      await sleep(50);
    }
    const totalThreads = lastHealth !== null && Number.isSafeInteger(lastHealth.wct_total_threads) ? lastHealth.wct_total_threads : null;
    const scannedThreads = lastHealth !== null && Number.isSafeInteger(lastHealth.wct_scanned_threads) ? lastHealth.wct_scanned_threads : null;
    const rotationOk = rotationSatisfied && totalThreads !== null && totalThreads > 8
      && scannedThreads !== null && scannedThreads >= 1 && scannedThreads <= 8;
    pushCheck(checks, 'phase_a_rotation_window', rotationOk, {
      total_threads: totalThreads,
      scanned_threads: scannedThreads,
      cursors: [...cursors],
      batches: [...batches],
      wct_note: lastHealth === null ? null : lastHealth.wct_note,
      error: lastHealthError,
    });

    const noteA = lastHealth !== null && typeof lastHealth.wct_note === 'string' ? lastHealth.wct_note : '';
    const notePieces = ['wct: walked', 'thread(s)', 'no cycle', '(batch ', 'cursor '];
    const missingNote = notePieces.filter((piece) => !noteA.includes(piece));
    pushCheck(checks, 'phase_a_note_pieces', missingNote.length === 0, { wct_note: noteA, missing: missingNote });

    let eventsA = null;
    let eventsAError = null;
    try { eventsA = await replayJobEvents(ctx, rotationJobId); } catch (err) { eventsAError = describeError(err); }
    const rowA = await jobRow(ctx, rotationJobId);
    const escalationA = eventsA === null ? [] : eventsA.filter((event) => event.kind === 'watchdog_escalation');
    const settledA = eventsA === null ? [] : eventsA.filter((event) => event.kind === 'settled');
    pushCheck(checks, 'phase_a_no_escalation_state_working',
      eventsA !== null && rowA !== null && rowA.state === 'working' && escalationA.length === 0 && settledA.length === 0,
      eventsA === null
        ? { replay_error: eventsAError }
        : { state: rowA === null ? null : rowA.state, escalations: escalationA.length, settled: settledA.length });

    const stopARecord = await stopAndAwaitSettled(ctx, rotationJobId, 'gate G12 stop rotation job');
    const stopACheck = strictStopObservation(stopARecord);
    pushCheck(checks, 'phase_a_stop_settled_cancelled', stopACheck.ok, stopACheck.observed);
    if (!stopACheck.ok) samples.push({ step: 'stop_mismatch', phase: 'A', observed: stopACheck.observed });
    samples.push({
      step: 'phase_a',
      job: rotationJobId,
      events: eventsA === null ? null : eventsA.length,
      batches: [...batches],
      cursors: [...cursors],
      renewals_ok: renewalsOk,
      last_renew_error: lastRenewError,
      last_health: lastHealth,
      stop: stopARecord.stop === null
        ? { error: stopARecord.stop_error }
        : { state: stopARecord.stop.state, active_processes_after: stopARecord.stop.active_processes_after },
      settled: stopARecord.settled_payload,
    });
  }

  // B. cycle: a real deadlock escalates once as wct_is_cycle, never kills, stops cancelled -------
  let deadlockJobId = null;
  try {
    const job = await ctx.client.startJob(startParams('cycle', 'deadlock'), { timeoutMs: 25000 });
    deadlockJobId = job.job_id;
    pushCheck(checks, 'phase_b_job_started', true, { job_id: deadlockJobId, state: job.state });
  } catch (err) {
    pushCheck(checks, 'phase_b_job_started', false, describeError(err));
  }
  if (deadlockJobId !== null) {
    const escalation = await waitForEvent(ctx, deadlockJobId,
      (event) => event.kind === 'watchdog_escalation' && event.payload.reason === 'wct_is_cycle',
      Date.now() + 30000);
    // A couple of probe windows guard the exactly-once rule before the replay below.
    if (escalation !== null) await sleep(450);

    let rowB = null;
    const rowDeadline = Date.now() + 5000;
    while (Date.now() < rowDeadline) {
      rowB = await jobRow(ctx, deadlockJobId);
      if (rowB !== null && rowB.state === 'suspected_stall') break;
      await sleep(50);
    }
    let eventsB = [];
    let replayError = null;
    try { eventsB = await replayJobEvents(ctx, deadlockJobId); } catch (err) { replayError = describeError(err); }
    const escalationEventsB = eventsB.filter((event) => event.kind === 'watchdog_escalation');
    const cycleEscalations = escalationEventsB.filter((event) => event.payload.reason === 'wct_is_cycle');
    const settledBEvents = eventsB.filter((event) => event.kind === 'settled');
    const cycleEvent = cycleEscalations.length >= 1 ? cycleEscalations[0] : null;
    const cyclePayload = cycleEvent === null ? null : cycleEvent.payload;
    pushCheck(checks, 'phase_b_escalation_event_once',
      replayError === null && cycleEscalations.length === 1,
      replayError !== null
        ? replayError
        : {
          count: cycleEscalations.length,
          reasons: escalationEventsB.map((event) => ({ seq: event.seq, reason: event.payload.reason })),
          first_seq: cycleEvent === null ? null : cycleEvent.seq,
        });

    const healthB = cyclePayload !== null && cyclePayload.health !== undefined && cyclePayload.health !== null
      && typeof cyclePayload.health === 'object' ? cyclePayload.health : null;
    const noteB = healthB !== null && typeof healthB.wct_note === 'string' ? healthB.wct_note : '';
    const tailExcerptPresent = cyclePayload !== null
      && Object.prototype.hasOwnProperty.call(cyclePayload, 'tail_excerpt')
      && typeof cyclePayload.tail_excerpt === 'string';
    const notePiecesB = ['cycle found', 'thread(s)', '(batch '];
    const missingNoteB = notePiecesB.filter((piece) => !noteB.includes(piece));
    pushCheck(checks, 'phase_b_escalation_health_fields',
      healthB !== null && healthB.wct_is_cycle === true && missingNoteB.length === 0
      && healthB.output_progress === false && healthB.grace_active === false && tailExcerptPresent,
      healthB === null
        ? { payload: cyclePayload }
        : {
          wct_is_cycle: healthB.wct_is_cycle,
          wct_note: healthB.wct_note,
          missing_note_pieces: missingNoteB,
          wct_total_threads: healthB.wct_total_threads,
          wct_scanned_threads: healthB.wct_scanned_threads,
          output_progress: healthB.output_progress,
          grace_active: healthB.grace_active,
          tail_excerpt_present: tailExcerptPresent,
          tail_excerpt_length: tailExcerptPresent ? cyclePayload.tail_excerpt.length : null,
        });

    pushCheck(checks, 'phase_b_row_suspected_stall',
      rowB !== null && rowB.state === 'suspected_stall',
      rowB === null ? 'job row missing from list_jobs' : { state: rowB.state, failure_class: rowB.failure_class });

    let queryHealthB = null;
    let queryHealthBError = null;
    try {
      const reply = await ctx.client.queryHealth(deadlockJobId, { timeoutMs: 10000 });
      queryHealthB = reply && reply.health ? reply.health : null;
    } catch (err) { queryHealthBError = describeError(err); }
    const aliveB = queryHealthB !== null && Number.isSafeInteger(queryHealthB.active_processes) && queryHealthB.active_processes >= 1;
    pushCheck(checks, 'phase_b_no_settled_still_alive',
      replayError === null && settledBEvents.length === 0 && aliveB,
      {
        settled_events: settledBEvents.length,
        replay_error: replayError,
        active_processes: queryHealthB === null ? queryHealthBError : queryHealthB.active_processes,
        state: queryHealthB === null ? null : queryHealthB.state,
      });

    const stopBRecord = await stopAndAwaitSettled(ctx, deadlockJobId, 'gate G12 stop cycle job');
    const stopBCheck = strictStopObservation(stopBRecord);
    pushCheck(checks, 'phase_b_stop_settled_cancelled', stopBCheck.ok, stopBCheck.observed);
    if (!stopBCheck.ok) samples.push({ step: 'stop_mismatch', phase: 'B', observed: stopBCheck.observed });
    samples.push({
      step: 'phase_b',
      job: deadlockJobId,
      events: eventsB.length,
      row_state: rowB === null ? null : rowB.state,
      escalation: cyclePayload === null ? null : {
        reason: cyclePayload.reason,
        health: healthB,
        tail_excerpt: cyclePayload.tail_excerpt,
      },
      query_health: queryHealthB === null ? { error: queryHealthBError } : {
        state: queryHealthB.state,
        active_processes: queryHealthB.active_processes,
        wct_is_cycle: queryHealthB.wct_is_cycle,
        wct_note: queryHealthB.wct_note,
      },
      stop: stopBRecord.stop === null
        ? { error: stopBRecord.stop_error }
        : { state: stopBRecord.stop.state, active_processes_after: stopBRecord.stop.active_processes_after },
      settled: stopBRecord.settled_payload,
    });
  }

  let eventCount = null;
  try {
    const replay = await ctx.client.attachEvents(-1, { limit: 1000, timeoutMs: 10000 });
    eventCount = replay && Array.isArray(replay.events) ? replay.events.length : null;
  } catch (err) { eventCount = null; }
  const elapsed = Date.now() - startedAt;
  pushCheck(checks, 'within_120s_budget', elapsed <= 120000, elapsed + 'ms');
  return resultOf(checks, 'events=' + String(eventCount) + ' elapsed=' + elapsed + 'ms', samples);
}

const IMPLS = {
  G1_50_CONCURRENT_EOF_BROKER: gateG1,
  G2_CRASH_RECONCILE_STOP: gateG2,
  G3_OUTPUT_QUOTA_BOMB: gateG3,
  G4_TREE_IMMEDIATE_RMDIR: gateG4,
  G5_CONPTY_LIVE_RPC: gateG5,
  G6_QUIET_CPU_AUTO_RENEW: gateG6,
  G7_STALL_WATCHDOG_FENCING_CAS: gateG7,
  G8_LIVELOCK_AND_PUSH_MONITOR: gateG8,
  G9_EXIT_CODE_CUSTODY: gateG9,
  G10_EVENT_STREAM_INTEGRITY: gateG10,
  G11_SUPERVISION_TIMERS: gateG11,
  G12_WCT_ROTATION_CYCLE: gateG12,
};

/** Keep the temp root out of the report so the harness output carries no user path. */
function redactTmp(value) {
  const tmp = os.tmpdir();
  const needles = [];
  if (typeof tmp === 'string' && tmp.length > 2) {
    needles.push(tmp);
    try { needles.push(path.resolve(tmp)); } catch (err) { /* cwd gone: keep the raw form */ }
  }
  const walk = (node, depth) => {
    if (depth > 12 || node === null || node === undefined) return node;
    if (typeof node === 'string') {
      let text = node;
      for (const needle of needles) {
        if (needle && needle.length > 2 && text.includes(needle)) text = text.split(needle).join('<tmp>');
      }
      return text;
    }
    if (Array.isArray(node)) return node.map((item) => walk(item, depth + 1));
    if (typeof node === 'object') {
      const out = {};
      for (const [key, item] of Object.entries(node)) out[key] = walk(item, depth + 1);
      return out;
    }
    return node;
  };
  return walk(value, 0);
}

// ------------------------------------------------------------- run gate ----

/**
 * Run one P0 gate end to end: boot a private sidecar, drive the scenario, tear everything down.
 * Always resolves to { gate, status, duration_ms, detail, samples, checks }.
 */
export async function runGate(name, opts = {}) {
  const startedAt = Date.now();
  if (!GATES.includes(name)) {
    return { gate: name, status: 'FAIL', duration_ms: 0, detail: 'unknown_gate: known gates are ' + GATES.join(', '), samples: [], checks: [] };
  }
  const samples = [];
  let tmpRoot = null;
  let handle = null;
  let client = null;
  let outcome = null;
  try {
    tmpRoot = makeTempRoot(name.toLowerCase());
    const logsDir = path.join(tmpRoot, 'logs');
    fs.mkdirSync(logsDir, { recursive: true });
    const opened = await openSidecar({
      exe: opts.exe,
      // Keep the sidecar state next to the gate scratch tree so one cleanup covers both.
      stateDir: path.join(tmpRoot, 'state'),
      startupTimeoutMs: opts.startupTimeoutMs,
      logLevel: opts.logLevel,
      extraArgs: GATE_LAUNCH_ARGS[name],
      env: GATE_ENV[name],
      clientName: 'dsh-gates/' + name,
    });
    handle = opened.handle;
    client = opened.client;
    const ctx = {
      name,
      opts,
      tmpRoot,
      logsDir,
      handle,
      samples,
      sessionId: 'gate-' + name.toLowerCase() + '-' + crypto.randomBytes(4).toString('hex'),
      get client() { return client; },
      async reconnect() {
        try { await client.close(); } catch (err) { /* ignore */ }
        await sleep(100);
        client = await connect({
          pipe: handle.pipe,
          token: handle.token,
          clientName: 'dsh-gates/' + name + '-reattach',
          timeoutMs: 20000,
        });
        return client;
      },
    };
    outcome = await IMPLS[name](ctx);
  } catch (err) {
    const extra = [];
    // A failed boot carries its own stderr tail; a live sidecar keeps it on the handle.
    const stderr = err && typeof err.stderr === 'string' ? err.stderr : (handle ? handle.stderrText() : '');
    if (stderr && stderr.trim().length > 0) extra.push('sidecar_stderr=' + safeJson(stderr.trim().slice(-2000), 2000));
    if (err && err.exitCode !== undefined) extra.push('sidecar_rc=' + err.exitCode);
    if (handle) {
      const exit = handle.exitInfo();
      if (exit) extra.push('sidecar_exit=' + safeJson(exit, 200));
    }
    outcome = {
      status: 'FAIL',
      detail: describeError(err) + (extra.length > 0 ? '; ' + extra.join('; ') : ''),
      checks: [],
      samples,
    };
  } finally {
    if (client) { try { await client.close(); } catch (err) { /* ignore */ } }
    if (handle) {
      try { await handle.stop({ timeoutMs: 5000 }); } catch (err) {
        if (outcome) outcome.detail += '; sidecar_stop=' + describeError(err);
      }
    }
    if (tmpRoot && opts.keep !== true) {
      const cleanup = removeDirHard(tmpRoot);
      if (!cleanup.ok && outcome) outcome.detail += '; temp_cleanup_failed=' + String(cleanup.lastError);
    }
  }

  if (tmpRoot && opts.keep === true) {
    // The JSON report keeps temp paths redacted; the operator gets the real path here.
    process.stderr.write('[gate] ' + name + ' kept scratch tree at ' + tmpRoot + '\n');
  }

  const durationMs = Date.now() - startedAt;
  const budget = GATE_BUDGET_MS[name];
  const result = {
    gate: name,
    status: outcome.status,
    duration_ms: durationMs,
    detail: outcome.detail,
    checks: outcome.checks || [],
    samples: outcome.samples || samples,
    budget_ms: budget,
    within_budget: budget === undefined ? null : durationMs <= budget,
    sidecar: handle
      ? { pid: handle.pid, pipe: handle.pipe, proto_version: handle.protoVersion, state_dir: tmpRoot, kept: opts.keep === true }
      : null,
  };
  return redactTmp(result);
}

// ------------------------------------------------------------------- cli ---

export function parseArgs(argv) {
  const out = { _: [] };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (!arg.startsWith('--')) { out._.push(arg); continue; }
    const body = arg.slice(2);
    const eq = body.indexOf('=');
    if (eq >= 0) { out[body.slice(0, eq)] = body.slice(eq + 1); continue; }
    const next = argv[i + 1];
    if (next === undefined || next.startsWith('--')) { out[body] = true; continue; }
    out[body] = next;
    i += 1;
  }
  return out;
}

/** G2 helper: start one long job, persist the id, then die without closing the connection. */
async function runCrashChild() {
  const pipe = process.env.DSH_GATE_PIPE;
  const token = process.env.DSH_GATE_TOKEN;
  const outFile = process.env.DSH_GATE_OUT;
  if (!pipe || !token || !outFile) {
    process.stderr.write('as-client: DSH_GATE_PIPE/DSH_GATE_TOKEN/DSH_GATE_OUT are required\n');
    process.exit(2);
    return;
  }
  const client = await connect({ pipe, token, clientName: 'gate-g2-crash-child', timeoutMs: 20000 });
  const job = await client.startJob({
    session_id: process.env.DSH_GATE_SESSION,
    command: 'cmd /c ping -n 60 127.0.0.1 >nul',
    cwd: process.env.DSH_GATE_CWD,
    done_condition: 'manual',
    mode: 'pipe',
    log_path: process.env.DSH_GATE_LOG,
    lease_ms: 300000,
    output_bytes_cap: 1048576,
  }, { timeoutMs: 25000 });
  const record = { job_id: job.job_id, root_pid: job.root_pid, process_seq: job.process_seq, started_at_ms: Date.now() };
  const fd = fs.openSync(outFile, 'w');
  try {
    fs.writeSync(fd, JSON.stringify(record));
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }
  process.kill(process.pid, 'SIGKILL');
  setTimeout(() => process.exit(1), 3000);
}

async function main(argv) {
  const args = parseArgs(argv);
  if (args['as-client']) { await runCrashChild(); return; }
  const gate = args._[0];
  if (!gate) {
    process.stderr.write('usage: node tools/gate-client.mjs <gate> [--exe <bin>] [--keep]\ngates: ' + GATES.join(', ') + '\n');
    process.exitCode = 2;
    return;
  }
  const result = await runGate(gate, { exe: args.exe, keep: args.keep === true });
  const code = result.status === 'FAIL' ? 1 : 0;
  process.stdout.write(JSON.stringify(result) + '\n', () => process.exit(code));
}

const invokedPath = process.argv[1] ? path.resolve(process.argv[1]) : '';
const modulePath = path.resolve(fileURLToPath(import.meta.url));
if (invokedPath === modulePath) {
  main(process.argv.slice(2)).catch((err) => {
    process.stderr.write('gate-client fatal: ' + describeError(err) + '\n');
    process.exit(2);
  });
}
