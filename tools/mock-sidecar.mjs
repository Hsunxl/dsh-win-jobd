#!/usr/bin/env node
/**
 * In-memory mock of dsh-win-sidecar, used only to self-test the gate harness.
 *
 * It speaks the real wire contract (u32 LE length prefix + JSON-RPC 2.0 over a named pipe,
 * methods and error codes copied from crates/sidecar-proto/src/types.rs and errors.rs) and the
 * real CLI contract from docs/SIDECAR_CLI.md, but it has NO process-tree semantics:
 *   - 'short' jobs settle on a timer with exit_code 0;
 *   - 'long' jobs stay `working` until stop_job;
 *   - 'quota' jobs (flood + small output_bytes_cap) write cap bytes and settle cancelled with
 *     failure_class=output_quota_exceeded.
 * So G1/G3 exercise the protocol, framing and orchestration; G2/G4 need the real binary.
 *
 * Usage: node tools/mock-sidecar.mjs --serve --state-dir <dir> [--pipe <name>] [--token-file <p>]
 */
import net from 'node:net';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import crypto from 'node:crypto';

const PROTO_VERSION = 1;
const MAX_FRAME_BYTES = 4 * 1024 * 1024;
const READ_CLAMP_BYTES = 1024 * 1024;
const DEFAULT_OUTPUT_BYTES_CAP = 512 * 1024 * 1024;
const BS = String.fromCharCode(92);
const PIPE_ROOT = BS + BS + '.' + BS + 'pipe' + BS;
const TERMINAL = new Set(['completed', 'failed', 'cancelled']);

const ERR = {
  PARSE: [-32700, 'ERR_PARSE'],
  INVALID_REQUEST: [-32600, 'ERR_INVALID_REQUEST'],
  METHOD_NOT_FOUND: [-32601, 'ERR_METHOD_NOT_FOUND'],
  UNAUTHENTICATED: [-32001, 'ERR_UNAUTHENTICATED'],
  UNSUPPORTED_PROTO: [-32002, 'ERR_UNSUPPORTED_PROTO'],
  JOB_NOT_FOUND: [-32003, 'ERR_JOB_NOT_FOUND'],
  INVALID_STATE: [-32004, 'ERR_INVALID_STATE'],
  OUTPUT_QUOTA: [-32005, 'ERR_OUTPUT_QUOTA'],
  SPAWN_FAILED: [-32006, 'ERR_SPAWN_FAILED'],
  STALE_FENCING_TOKEN: [-32009, 'ERR_STALE_FENCING_TOKEN'],
  NOT_IMPLEMENTED: [-32012, 'ERR_NOT_IMPLEMENTED'],
};

const argv = process.argv.slice(2);
function hasFlag(name) { return argv.includes(name); }
function flagValue(name, fallback = null) {
  const i = argv.indexOf(name);
  return i >= 0 && i + 1 < argv.length ? argv[i + 1] : fallback;
}

if (hasFlag('--version')) {
  process.stdout.write('dsh-win-sidecar mock 0.0.0 proto=' + PROTO_VERSION + '\n');
  process.exit(0);
}
if (!hasFlag('--serve')) {
  process.stderr.write(JSON.stringify({ error: 'bad_args', message: 'mock-sidecar only implements --serve' }) + '\n');
  process.exit(2);
}

const stateDir = path.resolve(flagValue('--state-dir', fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-mock-sidecar-'))));
fs.mkdirSync(stateDir, { recursive: true });
const lockPath = path.join(stateDir, 'sidecar.lock.json');
const tokenFile = flagValue('--token-file', null);
const token = tokenFile && fs.existsSync(tokenFile)
  ? fs.readFileSync(tokenFile, 'utf8').trim()
  : crypto.randomBytes(32).toString('hex');
let pipeName = flagValue('--pipe', null);
if (!pipeName) pipeName = PIPE_ROOT + 'dsh-win-sidecar-v1-mock-' + crypto.randomBytes(4).toString('hex');
else if (!pipeName.startsWith(PIPE_ROOT)) pipeName = PIPE_ROOT + pipeName;
const verbose = hasFlag('--verbose') || flagValue('--log-level', '') === 'debug';
function trace(text) { if (verbose) process.stderr.write('[mock] ' + text + '\n'); }

// --------------------------------------------------------------- framing ---

function encodeFrame(value) {
  const payload = Buffer.from(JSON.stringify(value), 'utf8');
  const head = Buffer.allocUnsafe(4);
  head.writeUInt32LE(payload.length, 0);
  return Buffer.concat([head, payload]);
}

class FrameReader {
  constructor() { this.buf = Buffer.alloc(0); }
  push(chunk) { this.buf = this.buf.length === 0 ? chunk : Buffer.concat([this.buf, chunk]); }
  next() {
    if (this.buf.length < 4) return null;
    const len = this.buf.readUInt32LE(0);
    if (len === 0 || len > MAX_FRAME_BYTES) throw new Error('bad frame length ' + len);
    if (this.buf.length < 4 + len) return null;
    const payload = this.buf.subarray(4, 4 + len);
    this.buf = this.buf.subarray(4 + len);
    return payload;
  }
}

// ----------------------------------------------------------------- state ---

const jobs = new Map();
const events = [];
let seq = 0;
let processSeq = 900000;

function emit(job, kind, payload) {
  seq += 1;
  events.push({
    seq,
    job_id: job.job_id,
    ts_ms: Date.now(),
    fencing_token: job.fencing_token,
    kind,
    payload_json: JSON.stringify(payload || {}),
  });
  trace('event ' + seq + ' ' + kind + ' ' + job.job_id);
}

function fileSize(file) {
  try { return fs.statSync(file).size; } catch (err) { return 0; }
}

function appendLog(job, text) {
  try { fs.appendFileSync(job.log_path, text); } catch (err) { trace('append failed: ' + err.message); }
  job.updated_at_ms = Date.now();
}

function jobView(job) {
  return {
    job_id: job.job_id,
    session_id: job.session_id,
    command: job.command,
    cwd: job.cwd,
    state: job.state,
    fencing_token: job.fencing_token,
    lease_expires_at_ms: job.lease_expires_at_ms,
    log_path: job.log_path,
    output_bytes_written: fileSize(job.log_path),
    root_pid: job.root_pid || null,
    exit_code: job.exit_code === undefined ? null : job.exit_code,
    created_at_ms: job.created_at_ms,
    updated_at_ms: job.updated_at_ms,
  };
}

function classify(command, cap) {
  const flood = /for\s+\/L|@echo|:loop/i.test(command);
  if (flood && cap <= 64 * 1024 * 1024) return 'quota';
  const longRunning = /ping|setInterval|setTimeout|timeout\s+\/t/i.test(command);
  return longRunning ? 'long' : 'short';
}

function settle(job, state, exitCode, payload) {
  job.state = state;
  job.exit_code = exitCode === undefined ? null : exitCode;
  job.updated_at_ms = Date.now();
  emit(job, 'settled', Object.assign({ state }, payload || {}));
}

function settleQuota(job) {
  try {
    fs.writeFileSync(job.log_path, Buffer.alloc(job.output_bytes_cap, 0x61));
  } catch (err) {
    trace('quota write failed: ' + err.message);
  }
  job.failure_class = 'output_quota_exceeded';
  settle(job, 'cancelled', null, {
    failure_class: 'output_quota_exceeded',
    notes: ['log byte cap reached; the sidecar stopped the job itself'],
    output_bytes_written: fileSize(job.log_path),
    output_bytes_cap: job.output_bytes_cap,
  });
}

// -------------------------------------------------------------- handlers ---

function ok(result) { return { result }; }
function fail(codePair, data) {
  return { error: { code: codePair[0], message: codePair[1], data } };
}

function hHello(conn, params) {
  if (typeof params.token !== 'string') return fail(ERR.UNAUTHENTICATED);
  if (Number(params.proto_version) !== PROTO_VERSION) return fail(ERR.UNSUPPORTED_PROTO);
  if (params.token !== token) return fail(ERR.UNAUTHENTICATED);
  conn.authed = true;
  return ok({ proto_version: PROTO_VERSION, pid: process.pid, user_hash: 'mock' });
}

function hStartJob(params) {
  const missing = ['session_id', 'command', 'cwd', 'log_path'].filter((k) => typeof params[k] !== 'string' || params[k].length === 0);
  if (missing.length > 0) return fail(ERR.INVALID_REQUEST, { missing });
  const cap = typeof params.output_bytes_cap === 'number' ? params.output_bytes_cap : DEFAULT_OUTPUT_BYTES_CAP;
  const lease = typeof params.lease_ms === 'number' ? params.lease_ms : 60000;
  processSeq += 1;
  const job = {
    job_id: crypto.randomUUID(),
    session_id: params.session_id,
    command: params.command,
    cwd: params.cwd,
    state: 'working',
    fencing_token: 1,
    lease_expires_at_ms: Date.now() + lease,
    log_path: params.log_path,
    output_bytes_cap: cap,
    root_pid: 4000 + (processSeq % 50000),
    process_seq: processSeq,
    exit_code: null,
    failure_class: null,
    created_at_ms: Date.now(),
    updated_at_ms: Date.now(),
  };
  try {
    fs.mkdirSync(path.dirname(job.log_path), { recursive: true });
    fs.writeFileSync(job.log_path, '');
  } catch (err) {
    return fail(ERR.SPAWN_FAILED, { reason: String(err.message) });
  }
  jobs.set(job.job_id, job);
  emit(job, 'registered', { command: job.command, cwd: job.cwd });
  const shape = classify(job.command, cap);
  trace('start_job ' + job.job_id + ' shape=' + shape);
  if (shape === 'quota') {
    setTimeout(() => settleQuota(job), 20);
  } else if (shape === 'long') {
    appendLog(job, '[mock] job started, still working\n');
  } else {
    appendLog(job, 'On branch master\n');
    setTimeout(() => {
      appendLog(job, 'nothing to commit, working tree clean\n');
      settle(job, 'completed', 0, { exit_code: 0 });
    }, 10 + Math.floor(Math.random() * 80));
  }
  return ok({
    job_id: job.job_id,
    state: job.state,
    root_pid: job.root_pid,
    process_seq: job.process_seq,
    creation_time_100ns: Date.now() * 10000,
    fencing_token: job.fencing_token,
    lease_expires_at_ms: job.lease_expires_at_ms,
  });
}

function hReadOutput(params) {
  const job = jobs.get(params.job_id);
  if (!job) return fail(ERR.JOB_NOT_FOUND, { job_id: params.job_id || null });
  const total = fileSize(job.log_path);
  const want = Math.min(
    typeof params.max_bytes === 'number' && params.max_bytes > 0 ? params.max_bytes : 65536,
    READ_CLAMP_BYTES,
  );
  const offset = Math.min(Math.max(0, Number(params.offset_bytes) || 0), total);
  const take = Math.min(want, Math.max(0, total - offset));
  let data = Buffer.alloc(0);
  if (take > 0) {
    const buf = Buffer.alloc(take);
    const fd = fs.openSync(job.log_path, 'r');
    try {
      const read = fs.readSync(fd, buf, 0, take, offset);
      data = buf.subarray(0, read);
    } finally {
      fs.closeSync(fd);
    }
  }
  return ok({
    data_b64: data.toString('base64'),
    offset_bytes: offset,
    next_offset: offset + data.length,
    total_written: total,
    truncated: false,
    rotated: false,
    state: job.state,
    exit_code: job.exit_code === undefined ? null : job.exit_code,
  });
}

function hQueryHealth(params) {
  const job = jobs.get(params.job_id);
  if (!job) return fail(ERR.JOB_NOT_FOUND, { job_id: params.job_id || null });
  const alive = job.state === 'working' || job.state === 'suspected_stall' ? 3 : 0;
  return ok({
    job_id: job.job_id,
    health: {
      state: job.state,
      active_processes: alive,
      cpu_time_100ns: alive > 0 ? 125000 : 250000,
      io: { read_operations: 4, write_operations: 8, other_operations: 0, read_bytes: 1024, write_bytes: fileSize(job.log_path), other_bytes: 0 },
      root_handle_count: alive > 0 ? 5 : 0,
      listening_ports: [],
      wct_cycle: false,
      echo_input_disabled: false,
      drain3_novelty: 0.0,
      sampled_at_ms: Date.now(),
    },
  });
}

function hStopJob(params) {
  const job = jobs.get(params.job_id);
  if (!job) return fail(ERR.JOB_NOT_FOUND, { job_id: params.job_id || null });
  const stages = [];
  if (!TERMINAL.has(job.state)) {
    job.fencing_token += 1;
    appendLog(job, '[mock] stopped by client\n');
    settle(job, 'cancelled', null, {
      reason: params.reason || 'stopped',
      active_processes_after: 0,
      forced: params.force_user_stop === true,
    });
    stages.push({ stage: 'signal', ok: true, elapsed_ms: 1 });
    stages.push({ stage: 'iocp_wait', ok: true, elapsed_ms: 2 });
    stages.push({ stage: 'sweep_and_gate', ok: true, elapsed_ms: 1 });
  }
  return ok({ state: job.state, active_processes_after: 0, stages });
}

function hListJobs(params) {
  const wanted = typeof params.session_id === 'string' && params.session_id.length > 0 ? params.session_id : null;
  const list = [];
  for (const job of jobs.values()) {
    if (wanted && job.session_id !== wanted) continue;
    list.push(jobView(job));
  }
  list.sort((a, b) => a.created_at_ms - b.created_at_ms);
  return ok({ jobs: list });
}

function hRemoveJob(params) {
  const job = jobs.get(params.job_id);
  if (!job) return ok({ removed: false });
  if (!TERMINAL.has(job.state) && typeof params.expected_fencing_token === 'number' && params.expected_fencing_token !== job.fencing_token) {
    return fail(ERR.STALE_FENCING_TOKEN, { stored: job.fencing_token });
  }
  jobs.delete(job.job_id);
  return ok({ removed: true });
}

function hReconcile() {
  const reconciled = [];
  for (const job of jobs.values()) {
    if (job.state === 'working' || job.state === 'suspected_stall') {
      reconciled.push({ job_id: job.job_id, verdict: 'alive', process_seq_matched: true });
    } else if (TERMINAL.has(job.state)) {
      reconciled.push({ job_id: job.job_id, verdict: 'gone', process_seq_matched: false });
    } else {
      reconciled.push({ job_id: job.job_id, verdict: 'unknown', process_seq_matched: false });
    }
  }
  return ok({ reconciled, quarantined_cwd: [] });
}

function hAttachEvents(params) {
  const since = Number(params.since_seq);
  const from = Number.isFinite(since) ? since : -1;
  const limit = Math.min(typeof params.limit === 'number' && params.limit > 0 ? params.limit : 1000, 1000);
  const picked = events.filter((event) => event.seq > from).slice(0, limit);
  return ok({ events: picked });
}

function hRenewLease(params) {
  const job = jobs.get(params.job_id);
  if (!job) return fail(ERR.JOB_NOT_FOUND, { job_id: params.job_id || null });
  if (typeof params.expected_fencing_token === 'number' && params.expected_fencing_token !== job.fencing_token) {
    return fail(ERR.STALE_FENCING_TOKEN, { stored: job.fencing_token });
  }
  job.fencing_token += 1;
  job.lease_expires_at_ms = Date.now() + (Number(params.lease_ms) || 60000);
  return ok({ fencing_token: job.fencing_token, lease_expires_at_ms: job.lease_expires_at_ms });
}

function hDiagnoseLock() {
  return ok({ supported: false, holders: [], notes: ['mock_sidecar'] });
}

function dispatch(conn, msg) {
  if (!msg || msg.jsonrpc !== '2.0' || typeof msg.method !== 'string') return fail(ERR.INVALID_REQUEST);
  const params = msg.params && typeof msg.params === 'object' ? msg.params : {};
  if (msg.method === 'hello') return hHello(conn, params);
  if (!conn.authed) return fail(ERR.UNAUTHENTICATED);
  switch (msg.method) {
    case 'start_job': return hStartJob(params);
    case 'read_output': return hReadOutput(params);
    case 'query_health': return hQueryHealth(params);
    case 'renew_lease': return hRenewLease(params);
    case 'stop_job': return hStopJob(params);
    case 'list_jobs': return hListJobs(params);
    case 'remove_job': return hRemoveJob(params);
    case 'reconcile': return hReconcile();
    case 'attach_events': return hAttachEvents(params);
    case 'diagnose_lock': return hDiagnoseLock();
    default: return fail(ERR.METHOD_NOT_FOUND, { method: msg.method });
  }
}

// ---------------------------------------------------------------- server ---

let connectionId = 0;

const server = net.createServer((socket) => {
  connectionId += 1;
  const conn = { authed: false, id: connectionId };
  const reader = new FrameReader();
  trace('connection ' + conn.id + ' accepted');
  const send = (obj) => {
    try { socket.write(encodeFrame(obj)); } catch (err) { trace('write failed: ' + err.message); }
  };
  socket.on('data', (chunk) => {
    reader.push(chunk);
    for (;;) {
      let payload;
      try { payload = reader.next(); } catch (err) { trace('framing: ' + err.message); socket.destroy(); return; }
      if (payload === null) return;
      let msg;
      try { msg = JSON.parse(payload.toString('utf8')); } catch (err) {
        send({ jsonrpc: '2.0', id: null, error: { code: -32700, message: 'ERR_PARSE' } });
        continue;
      }
      const out = dispatch(conn, msg);
      const envelope = { jsonrpc: '2.0', id: msg.id === undefined ? null : msg.id };
      if (out.error) envelope.error = out.error;
      else envelope.result = out.result;
      send(envelope);
    }
  });
  socket.on('error', (err) => { trace('socket error: ' + err.message); });
  socket.on('close', () => { trace('connection ' + conn.id + ' closed'); });
});

function shutdown(reason) {
  trace('shutdown: ' + reason);
  try { server.close(); } catch (err) { /* ignore */ }
  try { fs.unlinkSync(lockPath); } catch (err) { /* ignore */ }
  process.exit(0);
}

process.on('SIGINT', () => shutdown('sigint'));
process.on('SIGBREAK', () => shutdown('sigbreak'));
process.on('uncaughtException', (err) => {
  process.stderr.write(JSON.stringify({ error: 'mock_crash', message: String(err && err.stack ? err.stack : err) }) + '\n');
  process.exit(5);
});

server.on('error', (err) => {
  process.stderr.write(JSON.stringify({
    error: err && err.code === 'EADDRINUSE' ? 'pipe_already_owned' : 'listen_failed',
    message: String(err && err.message ? err.message : err),
  }) + '\n');
  process.exit(err && err.code === 'EADDRINUSE' ? 3 : 4);
});

server.listen(pipeName, () => {
  try {
    fs.writeFileSync(lockPath, JSON.stringify({
      pid: process.pid,
      process_seq: 1,
      pipe: pipeName,
      token_hex: token,
      proto_version: PROTO_VERSION,
    }) + '\n', 'utf8');
  } catch (err) {
    process.stderr.write(JSON.stringify({ error: 'lock_write_failed', message: String(err.message) }) + '\n');
  }
  process.stdout.write(JSON.stringify({
    pipe: pipeName,
    token,
    lock: lockPath,
    pid: process.pid,
    proto_version: PROTO_VERSION,
  }) + '\n');
  trace('listening on ' + pipeName);
});
