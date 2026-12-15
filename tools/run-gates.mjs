#!/usr/bin/env node
/**
 * Run the P0 acceptance gates in order and print one JSON summary.
 *
 * Usage:
 *   node tools/run-gates.mjs [--exe <binary-or-'node script.mjs'>] [--only G1,G3] [--skip G4]
 *                           [--out <path>] [--keep] [--force-real]
 *
 * Exit codes: 0 when no gate FAILed, 1 when at least one gate FAILed, 2 on bad arguments.
 * stdout carries the JSON summary only; progress goes to stderr.
 *
 * G1, G4, G5, G6, G7, G8, G10, G11 and G12 need real Windows process, broker, console, watchdog or
 * event-stream semantics, so they are auto-skipped when --exe points at the in-memory mock (tools/mock-sidecar.mjs);
 * --force-real overrides that. G2 and G3 still run against the mock because their scenarios are
 * wire-and-orchestration only, and every mock result carries the note that says so.
 */
import fs from 'node:fs';
import path from 'node:path';
import { runGate, GATES, GATE_BUDGET_MS, parseArgs, describeError } from './gate-client.mjs';

const REAL_ONLY = new Set([
  'G1_50_CONCURRENT_EOF_BROKER',
  'G4_TREE_IMMEDIATE_RMDIR',
  'G5_CONPTY_LIVE_RPC',
  'G6_QUIET_CPU_AUTO_RENEW',
  'G7_STALL_WATCHDOG_FENCING_CAS',
  'G8_LIVELOCK_AND_PUSH_MONITOR',
  'G10_EVENT_STREAM_INTEGRITY',
  'G11_SUPERVISION_TIMERS',
  'G12_WCT_ROTATION_CYCLE',
]);
const MOCK_NOTE = 'in-memory mock: this run proves the wire protocol + orchestration path only, not kernel process semantics';

function splitList(value) {
  if (typeof value !== 'string' || value.trim().length === 0) return [];
  return value.split(',').map((item) => item.trim()).filter((item) => item.length > 0);
}

function logLine(text) { process.stderr.write('[run-gates] ' + text + '\n'); }

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const exe = typeof args.exe === 'string' ? args.exe : (process.env.DSH_JOBD_EXE || '');
  const keep = args.keep === true;
  const outPath = typeof args.out === 'string' ? args.out : null;
  const forceReal = args['force-real'] === true;
  const isMock = /mock-sidecar(\.[a-z]+)?$/i.test(String(exe).trim());
  const selected = splitList(args.only).length > 0 ? splitList(args.only) : GATES.slice();
  const explicitSkip = new Set(splitList(args.skip));

  const unknown = selected.filter((gate) => !GATES.includes(gate));
  if (unknown.length > 0) {
    process.stderr.write('unknown gate(s): ' + unknown.join(', ') + '\nknown gates: ' + GATES.join(', ') + '\n');
    process.exit(2);
  }
  if (exe.trim().length === 0) logLine('no --exe / DSH_JOBD_EXE: every gate will report startup_failure');
  if (isMock) logLine('exe looks like the in-memory mock (' + exe + '); real-process gates will be skipped');
  if (keep) logLine('--keep: per-gate temp state dirs stay on disk (see each result sidecar.state_dir)');

  const startedAtMs = Date.now();
  const startedAt = new Date(startedAtMs).toISOString();
  const results = [];

  for (const gate of selected) {
    if (explicitSkip.has(gate)) {
      results.push({ gate, status: 'SKIP', duration_ms: 0, detail: 'skipped via --skip', samples: [], checks: [] });
      logLine(gate + ' SKIP (--skip)');
      continue;
    }
    if (isMock && REAL_ONLY.has(gate) && !forceReal) {
      results.push({ gate, status: 'SKIP', duration_ms: 0, detail: 'skipped: ' + gate + ' needs a real sidecar (process tree + cwd hold); ' + MOCK_NOTE, samples: [], checks: [] });
      logLine(gate + ' SKIP (mock exe, real process tree required)');
      continue;
    }
    logLine(gate + ' starting (budget ' + (GATE_BUDGET_MS[gate] || '?') + 'ms)');
    const result = await runGate(gate, { exe, keep });
    if (isMock) result.mock_note = MOCK_NOTE;
    results.push(result);
    logLine(gate + ' ' + result.status + ' in ' + result.duration_ms + 'ms :: ' + result.detail);
  }

  const totals = { total: results.length, pass: 0, fail: 0, skip: 0 };
  for (const item of results) {
    if (item.status === 'PASS') totals.pass += 1;
    else if (item.status === 'FAIL') totals.fail += 1;
    else totals.skip += 1;
  }
  const summary = {
    harness: 'dsh-win-jobd P0 gates',
    protocol: 'u32-le-prefixed jsonrpc 2.0 over a named pipe (v1)',
    exe: exe.length > 0 ? exe : null,
    exe_is_mock: isMock,
    keep,
    started_at: startedAt,
    finished_at: new Date().toISOString(),
    duration_ms: Date.now() - startedAtMs,
    ok: totals.fail === 0,
    totals,
    gates: results,
  };

  const text = JSON.stringify(summary, null, 2);
  let outError = null;
  if (outPath) {
    try {
      const resolved = path.resolve(String(outPath));
      fs.mkdirSync(path.dirname(resolved), { recursive: true });
      fs.writeFileSync(resolved, text + '\n', 'utf8');
      logLine('summary written to ' + resolved);
    } catch (err) {
      outError = describeError(err);
      logLine('cannot write --out: ' + outError);
    }
  }

  logLine('totals: ' + totals.pass + ' pass, ' + totals.fail + ' fail, ' + totals.skip + ' skip');
  process.stdout.write(text + '\n', () => {
    process.exit(totals.fail > 0 || outError !== null ? 1 : 0);
  });
}

main().catch((err) => {
  process.stderr.write('run-gates fatal: ' + describeError(err) + '\n');
  process.exit(2);
});
