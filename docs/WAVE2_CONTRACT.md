# Wave-2 contract freeze

Everything in this file is frozen before parallel work starts. Three subagents own disjoint file
sets; the integrator merges and runs the eight gates. If reality contradicts this file, stop and
report instead of silently diverging: the gates and the adapter are written against it.

## 1. File ownership

| Unit | Owns (may edit) | Must not edit |
| --- | --- | --- |
| U1 P0 hardening | `crates/win-ffi/src/sqlite.rs`, `crates/win-ffi/src/sys.rs`, `crates/win-ffi/src/snapshot.rs`, `crates/win-ffi/src/process.rs`, `crates/win-broker/src/audit.rs`, `crates/win-broker/src/broker.rs`, `crates/dsh-win-sidecar/src/backend_win.rs`, `crates/dsh-win-sidecar/src/stop.rs`, `crates/win-ffi/tests/**`, `crates/win-broker/tests/**` | `src/session.rs`, `src/lifecycle.rs`, `src/dispatch.rs`, `src/registry.rs`, `src/hub.rs`, `src/watchdog.rs`, `crates/sidecar-proto/**`, `packages/**`, `tools/**`, `docs/UPSTREAM_*` |
| U2 P1-B lease/watchdog/monitor | `crates/sidecar-proto/src/**`, `crates/dsh-win-sidecar/src/session.rs`, `src/lifecycle.rs`, `src/dispatch.rs`, `src/registry.rs`, `src/hub.rs`, `src/args.rs`, new `src/watchdog.rs`, new `src/probe_loop.rs`, `src/lib.rs`, `crates/dsh-win-sidecar/tests/**` | `src/stop.rs`, `src/main.rs`, `src/backend_win.rs`, `crates/win-ffi/**`, `crates/win-broker/**`, `packages/**`, `tools/**`, `docs/UPSTREAM_*` |
| U3 adapter + upstream doc + gates | `packages/dsh-sidecar-adapter/src/**`, `packages/dsh-sidecar-adapter/test/**`, `docs/UPSTREAM_ISSUE_DEEPSEEK_HARNESS.md`, `tools/gate-client.mjs`, `tools/run-gates.mjs`, `tools/gates/**` (new), `docs/GATES.md` | `crates/**` |

`src/main.rs` belongs to the integrator alone: it carries the config wiring between U2's flags and
U1's console handler.

The in-process pipe path survives only as the explicit `DSH_SIDECAR_SPAWN=inproc` fallback and under
`cfg!(test)`; `--serve` uses the broker by default and G1 proves it (`helper_broker_live`).

No subagent may run `git commit`, `git checkout`, `git stash`, `git reset`, or edit another unit's
files. `cargo build/test` may run concurrently: cargo's lock serialises them, wait instead of
killing the other process.

## 2. New protocol surface (frozen)

Error codes already reserved in `sidecar-proto/src/errors.rs`: `ERR_STALE_FENCING_TOKEN = -32009`.
Payload shape for that error: `data: { current_fencing_token: u64, state: JobState }`.

### 2.1 `write_stdin`

```yaml
request:  { job_id: string, data_b64: string, expected_fencing_token?: u64 }
response: { job_id: string, bytes_written: u32, state: JobState, fencing_token: u64 }
errors:   ERR_JOB_NOT_FOUND | ERR_INVALID_STATE (no stdin pipe) | ERR_STALE_FENCING_TOKEN
```

Side effect: a job in `input_required` returns to `working` and bumps `fencing_token` once the
write succeeds (a human answered the prompt).

### 2.2 `apply_watchdog_verdict`

```yaml
request:  { job_id: string, expected_fencing_token: u64, verdict: string,
            extend_ms?: u64, prompt_excerpt?: string, reason: string }
verdicts: RENEW_LEASE | ESCALATE_INPUT_REQUIRED | NUDGE_FOREGROUND | TERMINATE_AND_POSTMORTEM
response: { job_id: string, verdict: string, state: JobState, fencing_token: u64,
            lease_expires_at_ms?: u64, stopped?: bool, failure_class?: string }
errors:   ERR_STALE_FENCING_TOKEN (expected != current) | ERR_JOB_NOT_FOUND | ERR_INVALID_REQUEST
```

Atomic per verdict: `RENEW_LEASE` -> `fencing_token += 1`, lease extended by `extend_ms` (default:
the configured lease), state forced to `working` when it was `suspected_stall`;
`ESCALATE_INPUT_REQUIRED` -> bump + `input_required` + `input_prompt_excerpt`; `NUDGE_FOREGROUND` ->
bump + emit `foreground_nudge`; `TERMINATE_AND_POSTMORTEM` -> bump, run the existing three-stage
stop, persist `failure_class = "watchdog_terminated"` and a postmortem receipt, settle `cancelled`.

### 2.3 `monitor_job`

```yaml
request:  { job_id: string, from_offset?: u64, regex_pattern?: string,
            wake_states?: [JobState], timeout_ms: u64 }
response: { matched: bool, reason: regex_match | state_change | timeout,
            matched_line?: string, next_offset: u64, state: JobState, fencing_token: u64 }
errors:   ERR_JOB_NOT_FOUND | ERR_INVALID_REQUEST (bad regex / neither regex nor states)
```

Wake path: an in-process broadcast (condvar or channel) signalled by the log sink on every chunk
and by the registry on every transition. No polling loop, no sleep-based sampling: the wake must
land in under 100 ms (G8 asserts under 150 ms including the JSON-RPC round trip).

### 2.4 Events pushed on `attach_events`

```yaml
input_required:      { job_id, fencing_token, prompt_excerpt, reason }
watchdog_escalation: { job_id, fencing_token, reason, health, tail_excerpt }
foreground_nudge:    { job_id, fencing_token, reason }
```

## 3. States and health

`JobState` gains `input_required` next to the existing `working`, `suspected_stall`, `cancelled`,
`failed`, `completed`, `quarantined`, `starting`, `starting_failed` (keep the existing discriminator
spelling conventions of `sidecar-proto/src/types.rs`).

`health_json` (persisted each probe cycle) carries at least:

```yaml
{ sampled_at_ms, cpu_delta_ms, io_read_bytes_delta, io_write_bytes_delta, handle_count,
  listening_ports: [u16], stdout_delta_bytes, console_echo_disabled: bool,
  drain3_livelock: bool, wct_is_cycle: bool, silent_windows: u32 }
```

## 4. CLI flags (frozen spellings)

```yaml
--probe-interval-ms <u64>   default 3000, minimum 50
--lease-ms <u64>            default 15000, minimum 100
```

## 5. Adapter surface

```js
await adapter.monitor(jobId, { fromOffset, regexPattern, wakeStates, timeoutMs })
await adapter.writeStdin(jobId, data, { expectedFencingToken })
await adapter.applyWatchdogVerdict(jobId, { expectedFencingToken, verdict, extendMs, promptExcerpt, reason })
// pluggable, isolated context: receives { jobId, health, tail }, returns undefined | one of the four verdicts
adapter.watchdogReviewer = async (context) => undefined;
```

`packages/dsh-sidecar-adapter` must spawn `dsh-win-sidecar.exe` with `windowsHide: true` and must
not use `detached: true`.

## 6. Eight gates (release exe)

| Gate | Contract |
| --- | --- |
| G1_50_CONCURRENT_EOF_BROKER | 50 short + 2 background jobs through `--serve` with a live Helper Broker; 50/50 exit 0; no EOF hang; after settle sidecar and broker handle-count delta `<= 8` |
| G2_CRASH_RECONCILE_STOP | unchanged from wave 1 |
| G3_OUTPUT_QUOTA_BOMB | unchanged (`16,777,216` cap) |
| G4_TREE_IMMEDIATE_RMDIR | `stop_ms` sane, `rm_ms < 25` |
| G5_CONPTY_LIVE_RPC | JSON-RPC `mode="conpty"`: output observed, `0x03` stop -> `cancelled` |
| G6_QUIET_CPU_AUTO_RENEW | silent CPU/disk worker, `lease=400ms`, `run=1500ms`, `probe=150ms`: `fencing_token >= 4`, ends `completed` |
| G7_STALL_WATCHDOG_FENCING_CAS | 0-CPU/0-IO sleeper -> `suspected_stall` + `watchdog_escalation`; stale verdict -> `-32009`; valid `TERMINATE_AND_POSTMORTEM` -> stopped, `failure_class="watchdog_terminated"` |
| G8_LIVELOCK_AND_PUSH_MONITOR | repetitive error spam -> Drain3 livelock escalation; `monitor_job(regex_pattern)` wakes in `<150ms` |

## 7. Merge order and verification

1. U1, U2, U3 land without commits; the integrator reviews `git diff`, then commits per unit.
2. `cargo test --workspace --offline` and `node --test` inside `packages/dsh-sidecar-adapter`.
3. `cargo build --release --offline`, then `node tools/run-gates.mjs --exe target/release/dsh-win-sidecar.exe`.
4. `node scripts/privacy-audit.mjs` must report `0 hits`.

## 8. Redlines

- Nothing outside this repository may change.
- No secrets, no user paths, no vendor-internal names in any file; the audit enforces it.
- Never kill a job because stdout went quiet (R8). A quiet job is renewed or escalated, never
  terminated, unless a Tier-1 verdict with a fresh fencing token says so.
