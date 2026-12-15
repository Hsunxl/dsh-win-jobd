# Wave 4 — supervision: check-in timers, startup grace, output-only progress, WCT rotation, optional probes

Status: contract for the parallel wave. Wire shapes live in `crates/jobd-proto/src/types.rs`; this
file fixes the semantics, the adapter surface and the acceptance evidence. Everything here is
additive to protocol v1 (`PROTO_VERSION` stays `1`): old peers ignore the new optional fields, a
new adapter against an old daemon gets `ERR_METHOD_NOT_FOUND` from `set_checkin` and no due
events, and a new daemon against an old adapter never emits the new event kinds.

## 0. Delivery route (confirmed against the live host installation)

The live TUI profile (`~/.dsh/profiles/dsh-tui`) loads bundles `@deepseek-ai/dsh-base@0.3.0-rc.1`,
`@deepseek-harness-tui/dsh-tui@0.21.2`, `dsh-flash-presets`, `dsh-working-activity` and
`dsh-tui-team-board`. None of their `cordis*.yml` rows mounts `schedule` or `tool-schedule`
(`@deepseek-ai/dsh-schedule` / `dsh-tool-schedule` exist in the install for the web-app bundles only).
So the host **has no schedule service** in this composition. The wake interface it does expose is
the one `@deepseek-ai/dsh-tool-jobs` already uses (installed `lib/index.js`):

- `ctx.get('agents')?.get(sessionId)` -> live agent; `agent.status === 'idle' | ...`
- `agent.followup(message)` opens a turn on an idle owner; `agent.inject(message)` parks context for a busy owner's next step
- messages are built with `createUserMessage({ content: [{ type: 'text', text }], source: { kind, form: 'notice', summary } })` from `@deepseek-ai/dsh-llm`

Decision: **timers are owned by the adapter + sidecar stack, not by a host schedule service.** The
daemon persists the two timers and emits due events; the adapter turns each due event into a
model-facing notice and delivers it through `ctx.get('agents')` (`followup` idle / `inject` busy).
No dependency on `ctx.schedule`; if a future composition mounts it, this path still works.

## 1. Wire additions (`crates/jobd-proto/src/types.rs`)

| Shape | Addition |
| --- | --- |
| `methods` | `SET_CHECKIN = "set_checkin"` |
| `StartJobParams` | `startup_grace_ms: Option<u64>`, `check_every_ms: Option<u64>`, `expected_max_ms: Option<u64>`, `progress_contract: Option<ProgressContract>` |
| `StartJobResult` | `next_check_due_ms: Option<i64>`, `deadline_at_ms: Option<i64>` |
| `ProgressContract` | `{ files: Vec<String>, log_patterns: Vec<String> }` (both default empty) |
| `JobView` | `check_every_ms`, `expected_max_ms`, `next_check_due_ms`, `deadline_at_ms`, `progress_contract` (all optional) |
| `QueryHealthParams` | `probes: Option<HealthProbes>` (`memory: bool`, `files: Vec<String>`) |
| events | `checkin_due`, `checkin_deadline`, `startup_no_progress`, `no_output_hint`; escalation reason `suspected_spin`; `auto_renewed` reasons `startup_grace`, `liveness_busy_no_output` |
| event payloads | `CheckinDueEvent`, `CheckinDeadlineEvent`, `StartupNoProgressEvent`, `NoOutputHintEvent` |

Limits: all `*_ms` fields accept `1..=MAX_CHECKIN_MS` (`30 days`); `0` means "not armed" (start) or
"remove this timer" (`set_checkin`). Invalid values are `ERR_INVALID_REQUEST`. A `progress_contract`
with both lists empty is the same as no contract (clears it).

`set_checkin` params: `{ job_id, expected_fencing_token, check_every_ms?: u64, expected_max_ms?: u64, clear?: bool, progress_contract?: ProgressContract }`.
Fencing CAS like `renew_lease`: mismatch -> `ERR_STALE_FENCING_TOKEN` with `data.current_fencing_token`
and `data.state`; terminal/removed job -> `ERR_INVALID_STATE` / `ERR_JOB_NOT_FOUND`. `clear: true`
requires both timers absent and clears both; absent timer fields are unchanged; `0` removes that
timer; `> 0` (re)arms it relative to `now`. `progress_contract` replaces the stored contract when
present (empty object clears it). `set_checkin` returns the state in force:
`{ job_id, fencing_token, check_every_ms?, expected_max_ms?, next_check_due_ms?, deadline_at_ms?, progress_contract? }`.

## 2. Check-in timers (daemon custody, `checkin.rs`)

Two independent per-job timers, persisted on the `jobs` row so they survive daemon restart:

- **Periodic** (`check_every_ms`): armed at `now + n`; each tick where `now >= next_check_due_ms`
  appends one `checkin_due` event and rolls `next_check_due_ms` forward. If several periods elapsed
  (restart, slow tick) they coalesce into **one** event with `missed_periods >= 1` and
  `due_at_ms` = first missed due. `next_check_due_ms` is the first due time strictly after
  `fired_at_ms`. The periodic timer keeps running until cleared, replaced or the job ends.
- **Deadline** (`expected_max_ms`): one-shot at `now + n`; emits one `checkin_deadline` and disarms
  (both `deadline_at_ms` and `expected_max_ms` become absent from `JobView`/`SetCheckinResult`).
- **Cancellation**: any terminal state (`completed`, `failed`, `cancelled`) and `remove_job` clear
  both timers in the same registry transaction as the state change; no `checkin_*` event may be
  appended for a terminal/removed job afterwards (early completion cancels both timers).
  `stopping`, `suspected_stall` and `input_required` do **not** cancel timers.
- **Scheduler**: one thread per session (`CHECKIN_TICK_MS = 100`), started with the session and
  joined in `Session::shutdown` before the registry writer stops. Due events go through the
  registry transaction and wake attached event streams exactly like other events; on startup the
  existing persisted rows are re-read, so overdue timers fire on the first tick with coalescing.
- Event payloads:
  - `checkin_due`: `{ job_id, fencing_token, due_at_ms, fired_at_ms, check_every_ms, missed_periods, next_check_due_ms, deadline_at_ms?, state }`
  - `checkin_deadline`: `{ job_id, fencing_token, deadline_at_ms, fired_at_ms, expected_max_ms, check_every_ms?, state }`

## 3. Adapter (`packages/dsh-win-jobd`)

Config additions (`DEFAULT_CONFIG`, all optional):

- `checkEveryMs: null`, `expectedMaxMs: null` — defaults passed in `start_job` when no hook decides
- `checkinFor: null` — `(spec) => ({ checkEveryMs?, expectedMaxMs?, progressContract? }) | null`; per-job override
- `progressContractFor: null` — `(spec) => ProgressContract | null`
- `startupGraceMsFor: null` / `startupGraceMs: null` — forwarded as `startup_grace_ms`; `null` lets the daemon default apply
- `checkinDelivery: 'wakeup'` — `'wakeup'` wakes an idle owner, `'quiet'` always injects
- `maxCheckinWakes: 12` — per-owner budget of idle wakes caused by periodic check-ins/hints; after it is spent the notice is injected instead
- `createUserMessage: null` — optional injection hook (an object factory, e.g. the host's `createUserMessage`); default is a local frozen `{ id: randomUUID(), role: 'user', content: [{ type: 'text', text }], source: { kind: 'win-jobd-checkin', form: 'notice', summary } }` object, so the zero-dep adapter needs no host import

Registry surface (not part of the `ctx.jobs` seam):

- `watch(jobId, { owner?, checkEveryMs?, expectedMaxMs?, clear?, progressContract? })` -> `set_checkin` through the serialized outbox with stale-token retry; returns `SetCheckinResult`
- `unwatch(jobId, { owner? })` -> `watch(jobId, { owner, clear: true })`
- `health(jobId, { owner?, probes? })` -> `query_health` with optional `probes: { memory, files }`
- mirror records carry `checkEveryMs`, `expectedMaxMs`, `nextCheckDueAt`, `deadlineAt`, `progressContract` (from `start_job` reply / `list_jobs`); `settled`/`removed` drops the pending check-in notice state

Delivery: `_applyEvent` handles `checkin_due`, `checkin_deadline`, `startup_no_progress`,
`no_output_hint` in addition to today's kinds. Notices are flushed after the applied event batch:
multiple due events for one job coalesce into one notice (reporting `missed_periods`); a notice for
a job that is terminal in the mirror by flush time is dropped (the completion notice owns it).
Owner lookup `ctx.get('agents')?.get(record.owner)`; busy owner -> `inject`; idle owner + `wakeup`
-> `followup` while the budget lasts, else `inject`; missing agent -> `log(...)` warning only. Notice
message: `content: [{ type: 'text', text }]`, `source: { kind: 'win-jobd-checkin', form: 'notice', summary }`.
Notice texts must be actionable and name the job id, label, state and next/deadline times:

- `checkin_due`: periodic check-in, state + health highlights (`silent_windows`, `busy_no_output_windows`, `wct_note`), next due time; tell the model to call `job_output`/`job_health`/`job_watch`
- `checkin_deadline`: estimated maximum duration reached; check health now, then extend with `job_watch`, stop with `job_kill`, or do nothing if already settled
- `startup_no_progress`: startup grace elapsed with zero output progress; suggestion to change method/parameters or stop; state lease will not be renewed automatically
- `no_output_hint`: busy CPU/IO without output progress and **no progress contract** — hint only, no state change
- `watchdog_escalation` reason `suspected_spin`: busy without output progress **with** a declared contract — normal escalation notice

Model-facing tool plugin `dsh-win-jobd/tool` (`src/tool.mjs`, thin Cordis plugin importing
`defineTool` from `@deepseek-ai/dsh-tools`; logic in `src/checkin-tool.mjs` as a pure factory so
tests stay host-free). Tools, registered only when the active `jobs` provider is `WinJobdRegistry`:

- `job_watch({ job_id, expected_max_ms?, check_every_ms?, clear?, progress_contract? })` -> text JSON of `watch()` result; description teaches: estimate the maximum duration right after starting a background job, set a check-in period, declare the progress contract when CPU-heavy work produces little output; timers are cancelled automatically on early completion
- `job_health({ job_id, memory?, files? })` -> text JSON of `health()` result (optional on-demand probes)

## 4. Startup grace (item 1, daemon + probe/watchdog)

- `TimingConfig.startup_grace_ms` = `DEFAULT_STARTUP_GRACE_MS` (300_000, 5 min), `--startup-grace-ms`
  overrides; per-job `start_job.startup_grace_ms` overrides (`0` disables). Persist the resolved
  value on the row (`startup_grace_ms`) so a daemon restart keeps the same grace.
- `output_progress_seen` is false until the first output-progress window of the job. While
  `!output_progress_seen && now < created_at_ms + startup_grace_ms`: **observe only**. Renew the
  lease quietly (`auto_renewed`, reason `startup_grace`) so a healthy start is never expired; do
  not advance `silent_windows`/`busy_no_output_windows`; no hint, no escalation, no reviewer.
- Output progress during grace ends grace for good: normal supervision, counters start at 0.
- First window at/after `created_at_ms + startup_grace_ms` with `!output_progress_seen`: emit
  exactly one `startup_no_progress` event, transition to `suspected_stall` with the lease deadline
  set to `now` (so the lease watchdog does not restore it), and **stop auto-renewing** — no
  heartbeat/auto-renew until output progress returns. Later output progress -> normal `AutoRenew`
  back to `working`.
- `startup_no_progress` payload: `{ job_id, fencing_token, startup_grace_ms, elapsed_ms, health, tail_excerpt }`.
- After `startup_no_progress` was emitted, quiet or busy-no-output windows yield `Decision::Quiet`
  — no heartbeat/auto-renew and no further escalations or events — until output progress returns
  (an external `renew_lease` / verdict may still move the row). `set_checkin` remains available
  (the model can extend/replace timers or clear).

## 5. Output-only progress and suspected spin (item 4, daemon)

Replace the current `made_progress` rule (`cpu>0 || io>0 || new_port || new_log`).

- **Output progress** (the only thing that renews as progress and resets counters):
  1. new log bytes in this window (`stdout_delta_bytes > 0`; a Drain3 livelock is handled first)
  2. a new listening port appeared
  3. process tree advanced: the set of live job pids differs from the previous window (new pids)
  4. progress contract satisfied: a declared file's `len`/`mtime` changed since the previous window, or a declared `log_pattern` literal appears in bytes appended this window
  5. never: CPU delta, IO byte delta (they are `resource_activity` only)
- **Counters** (per job, reset together on output progress): `silent_windows` = windows with no
  output progress and no `resource_activity`; `busy_no_output_windows` = windows with resource
  activity and no output progress. `SILENT_RENEW_LIMIT = 4` stays for silent/quiet windows;
  `BUSY_NO_OUTPUT_LIMIT = 4` is the busy-no-output threshold.
- **Decision order** (`watchdog::decide`):
  1. `drain3_livelock && stdout_delta > 0` -> `Escalate("drain3_livelock")` (unchanged)
  2. `wct_is_cycle` -> `Escalate("wct_is_cycle")` (unchanged)
  3. output progress -> `AutoRenew` (reset `silent_windows`, `busy_no_output_windows`, `quiet_renewals`, `escalation_emitted`; mark `output_progress_seen`)
  4. prompt in tail -> `InputRequired`
  5. echo disabled and quiet -> `InputRequired`
  6. grace active (see section 4) -> grace renewal
  7. grace expired without output progress -> `startup_no_progress` (section 4)
  8. `busy_no_output_windows >= BUSY_NO_OUTPUT_LIMIT` with a declared contract -> `Escalate("suspected_spin")` (state `suspected_stall`, `watchdog_escalation` event, lease deadline set to `now`; `escalation_emitted` keeps later windows event-free until output progress returns); without a contract -> emit exactly one `no_output_hint` event per busy epoch and keep liveness-renewing (`auto_renewed` reason `liveness_busy_no_output`) with **no** state transition and no escalation
  9. quiet windows: existing bounded `Heartbeat` (`quiet_renewals < SILENT_RENEW_LIMIT`, reason `liveness_heartbeat`) then `Escalate("silent_windows_and_lease_expired")` when `silent_windows >= 2 && now >= lease_expires_at_ms`
- `no_output_hint` payload: `{ job_id, fencing_token, busy_no_output_windows, threshold, health, tail_excerpt }`.
- Health JSON additions (each probe window): `output_progress`, `resource_activity`,
  `busy_no_output_windows`, `grace_active`, `grace_expires_at_ms`, `has_progress_contract`,
  `contract_satisfied`. `query_health.health` also carries `checkin: { check_every_ms, expected_max_ms, next_check_due_ms, deadline_at_ms }` (nulls when unarmed).
- Honest limit (documented in `docs/PROBES.md`): compile/training jobs burn CPU with little output;
  without a contract they only get the `no_output_hint` (no escalation).

## 6. WCT thread rotation (item 5, daemon + win-probes)

- Only output-quiet jobs are walked (previous window had no output progress: quiet or busy-no-output).
- Rotation: each walk takes the next batch of up to `MAX_WCT_THREADS = 8` live threads starting at a per-job cursor, advances the cursor, and wraps; over rounds every thread is visited. `total` = live threads seen in this snapshot; `scanned` = threads handed to the wait-chain session in this batch.
- Non-blocking: a walk is requested for a quiet job and executed on a background worker (existing `WCT_GATE` still serializes batches); the probe window never waits for `GetThreadWaitChain`. At most one walk in flight per job; the completed result (`cycle`, `scanned`, `total`, `note`) lands in the job's health record (and a cycle escalates through the existing `wct_is_cycle` path when the job is still quiet).
- `wct_note` states partial coverage honestly: `wct: walked <scanned>/<total> thread(s) (batch <n>, cursor <c>), no cycle` (or `cycle found ...`); the `wct: walked`, `thread(s)`, `no cycle` substrings stay stable for tests. Health JSON adds `wct_scanned_threads`, `wct_total_threads`, `wct_cursor`.

## 7. Optional probes: memory working set and file mtimes (item 3)

- **Never on the default periodic path.** Memory: sampled only when `query_health.probes.memory == true` or when `TimingConfig.sample_memory` is on (`--probe-memory`, default off). Files: sampled only when listed in `query_health.probes.files`, or when declared in the job's `progress_contract.files` (contract is per-job opt-in).
- `query_health` result `health` gains, only when requested: `memory: { working_set_bytes, processes: [{ pid, working_set_bytes }] }` (one `K32GetProcessMemoryInfo` per live job process, dead pids skipped) and `files: [{ path, exists, size_bytes, modified_at_ms }]`. With `sample_memory`, every probe window carries `memory` in `health_json`.

## 8. Acceptance evidence

- Daemon Rust tests: `checkin` timing/coalescing/CAS/remove/cancel-on-settle/restart; grace expiry + no further renewals; output-only progress (CPU-busy no output with contract -> `suspected_spin`, without -> `no_output_hint` only; quiet unchanged; log/port/tree/contract signals each count); WCT rotation covers all threads over rounds and finds a cycle in a later batch; optional probes only when requested / contract file progress.
- Adapter JS tests (host-free stub agent): check-in due/deadline/grace/hint notices, followup idle vs inject busy, wake budget, coalescing, drop on terminal, settle cancels timers, `watch`/`unwatch`/`health` and the tool factory, `createUserMessage` fallback.
- Real-daemon end-to-end: gate G11 (`tools/gate-client.mjs`) covers the wire side — timers due/deadline/cancel, `set_checkin` CAS + clear, optional probes only on request, grace expiry, `suspected_spin` vs `no_output_hint`, contract file progress; the adapter's real-daemon smoke and `packages/dsh-win-jobd/test/event-stream.test.mjs` cover the JS delivery side.
- **Host-context test (item 6)**: boot the installed real host (`@deepseek-ai/dsh-agent-loop` + agents + a fake LLM provider that records every request) with our adapter in the composition; a check-in notice delivered through `ctx.agents` must appear in the next model request's messages (idle `followup` opens a turn; busy `inject` lands in the next step), proving the message crossed the wake interface into model context. Implemented in `tools/host-context/verify-wake.mjs` (4/4 checks pass) with evidence and route proof in `docs/HOST_CONTEXT_VERIFICATION.md`.
