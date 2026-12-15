# Wave 5 — hardening contract (frozen for the parallel fan-out)

This document freezes the wire, storage and interface decisions the wave-5 tasks build against.
Every item maps to `docs/HANDOVER.md` §10. Write scopes are listed per item; the lead owns
`README.md`, `PLAN.md`, `docs/GATES.md` (final run table), `docs/INTERFACES.md`, `docs/HANDOVER.md`,
`docs/WAVE5_HARDENING.md` and final integration.

## 1. `job_events` retention (daemon + wire)

### 1.1 Flag and defaults

- New `--serve` flag: `--event-retention-max <n>`; default `50_000` (`DEFAULT_EVENT_RETENTION_MAX`),
  `0` disables pruning (unlimited). Non-numeric or negative values are bad arguments.
- Additive startup banner field: `"event_retention_max": <n>`; boot stderr line gains
  `event_retention_max=<n>`. Existing banner parsers ignore unknown keys.
- The value lives on the session/registry configuration (not `TimingConfig`); the registry prunes
  inside the same transaction as each appended event and once when the database is opened, so a
  pre-existing oversized log shrinks on the next start even without new events.

### 1.2 Pruning rule

- When the cap `n > 0`, after an append keep at most the newest `n` rows ordered by `seq`
  (`DELETE FROM job_events WHERE seq <= <cutoff>`, or equivalent); never reuse or renumber `seq`
  (AUTOINCREMENT stays monotonic; holes at the front are expected).
- Pruning never deletes an event newer than the newest `n` and never touches `jobs` rows.
- `events_since(since_seq, limit)` returns rows with `seq > since_seq` ascending, capped by the
  page limit, exactly as before; after pruning the first returned seq may be greater than
  `since_seq + 1`.

### 1.3 `attach_events` result (additive to protocol v1)

`crates/jobd-proto/src/types.rs`:

```rust
pub struct AttachEventsResult {
    pub events: Vec<RegistryEvent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub earliest_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_seq: Option<i64>,
    #[serde(default)]
    pub truncated: bool,
}
```

- `earliest_seq` = smallest `seq` currently retained (omitted when the log is empty).
- `latest_seq` = largest `seq` currently retained (= last appended seq; omitted when empty).
- `truncated` = `true` iff the log is non-empty and `since_seq + 1 < earliest_seq`, i.e. at least
  one event after the caller's cursor was pruned; `false` otherwise (including empty log or
  `since_seq >= earliest_seq - 1`).
- Old clients that ignore the extra keys still see a valid `events` array; new clients treat a
  `truncated: true` page as a gap and continue from the returned `events`.
- Update `docs/CONTRACT_V1.md` and `docs/JOBD_CLI.md`; the adapter side and `docs/EVENT_STREAM.md`
  are owned by the adapter-events task.

### 1.4 Enriched `reconciled` payload (additive)

`lifecycle::settle_gone` keeps every existing key of the `reconciled` payload and adds:

```json
{ "state": "<cancelled|failed>", "exit_code": null, "failure_class": "<reconcile_gone|reconcile_never_started>" }
```

The `settled` events already carry `state` (and `exit_code` on the exit path); no change there.

### 1.5 Tests required (rust-events)

- Registry unit tests: append beyond cap prunes oldest, keeps newest `n`, seq stays monotonic;
  `events_since` after pruning returns the surviving tail; `truncated`/`earliest_seq`/`latest_seq`
  for: empty log, cursor before earliest (truncated), cursor at `earliest_seq - 1` (not truncated),
  cursor inside retained range; `--event-retention-max 0` keeps everything; reopening an oversized
  database prunes at open.
- Real-daemon integration (`crates/dsh-win-jobd/tests/event_retention.rs`): boot with a small cap
  (e.g. 12), generate > cap events across `start_job`/`stop_job`/`remove_job`, page `attach_events`
  from 0: first event seq > 1, `truncated == true`, `earliest_seq`/`latest_seq` match, all returned
  seqs strictly increasing, replay from `latest_seq - 2` is not truncated and returns the tail.
- Reconciled payload test: a `reconciled` event carries `state`, `exit_code`, `failure_class` and
  the mapped row state (cancelled for stopping/uncertain, failed otherwise).
- CLI parse tests for `--event-retention-max` default / explicit / `0` / non-numeric.

## 2. Adapter event projection and pump (packages/dsh-win-jobd)

### 2.1 `settled` projection

- Parse `payload_json`. When `payload.state` is one of `completed|failed|cancelled`, map it through
  the existing wire->seam status mapping and settle with that status; adopt `payload.exit_code`
  when it is a number; use `payload.failure_class` (or `payload.detail` / `payload.notes`) for the
  detail when present. Fall back to today's derivation (`record.status === 'stopping' ? 'killed' :
  'completed'`) only when `payload.state` is absent or unknown.
- A stop-settled job still surfaces `cancelled` (seam mapping), never regresses an already terminal
  record, and keeps emitting the existing `settled` seam event shape.

### 2.2 `reconciled` projection

- Treat `reconciled` as a settle event: project `payload.state` through the same mapping, adopt
  `payload.exit_code`, use `payload.failure_class` for detail, and run the same settle path
  (timers/notices cleared, `settled` seam event emitted).
- Legacy fallback when `payload.state` is absent: derive from `payload.previous_state` with the
  daemon's rule (`stopping|uncertain -> cancelled`, anything else -> `failed`), exit code unknown,
  and settle so another client's reconcile is projected without waiting for the next drain.

### 2.3 Pump lifetime

- `_pumpLoop` must keep relaying `attach_events` while any event consumer is attached: the event
  controller(s) (`attachController`) and/or seam subscribers, even when the mirror holds zero
  locally non-terminal jobs. It calls `_replayEvents()` each tick; with live jobs it drains them
  first as today.
- `attachController` and event subscription start the pump via `_ensurePump()`; the pump exits
  only when closed, or when there are no live jobs and no controllers/subscribers. Timers stay
  unref'd.
- Existing behavior (drain failures backoff, one replay per tick, notices flushed per batch) is
  unchanged.

### 2.4 Retention gap handling

- `SidecarClient.attachEvents` / `_replayEvents` pass through the new result fields. When
  `truncated === true`, the adapter logs one warning line naming the skipped range and continues
  applying the returned events (advancing `_eventSeq` to the highest applied seq); it never
  stalls or re-requests forever. A sequence jump without `truncated` is accepted the same way
  (skip duplicates by seq, apply newer events).
- Tests (host-free, fake client): `settled` with payload state/exit_code/failure_class; `settled`
  fallback; `reconciled` with new payload and legacy fallback; pump keeps polling with zero live
  jobs while a controller/subscriber is attached and stops after detach; truncated page applies
  available events with one warning; gap without flag applies.

### 2.5 Documentation

- `docs/EVENT_STREAM.md`: rewrite §5 items 2, 4, 5, 6 to the resolved behavior and add a wave-5
  section (retention semantics, new result fields, projection rules, pump lifetime) with fresh
  adapter test counts. Do not edit `docs/INTERFACES.md` (lead owns it).

## 3. WCT walk behind the Backend seam (dsh-win-jobd)

### 3.1 Trait addition

`crates/dsh-win-jobd/src/backend.rs` adds a backend-owned result type and one trait method:

```rust
/// One bounded wait-chain walk result as the sidecar sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WctWalk {
    pub threads_seen: usize,
    pub threads_walked: usize,
    pub threads_failed: usize,
    pub cycle: Option<bool>,
    pub note: String,
    pub cursor: usize,
    pub batch: usize,
}

pub trait Backend {
    // ... existing methods unchanged ...
    /// Rotate one bounded wait-chain walk over the job tree's live threads.
    fn walk_wct(&self, job: &JobObject, root_pid: u32, cursor: usize) -> WctWalk;
}
```

- The trait has a default `walk_wct` returning a skipped `WctWalk` (`threads_seen: 0`,
  `threads_walked: 0`, `cycle: None`, `cursor`, `batch: 0`, `note` starting with `wct:` and saying
  the backend does not sample wait chains), so existing test backends compile unchanged unless
  they exercise WCT.
- `WindowsBackend::walk_wct` calls `win_probes::wct_tree_walk(job, root_pid, cursor)` and maps the
  fields one-to-one (`threads_seen`, `threads_walked`, `threads_failed`, `cycle`, `note`, `cursor`,
  `batch`). `backend_win.rs` remains the only production module naming `win_probes` for the walk.
- `probe_loop.rs` stores the `Arc<dyn Backend>` in the probe shared state; the `dsh-wct-worker`
  thread calls `backend.walk_wct(...)` instead of `win_probes::wct_tree_walk`; `probe_loop`'s
  non-test code no longer references `win_probes::wct_tree_walk`.
- Tests: `tests/supervision.rs` `RealChildBackend` implements `walk_wct` by delegating to
  `win_probes::wct_tree_walk` (so the rotation and later-batch cycle tests still exercise the real
  walk through the trait); add a `backend.rs` unit test for the default skipped result and a
  probe-loop test showing a backend returning a cycle escalates through the worker path.
- Update `docs/WCT_WALK.md` (walk now crosses the Backend seam); the lead mirrors the signature in
  `docs/INTERFACES.md`.

## 4. Gate G12: WCT rotation + cycle escalation (tools)

- `tools/gate-client.mjs`: `GATES` adds `G12_WCT_ROTATION_CYCLE` after G11;
  `GATE_LAUNCH_ARGS.G12_WCT_ROTATION_CYCLE = ['--lease-ms','400','--probe-interval-ms','150',
  '--startup-grace-ms','0']`; `GATE_BUDGET_MS` 120000; `IMPLS` registers `gateG12`.
- `tools/run-gates.mjs`: add G12 to `REAL_ONLY`.
- Fixture resolution: `DSH_WCT_CHILD` env override, else `wct-child.exe` next to the daemon exe
  when `--exe` names a `.exe`, else `target/release/wct-child.exe` / `target/debug/wct-child.exe`
  relative to the repo root; a missing fixture is a FAIL check with a clear message.
- Scenario:
  - Phase A (rotation): start `"<wct-child>" threads 12` (`startup_grace_ms: 0`, `lease_ms: 60000`,
    `done_condition: manual`, log under the gate logs dir). Poll `query_health` until health reports
    `wct_total_threads > 8`, `wct_scanned_threads` in `1..=8`, and at least two distinct batches
    (cursor/batch changes or both batches observed), with `wct_note` containing `wct: walked`,
    `thread(s)`, `no cycle`, `(batch `, `cursor `. Assert no `watchdog_escalation` event, no
    `settled` event, row state `working`, then stop and wait for `settled`.
  - Phase B (cycle): start `"<wct-child>" deadlock` the same way; wait for a
    `watchdog_escalation` event for the job with payload `reason == "wct_is_cycle"`; assert exactly
    one such event, `payload.health.wct_is_cycle == true`, `wct_note` contains `cycle found`,
    `thread(s)`, `(batch `, `output_progress == false`, `grace_active == false`, payload has
    `tail_excerpt`; row state is `suspected_stall`; no `settled` event was emitted (sampling never
    kills, R8); the job still answers `query_health` with `active_processes >= 1`. Then force stop
    the job and wait for `settled` (`cancelled`).
  - Budget check `within_120s_budget`; result detail reports events and elapsed ms.
- Run `node tools/gate-client.mjs G12_WCT_ROTATION_CYCLE --exe target/release/dsh-win-jobd.exe`
  (fresh) and the mock self-test `node tools/run-gates.mjs --exe "node tools/mock-sidecar.mjs"`
  (G12 must SKIP, not FAIL). Update `docs/GATES.md`: real-only list, new G12 section, budget;
  the lead updates the latest-run table after the full suite.

## 5. `broker_is_job_free()` decision (lead, docs/tests)

Keep it a library self-check: the helper broker is created without breakaway and receives no Job
of its own, so its Job membership is identical to the daemon's, and the daemon's startup
`job_nesting` probe is the runtime check for both. If the helper ever gets its own Job, the worker
must call `broker_is_job_free()` before serving. Record this decision in `docs/JOB_NESTING.md`
and `docs/HANDOVER.md`; add a regression assertion where practical (helper broker process reports
the same membership as the daemon) without changing runtime behavior.

## 6. Producer-side progress contract

Upstream `tool-bash`/`tool-terminal`/`tool-workflow` construct `JobSpec` without a contract field,
so a producer cannot pass one today. Local support is already the adapter hooks
`progressContractFor`/`checkinFor` plus the model-facing `job_watch` tool; the upstream request
is discussion material for the deferred RFC. No wire or daemon change in wave 5; document the
boundary in `docs/HANDOVER.md`.

## 7. Host-context tool plugin verification (tools/host-context)

- New `tools/host-context/verify-tools.mjs` boots the same real installed host stack
  (`host-stack.mjs`), `WinJobdRegistry` on `FakeSidecar`, and the `dsh-win-jobd/tool` plugin
  (`src/tool.mjs`) so the real `ctx.tools` (ToolsService) registers `job_watch` and `job_health`
  when the active `jobs` provider exposes `watch()`/`health()`.
- Checks:
  1. Plugin loads against the real `ctx.tools` and registers both tool names with descriptions/
     parameter schemas; an agent turn's recorded `GenerateOptions` carries both tool schemas.
  2. Calling `job_watch` through the real tool path reaches `FakeSidecar.set_checkin` with the
     expected params and returns the timer state; `job_health` reaches `query_health` with
     optional probes and returns the health payload.
  3. A jobs provider without `watch()`/`health()` registers nothing (plugin stays inert).
- Resolution note: `src/tool.mjs` imports `@deepseek-ai/dsh-tools`; the harness may register a
  small Node ESM resolve hook mapping that bare specifier to the installed host package URL
  (`hostPackageUrl('dsh-tools')`) so the production import is exercised unchanged. Do not edit
  `packages/dsh-win-jobd/src/tool.mjs`; the plugin's production import stays as is.
- Schedule service: record the route evidence (`check-route.mjs`: live TUI composition mounts no
  `schedule` service) and inspect the installed `dsh-schedule` API; document whether optional
  delegation is useful or deferred (schedule is durable user reminders for sessions, not a
  sub-minute timer for check-ins; adapter-owned daemon timers remain the delivery mechanism).
- Update `docs/HOST_CONTEXT_VERIFICATION.md` with the new checks and evidence; keep
  `verify-wake.mjs` 4/4 and `check-route.mjs` PASS.

## 8. Check-in ergonomics and profile policy (adapter)

- Keep adapter defaults off (`checkEveryMs`/`expectedMaxMs`/`startupGraceMs` default null);
  document a recommended profile policy in `packages/dsh-win-jobd/README.md`: example config
  values (e.g. `checkEveryMs: 120000`, `expectedMaxMs: 1800000`, optional `checkinFor` per kind
  and `progressContractFor` for known long jobs), what each setting does, the wake budget and
  `checkinDelivery: 'wakeup' | 'quiet'`, `startupGraceMs`, and how to mount `dsh-win-jobd/tool`
  (`@deepseek-ai/dsh-tools` peer, `jobs` provider with `watch`/`health`).
- Tune `src/checkin.mjs` notice texts and `src/checkin-tool.mjs` tool/parameter descriptions:
  name the job id/label/state, the kind, the relevant timers/health highlights, and the concrete
  next action (`job_output`, `job_health`, `job_watch`, `job_kill`); keep the frozen source kind
  and message shape; keep tests asserting key phrases in sync and add coverage for the policy
  example values being accepted by config validation.
- Only touch `packages/dsh-win-jobd/src/{checkin.mjs,checkin-tool.mjs}`,
  `packages/dsh-win-jobd/test/checkin.test.mjs`, `packages/dsh-win-jobd/README.md`.

## 9. Integration checklist (lead)

- `cargo test --workspace --offline` (full), `cd packages/dsh-win-jobd && node --test test/`,
  `cargo build --release --offline`, `node tools/run-gates.mjs --exe target/release/dsh-win-jobd.exe`
  (all 12 gates), `node tools/host-context/verify-wake.mjs`, `verify-tools.mjs`, `check-route.mjs`,
  `node scripts/privacy-audit.mjs`, `node scripts/check-upstream-redlines.mjs`.
- Update `README.md`, `PLAN.md`, `docs/GATES.md` run table, `docs/INTERFACES.md`,
  `docs/HANDOVER.md` (state, §10 backlog, decisions), then commit and push.

## 10. Acceptance evidence (wave-5 integration)

All runs fresh on Windows 11 `10.0.26300.10251`, release binary `target/release/dsh-win-jobd.exe`
(1,369,088 B), from the integrated tree:

- Rust: `cargo test --workspace --offline` -> **338 passed / 0 failed** (43 test targets; new
  `event_retention` real-daemon test, `job_nesting` 3/3 incl. helper-broker inheritance,
  `supervision` 15/15 incl. Backend seam + sticky-stall cycle tests, 106 `dsh-win-jobd` lib tests).
- Adapter: `cd packages/dsh-win-jobd && node --test test/` -> **164 passed / 0 failed**
  (`event-projection.test.mjs` 16, `checkin.test.mjs` 40, existing real-daemon smoke 2/2).
- Gates: `node tools/run-gates.mjs --exe target/release/dsh-win-jobd.exe` -> **12/12 PASS**, 0 fail,
  0 skip (G12 13/13 checks, 5.3 s); mock self-test 12 total / 3 pass / 0 fail / 9 skip with G12 SKIP.
- Host context: `verify-wake.mjs` 4/4, `verify-tools.mjs` 4/4, `check-route.mjs` PASS.
- Privacy audit: 0 hits across 159 files; upstream redlines CLEAR.

Two daemon races surfaced while building gate G12 and were fixed in this wave (recorded in
`docs/GATES.md` and `docs/PROBES.md`):

1. `stop.rs` never called `JobRuntime::claim_stop()` (the method existed with the doc comment saying
   stop must claim first), so the log monitor could settle a stopped job `failed(exit_code:
   -1073741510)` before the stop transition applied; `stop_job` still replied `cancelled`. Fixed by
   claiming stop before the `stopping` transition/signal and returning the row's real state when
   settlement was already claimed; asserted by `tests/event_stream.rs` (settled payload `state =
   cancelled`, no exit code, no `exit_code:*` failure class) and G12 phase A/B.
2. Probe-loop escalations for `wct_is_cycle`/`drain3_livelock` left a job's own still-future lease
   in place, so the lease watchdog's `restore_lease` bounced `suspected_stall -> working` and the next
   WCT completion escalated again; liveness renewals (`Heartbeat`/`GraceRenew`/`NoOutputHint`/
   `BusyNoOutputRenew`) could likewise downgrade a probe-escalated stall. Fixed by pinning
   `lease_expires_at_ms = now` on every escalation and converting liveness renewals on a
   probe-escalated `suspected_stall` row to `Quiet`; only output progress, an explicit `renew_lease`
   or a verdict restores `working`; asserted by `tests/supervision.rs` (exactly one `wct_is_cycle`,
   zero `lease_restored`, row stays `suspected_stall` across probe windows) and G12 phase B.

Deviations from the frozen text above, all documented in owner docs:

- Retention cap lives on the registry/session (`Session::start_with_event_retention`) instead of
  adding a required field to `SessionConfig` (test literals across crates construct it directly).
- `stop.rs` claim/actual-state fix was made by the lead during integration (unowned by any task).
- `helper_broker_inherits_the_daemons_job_membership` added by the lead to `tests/job_nesting.rs`.
- `verify-tools.mjs` added a fourth check (`provider-swap-activates`: `dsh-jobs-local` inert then
  swapping in `WinJobdRegistry` re-registers both tools) beyond the three listed in §7.