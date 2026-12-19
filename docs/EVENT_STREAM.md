# Event stream (`attach_events`) — contract, verification, evidence

This document retires the limitation in `docs/HANDOVER.md` §8 that `attach_events` was only a
replay tail and that live delivery of non-monitor events (`input_required`, `watchdog_escalation`,
`foreground_nudge`) was not independently verified on a real `--serve` daemon. It states the
contract, the verification matrix, the evidence, and the parts that remain unproven.

## 1. Contract

### 1.1 Wire surface

| Item | Contract | Source |
| --- | --- | --- |
| Method | `attach_events` | `crates/jobd-proto/src/types.rs` (`methods::ATTACH_EVENTS`) |
| Request | `{ since_seq: i64, limit?: u32 }`; `since_seq` is exclusive | `AttachEventsParams` |
| Response | `{ events: RegistryEvent[], earliest_seq?: i64, latest_seq?: i64, truncated: bool }` (wave 5 additive fields) | `AttachEventsResult` |
| Event row | `{ seq: i64, job_id: String, ts_ms: i64, fencing_token: u64, kind: String, payload_json: String }` | `RegistryEvent` |
| Order | `WHERE seq > since_seq ORDER BY seq ASC LIMIT limit` | `registry.rs::events_since`, `dispatch.rs` |
| Limit | omitted → 100, `0` clamps up to 1, values above 1000 clamp down to 1000 | `dispatch.rs` + `MAX_EVENT_PAGE` |
| Storage | `job_events(seq INTEGER PRIMARY KEY AUTOINCREMENT, …)`, appended inside the same `BEGIN IMMEDIATE` transaction as the row change, on the single writer thread | `registry.rs` |
| `since_seq = -1` | “from the beginning” spelling (all `seq > -1`) used by gates G3/G7 | `tools/gate-client.mjs::waitForEvent` |
| Delivery model | replay tail only — the server has no subscription/push; a client resumes by passing the last applied `seq` | `docs/CONTRACT_V1.md`, `dispatch.rs` unit test |

Event kinds asserted by the real-process tests: `registered`, `working`, `auto_renewed`,
`input_required`, `lease_renewed`, `foreground_nudge`, `stopping`, `settled`, `removed`,
`lease_expired`, `watchdog_escalation` (all produced by the real daemon, none injected).

### 1.2 Fencing token

`RegistryEvent.fencing_token` is the fencing token at emission time (`types.rs`).
`apply_watchdog_verdict` (`NUDGE_FOREGROUND`), `input_required` and `watchdog_escalation` repeat it
inside `payload_json`; `auto_renewed` (the probe loop's lease renewal and heartbeat),
`lease_expired`, `registered`, `working`, `stopping`, `settled`, `removed` do not. A
`renew_lease` that loses the CAS gets `ERR_STALE_FENCING_TOKEN` (-32009) with
`data: { current_fencing_token, state }`, and contract §2 says the caller must retry with that
value (`StaleFencingTokenData`).

### 1.3 Adapter relay (`packages/dsh-win-jobd`)

- `attachController(name)` and `registry.events.subscribe(...)` start the pump via
  `_ensurePump()`; the pump (`_pumpLoop`) calls `_replayEvents()` once per `pollMs` tick after
  draining every locally non-terminal job, and stays alive while any controller or seam
  subscriber is attached even with zero live jobs. It exits only when closed, or when there is no
  live work and no controller/subscriber. Live delivery of non-monitor events is therefore:
  daemon commits an event → adapter polls `attach_events(last_seq)` → `_applyEvent` projects it
  and emits the seam event to subscribers.
- The adapter cursor `_eventSeq` advances to each event's `seq`; events with `seq <= _eventSeq`
  are skipped, so a repeated page can never relay an event twice. A `seq` jump is accepted as a
  gap: the higher seq is applied and duplicates are skipped.
- `SidecarClient.attachEvents` passes the wave-5 retention fields (`earliest_seq`,
  `latest_seq`, `truncated`) through untouched. When a page reports `truncated: true`,
  `_replayEvents` logs one warning naming the skipped range, applies the returned events and
  advances `_eventSeq` to the highest applied seq; it never stalls or re-requests the pruned
  window (a repeated report of the same window logs once, and an empty truncated page advances to
  `latest_seq`).
- The mirror adopts the highest fencing token observed from a replayed event (top-level
  `fencing_token` **and** `payload_json.fencing_token`) and from RPC replies, because tokens only
  increase and replays can race replies.

## 2. Verification matrix

| # | Invariant | Where verified | Real load |
| --- | --- | --- | --- |
| 1 | `seq` starts at 1 on a fresh registry, strictly increases by exactly one per committed event (no hole, no reuse) across all producers | `crates/dsh-win-jobd/tests/event_stream.rs`: both tests page every event and assert `event.seq == cursor + 1`; test 2 asserts `cursor == events.len()` | real `--serve` daemon, real jobs, probe loop + lease watchdog + client RPCs |
| 2 | `attach_events(since_seq)` is exact-once: paging with `limit = 2..7` reproduces the full history with no loss, no duplicate, no reordering | `event_stream.rs` test 1 (paging through `EventLog::page`) and test 2 (reader thread paging with `limit = 2` while appends happen) | real daemon; `limit = 2` forces dozens of page boundaries |
| 3 | Disconnect and reconnect resuming at the last applied `seq` has no hole and no duplicate | `event_stream.rs` test 1: drops connection A at `cursor`, waits 3.2 s with no client, reconnects B with `EventLog::new(cursor)`; first resumed seq must be `cursor + 1`; merged history is `1..=last` | real daemon; new pipe connection + fresh `hello` |
| 4 | Events produced while **no client is connected** are replayed completely on attach | `event_stream.rs` test 1: after dropping the only client, the daemon's own probe loop + lease watchdog emit `lease_expired` and `watchdog_escalation` for a live sleeper; both are found after reconnect and their `ts_ms` lies strictly inside the offline window | real daemon; zero clients connected during the window |
| 5 | A replay from `since_seq = 0` or `-1` on a new connection equals the merged history byte for byte (seq, job, ts, token, kind, payload) | `event_stream.rs` test 1 (`assert_same_history`) | real daemon, new connection |
| 6 | Concurrent appends from several connections plus the probe loop never reorder or duplicate `seq`; per-job events keep causal order | `event_stream.rs` test 2: 4 connections × 3 `start_job` + 1 paging reader + probe loop; asserts one `registered`, `working`, `settled` per job with `registered < working < settled`, and reader history equal to full history | real daemon, 4 clients + reader, 12 real jobs |
| 7 | `seq` and the log survive a hard daemon kill (WAL recovery) and continue, never reset | `event_stream.rs` test 2: `TerminateProcess`, reopen same state dir, replay equals old history, next job's `registered` is `old_last + 1` | real daemon, abrupt kill |
| 8 | Clamps: `limit = 0` returns 1 event; omitted limit returns a 100-event page; `since_seq` at the tail returns nothing; mid-history cursor starts at next seq | `event_stream.rs` test 1 | real daemon |
| 9 | Real event production paths emit the documented kinds with valid payloads | `event_stream.rs` test 1 drives `input_required` (quiet tree with trailing `Password:`), `auto_renewed` (probe progress/heartbeat), `lease_renewed` (`renew_lease`), `foreground_nudge` (`NUDGE_FOREGROUND`), `lease_expired` + `watchdog_escalation` (quiet sleeper past the lease), `stopping`/`settled` (`stop_job`), `removed` (`remove_job`); validates `payload_json` is JSON and escalation payload fields | real daemon, probe 150 ms / lease 400 ms |
| 10 | Non-monitor events reach adapter subscribers **live** on a real daemon (no test-injected events, no manual `attach_events`) | `packages/dsh-win-jobd/test/event-stream.test.mjs` test 1: `input_required`, `watchdog_escalation`, `foreground_nudge` observed through `registry.events.subscribe`; verdict built from the mirror token wins the CAS | real daemon launched by `src/launch.mjs`, real `PipeTransport`, real jobs |
| 11 | The adapter mirror adopts replayed `fencing_token` values monotonically and a `renew_lease` CAS race with the probe loop does not fail a healthy job | `test/wave2.test.mjs` (3 new unit tests: mirror token adoption + non-regression, stale renew retry, terminal renew) and `event-stream.test.mjs` test 2 (real daemon: adapter lease 1000 ms vs daemon probe 150 ms / lease 400 ms, first renewal already uses an event-learned token ≥ 2, job stays `running`, verdict succeeds, kill settles `killed`) | unit (scripted sidecar) + real daemon |

## 3. Defect exposed and fixed (adapter, not daemon)

The daemon-side event log needed **no change**: `job_events` appends run on the single writer
thread inside the row's transaction, `AUTOINCREMENT` gives contiguous committed sequences, and
`events_since` pages exactly. The real-daemon live test instead exposed a defect in the adapter's
event application:

- **Symptom (reproduced on a real daemon).** With daemon `--probe-interval-ms 150 --lease-ms 400`
  and adapter `leaseMs: 1000` a healthy `node` job was settled `failed` after ~500 ms with
  `detail: "lease lost: ERR_STALE_FENCING_TOKEN"`; the pump stopped and the real job was left
  running in the daemon with nobody draining it. With default settings (probe 3000, lease
  15000, adapter `leaseMs 60000`) the same failure lands about 30 s into any job whose probe
  auto-renews it.
- **Cause.** The probe loop bumps `fencing_token` on every `auto_renewed` window, but
  `_applyEvent` only read `payload_json.fencing_token` (absent from `auto_renewed`) and ignored
  `RegistryEvent.fencing_token`. The mirror therefore kept the `start_job` token; `_renew` sent
  it, got `-32009`, mapped it to `JOB_OWNER_NOT_LIVE`, and settled a healthy job `failed`.
- **Fix (`packages/dsh-win-jobd/src/registry.mjs`).**
  - `_applyEvent` adopts `max(event.fencing_token, payload_json.fencing_token)` monotonically, so
    replay/reply races can never regress the mirror.
  - `_renew` follows contract §2: on `-32009` it adopts `data.current_fencing_token` and retries
    (up to `RENEW_ATTEMPTS = 3`); a terminal `data.state` or exhausted retries only log, never
    settle the job `failed`. The next drain settles from `read_output`.
  - `_drain` does not call `_renew` for a record that has just settled.
- **Regression tests.** `test/wave2.test.mjs` unit tests + `test/event-stream.test.mjs` real-daemon
  tests listed in row 11 above.

## 4. Evidence (fresh runs on Windows 11 x64, `x86_64-pc-windows-gnu`)

```text
# real-process event stream tests (repeated 4x, all green, ~5.8 s per run)
RUST_TEST_THREADS=2 cargo test -p dsh-win-jobd --offline --test event_stream
  running 2 tests
  test concurrent_appends_keep_seq_ordered_and_the_log_survives_a_restart ... ok
  test real_daemon_event_stream_is_exactly_once_and_resumes_across_disconnect ... ok
  test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; finished in 5.7-5.9s

# package suite (wave-3 run; post-wave-4 totals: 322 Rust across 42 binaries, 146 Node, 154 files)
RUST_TEST_THREADS=2 cargo test -p dsh-win-jobd --offline
  lib unit tests:            86 passed; 0 failed
  tests/cli_smoke.rs:         6 passed; 0 failed
  tests/event_stream.rs:      2 passed; 0 failed
  tests/job_nesting.rs:       2 passed; 0 failed   (another task's target, present in the workspace)
  tests/watchdog_surface.rs: 14 passed; 0 failed

# adapter suite (wave-3 run)
cd packages/dsh-win-jobd && node --test
  tests 109, pass 109, fail 0 (7.0 s); includes event-stream.test.mjs (2 real-daemon tests, repeated 3x green)

# privacy gate
node scripts/privacy-audit.mjs
  privacy-audit: 0 hits across 135 file(s)
```

No new gate was added: `tools/run-gates.mjs` hard-codes `REAL_ONLY` and `docs/GATES.md` is outside
this task's write scope, so a G10 in `tools/gate-client.mjs` alone would run against
`tools/mock-sidecar.mjs` and fail the mock self-test. The Rust integration test is the in-scope
real-process gate; adding `G10_EVENT_STREAM_INTEGRITY` (gate-client + run-gates `REAL_ONLY` +
`docs/GATES.md`) is left to the integrator.

## 5. Still unproven / known boundaries

1. **No server push.** `attach_events` remains a replay tail. Live latency is bounded by the
   adapter's `pollMs` (default 150 ms) plus one RPC round trip; the daemon never pushes. A client
   that never polls sees nothing until it re-attaches.
2. **Relay lifetime follows attached consumers, not just live jobs (wave 5).** `_pumpLoop` keeps
   polling `attach_events` while any controller (`attachController`) or seam subscriber is
   attached, even with zero locally non-terminal jobs, and exits only when closed or when neither
   live work nor a consumer remains. Events for jobs the mirror does not hold are still dropped
   (`_applyEvent` advances `_eventSeq` past them); `settled` and `reconciled` events are
   projected for jobs the mirror holds. Events emitted before a record reaches the mirror are not
   recovered by a later replay.
3. **One page (default 100) per tick.** The adapter does not loop pages inside `_replayEvents`; a
   backlog above 100 events relays over several ticks (no loss, bounded only by the 1000-event
   server clamp per call).
4. **`settled` replay projection is payload-driven (wave 5).** `_applyOneEvent` maps a replayed
   `settled` event through `payload_json.state` (`completed|failed|cancelled`) with the same
   wire→seam table a drain uses, adopts a numeric `exit_code`, and takes the detail from
   `failure_class` (else `detail` / `notes`). A stop-settled job surfaces `killed` (wire
   `cancelled`). Only when `payload.state` is absent or unknown does it fall back to the
   pre-wave-5 derivation (`record.status === 'stopping' ? 'killed' : 'completed'`) with
   `record.detail`. An already terminal record is never regressed, and the `settled` seam event
   shape is unchanged.
5. **`reconciled` is a settle event (wave 5).** The enriched `reconciled` payload (`state`,
   `exit_code`, `failure_class` added to the existing keys) runs the same settle path as
   `settled`: timers and pending notices are cleared and the `settled` seam event is emitted, so
   another client's reconcile reaches the mirror without waiting for the next drain. Against a
   legacy daemon whose `reconciled` payload has no `state`, the adapter derives the status from
   `previous_state` (`stopping|uncertain → cancelled`, anything else → `failed`), leaves the
   exit code unknown, and still settles.
6. **`job_events` retention and the replay gap (wave 5).** The daemon bounds `job_events` with
   `--event-retention-max` (default 50,000; `0` disables pruning): it keeps the newest `n` rows
   by `seq` and never reuses or renumbers `seq`. `attach_events` reports `earliest_seq`,
   `latest_seq` and `truncated`; when the adapter cursor fell behind the pruned window the
   adapter logs one warning naming the skipped range and continues from the returned events (see
   §7.3). A gap is expected by design, while the log itself stays bounded by the configured cap.
7. **Crash durability scope.** Test 2 hard-kills the daemon with `TerminateProcess` after every
   job settled and verifies WAL recovery on the same machine. Power loss (`synchronous=NORMAL`),
   a crash mid-transaction, or a crash with a live probe/log-monitor thread writing concurrently
   were not exercised.
8. **Prompt flapping observation (out of scope).** A job that prints a prompt *and* keeps doing
   I/O (for example `cmd /c echo Password: & ping …`) keeps `io_bytes_delta > 0`, so the probe
   moves it `input_required -> working` (progress auto-renew) and back, emitting repeated
   `auto_renewed` + `input_required` events for the same prompt. Each transition is real and the
   event stream stays ordered; the quiet `node` prompt job used by the tests never flaps.
   `probe_loop.rs` was outside this task's write scope and is unchanged.
9. **Scale.** Concurrency is exercised with 4 writer connections + 1 paging reader + probe loop
   and 12 jobs; the G1 50-client burst is not repeated for event-sequence assertions.
10. **Real-daemon adapter tests depend on a build.** They locate `target/debug`, then
    `target/release`, or `DSH_JOBD_EXE`; with no binary they are reported as skipped, so a clean
    checkout without `cargo build` does not run them.

## 6. Wave 4 supervision events and the wake path

### 6.1 Wire kinds and payloads

Wave 4 adds four `attach_events` kinds on the same replay stream (`crates/jobd-proto/src/types.rs`);
they are additive to protocol v1, so an old adapter that does not know them still pages past them:

| kind | payload (`payload_json`) | emitted by |
| --- | --- | --- |
| `checkin_due` | `{ job_id, fencing_token, due_at_ms, fired_at_ms, check_every_ms, missed_periods, next_check_due_ms, deadline_at_ms?, state }` | periodic check-in timer; missed periods coalesce into one event with their total |
| `checkin_deadline` | `{ job_id, fencing_token, deadline_at_ms, fired_at_ms, expected_max_ms, check_every_ms?, state }` | one-shot deadline timer (disarms itself) |
| `startup_no_progress` | `{ job_id, fencing_token, startup_grace_ms, elapsed_ms, health, tail_excerpt }` | startup grace elapsed with zero output progress |
| `no_output_hint` | `{ job_id, fencing_token, busy_no_output_windows, threshold, health, tail_excerpt }` | busy CPU/IO without output progress and **no** progress contract |

`watchdog_escalation` gains reason `suspected_spin` (busy without output progress **with** a
declared contract); its existing payload shape is unchanged. Any terminal state and
`remove_job` clear both timers in the same registry transaction, so no `checkin_*` event is
appended for a terminal or removed job afterwards.

### 6.2 Adapter relay (`packages/dsh-win-jobd`)

- `_applyEvent` branches on `checkin_due`, `checkin_deadline`, `startup_no_progress` and
  `no_output_hint` (via `parseCheckinPayload` in `src/watchdog.mjs`) in addition to the existing
  watchdog kinds. Mirror fields update from the payload: `checkin_due` sets `nextCheckDueAt`,
  `deadlineAt` and `checkEveryMs`; `checkin_deadline` clears `deadlineAt`; the grace/hint payloads
  adopt `health` (and `startup_no_progress` projects the wire state to `suspected_stall`).
- `watchdog_escalation` with reason `suspected_spin` keeps the existing seam event relay and
  reviewer hook path and additionally queues a model notice.
- Notices are collected while an event batch is applied and flushed after the batch
  (`_flushCheckinNotices`): repeated `checkin_due` for one job coalesce into one notice whose
  `missed_periods` is the sum; notices for jobs terminal in the mirror at flush time are dropped;
  `settled` / `removed` cancel the mirrored timers and any pending notice state.
- **Wake path.** The live TUI composition has no host schedule service (evidence: bundles
  `@deepseek-ai/dsh-base`, `@deepseek-harness-tui/dsh-tui`, `dsh-flash-presets`,
  `dsh-working-activity`, `dsh-tui-team-board` mount neither `schedule` nor `tool-schedule`).
  The adapter turns each notice into a model-facing user message and delivers it through the same
  interface `@deepseek-ai/dsh-tool-jobs` uses:
  `ctx.get('agents')?.get(record.owner)` -> `agent.status === 'idle'` + `checkinDelivery: 'wakeup'`
  -> `agent.followup(message)`; busy owner, `quiet` mode, or a spent `maxCheckinWakes` budget
  (per owner, `checkin_due` + `no_output_hint` only) -> `agent.inject(message)`. A missing agent is
  logged (`no live agent for owner`) and dropped.
- Message shape: frozen `{ id: randomUUID(), role: 'user', content: [{ type: 'text', text }],
  source: { kind: 'win-jobd-checkin', form: 'notice', summary } }`; `config.createUserMessage`
  may replace the builder. Notice texts name the job id, kind, label and state, quote health
  highlights (`silent_windows`, `busy_no_output_windows`, `wct_note`), next/deadline times, and
  suggested `job_output` / `job_health` / `job_watch` / `job_kill` actions per kind.
- Model tools `job_watch` and `job_health` are registered by `dsh-win-jobd/tool` only while the
  active `jobs` provider exposes `watch()` and `health()`; `watch` drives `set_checkin` through the
  serialized outbox with stale-fencing-token retry (3 attempts) and `health` drives `query_health`
  with optional on-demand `probes`.

### 6.3 Verification and evidence (adapter side)

```text
# adapter suites (host-free; fresh run)
cd packages/dsh-win-jobd
node --test test/checkin.test.mjs
  tests 38, pass 38, fail 0
node --test test/frame.test.mjs test/hello.test.mjs test/errors.test.mjs test/readat.test.mjs test/pipe.test.mjs test/registry.test.mjs test/wave2.test.mjs test/cordis-override.test.mjs test/checkin.test.mjs
  tests 144, pass 144, fail 0
node --test test/event-stream.test.mjs
  tests 2, pass 2, fail 0  (existing real-daemon relay + lease-renewal tests still green)
```

`test/checkin.test.mjs` covers: config hooks -> `start_job` params and mirror adoption from
`StartJobResult` / `list_jobs`; `set_checkin` mapping, stale-token retry, terminal/non-stale
refusals and ownership; `query_health` probes on demand only; notice delivery for every event
kind (idle `followup` vs busy/`quiet` `inject`), the per-owner wake budget, coalescing of one
event batch, drop-on-terminal, settle cancelling pending notices, missing-agent logging, the
frozen message/source shape and the `createUserMessage` hook; and the host-free `job_watch` /
`job_health` tool factory (arguments, validation, unavailable-provider errors).

The existing real-daemon relay test now passes `--startup-grace-ms 0` to its throwaway daemon:
wave 4 makes the default 5-minute startup grace observe-only (no escalation of a quiet sleeper),
which would otherwise hide the `watchdog_escalation` this test exists to verify.

At wave-4 integration this is closed on both sides: gate G11 drives the real daemon through
`checkin_due` / `checkin_deadline` / settlement cancellation and replays the event payloads;
`test/checkin.test.mjs` covers adapter delivery (due/deadline/grace/hint notices, followup idle vs
inject busy, wake budget, coalescing, drop on terminal, settle cancels timers, `watch`/`unwatch`/
`health`, tool factory, `createUserMessage` fallback), and `test/event-stream.test.mjs` keeps the
real-daemon smoke. `docs/WAVE4_SUPERVISION.md` is the contract; `docs/HOST_CONTEXT_VERIFICATION.md`
proves the notice lands in a real host model request.

## 7. Wave 5 — retention gap, payload-driven settle projection, pump lifetime

Contract: `docs/WAVE5_HARDENING.md` §2 (frozen). This section records the adapter behavior and its
fresh evidence.

### 7.1 Wire/result additions and retention semantics

- `--event-retention-max <n>` (default 50,000; `0` = unlimited) caps `job_events`. Pruning keeps
  the newest `n` rows ordered by `seq` inside the append transaction and never reuses or
  renumbers `seq` (`AUTOINCREMENT` stays monotonic; holes at the front are expected). The
  registry also prunes once when the database is opened, so a pre-existing oversized log shrinks on
  the next start.
- `attach_events` gains `earliest_seq` (smallest retained `seq`, omitted when the log is empty),
  `latest_seq` (largest retained `seq`, omitted when empty) and `truncated` (`true` iff the log
  is non-empty and `since_seq + 1 < earliest_seq`, i.e. at least one event after the cursor was
  pruned). The fields are additive to protocol v1: an old client only reads `events`, and an old
  daemon omits them (the adapter then treats the page as untruncated).
- `SidecarClient.attachEvents` passes the three fields through untouched (only a missing or
  non-array `events` becomes `[]`); an old-daemon page keeps its exact `{ events }` shape
  without invented defaults.

### 7.2 Projection rules (`settled` and `reconciled`)

- Both kinds run `_applySettleEvent` ahead of the terminal guard: `payload.state` in
  `completed|failed|cancelled` maps through `seamStatusFor` (`completed -> completed`,
  `failed -> failed`, `cancelled -> killed`); `payload.exit_code` is adopted when it is a finite
  number; the detail is the first non-empty of `payload.failure_class`, `payload.detail`,
  `payload.notes`, else the mirror's existing `record.detail`. A record that is already terminal
  is returned unchanged (no status, exit code or detail regression and no second `settled` seam
  event).
- `settled` without a known `payload.state` keeps the old derivation
  (`record.status === 'stopping' ? 'killed' : 'completed'`). `reconciled` without a known
  `payload.state` derives from `payload.previous_state` (`stopping|uncertain -> cancelled ->
  killed`, anything else -> `failed`) and leaves `exitCode` undefined.
- Both go through `_settle`, so check-in timers, pending notices and waiters are cleared and
  subscribers receive the existing `{ type: 'settled', job, cause: 'producer', awaited }` event
  shape.

### 7.3 Pump lifetime and retention gap handling

- `attachController(name)` and `events.subscribe(...)` call `_ensurePump()`. `_pumpLoop` takes one
  owner-scoped `list_jobs` per tick and reads `read_output` when a job's `output_bytes_written`
  moved **or its projected `state` no longer matches the mirrored one** (a failed listing falls back
  to reading every live job): the final read is what carries `exit_code`, so a job that printed its
  last line and exited quietly still settles with an exit code and a detail. It samples
  `query_health` for every live job, then calls `_replayEvents()` once per tick; it stops only when
  `_closed` is set, or when there are no live jobs and no controller and no subscriber. A controller
  or subscriber alone keeps `attach_events` polling alive with zero jobs in the mirror. Only the
  pump's poll-interval timer is `unref()`'d (the pump is a background relay, not a reason to keep
  the process alive). Bounds a caller is awaiting stay referenced: the RPC timeout in
  `transport.mjs`, the `wait()` timeout in `registry.mjs` and the graceful stop window in
  `launch.mjs`.
- Precedence inside one tick: `read_output.state` is the row projection and wins; the health sample
  only supplies the state when that tick did not read the row (it is a separate, older record). A
  projection never moves a record backwards — a settled record keeps the wire state it settled with,
  and a `stopping`/`uncertain` row is not revived by a `working` sample.
- `_replayEvents` applies every returned event (`_applyEvent` skips `seq <= _eventSeq`, so a
  jump such as `0 -> 10` is accepted and duplicates are ignored). When `truncated === true`,
  `_warnRetentionGap` logs one warning naming the skipped range
  (`sidecar jobs: attach_events truncated: skipped seq 1..5; continuing from seq 6`), then the
  returned events are applied and `_eventSeq` advances to the highest applied seq. A repeated
  report of the same retained window does not log again, and a truncated page with no events
  advances `_eventSeq` to `latest_seq` so the pump never re-requests the pruned window forever.

### 7.4 Verification and fresh evidence

```text
# host-free wave-5 projection, pump and retention-gap tests (fresh run)
cd packages/dsh-win-jobd
node --test test/event-projection.test.mjs
  tests 16, pass 16, fail 0
node --test test/                                   (fresh run, all 11 test files)
  tests 164, pass 164, fail 0, skipped 0
node --test test/event-stream.test.mjs              (existing real-daemon smoke)
  tests 2, pass 2, fail 0
```

`test/event-projection.test.mjs` is host-free (scripted `FakeSidecar`, no real daemon, no host
stack) and covers: `settled` payload `state`/`exit_code`/`failure_class` for failed, completed
and stop-settled (`cancelled -> killed`) records; detail precedence (`failure_class` > `detail` >
`notes`); the absent/unknown-state fallback (`completed`, and `killed` from a locally stopping
record); terminal non-regression and the unchanged `settled` seam event shape; `reconciled` with
the enriched payload (state mapping, exit code, failure class, timers cleared, pending notice
dropped) and the legacy `previous_state` fallback (`stopping`/`uncertain -> killed`, anything else
-> failed, exit code unknown); the pump polling `attach_events` with zero live jobs while a
controller or seam subscriber is attached and stopping after detach/unsubscribe (and draining live
work after detach before exiting); `SidecarClient.attachEvents` pass-through of
`earliest_seq`/`latest_seq`/`truncated` including the old-daemon shape; one warning naming the
skipped range on a truncated page with the returned events applied and the cursor advanced; a silent
seq jump applied once with no warning; and a repeated truncated report of the same window warning
once without stalling the pump.
