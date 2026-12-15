# Acceptance gates (G1–G12)

Driven by `tools/run-gates.mjs` over `tools/gate-client.mjs` (wire client + gate bodies). Protocol under test:
`crates/jobd-proto/src/types.rs` — u32 LE length prefix + JSON-RPC 2.0 over a named pipe, `hello` with the
lock-file token (`docs/CONTRACT_V1.md`, `docs/JOBD_CLI.md`). Each gate boots its own sidecar with a private
`--state-dir`, parses the one-line stdout banner, drives the scenario, then tears everything down.

```bash
node tools/run-gates.mjs --exe <dsh-win-jobd.exe>                     # all twelve gates, JSON on stdout
node tools/run-gates.mjs --exe <exe> --only G5_CONPTY_LIVE_RPC --keep    # one gate, scratch tree kept
node tools/run-gates.mjs --exe "node tools/mock-sidecar.mjs"             # harness self-test, real-only gates SKIP
node tools/gate-client.mjs G7_STALL_WATCHDOG_FENCING_CAS --exe <exe>      # one gate, single JSON line
```

Flags: `--exe` binary or `'node script.mjs'`, `--only a,b`, `--skip a,b`, `--out <path>`, `--keep`, `--force-real`.
Exit: `0` no FAIL, `1` at least one FAIL, `2` bad arguments; `SKIP` never fails a run. Result shape:
`{gate, status, duration_ms, detail, checks[], samples[], budget_ms, within_budget, sidecar}` — `detail` names
every failing check with its observed value, error code or errno, `checks[]` is the machine-readable copy.

## Real-process discipline

No gate body mocks a process, a pipe, a Job, or a console. Each one boots the real executable, drives it over the
real named pipe, and measures real kernel state: exit codes, `ActiveProcesses`, handle counts, directory removal
errors, console bytes, lease tokens, and the daemon's own registry event log. Where a scenario cannot mean
anything without kernel streams, the gate is marked real-only and the mock runner SKIPs it instead of pretending:
`G1_50_CONCURRENT_EOF_BROKER`, `G4_TREE_IMMEDIATE_RMDIR`, `G5_CONPTY_LIVE_RPC`, `G6_QUIET_CPU_AUTO_RENEW`,
`G7_STALL_WATCHDOG_FENCING_CAS`, `G8_LIVELOCK_AND_PUSH_MONITOR`, `G9_EXIT_CODE_CUSTODY`,
`G10_EVENT_STREAM_INTEGRITY`, `G11_SUPERVISION_TIMERS`, `G12_WCT_ROTATION_CYCLE`. `G2` and `G3` still run against the in-memory mock for wire-level
triage, and every mock result carries the note that it proves the protocol path only. The legacy escalation
gates (`G6`, `G7`, `G8`, `G10`) pass `--startup-grace-ms 0` on the server command line because they measure
the pre-wave-4 escalation clock; `G11` arms per-job grace where it tests it. `G12` runs on the same fast
probe clock with grace off server-side and per-job (`startup_grace_ms: 0`).

## G1_50_CONCURRENT_EOF_BROKER — budget 120 s
- Scenario: temp `git init` repo; 50 concurrent `start_job "git status"` (env `GIT_OPTIONAL_LOCKS=0`, so git never
  fights over `index.lock`) plus 2 × `cmd /c ping -n 30 127.0.0.1 >nul`, all through one `--serve` instance whose
  Helper Broker child is alive.
- Pass: 52/52 accepted; 50/50 `completed` with `exit_code == 0`; every job read to its last byte inside a 5 s call
  timeout (no EOF hang); both background jobs still alive and `stop_job` → `cancelled`; a broker child exists and
  was sampled before the burst settled; after one 500 ms settle window the server's handle-count delta against the
  pre-burst baseline is `<= 8` and the broker's delta against its own post-burst baseline is `<= 8`; wall clock
  ≤ 120 s.
- Observe: `samples[handle_delta]` (`pre_burst`, `baseline`, `final`, `server_delta`, `broker_delta`, per-process
  `count`/`error`), `samples[start_burst].elapsed_ms`, per-job `max_read_ms`.
- Fails on: `TimeoutError read_output#<id>` (a read that never returns), a job stuck in `spawning`, a non-zero exit,
  a missing broker child, or handle growth past 8. The broker is spawned on demand, so the baseline waits up to
  10 s for it: a delta against a pid that did not exist proves nothing.

## G2_CRASH_RECONCILE_STOP — budget 120 s
- Scenario: a child client (`--as-client`) starts a long job, persists its id, then `process.kill(self, SIGKILL)`;
  the parent opens a brand-new connection and calls `reconcile`.
- Pass: child died non-zero; `reconciled[job].process_seq_matched == true` and `verdict == "alive"`; then
  `stop_job {force_user_stop: true}` returns `state == "cancelled"` with `active_processes_after == 0`.
- Observe: `samples[crash_child].exit`, `samples[reconcile].entry`, `health_after_stop.health.active_processes`.
- Fails on: job missing from `reconcile` (row lost with the client), `verdict` `gone`/`unknown` (the identity triple
  did not survive), or a stop that leaves processes alive.

## G3_OUTPUT_QUOTA_BOMB — budget 90 s
- Scenario: `cmd /c for /L %i in (1,1,200000) do @echo <40 chars>` with `output_bytes_cap = 16 MiB`; the client
  never stops it, it must settle by itself.
- Pass: settles `cancelled|failed` within 80 s of polling; `failure_class`/`notes` (or the `settled` event payload)
  names quota/output/cap; log on disk ≤ cap + 1 MiB and ≥ 90 % of cap (proves the flood really ran).
- Observe: `samples[step=state]` transitions, `poll_summary.peak_log_size`, `evidence.matched`.
- Fails on: never settling, a log past cap + 1 MiB, or a settle with no quota reason — `evidence.sample` then shows
  exactly what the sidecar emitted.

## G4_TREE_IMMEDIATE_RMDIR — budget 120 s
- Scenario: `cmd /c cmd /c node -e "..."` (3 levels) opens `hold.txt` in the job cwd; the moment `stop_job`
  returns `cancelled` the harness calls `fs.rmSync(cwd, {recursive: true, force: true})` with no delay.
- Pass: job reaches `working`, `hold.txt` exists, stop returns `cancelled`, `rmSync` throws nothing and the dir is
  gone with `delay_after_stop_ms ≈ 0`.
- Observe: `samples[step=rmdir]` (`rm_ms`, `rm_error.code`, `rm_error.errno`), `tree_ready.active_processes`
  (≥ 3 shows a real tree; recorded, not asserted).
- Fails on: `EBUSY` / `EPERM` / `EACCES` / `ERROR_SHARING_VIOLATION` / `ERROR_ACCESS_DENIED` from `rmSync` —
  teardown returned before the tree died, or cwd/handle release was not gated on `ActiveProcesses == 0`.

## G5_CONPTY_LIVE_RPC — budget 90 s
- Scenario: `start_job {mode: "conpty"}` running `cmd /c echo CONPTY_LIVE_READY & ping -n 60 127.0.0.1 >nul`,
  read through `read_output`, then `stop_job {force_user_stop: true}`.
- Pass: the job is accepted in `conpty` mode; the marker appears in the byte stream (a mode that silently falls
  back to pipes would still report `working`, so the bytes are the evidence); the stop returns `cancelled` with
  `active_processes_after == 0`.
- Observe: `samples[console_output]` (byte count, first 240 bytes including the terminal escape prefix),
  `samples[stop]` (`stop_ms`, teardown stages).
- Fails on: no console bytes, a marker that only arrives after the job exits, or a stop that leaves a process.

## G6_QUIET_CPU_AUTO_RENEW — budget 90 s
- Scenario: the sidecar starts with `--lease-ms 400 --probe-interval-ms 150`; one job runs
  `node -e "setTimeout(function () {}, 1500)"` — no output, no CPU spin, no disk.
- Pass: the job settles `completed` with `exit_code == 0`; the fencing token observed through `list_jobs` reaches
  `>= 4` (the server's own renewal loop, not the client's `renew_lease`); the job is never killed for being quiet.
- Observe: `samples[lease_history]` (`tokens`, `distinct_tokens`, `states`, `terminal_state`).
- Fails on: a token that never moves (no renewal loop), a job terminated by the watchdog, or a lease so short that
  the job dies before it can be renewed. A transient `suspected_stall` is recorded, not forbidden: it is the
  watchdog working before the renewal verdict lands.

## G7_STALL_WATCHDOG_FENCING_CAS — budget 120 s
- Scenario: `--lease-ms 400 --probe-interval-ms 150`; one job runs `node -e "setTimeout(function () {}, 60000)"`
  (zero CPU, zero I/O). After the escalation, the gate sends one verdict with the previous token, then one with the
  live token.
- Pass: the job reaches `suspected_stall`; a `watchdog_escalation` event exists for it; the stale verdict is refused
  with JSON-RPC `-32009` (`ERR_STALE_FENCING_TOKEN`) carrying `data.current_fencing_token`; the fresh
  `TERMINATE_AND_POSTMORTEM` returns `stopped == true`, `state == "cancelled"` and
  `failure_class == "watchdog_terminated"`; `active_processes` afterwards is `0`.
- Observe: `samples[escalation]`, `samples[stale_verdict]`, `samples[terminate_verdict]`, `health_after_stop`.
- Fails on: no stall transition, no escalation event (state without an event is not an escalation), a stale verdict
  accepted, a terminate that leaves processes, or a missing failure class. A `-32009` on the fresh verdict is a
  token race, so the gate re-reads the row and retries up to three times.

## G8_LIVELOCK_AND_PUSH_MONITOR — budget 150 s
- Scenario, part 1: a job repeats one error line (`for /L %i in (1,1,20000000) do @echo ERROR identical failure
  line`, cap 8 MiB) while the gate samples `query_health`; part 2: a second job prints `WAKE_MARK_OK` after
  ~2 s, a competing reader timestamps when the bytes became visible, and the gate calls
  `monitor_job {regex_pattern: "WAKE_MARK_OK", timeout_ms: 15000}`.
- Pass: a livelock signal appears (`health.drain3_livelock == true` or a `watchdog_escalation` event whose payload
  names it) within 40 s; `monitor_job` returns `matched == true` with `reason == "regex_match"`; the monitor's wake
  is under 150 ms after the marker became visible to an independent reader.
- Observe: `samples[livelock]` (`health`, event payload with `drain3_novelty`, `tail_excerpt`),
  `samples[monitor]` (`monitor_ms`, `marker_seen_ms`, `wake_latency_ms`).
- Fails on: no livelock signal, a monitor that times out, or a wake that needs a poll interval (≥ 150 ms). The
  latency is measured against the independent reader, so it can be negative when the monitor wins the race.

## G9_EXIT_CODE_CUSTODY — budget 120 s
- Scenario: two waves of 60 concurrent `cmd /c exit 0` jobs, each of which exits before a caller that
  opens the pid afterwards could ever see it. The gate launches the daemon with
  `DSH_JOBD_TEST_OPEN_DELAY_MS=120`, which only delays the pid fallback: a build that hands the process
  handle back never sleeps.
- Pass: every job accepted, every job drained to `completed`, all 120 report `exit_code == 0`, no start
  rejected, no job settled without an exit code.
- Observe: `samples[wave].accepted/settled/exit0`, plus the first three offending states on failure.
- Fails on: any job settling `failed` with `exit_code: null` (the regression this gate exists for: with
  the process-handle handoff disabled the same run lands **0/120** exit 0, because `OpenProcess` by pid
  gets `ERROR_INVALID_PARAMETER` once the child has exited). See `docs/FINDING_EXIT_CODE_OBSERVABILITY.md`.
- Not a proof of speed: without the delay knob the same 120 jobs pass on a build without the handoff, so
  the delay is what turns a scheduling coin flip into a deterministic check.

## G10_EVENT_STREAM_INTEGRITY — budget 120 s
- Scenario: `--lease-ms 400 --probe-interval-ms 150`; one daemon driven through three phases with a paging
  `attach_events` reader (`limit 2`). A: a prompt job (`Password:`) the probe flags `input_required` and a quick
  `cmd /c exit 0` job, plus one `renew_lease` (`lease_renewed`), one `NUDGE_FOREGROUND` verdict
  (`foreground_nudge`) and one `remove_job` (`removed`). B: a quiet `node -e "setTimeout(...)"` job is started,
  then the only connection is closed for ~6.5 s: with no client connected the lease expires (the bounded
  heartbeat budget may make `lease_expired` repeat) and the watchdog escalates once; a new connection resumes
  from the recorded cursor. C: three fresh connections start nine `cmd /c exit 0` jobs concurrently while the
  reader keeps paging, then both quiet jobs are force-stopped (`stopping` + `settled`).
- Pass: every page continues at `cursor + 1` with no hole, duplicate, out-of-order row or malformed payload
  (`payload_json` parses, `ts_ms > 0`, `fencing_token >= 1`); the merged paged history equals a full replay from
  `since_seq = -1` (and `0`) field for field, contiguous `1..=N` exactly once; the resume starts at cursor + 1
  and replays at least one `lease_expired` stamped inside the disconnected window plus exactly one
  `watchdog_escalation`; `limit 0` returns one event and the tail cursor returns none; `renew_lease` bumps the
  token by exactly one and `NUDGE_FOREGROUND` leaves the row state unchanged; the nine concurrent jobs each
  have exactly one `registered < working < settled{state: completed, exit_code: 0}`; all observed kinds
  (`registered`, `working`, `settled`, `auto_renewed`, `input_required`, `lease_renewed`, `foreground_nudge`,
  `removed`, `lease_expired`, `watchdog_escalation`, `stopping`) appear; wall clock ≤ 120 s.
- Observe: `samples[phase_a]`, `samples[offline_window]` (`disconnect_cursor`, `first_resumed_seq`,
  `resumed_kinds`, `lease_expired_in_gap`, `escalation_in_gap`), `samples[concurrent]`, `samples[paging]`
  (`phase_a_pages`, `phase_b_pages`, `concurrent_pages`, `cleanup_pages`), `samples[history]` (compact rows
  `seq`, `job`, `kind`, `ts_ms`, `token`; full payloads omitted).
- Fails on: a page whose first `seq` is not `cursor + 1`, a duplicate or out-of-order `seq`, a malformed
  `payload_json`, a resume that skips offline events, no expiry stamped in the no-client window, zero or repeated
  `watchdog_escalation` events, a concurrent job missing or misordering its lifecycle, or a replay that differs
  from the paged history. Design notes and the adapter-level tests live in `docs/EVENT_STREAM.md`; the gate is
  real-only because the mock emits no probe/watchdog/process lifecycle events.

## G11_SUPERVISION_TIMERS — budget 120 s
- Scenario: `--lease-ms 400 --probe-interval-ms 150 --startup-grace-ms 0` (grace off at server level; the grace
  phase arms per-job `startup_grace_ms: 900`). One paging `attach_events` reader validates seq continuity.
  A: ticker job with `check_every_ms: 400`, `expected_max_ms: 1400`: rolling `checkin_due` (arithmetic
  `next = due + period * missed_periods`), one `checkin_deadline` near `start + 1400`, periodic continues after
  it, then force stop -> `settled` -> no `checkin_*` event after the settle seq. B: `set_checkin` on a
  timer-less job: stale CAS -> `-32009` with `current_fencing_token`; arm periodic (row mirrors it); replace
  with `checkEveryMs: 0, expectedMaxMs: 600` -> periodic removed, one deadline, timer disarmed; `clear`;
  on-demand `query_health` reports `checkin` (nulls) and only returns `memory`/`files` when `probes` asks; a
  terminal job refuses `set_checkin` (`-32004`). C: `cmd /c exit 0` with `check_every_ms: 500`,
  `expected_max_ms: 5000`: settles and both timers are cancelled with zero check-in events. D: silent sleeper
  with `startup_grace_ms: 900`, lease 400: at least one `auto_renewed` reason `startup_grace`, exactly one
  `startup_no_progress` after the grace with `elapsed_ms >= 900`, row `suspected_stall`, then no further
  `auto_renewed`/`watchdog_escalation` for ~1.1 s. E: busy loop with a contract (`log_patterns` never
  matching) escalates exactly one `watchdog_escalation` reason `suspected_spin` and lands in `suspected_stall`;
  busy loop without a contract emits exactly one `no_output_hint` (`threshold: 4`, `busy_no_output_windows >= 4`),
  stays `working`, keeps `liveness_busy_no_output` renewals and never escalates; a job writing a declared file
  every 250 ms with no log output renews and never escalates/hints.
- Pass: 32 checks (arithmetic timer payloads, exactly-once deadline, no due after settle, CAS data, probe
  shapes `{working_set_bytes, processes}` / `{path, exists, size_bytes, modified_at_ms}`, grace observe-only +
  one `startup_no_progress` + renewal stop, suspected_spin vs hint-only, contract file progress, wall clock
  <= 120 s).
- Fails on: any timer firing after settle, wrong `missed_periods` arithmetic, `set_checkin` accepting a stale
  token or terminal job, optional probes leaking into a plain query, grace renewing past expiry or escalating
  during grace, busy-no-output escalating without a contract, contract file changes not counting as progress.
- Timers/grace design: `docs/WAVE4_SUPERVISION.md`; host-context delivery proof (the notice enters a real
  host model request) is `docs/HOST_CONTEXT_VERIFICATION.md`.

## G12_WCT_ROTATION_CYCLE — budget 120 s
- Scenario: `--lease-ms 400 --probe-interval-ms 150 --startup-grace-ms 0`; both phases start manual jobs with
  `lease_ms: 60000`, `startup_grace_ms: 0`, logs under the gate logs dir. Fixture resolution: `DSH_WCT_CHILD`
  (an explicit override must exist), else `wct-child.exe` next to `--exe` when it names an `.exe`, else
  `target/release/wct-child.exe` / `target/debug/wct-child.exe` under the repo root; a missing fixture is a
  FAIL check naming what was tried.
  A (rotation): `"<wct-child>" threads 12`; poll `query_health` until `wct_total_threads > 8`,
  `wct_scanned_threads` is in `1..=8`, and at least two distinct batches/cursors are observed with `wct_note`
  containing `wct: walked`, `thread(s)`, `no cycle`, `(batch `, `cursor `. While the rotation is observed the
  gate keeps the job's declared 60 s lease fresh with client `renew_lease` calls (~100 ms): the probe liveness
  heartbeat renews against the server-level 400 ms lease, so a quiet job would otherwise hit
  `silent_windows_and_lease_expired` before two batches complete. Assert no `watchdog_escalation`, no `settled`
  event and row state `working`; then force stop and assert `stop_job` returns `cancelled` and the `settled`
  event payload parses with `state == "cancelled"`, no `exit_code` and no `failure_class: "exit_code:*"`.
  B (cycle): `"<wct-child>" deadlock`; wait for a `watchdog_escalation` event for the job with
  `payload.reason == "wct_is_cycle"`. Assert exactly one such event (probe windows are drained after the first
  one), `payload.health.wct_is_cycle == true`, `wct_note` containing `cycle found`, `thread(s)`, `(batch `,
  `output_progress == false`, `grace_active == false`, the payload carries `tail_excerpt`, row state is
  `suspected_stall`, no `settled` event was emitted (sampling never kills, R8), and `query_health` still answers
  with `active_processes >= 1`. Then force stop with the same strict `cancelled` reply and `settled` payload
  assertions (a `failed(exit_code: ...)` settle is a failure and its payload is recorded in `samples[]`).
- Pass: 13 checks (fixture availability, both job starts, rotation window, note pieces, working + no escalation,
  exactly-once escalation, escalation health payload, row `suspected_stall`, no settle + tree alive, two strict
  stop/settled checks, wall clock <= 120 s). `detail` reports total events and elapsed ms.
- Fails on: a missing fixture, fewer than two rotation batches or `wct_total_threads <= 8`, any escalation or
  settle during rotation, duplicate `wct_is_cycle` events, a row that does not stay `suspected_stall`, missing
  or wrong health fields/`tail_excerpt`, a deadlocked tree that gets killed, `active_processes == 0` before stop,
  or a stop whose `settled` payload is `failed(exit_code: ...)` instead of `cancelled`.
- Rotation/escalation design: `docs/WCT_WALK.md`; the gate is real-only because the mock has no WCT walker.

## Triage
- `startup_failure: ...` — no banner: `detail` carries `sidecar_stderr` and `sidecar_rc` verbatim.
- Run the mock first (`--exe "node tools/mock-sidecar.mjs"`): a mock PASS with a real FAIL isolates protocol work
  from kernel work. The mock has no process semantics, so G1 and G4–G12 are auto-skipped for it (override:
  `--force-real`).
- `--only G7_STALL_WATCHDOG_FENCING_CAS --keep` keeps the scratch tree and the sidecar `--state-dir`; the real path
  goes to stderr while the JSON report redacts `os.tmpdir()` as `<tmp>`.
- A gate that FAILs on a `check` also prints what it observed: read `checks[].observed` before reading `detail`.

## Latest real run

`target/release/dsh-win-jobd.exe` after the wave-5 integration, Windows 11 `10.0.26300.10251`, one run of
`node tools/run-gates.mjs` (12 gates, 0 fail, 0 skip):

| Gate | Result | Observed |
| --- | --- | --- |
| G1 | PASS 20.4 s | 9/9 checks, 52/52 accepted, 50/50 exit 0, server handle delta 1, broker pid live |
| G2 | PASS 2.7 s | 8/8 checks, `process_seq_matched` true, stop `cancelled`, `active_processes_after == 0` |
| G3 | PASS 39.5 s | 6/6 checks, `peak == final == 16 777 216`, self-settled `cancelled` |
| G4 | PASS 1.7 s | 5/5 checks, `stop_ms 1270`, `rm_ms 2` |
| G5 | PASS 1.5 s | 4/4 checks, live console output, `0x03` stop, `stop_ms 1272` |
| G6 | PASS 1.9 s | 5/5 checks, `max_token=5`, `working>suspected_stall>working>suspected_stall>completed` |
| G7 | PASS 2.9 s | 9/9 checks, stale verdict `-32009`, valid terminate -> `watchdog_terminated` |
| G8 | PASS 3.9 s | 5/5 checks, `Drain3` livelock escalation, monitor matched, wake 0 ms |
| G9 | PASS 12.7 s | 2/2 checks, 120/120 immediate exits report exit 0 |
| G10 | PASS 11.1 s | 19/19 checks, 49 events, offline window replay on reconnect, elapsed 10.9 s |
| G11 | PASS 20.4 s | 32/32 checks, 84 events, timers/grace/progress/probes, elapsed 20.2 s |
| G12 | PASS 5.3 s | 13/13 checks, 25 events, rotation batches then later-batch deadlock escalated once, strict stop-settled cancelled, elapsed 5.1 s |

`G6`, `G7`, `G8` and `G10` pass with `--startup-grace-ms 0`; `G11` passes with the same flag and an explicit
per-job `startup_grace_ms: 900` for its grace phase; `G12` runs on the same fast probe clock with grace off
server-side and per job. G12 also exposed two daemon races now fixed and covered: stop ownership
(`claim_stop` before signalling, so a stopped row settles `cancelled` rather than `failed(exit_code)`), and
stall stickiness (escalations pin the lease deadline to `now`, and liveness renewals cannot downgrade a
probe-escalated `suspected_stall` row, so `wct_is_cycle` fires once with no `lease_restored` bounce).
