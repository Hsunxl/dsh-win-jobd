# Acceptance gates (G1–G9)

Driven by `tools/run-gates.mjs` over `tools/gate-client.mjs` (wire client + gate bodies). Protocol under test:
`crates/jobd-proto/src/types.rs` — u32 LE length prefix + JSON-RPC 2.0 over a named pipe, `hello` with the
lock-file token (`docs/CONTRACT_V1.md`, `docs/JOBD_CLI.md`). Each gate boots its own sidecar with a private
`--state-dir`, parses the one-line stdout banner, drives the scenario, then tears everything down.

```bash
node tools/run-gates.mjs --exe <dsh-win-jobd.exe>                     # all nine gates, JSON on stdout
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
errors, console bytes, lease tokens. Where a scenario cannot mean anything without kernel streams, the gate is
marked real-only and the mock runner SKIPs it instead of pretending:
`G1_50_CONCURRENT_EOF_BROKER`, `G4_TREE_IMMEDIATE_RMDIR`, `G5_CONPTY_LIVE_RPC`, `G6_QUIET_CPU_AUTO_RENEW`,
`G7_STALL_WATCHDOG_FENCING_CAS`, `G8_LIVELOCK_AND_PUSH_MONITOR`, `G9_EXIT_CODE_CUSTODY`. `G2` and `G3` still run against the in-memory
mock for wire-level triage, and every mock result carries the note that it proves the protocol path only.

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

## Triage
- `startup_failure: ...` — no banner: `detail` carries `sidecar_stderr` and `sidecar_rc` verbatim.
- Run the mock first (`--exe "node tools/mock-sidecar.mjs"`): a mock PASS with a real FAIL isolates protocol work
  from kernel work. The mock has no process semantics, so G1 and G4–G8 are auto-skipped for it (override:
  `--force-real`).
- `--only G7_STALL_WATCHDOG_FENCING_CAS --keep` keeps the scratch tree and the sidecar `--state-dir`; the real path
  goes to stderr while the JSON report redacts `os.tmpdir()` as `<tmp>`.
- A gate that FAILs on a `check` also prints what it observed: read `checks[].observed` before reading `detail`.

## Latest real run

`target/release/dsh-win-jobd.exe` at wave-3 HEAD, Windows 11 `10.0.26300.10251`, one run per gate:

| Gate | Result | Observed |
| --- | --- | --- |
| G1 | PASS ~16 s | 52/52 accepted, 50/50 exit 0, no EOF hang, broker pid live, handle delta within bound |
| G2 | PASS 2.6 s | `process_seq_matched` true, verdict `alive`, stop `cancelled`, `active_processes_after == 0` |
| G3 | PASS 34.4 s | `peak == final == 16 777 216`, self-settled `cancelled` on quota |
| G4 | PASS 0.5 s | `stop_ms 69`, `rm_ms 2` after stop returned |
| G5 | PASS 1.5 s | live console output, `0x03` stop, `stop_ms 1271` |
| G6 | PASS 1.9 s | lease renewed across the quiet window (`max_token=7`), `working > suspected_stall > completed` |
| G7 | PASS 1.8 s | stale verdict `-32009`, valid `TERMINATE_AND_POSTMORTEM` -> `watchdog_terminated` |
| G8 | PASS 2.5 s | `Drain3` livelock escalation, `monitor_job` matched, wake 0 ms |
| G9 | PASS 2.6 s | 2 x 60 immediate exits, 120/120 report exit 0 (0/120 with the handoff disabled) |

`G6` and `G7` were the two gates that failed on `HEAD 39291d2`; both pass now that the probe loop renews
quiet jobs and records the escalation event.
