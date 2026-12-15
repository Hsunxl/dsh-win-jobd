# dsh-win-jobd — plan

Out-of-process Windows Job custody, kernel stall attribution, and provable quiescence daemon for
DeepSeek Harness. It picks up where a deadline guard stops: the child tree is reaped and proven
empty even after the host and its runner are gone. Override the default `ctx.jobs` provider via
Cordis composition (`disabled: true` + `insert`); zero edits to DSH core or `dsh-flash-presets`.

## Constraints (hard)

- Rust only, `x86_64-pc-windows-gnu` host, `-C link-self-contained=yes` in `.cargo/config.toml`.
- Win32 through `#[link(kind = "raw-dylib")]`; no WinSDK `.lib`, no C compiler, no `cc` crate.
- SQLite through `winsqlite3.dll` (raw-dylib), WAL + `synchronous=NORMAL`, single writer.
- No dependency on any agent-host source tree; the JS adapter is a separate plugin package.
- Privacy: no user paths, private agent names, or private channel names in tracked files.

## Waves

| Wave | Units | Exit criteria |
| --- | --- | --- |
| W0 | `jobd-proto`, `win-ffi` | frozen enum/params, framing tests, FFI probes recorded |
| W1 | `win-broker` | atomic `JOB_LIST`, broker handoff, ConPTY/overlapped pipe, log quota |
| W1 | `win-probes` | class-8 I/O delta, handle count, listening ports, WCT cycle, echo-input, template novelty |
| W1 | `dsh-win-jobd` | SQLite registry + fencing CAS + reconcile + hardened pipe server + 3-stage shutdown |
| W1 | `packages/dsh-win-jobd` | `JobRegistry` subclass over the pipe + upstream issue draft |
| W2 | hardening + P1-B | 8 live gates on Win11 real processes, broker in serve, winsqlite3 System32 pin |
| W4 | supervision | check-in timers + model wake, startup grace, output-only progress + contract, WCT rotation, optional probes, G11 |
| W5 | hardening | event retention + projection, WCT backend seam, gate G12, host tool-plugin proof, check-in ergonomics |

## Acceptance gates (G1-G12, real Win11 processes)

1. `G1_50_CONCURRENT_EOF_BROKER` — 50 parallel short `git status` + 2 long jobs, 50/50 exit 0, no EOF hang, helper broker alive.
2. `G2_CRASH_RECONCILE_STOP` — kill the client, reattach, `reconcile` matches `process_seq`, `stop_job` reaches `ActiveProcesses == 0`.
3. `G3_OUTPUT_QUOTA_BOMB` — tight log cap, flood, log on disk `<= cap + slack`, job stops itself.
4. `G4_TREE_IMMEDIATE_RMDIR` — 3-level tree holding cwd; right after `stop_job` returns `cancelled`, `remove_dir_all` succeeds.
5. `G5_CONPTY_LIVE_RPC` — live ConPTY output over RPC; `0x03` stop settles `cancelled`.
6. `G6_QUIET_CPU_AUTO_RENEW` — silent CPU worker keeps renewing and completes; never killed.
7. `G7_STALL_WATCHDOG_FENCING_CAS` — stall verdict stale-token CAS (`-32009`) and terminate path.
8. `G8_LIVELOCK_AND_PUSH_MONITOR` — Drain3 livelock escalation plus millisecond `monitor_job` wakeup.
9. `G9_EXIT_CODE_CUSTODY` — 2x60 immediate exits all report exit 0 from the handed handle.
10. `G10_EVENT_STREAM_INTEGRITY` — exact-once paging, replay identical, offline window replayed once.
11. `G11_SUPERVISION_TIMERS` — check-in timers, `set_checkin` CAS, probes, grace, spin vs hint, contract file.
12. `G12_WCT_ROTATION_CYCLE` — WCT rotation across batches, later-batch deadlock escalated exactly once, strict stop-settled `cancelled`.
## Status (wave 1 landed)

| Unit | Files | Tests |
| --- | --- | --- |
| `jobd-proto` (frozen contract) | 6 | 9 |
| `win-ffi` (raw-dylib bindings + 2 probes) | 22 | 46 |
| `win-broker` (atomic spawn, broker, log sink) | 14 | 48 |
| `win-probes` (class-8, ports, WCT, novelty) | 6 | 12 |
| `dsh-win-jobd` (registry, pipe server, stop) | 21 | 58 |
| `packages/dsh-win-jobd` (Node) | 20 | 90 (node --test) |

P0 gates on Windows `10.0.26300.10251`, real processes:

| Gate | Result | Observed |
| --- | --- | --- |
| G1 50 concurrent + 2 long | PASS 6.2 s | 52/52 accepted, 50/50 exit 0, `max_read_ms=42`, long jobs stoppable |
| G2 crash reconcile + stop | PASS 2.5 s | reattach, `process_seq_matched=true`, verdict `alive`, `active_processes_after == 0` |
| G3 output quota bomb | PASS 29.6 s | 16 MiB cap hit exactly (`peak == final == 16777216`), self-settled `cancelled` on quota |
| G4 tree immediate rmdir | PASS 0.46 s | 3-level tree, `stop_ms=69`, `rm` 2 ms after `stop_job` returned cancelled |

179 Rust tests plus 90 Node tests pass on the same tree (`cargo test --workspace --offline`).

## ConPTY (fixed, proven)

A child used to exit `0xC0000142` with an empty output pipe. Two shape errors were responsible and
both are now covered by `crates/win-broker/tests/conpty_live.rs`:

1. `PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE` takes the `HPCON` **by value** (`lpValue = hPC`, `cbSize = 8`).
   Handing over `&hpc` is what produced `STATUS_DLL_INIT_FAILED`, even with no Job and no other
   attribute.
2. The child needs `STARTF_USESTDHANDLES` with three null handles, or it runs with dead standard
   handles: shell detected (exit 0) but `echo` never reached the console, while `echo x > CONOUT$`
   did render — the console was attached, the std handles were not.

Evidence: `conpty_live` proves console output (`CONPTY_LIVE_READY`) and a `0x03` stop that empties
the Job. Inheritance stays off, and the pseudo console is not combined with `PARENT_PROCESS` or
`HANDLE_LIST`.

## Stop path

- Pipe jobs now share the sidecar console instead of asking for `CREATE_NO_WINDOW`; the polite
  `CTRL_BREAK` reaches the child, which is why `stop_ms` fell from ~6.2 s to 69 ms.
- `wait_for_empty` stops spending the budget once `ActiveProcesses` stops moving, so a tree that
  ignores the signal is swept after ~500 ms instead of blocking the full grace period.
- Terminate runs under the launch fence (`win-broker::fence`): spawns hold the gate shared across
  `CreateProcessW` + `JOB_LIST`, terminates hold it exclusive and wait for the member process
  handles to signal before `TerminateJobObject`.

## Wave-2 surfaces (landed)

| Surface | Contract |
| --- | --- |
| `winsqlite3` | resolved with `LoadLibraryExW(LOAD_LIBRARY_SEARCH_SYSTEM32)` + `GetProcAddress` vtable; measured module `C:\Windows\System32\winsqlite3.dll`, `3.53.4` |
| Pipe spawn | through a live broker worker (`PARENT_PROCESS` + serialised `DuplicateHandle` + `HANDLE_LIST` + `JOB_LIST`); ConPTY stays direct |
| Identity | `(pid, process_seq, creation_time)` verified before any signal or tree sweep |
| Lease | `--lease-ms` (default 15000) renewed on real progress; `--probe-interval-ms` (default 3000) |
| Watchdog | `working -> suspected_stall -> input_required`; verdicts applied by CAS on `fencing_token`, stale `-32009`; `TERMINATE_AND_POSTMORTEM` persists `failure_class=watchdog_terminated` |
| Monitor | `monitor_job` wakes on a condvar push: measured 0.90-1.04 ms, G8 watches it beat a competing reader |
| Adapter | `monitor()`, `writeStdin()`, `applyWatchdogVerdict()`, `watchdogReviewer`; spawns with `windowsHide`, never `detached` |

## Twelve gates on the release binary

`node tools/run-gates.mjs --exe target/release/dsh-win-jobd.exe` on Windows `10.0.26300.10251`:

| Gate | Result | Observed |
| --- | --- | --- |
| G1_50_CONCURRENT_EOF_BROKER | PASS 20.4 s | 52 accepted, 50/50 exit 0, server handle delta 1, broker pid live |
| G2_CRASH_RECONCILE_STOP | PASS 2.7 s | reattach, `process_seq_matched=true`, `active_after=0` |
| G3_OUTPUT_QUOTA_BOMB | PASS 39.5 s | peak == final == `16777216` |
| G4_TREE_IMMEDIATE_RMDIR | PASS 1.7 s | `stop_ms=1270`, `rm_ms=2` |
| G5_CONPTY_LIVE_RPC | PASS 1.5 s | JSON-RPC conpty output, `0x03` stop, `stop_ms=1272` |
| G6_QUIET_CPU_AUTO_RENEW | PASS 1.9 s | `max_token=5`, `working>suspected_stall>working>suspected_stall>completed` |
| G7_STALL_WATCHDOG_FENCING_CAS | PASS 2.9 s | stale verdict `-32009`, valid terminate sets `watchdog_terminated` |
| G8_LIVELOCK_AND_PUSH_MONITOR | PASS 3.9 s | Drain3 livelock escalated, monitor wake 0 ms |
| G9_EXIT_CODE_CUSTODY | PASS 12.7 s | 2x60 immediate exits, 120/120 exit 0 from the handed handle |
| G10_EVENT_STREAM_INTEGRITY | PASS 11.1 s | 49 events paged (limit 2), replay identical, offline window replayed once |
| G11_SUPERVISION_TIMERS | PASS 20.4 s | 32/32 checks: timers, set_checkin CAS, probes, grace, suspected_spin vs hint, file contract |
| G12_WCT_ROTATION_CYCLE | PASS 5.3 s | 13/13 checks: rotation batches, later-batch deadlock escalated exactly once, strict stop-settled cancelled |

Test totals on this tree: 338 Rust in 43 test targets (`RUST_TEST_THREADS=2`, see `.cargo/config.toml`), 164 Node.

Wave 3 (complete): exit-code race (`docs/FINDING_EXIT_CODE_OBSERVABILITY.md`, gate G9), bounded broker
round trip (`docs/BROKER_TIMEOUT.md`), WCT thread walk (`docs/WCT_WALK.md`), job nesting
(`docs/JOB_NESTING.md`), event stream verification + G10 (`docs/EVENT_STREAM.md`).

Wave 4 (complete, contract in `docs/WAVE4_SUPERVISION.md`): check-in timers + model wake, startup grace,
output-only progress + contract, WCT rotation, optional probes, G11, host-context wake verification.

Wave 5 (complete, contract in `docs/WAVE5_HARDENING.md`):

- Event log retention: `--event-retention-max` (default 50,000, `0` = unlimited) prunes oldest rows in the
  append transaction and at open without renumbering `seq`; `attach_events` adds `earliest_seq`,
  `latest_seq`, `truncated`; the adapter warns once on a retention gap and resumes from the retained tail.
- Projection and pump fixes: `settled` and `reconciled` events project `payload.state`/`exit_code`/
  `failure_class` (legacy fallbacks kept); `reconciled` payloads gained those keys; the pump keeps relaying
  events while any controller/subscriber is attached even with zero live jobs.
- WCT behind the Backend seam: `Backend::walk_wct` with a default skipped result; `WindowsBackend` maps
  `win_probes::wct_tree_walk`; the probe loop worker no longer calls `win_probes` directly.
- Gate G12 + two daemon races it exposed and fixed: stops now call `claim_stop` before signalling (a
  stop-settled row is `cancelled` without a racing `failed(exit_code: CONTROL_C)`), and every non-lease
  escalation pins `lease_expires_at_ms = now` while liveness renewals cannot downgrade a probe-escalated
  `suspected_stall` row (no `lease_restored` bounce or duplicate `wct_is_cycle`).
- Host-context tool proof: `tools/host-context/verify-tools.mjs` mounts `dsh-win-jobd/tool` on the real
  installed `ctx.tools`; tools appear in `GenerateOptions.tools`, execute through the real tool runtime
  into `set_checkin`/`query_health`, and stay inert under the local jobs provider.
- Check-in ergonomics: notice texts and tool/parameter descriptions name the job, state, timers, health
  highlights and concrete next actions; the package README documents a recommended profile policy while
  adapter defaults stay off. `schedule` delegation evaluated and deferred (`dsh-schedule` is durable user
  reminders, minimum 60 s; live TUI mounts no schedule).
- Broker job-free decision: `broker_is_job_free()` stays a library self-check; the helper broker inherits
  the daemon's Job and `tests/job_nesting.rs` pins that inheritance.

Integration totals after wave 5: 338 Rust tests, 164 Node tests, 12/12 gates, host-context wake 4/4 and
 tools 4/4, privacy 0 hits across 159 files. Remaining candidates are in `docs/HANDOVER.md` §10.

## Known limitations (measured, not assumed)

- The WCT walk samples at most 8 threads per walk (`MAX_WCT_THREADS`) and rotates across rounds on a
  background worker; a cycle is found once rotation reaches it, not necessarily in the first window.
  `health.wct_note` reports `x/y` coverage; `query_health` returns the last completed walk (`docs/WCT_WALK.md`).
- Output-only progress cannot separate a CPU-heavy compute job from a spin: without a `progress_contract`
  it only gets one `no_output_hint` (no escalation, lease keeps renewing); with a contract the declared
  files/log patterns decide. `SILENT_RENEW_LIMIT = 4` and `BUSY_NO_OUTPUT_LIMIT = 4` windows are defaults,
  not contract constants.
- Startup grace (default 5 min) is observe-only; at expiry a job with zero output progress gets one
  `startup_no_progress` and stops being auto-renewed until output progress returns.
- Check-in delivery is adapter-owned (the live TUI composition mounts no host `schedule` service; the
  installed `dsh-schedule` is durable user reminders, minimum 60 s): the daemon owns durable timers and the
  adapter wakes the owner via `ctx.agents`; a notice for a missing agent is logged and dropped, and the
  `dsh-win-jobd/tool` plugin needs the host to resolve `@deepseek-ai/dsh-tools` and a jobs provider exposing
  `watch()`/`health()` (verified on the real host tool runtime, inert under the local provider).
- G1's handle delta sits at or below the contract limit of 8 with little margin; a new per-job handle
  can push it over.
- `job_events` retention is count-based (`--event-retention-max`, default 50,000, `0` = unlimited):
  pruned events are unrecoverable, and a client behind `earliest_seq` gets a `truncated` page and resumes
  from the retained tail (`docs/EVENT_STREAM.md`). While a controller or subscriber is attached the
  adapter polls `attach_events` at `pollMs` even with zero local jobs. Producer-side progress contracts
  still wait on an upstream `JobSpec` field (model-declared `job_watch` or the adapter hook today).
- `cargo test --workspace` needs a bounded harness (`RUST_TEST_THREADS=2` is pinned in
  `.cargo/config.toml`): concurrent real-process tests otherwise steal each other's console events
  and one of them hangs past 60 s.
- The broker control round trip is bounded at 5 s for write and read; a helper that drips bytes without
  a newline can still stretch the wait. The daemon-level wedge test uses `NtSuspendProcess` (test code
  only, `docs/BROKER_TIMEOUT.md`).
- Running the daemon inside an outer Job is reported (`job_nesting`, policy `warn_continue`) but not
  prevented: the outer job's limits and kill-on-close still cover the daemon, the broker and every child
  (`docs/JOB_NESTING.md`).
- `cargo build --release` also builds the test fixtures `broker-sleeper`, `broker-wedged`, `wct-child`
  and `ffi-sleeper`.
