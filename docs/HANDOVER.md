# Handover — dsh-win-jobd

Compressed but complete context for whoever picks this up next. Facts here were verified on this
checkout; anything not verified is marked UNVERIFIED.

## 1. What this is

A per-user Windows daemon plus a thin Cordis `ctx.jobs` adapter that owns process trees **outside**
the agent host. It exists for one sentence from upstream Discussion #9515:

> "Ending the hang does not make the child go away… still needs reaping."

The closest community plugins cover their own seams: `bgjobs` (Task Scheduler-hosted commands
that survive DSH exit; no Job handle or proof), `dsh-service-console` (WMI-started services outside
the host Job), `@argszero/cordis-plugin-tool-deadline-guard` (declares the hang over),
`dsh-agent-processes` (process/port vault, #8718), and `dsh-recovery` (boot gate + in-process
watchdog, #5555). None of them takes custody of the child, survives a host+runner double death and
proves the tree empty, or implements the `ctx.jobs` backend. That is the gap this repo fills.

## 2. Non-negotiable constraints

- Windows 10/11 x64, `x86_64-pc-windows-gnu`; no MSVC, no WinSDK `.lib`, no C compiler.
  `.cargo/config.toml` pins `-C link-self-contained=yes`.
- Win32 through `#[link(kind = "raw-dylib")]`. SQLite through `winsqlite3.dll`, resolved at run time
  with `LoadLibraryExW(..., LOAD_LIBRARY_SEARCH_SYSTEM32)` + `GetProcAddress` into a `OnceLock`
  vtable, and proved to be `%SystemRoot%\System32\winsqlite3.dll`.
- No dependency on any agent-host source tree. The adapter is a separate zero-dependency ESM package.
- Privacy: no user paths, private agent/channel names, tokens, or vendor-internal identifiers in any
  tracked file **or in git history**. Commit identity stays neutral (`jobd-dev <dev@example.invalid>`,
  `core.hooksPath=/dev/null`).
- Never kill a job because stdout went quiet (R8). Quiet is renewed or escalated; termination needs a
  fresh `fencing_token` verdict or an explicit stop.

## 3. Invariants the code is built around

| Invariant | Where | Why |
| --- | --- | --- |
| Atomic Job membership | `PROC_THREAD_ATTRIBUTE_JOB_LIST` (0x0002000D) inside `CreateProcessW` (`crates/win-ffi/src/process.rs`) | `CREATE_SUSPENDED -> assign -> resume` leaves an unowned suspended target if the runner dies mid-window |
| Pipe children born in a broker | `crates/win-broker/src/broker.rs` + `crates/dsh-win-jobd/src/backend_win.rs` | `PARENT_PROCESS` + serialised `DuplicateHandle(inherit=TRUE)` + `HANDLE_LIST` removes the multithreaded inherit-flag race that keeps sibling pipe ends open and hangs EOF |
| Launch/terminate fence | `crates/win-broker/src/fence.rs` (`LAUNCH_GATE`) | a spawn must not straddle `TerminateJobObject` |
| Terminate proof | member pids from `JobObjectBasicProcessIdList`, opened `PROCESS_SYNCHRONIZE`, waited | `ActiveProcesses == 0` arrives before member `EPROCESS` rundown; IOCP is a hint, handles are proof |
| Identity triple | `(pid, process_seq, creation_time)` verified before any signal/sweep | class 92 still answers `STATUS_SUCCESS` on a post-exit open handle, and pids are reused |
| Exit-code custody | the spawn reply carries a process handle the helper duplicated into the caller | the helper drops its own handle when the reply is written, so a fast child would otherwise take the process object (and its exit code) with it |
| Bounded control round trip | write and read of one broker request share a single 5 s budget (`REPLY_BUDGET_MS`); a helper that misses it is terminated | the control pipe is a zero-buffer synchronous pipe, so a helper that stops reading blocks the *write*, not just the read |
| WCT walk | Toolhelp thread enumeration, at most `MAX_WCT_THREADS = 8` threads per window, one `WCT_GATE` per batch, only when `silent >= 1` | `GetThreadWaitChain` is not concurrency-safe on this build and one call costs ~16 ms |
| Job nesting | the daemon detects at startup whether it runs inside an outer Job: banner carries `job_nesting`, stderr gets one JSON warning, policy `warn_continue` | refusing would break every real-process test on this host, which itself runs in a Job, and the frozen exit-code table has no code for it |
| Durable custody | SQLite WAL registry, `fencing_token`, lease rows (`crates/dsh-win-jobd/src/registry.rs`) | reconcile after a crash needs state that outlives the host |
| Quota | 16 MiB log cap enforced while draining | a flooding job must not eat the disk |
| ConPTY shape | `HPCON` passed **by value** (`cbSize=8`), `STARTF_USESTDHANDLES` with three NULL handles, no `CREATE_NEW_PROCESS_GROUP`/`CREATE_NO_WINDOW` | `&hpc` gives `0xC0000142`; missing null std handles gives a live shell writing to dead handles |
| Console sharing | pipe jobs share the sidecar console (no `CREATE_NO_WINDOW`) | a private console swallows `CTRL_BREAK`, making the polite stop a 5 s no-op |
| Launch/stop latency | `wait_for_empty` escalates when `ActiveProcesses` stops shrinking | a tree that ignores the signal must not burn the whole grace budget |

## 4. Repo map

```
crates/jobd-proto     frozen wire contract (methods, states, error codes, frame codec)
crates/win-ffi        raw-dylib bindings: jobs, pipes, IOCP, ConPTY, WCT, ntdll, snapshot, sqlite
crates/win-broker     atomic spawn, helper broker client/worker, log sink, redline audit, launch fence
crates/win-probes     class-8 CPU/IO sampling, ports, WCT, Drain3-style novelty
crates/dsh-win-jobd   daemon: args, session, registry, probe loop, watchdog, hub, pipe server, stop
packages/dsh-win-jobd Cordis adapter (WinJobdRegistry extends JobRegistry), client, monitor, watchdog hook
docs/                 ARCHITECTURE, CONTRACT_V1, INTERFACES, GATES, PROBES, JOBD_CLI, REVIEW_CHECKLIST,
                      WAVE2_CONTRACT, DEEP_RESEARCH_WIN11_FFI_INVARIANTS, UPSTREAM_*
scripts/              privacy-audit.mjs, check-upstream-redlines.mjs
tools/                run-gates.mjs, gate-client.mjs (G1..G8), mock-sidecar.mjs
```

## 5. Build, test, verify

```powershell
cd D:/A_Whats_DSH/dsh-win-jobd
cargo test --workspace --offline          # 338 tests across 43 targets, ~95 s
cargo build --release --offline           # target/release/dsh-win-jobd.exe (+ fixtures)
node tools/run-gates.mjs --exe target/release/dsh-win-jobd.exe   # G1..G12, ~120 s
cd packages/dsh-win-jobd; node --test     # 164 tests
cd ../..; node tools/host-context/verify-wake.mjs   # real host wake proof, 4/4 checks
node tools/host-context/verify-tools.mjs            # real tool registry proof, 4/4 checks
node tools/host-context/check-route.mjs             # live TUI composition route evidence
node scripts/privacy-audit.mjs            # must print 0 hits
node scripts/check-upstream-redlines.mjs  # stop-work redlines vs the local upstream tree
```

Two traps worth remembering:

- **`cargo clean` after moving/renaming the checkout.** cargo bakes `CARGO_BIN_EXE_*` absolute paths
  into test executables; a `target/` carried over from another path fails 18 real-process tests with
  `Win32Error(3) ERROR_PATH_NOT_FOUND`.
- **Do not run the suite at full harness parallelism.** Concurrent real-process tests steal each
  other's console control events and one hangs >60 s; `.cargo/config.toml` pins
  `RUST_TEST_THREADS=2`, and even then a cold run is the slow one.

## 6. State at handover (verified)

- Repo: `https://github.com/Hsunxl/dsh-win-jobd` (public, `main`), local `D:/A_Whats_DSH/dsh-win-jobd`.
- HEAD `571b41b` wave 5; the handover refresh this section lives in is the docs-only commit right after
  it; remote `main` identical; working tree clean.
- Rust 338 passed / 0 failed (43 test targets); adapter 164 pass / 0 fail.
- Release binary 1,369,088 B; G1–G12 12 pass / 0 fail on that binary; host-context `verify-wake.mjs`
  4/4, `verify-tools.mjs` 4/4, `check-route.mjs` PASS.
- Privacy: 0 hits in the tree (159 files), 0 tracked build artefacts; upstream redlines CLEAR.
- Wave history: `dd32600..39291d2` wave 1, `2ddc576..8930277` wave 2, `f4c07dc` rename + redlines +
  #9515 RFC, `eb95c0d` clean-build note, `cbbf8e0` `WinJobdRegistry` rename, `6d98c71` handover,
  `7b4ad73` exit-code finding, `29548b9` exit-code handoff fix + gate G9, `7705f90` bounded broker
  round trip, `c3f59d8` handover refresh, `28b8da0` wave 3 (WCT walk, job nesting, event stream + G10,
  bounded broker write path), `b0e61a5` wave 4 contract, `d542944` wave 4 (supervision timers, startup
  grace, output-only progress + contract, WCT rotation, optional probes, G11, host-context verification),
  `2b0c602` wave 5 contract, `571b41b` wave 5 (event retention, projection/pump fixes, WCT Backend seam,
  gate G12 + two daemon race fixes, host tool-plugin proof, check-in ergonomics, broker job-free decision).

## 7. Operations cheat-sheet

```yaml
binary:   dsh-win-jobd.exe   (--serve | --broker-worker | --version)
pipe:     \\.\pipe\dsh-win-jobd-v1-<owner_hash>-<profile_hash8>   (override: DSH_JOBD_PIPE)
state:    %LOCALAPPDATA%\dsh-win-jobd\<profile_hash8>\  (jobd.lock.json, registry.db, postmortems/)
banner:   {pipe, token?, lock, pid, proto_version, job_nesting:{in_job:bool|null, policy:"warn_continue"},
           startup_grace_ms, sample_memory, event_retention_max}
boot:     dsh-win-jobd: sqlite=<ver> (<module>) probe_ms=<n> lease_ms=<n> startup_grace_ms=<n>
          probe_memory=<bool> event_retention_max=<n> state_dir=<...> pipe=<...>
stderr:   boot fingerprint, plus one JSON warning line when the daemon is nested in an outer Job
flags:    --probe-interval-ms (default 3000, min 50) | --lease-ms (default 15000, min 100)
          --startup-grace-ms (default 300000, 0 disables) | --probe-memory (default off)
          --event-retention-max (default 50000, 0 = unlimited; prunes oldest job_events rows by seq)
calls:    hello, start_job, read_output, query_health, renew_lease, stop_job, list_jobs, remove_job,
          reconcile, attach_events, diagnose_lock, write_stdin, apply_watchdog_verdict, monitor_job,
          set_checkin
states:   spawning, working, suspected_stall, input_required, stopping, completed, failed, cancelled, uncertain
verdicts: RENEW_LEASE | ESCALATE_INPUT_REQUIRED | NUDGE_FOREGROUND | TERMINATE_AND_POSTMORTEM
errors:   -32009 ERR_STALE_FENCING_TOKEN (data: {current_fencing_token, state}) is the one that matters;
          -32004 ERR_INVALID_STATE for set_checkin on a terminal job
renewals: auto_renewed reasons: startup_grace | liveness_busy_no_output | liveness_heartbeat | (plain progress)
          every probe escalation pins lease_expires_at_ms=now; a probe-escalated suspected_stall row ignores
          liveness renewals (Quiet) until output progress, renew_lease or a verdict; stop calls claim_stop
          before signalling so settled payload state is cancelled/exit_code null (no failed(exit_code))
events:   input_required | watchdog_escalation (reasons incl. suspected_spin, wct_is_cycle) | foreground_nudge |
          auto_renewed | lease_expired | lease_restored | checkin_due | checkin_deadline | startup_no_progress |
          no_output_hint | settled | reconciled (payload gains state/exit_code/failure_class) | removed
attach_events: result adds earliest_seq?/latest_seq?/truncated; truncated=true iff since_seq+1 < earliest_seq
health:   probe window keys + output_progress, resource_activity, busy_no_output_windows, grace_active,
          grace_expires_at_ms, has_progress_contract, contract_satisfied, wct_scanned_threads,
          wct_total_threads, wct_cursor, wct_note; query_health adds checkin{...} and, only on request,
          probes {memory, files}
```

## 8. Known limitations (measured, not assumed)

- The WCT walk is a bounded sample per walk (8 threads, `MAX_WCT_THREADS`) rotating over rounds on a
  background worker; a cycle is found once rotation reaches it, not necessarily in the first window.
  `health.wct_note` states the `x/y` coverage (`docs/WCT_WALK.md`); `WCT_OUT_OF_PROC_FLAG` lets a chain
  cross the job boundary; `query_health` reports the last completed walk, not a live one. Gate G12 covers
  rotation across batches and exactly-once `wct_is_cycle` escalation on a real deadlock.
- Output-only progress cannot separate a CPU-heavy compute job from a spin: without a `progress_contract`
  it only emits one `no_output_hint` and keeps liveness-renewing; with a contract the declared files/log
  patterns decide. `SILENT_RENEW_LIMIT = 4` and `BUSY_NO_OUTPUT_LIMIT = 4` windows are defaults.
- Startup grace (default 5 min) is observe-only; at expiry a job with zero output progress gets one
  `startup_no_progress` and stops being auto-renewed until output progress returns.
- Check-in delivery is adapter-owned because the live TUI composition mounts no host `schedule` service,
  and `dsh-schedule` is durable user reminders (minimum 60 s interval), not a sub-minute timer: the daemon
  owns durable timers and the adapter wakes the owner via `ctx.agents` (`followup`/`inject`). A notice for
  a missing agent is logged and dropped. The `dsh-win-jobd/tool` plugin needs host resolution of
  `@deepseek-ai/dsh-tools` and a jobs provider with `watch()`/`health()`; `verify-tools.mjs` (4/4) mounts
  it on the real installed tool runtime (tools appear in `GenerateOptions.tools`, execute through the real
  tool path into `set_checkin`/`query_health`, inert under `dsh-jobs-local`); a full interactive TUI
  profile mount is still a smoke-test candidate.
- `job_events` retention is count-based (`--event-retention-max`, default 50,000, `0` = unlimited; pruned
  on append and at open, `seq` never renumbered). Pruned events are unrecoverable: `attach_events` adds
  `earliest_seq`/`latest_seq`/`truncated`, and the adapter logs one warning and resumes from the retained
  tail. While a controller or seam subscriber is attached the adapter polls `attach_events` at `pollMs`
  even with zero local jobs (it stops when neither is attached) (`docs/EVENT_STREAM.md`).
- Producer-side progress contracts are still model-declared (`job_watch`) or adapter-hook declared
  (`progressContractFor`): upstream `JobSpec` has no contract field, so a producer tool cannot pass one
  yet (deferred to the upstream discussion).
- The broker control round trip is bounded at 5 s for write *and* read, but a helper that keeps dripping
  bytes without a newline can still stretch the wait; connection setup has a 10 s bound of its own
  (`docs/BROKER_TIMEOUT.md`). The daemon-level wedge test freezes the helper with `NtSuspendProcess`,
  an undocumented export used only by tests.
- Running the daemon inside an outer Job is detected and reported (`job_nesting` in the banner, one
  stderr JSON warning, policy `warn_continue`, `docs/JOB_NESTING.md`); the outer job's kill-on-close and
  limits still apply to the daemon, the broker and every child, and an outer kill leaves rows for the
  next startup's `reconcile`.
- **Fixed** in wave 3: a fast child used to lose its exit code (see above, `docs/FINDING_EXIT_CODE_OBSERVABILITY.md`);
  `process_ids()` read the class-3 pid list with a 4-byte stride on x64, which returned a spurious `0`
  pid for every second entry and dropped the tail (`crates/win-ffi/src/job.rs`, tested); the adapter's
  `_applyEvent` ignored `RegistryEvent.fencing_token`, so a healthy job could be marked `failed` locally
  after an `auto_renewed` event and then leaked in the daemon (`docs/EVENT_STREAM.md`).
- **Fixed** in wave 5: `stop.rs` now calls `claim_stop` before any signal and returns the row's real
  state if settlement was already claimed, so a stopped job settles `cancelled` with no exit code instead
  of racing the log monitor into `failed(exit_code: -1073741510)`; probe escalations pin the lease
  deadline to `now` and liveness renewals cannot downgrade a probe-escalated `suspected_stall` row, so
  `wct_is_cycle`/`drain3_livelock` fire once with no `lease_restored` bounce; `settled`/`reconciled`
  events project payload `state`/`exit_code`/`failure_class`; the WCT walk goes through
  `Backend::walk_wct`; `broker_is_job_free()` stays a self-check with helper-broker Job inheritance pinned
  by `tests/job_nesting.rs` (`docs/WAVE5_HARDENING.md`).
- `cargo build --release` also builds the fixtures `broker-sleeper`, `broker-wedged`, `wct-child` and
  `ffi-sleeper`; they are not part of the daemon contract.
- Every number above is from Windows 11 `10.0.26300.10251`, `x86_64-pc-windows-gnu`, release profile.

## 9. Open decisions for the owner

1. **Publish the RFC upstream?** `docs/UPSTREAM_DISCUSSION_9515_RFC.md` is reply-ready. Upstream has no
   issues/PRs; the channel is Discussion #9515. Nothing has been posted. **Owner decision (wave 5): finish
   wave 5 first; publish the RFC only after the solution matures.** Posting is public and irreversible,
   so it stays with the owner.
2. **Wave 6 scope**, if any: the remaining candidates are in §10. Wave 5 (hardening, contract
   `docs/WAVE5_HARDENING.md`) shipped: event retention + projection/pump fixes, WCT Backend seam, gate
   G12 + two daemon race fixes, host tool-plugin proof, check-in ergonomics and `broker_is_job_free`
   decision.

## 10. Backlog (wave 6 candidates)

1. Producer-side progress contract: upstream `tool-bash`/`tool-terminal`/`tool-workflow` do not pass a
   contract in `JobSpec`; today the model declares one via `job_watch` or the adapter hook
   `progressContractFor`. The upstream ask is discussion material for the deferred RFC.
2. Optional `schedule` delegation: only worth revisiting if a host composition exposes a sub-minute timer
   service. `dsh-schedule` is durable user reminders (minimum 60 s interval) and the live TUI mounts no
   `schedule` service, so daemon-owned timers + `ctx.agents` wake remain the delivery path.
3. In-profile tool plugin smoke: `verify-tools.mjs` proves the real installed tool runtime + real agent
   turn path, but the plugin has not been mounted inside a full interactive TUI profile with the package
   installed in the profile's `node_modules`.
4. `job_events` retention is count-only: consider an age-based cap, payload compaction or per-job
   retention if state-dir size matters; pruned events are unrecoverable by design.
5. Adapter pump idle cost: while a controller or subscriber is attached the pump polls `attach_events`
   at `pollMs` even with zero live jobs; revisit server push or adaptive polling if that cost matters.
6. `broker_is_job_free()` runtime call if the helper broker ever gets its own Job (today the decision is
   documented in `docs/JOB_NESTING.md` and the inheritance assumption is pinned by `tests/job_nesting.rs`).
7. WCT walk: adaptive batch size or on-demand walk; `query_health` still reports the last completed walk
   rather than walking synchronously.
8. Stop-settled assertions could be extended to further stop paths (model stop, quota self-settle) if
   future regressions are suspected; G12 already asserts the strict stop-settled payload on two paths.

## 11. Where the rationale lives

- `README.md` — positioning, Cordis install recipe, measured table.
- `docs/ARCHITECTURE.md`, `docs/CONTRACT_V1.md`, `docs/INTERFACES.md` — design, wire/DB contract, seams.
- `docs/GATES.md` — what each gate proves and how it can fail.
- `docs/PROBES.md` — recorded toolchain/kernel probes (raw-dylib, class 92, ConPTY shape, x64 pid-list layout).
- `docs/FINDING_EXIT_CODE_OBSERVABILITY.md`, `docs/WCT_WALK.md`, `docs/JOB_NESTING.md`, `docs/EVENT_STREAM.md`,
  `docs/BROKER_TIMEOUT.md` — the wave-3 findings, designs and evidence.
- `docs/WAVE4_SUPERVISION.md`, `docs/HOST_CONTEXT_VERIFICATION.md`, `tools/host-context/` — the wave-4
  contract, the real-host wake proof and its harness (`verify-wake.mjs`, `verify-tools.mjs`,
  `check-route.mjs`), including the wave-5 tool-plugin and schedule-route findings.
- `docs/WAVE5_HARDENING.md` — the wave-5 contract (event retention, projection/pump fixes, WCT backend
  seam, gate G12, tool-plugin host proof, check-in ergonomics).
- `docs/WAVE2_CONTRACT.md` — the frozen unit split used for the parallel wave.
- `docs/UPSTREAM_*` — the upstream issue and the #9515 RFC.
