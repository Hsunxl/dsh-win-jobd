# Handover — dsh-win-jobd

Compressed but complete context for whoever picks this up next. Facts here were verified on this
checkout; anything not verified is marked UNVERIFIED.

## 1. What this is

A per-user Windows daemon plus a thin Cordis `ctx.jobs` adapter that owns process trees **outside**
the agent host. It exists for one sentence from upstream Discussion #9515:

> "Ending the hang does not make the child go away… still needs reaping."

Three neighbouring plugins already cover their own seams: `@argszero/cordis-plugin-tool-deadline-guard`
(declares the hang over), `dsh-agent-processes` (process/port vault, #8718), `dsh-recovery` (boot
gate + in-process watchdog, #5555). None of them takes custody of the child, survives a host+runner
double death, or proves quiescence. That is the gap this repo fills.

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
cargo test --workspace --offline          # 250 tests, ~40 s
cargo build --release --offline           # target/release/dsh-win-jobd.exe
node tools/run-gates.mjs --exe target/release/dsh-win-jobd.exe   # G1..G9, ~60 s
cd packages/dsh-win-jobd; node --test     # 104 tests
cd ../..; node scripts/privacy-audit.mjs  # must print 0 hits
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
- HEAD `7705f90`; remote `main` identical; working tree clean.
- Rust 251 passed / 0 failed; adapter 104 pass / 0 fail.
- Release binary 1,201,664 B; G1–G9 9 pass / 0 fail on that binary.
- Privacy: 0 hits in the tree (126 files), 0 hits in full history, 0 tracked build artefacts.
- Wave history: `dd32600..39291d2` wave 1, `2ddc576..8930277` wave 2, `f4c07dc` rename + redlines +
  #9515 RFC, `eb95c0d` clean-build note, `cbbf8e0` `WinJobdRegistry` rename, `6d98c71` handover,
  `7b4ad73` exit-code finding, `29548b9` exit-code handoff fix + gate G9, `7705f90` bounded broker
  round trip (5 s deadline + helper replacement).

## 7. Operations cheat-sheet

```yaml
binary:   dsh-win-jobd.exe   (--serve | --broker-worker | --version)
pipe:     \\.\pipe\dsh-win-jobd-v1-<owner_hash>-<profile_hash8>   (override: DSH_JOBD_PIPE)
state:    %LOCALAPPDATA%\dsh-win-jobd\<profile_hash8>\  (jobd.lock.json, registry.db, postmortems/)
boot:     dsh-win-jobd: sqlite=<ver> (<module>) probe_ms=<n> lease_ms=<n> state_dir=<...> pipe=<...>
flags:    --probe-interval-ms (default 3000, min 50) | --lease-ms (default 15000, min 100)
calls:    hello, start_job, read_output, query_health, renew_lease, stop_job, list_jobs, remove_job,
          reconcile, attach_events, diagnose_lock, write_stdin, apply_watchdog_verdict, monitor_job
states:   starting, working, input_required, suspected_stall, cancelled, completed, failed,
          quarantined, starting_failed
verdicts: RENEW_LEASE | ESCALATE_INPUT_REQUIRED | NUDGE_FOREGROUND | TERMINATE_AND_POSTMORTEM
errors:   -32009 ERR_STALE_FENCING_TOKEN (data: {current_fencing_token, state}) is the one that matters
events:   input_required | watchdog_escalation | foreground_nudge | auto_renewed | lease_expired
```

## 8. Known limitations (measured, not assumed)

- WCT never reports a cycle end to end: no thread id reaches the runtime, so `health.wct_is_cycle` is
  always `false` (`health.wct_note` says so). Rule + CAS path are unit-tested only.
- `SILENT_RENEW_LIMIT = 4` windows is a reasoned default, not a contract constant.
- `attach_events` is a replay tail; live push delivery of non-monitor events is not independently
  tested outside the gates.
- Broker request/response reads are bounded at 5 s (`REPLY_BUDGET_MS`): a helper that misses the
  deadline is terminated and `with_broker` starts a fresh one on the next spawn. Unit-tested against a
  silent pipe peer (`a_silent_peer_times_out_and_a_late_line_still_arrives`); no test yet wedges a real
  helper end to end.
- **Fixed** in wave 3: a fast child used to lose its exit code (job settled `failed` with
  `exit_code: null` although the child exited 0). The spawn reply now hands the caller a duplicated
  process handle, so the code stays readable; `docs/FINDING_EXIT_CODE_OBSERVABILITY.md` records the
  failure mode, the fix and the evidence (180/180 immediate-exit jobs, 2x50/50 concurrent ones). Gate
  G9 keeps it fixed: 120 immediate exits must all report exit 0, and the gate fails 0/120 the moment
  the handoff is disabled, because it launches the daemon with `DSH_JOBD_TEST_OPEN_DELAY_MS=120` so
  the pid fallback always runs too late.
- `broker_is_job_free()` is a self-check, not a guard: if the daemon itself runs inside a Job, the
  broker joins it and a child would sit in two jobs.
- Every number above is from Windows 11 `10.0.26300.10251`, `x86_64-pc-windows-gnu`, release profile.

## 9. Open decisions for the owner

1. **Publish the RFC upstream?** `docs/UPSTREAM_DISCUSSION_9515_RFC.md` is reply-ready. Upstream has no
   issues/PRs; the channel is Discussion #9515. Nothing has been posted. Posting is public and
   irreversible, so it stays with the owner.
2. **Wave 3 scope**, if any: the four items below are the honest backlog, in value order.

## 10. Backlog (wave 3 candidates)

1. WCT thread-id plumbing: sample `GetThreadId` for the tree (or let `win-probes` walk threads) so
   `wct_is_cycle` can actually become true; today the whole rule is dead weight at runtime.
2. Job-nesting guard: refuse to serve (or warn loudly) when the daemon itself is inside a Job, and
   document the two-job consequence.
3. Live push-event test: assert `input_required` / `watchdog_escalation` arrive as pushes rather than
   only in the replay tail.

## 11. Where the rationale lives

- `README.md` — positioning, Cordis install recipe, measured table.
- `docs/ARCHITECTURE.md`, `docs/CONTRACT_V1.md`, `docs/INTERFACES.md` — design, wire/DB contract, seams.
- `docs/GATES.md` — what each gate proves and how it can fail.
- `docs/PROBES.md` — recorded toolchain/kernel probes (raw-dylib, class 92, ConPTY shape).
- `docs/WAVE2_CONTRACT.md` — the frozen unit split used for the parallel wave.
- `docs/UPSTREAM_*` — the upstream issue and the #9515 RFC.
