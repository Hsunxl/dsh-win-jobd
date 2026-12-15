# dsh-win-jobd

**Out-of-process Windows Job custody, kernel stall attribution, and provable quiescence for DeepSeek Harness.**

`dsh-win-jobd` is a per-user Windows daemon plus a thin Cordis `ctx.jobs` adapter. It takes process-tree ownership out of the agent host so that a hung or abandoned tool call can be reaped and **proven empty** even after the host and its runner are gone.

The ecosystem already has plugins that *declare a hang over* (`@argszero/cordis-plugin-tool-deadline-guard`), keep a process/port vault (`dsh-agent-processes`), or run a boot gate (`dsh-recovery`). `dsh-win-jobd` occupies the remaining seam explicitly named in [Discussion #9515](https://github.com/deepseek-ai/deepseek-harness/discussions/9515):

> *"Ending the hang does not make the child go away… still needs reaping."*

## What it provides

| Capability | Module / mechanism |
| --- | --- |
| **Atomic Job custody** | `win-broker`: `CreateProcessW` with `PROC_THREAD_ATTRIBUTE_JOB_LIST` (`0x0002000D`), `KILL_ON_JOB_CLOSE`, no breakaway, no UI restrictions. Pipe jobs spawn through a long-lived Helper Broker (`PROC_THREAD_ATTRIBUTE_PARENT_PROCESS` + serialized `DuplicateHandle` + `HANDLE_LIST`) with permanently non-inheritable caller handles. |
| **ConPTY without deadlock** | `win-broker`: `HPCON` passed by value, three `NULL` std handles, no `PARENT_PROCESS`/`HANDLE_LIST`/`CREATE_NEW_PROCESS_GROUP`; `0x03` polite interrupt; `ClosePseudoConsole` on a dedicated thread. |
| **Crash-surviving registry & fencing** | `dsh-win-jobd`: SQLite WAL (`synchronous=NORMAL`, single writer) via `System32\winsqlite3.dll` loaded with `LOAD_LIBRARY_SEARCH_SYSTEM32`; `fencing_token` CAS; boot-time `reconcile` using `(pid, process_seq, creation_time)` where `process_seq` is `NtQueryInformationProcess(ProcessSequenceNumber = 92)`. |
| **Kernel attribution** | `win-probes`: class-8 CPU + six-dimensional I/O counters, handle count, listening TCP ports, `GetConsoleMode(ENABLE_ECHO_INPUT)` + prompt regex -> `input_required`, online `Drain3` log-template livelock detection, rotating WCT thread walk on a background worker (x/y coverage in `wct_note`); optional on-demand working-set memory and file mtime probes (never sampled unless requested or declared in a progress contract). |
| **Lease & watchdog** | `dsh-win-jobd`: periodic Tier-0 probe loop; only **output progress** renews as progress (new log bytes, new port, new process in the tree, declared progress-contract file/log pattern). CPU/IO activity alone is not progress: with a contract it escalates as `suspected_spin` after `BUSY_NO_OUTPUT_LIMIT` windows, without one it only emits one `no_output_hint`. Every job gets a startup grace window (default 5 min, `--startup-grace-ms`) — observe-only, then one `startup_no_progress` and no further auto-renewals. Quiet jobs keep a bounded heartbeat budget; no kill on silence. Tier-1 verdict RPC (`apply_watchdog_verdict`) enforces strict `fencing_token` CAS (`-32009` on stale token) with four verdicts: `RENEW_LEASE`, `ESCALATE_INPUT_REQUIRED`, `NUDGE_FOREGROUND`, `TERMINATE_AND_POSTMORTEM`. |
| **Push monitor** | `monitor_job` wakes via condvar push on regex match, state change, or timeout (measured ~1 ms; replaces model-written sleep loops). |
| **Check-in timers & model wake** | `dsh-win-jobd`: durable per-job timers (`check_every_ms`, `expected_max_ms`) on the `jobs` row, armed by `start_job` or `set_checkin` under fencing CAS, swept by a 100 ms scheduler into `checkin_due` / `checkin_deadline` events (missed periods coalesce, early completion cancels both). The adapter delivers each due event as a frozen user message (`source.kind = "win-jobd-checkin"`) through the host wake interface (`ctx.agents` -> `followup` idle / `inject` busy), with a per-owner wake budget; `job_watch` / `job_health` tools let the model set timers/contracts and probe on demand (`docs/WAVE4_SUPERVISION.md`). |
| **Provable quiescence** | `LaunchGate` (`RwLock`) excludes in-flight spawns from termination; graceful `CTRL_BREAK_EVENT` / ConPTY `0x03`; two-pass Sweep-and-Gate: retain member `PROCESS_SYNCHRONIZE` handles via `JobObjectBasicProcessIdList`, set `ActiveProcessLimit = 0`, `TerminateJobObject`, and wait until `ActiveProcesses == 0` **and** all retained handles are signaled. |
| **Output quota & clean rmdir** | Hard `output_bytes_cap` on the log sink (`FILE_SHARE_READ \| WRITE \| DELETE`); after a stop, a three-level process tree's working directory can be removed immediately (`0 EBUSY`/`ERROR_ACCESS_DENIED`). |

## Repository layout

```
crates/
  jobd-proto/        frozen wire protocol (u32 LE length + JSON-RPC 2.0)
  win-ffi/           raw-dylib Win32/NT bindings + winsqlite3 dynamic loader
  win-broker/        Helper Broker, atomic JOB_LIST spawn, ConPTY, log quota, LaunchGate
  win-probes/        stateless multi-signal probe library (no Terminate* calls)
  dsh-win-jobd/      daemon binary: SQLite registry, named-pipe server, stop, watchdog, probe loop
packages/
  dsh-win-jobd/      Cordis adapter (JobRegistry subclass, ESM, zero third-party deps)
scripts/
  privacy-audit.mjs              tracked-tree privacy scan (0 hits required)
  check-upstream-redlines.mjs    scans a local deepseek-harness checkout for 4 stop-work redlines
tools/
  run-gates.mjs                  eleven real-Win11-process acceptance gates (G1–G11)
  host-context/                  real-host wake verification harness (verify-wake.mjs, check-route.mjs)
  gate-client.mjs / mock-sidecar.mjs
docs/
  ARCHITECTURE.md, CONTRACT_V1.md, GATES.md, JOBD_CLI.md, UPSTREAM_DISCUSSION_9515_RFC.md, ...
```

## Build & test

Prerequisites: Windows 10/11 x64, Rust `x86_64-pc-windows-gnu` (no MSVC needed; `.cargo/config.toml` pins `-C link-self-contained=yes`), Node.js >= 22.

```powershell
cargo test --workspace --offline
cargo build --release --offline
# => target/release/dsh-win-jobd.exe
```

`cargo` bakes the absolute path of helper binaries (`CARGO_BIN_EXE_*`) into test executables, so a
`target/` directory that was built in a different location (a moved or renamed checkout) reuses test
binaries whose baked paths no longer exist, and those tests fail with `Win32Error(3)`
(`ERROR_PATH_NOT_FOUND`). Run `cargo clean` once after moving the checkout; a clean tree is green.

Run the Cordis adapter tests:

```powershell
cd packages/dsh-win-jobd
node --test
```

Run the eight real-process acceptance gates against the release binary:

```powershell
node tools/run-gates.mjs --exe target/release/dsh-win-jobd.exe
```

Run the upstream stop-work redline check against a local `deepseek-ai/deepseek-harness` clone:

```powershell
node scripts/check-upstream-redlines.mjs D:/path/to/deepseek-harness
```

## Using it as the DSH `ctx.jobs` provider

The host's `ctx.jobs` is an abstract Cordis service (`@deepseek-ai/dsh-jobs` `JobRegistry`). A profile overrides it by disabling the default row and inserting this adapter — no edits to the host or to `dsh-flash-presets` (`fl_bash` resolves `ctx.jobs` dynamically per call):

```yaml
- id: jobs
  disabled: true
- insert:
    - id: jobs-win-jobd
      name: dsh-win-jobd
      config:
        pipePath: '\\.\pipe\dsh-win-jobd-v1-<owner-hash>-<profile-hash8>'
```

See `packages/dsh-win-jobd/README.md` for the adapter contract and error projection, and `docs/CONTRACT_V1.md` for the wire/DB specification.

## Measured results (Windows 11 `10.0.26300.10251`, release binary)

- Rust tests: **322 passed / 0 failed** (`cargo test --workspace --offline`, 42 test binaries)
- Adapter Node tests: **146 passed / 0 failed** (`node --test test/` in `packages/dsh-win-jobd`)
- Privacy audit: **0 hits** across 154 tracked files; commit authors neutral
- Acceptance gates (`node tools/run-gates.mjs --exe target/release/dsh-win-jobd.exe`): **11/11 PASS**
- Host-context wake verification (`node tools/host-context/verify-wake.mjs`): **4/4 checks**; the notice text +`source.kind = "win-jobd-checkin"` land in the real host's `GenerateOptions.messages` on both the idle `followup` and busy `inject` paths (`docs/HOST_CONTEXT_VERIFICATION.md`)
- Release binary: **1,362,944 B**
- Exit-code custody: the spawn reply hands the caller a duplicated process handle, so a child that
  exits before its pid could be opened still reports its code. Verified with 180/180 immediate-exit
  jobs and 2x50/50 concurrent `git status` jobs (`docs/FINDING_EXIT_CODE_OBSERVABILITY.md`).

| Gate | Result | Observed |
| --- | --- | --- |
| `G1_50_CONCURRENT_EOF_BROKER` | PASS 19.5 s | 52/52 accepted, 50/50 exit 0, 0 EOF hangs, broker pid live, server handle delta 1 |
| `G2_CRASH_RECONCILE_STOP` | PASS 2.6 s | killed client, `reconcile` matches `process_seq`, `ActiveProcesses == 0` after stop |
| `G3_OUTPUT_QUOTA_BOMB` | PASS 37.0 s | log capped at exactly `16,777,216` B; job self-settled `cancelled` |
| `G4_TREE_IMMEDIATE_RMDIR` | PASS 0.6 s | `stop_ms=72`, `remove_dir_all` in 2 ms, 0 sharing violations |
| `G5_CONPTY_LIVE_RPC` | PASS 1.7 s | live ConPTY output over RPC, `0x03` stop -> `cancelled` (`stop_ms=1273`) |
| `G6_QUIET_CPU_AUTO_RENEW` | PASS 1.9 s | silent worker renewed its lease (token 5), completed — proves R8 |
| `G7_STALL_WATCHDOG_FENCING_CAS` | PASS 1.7 s | stale verdict `-32009`; valid `TERMINATE_AND_POSTMORTEM` sets `watchdog_terminated` |
| `G8_LIVELOCK_AND_PUSH_MONITOR` | PASS 2.8 s | `Drain3` livelock escalation; `monitor_job` regex wakeup 0 ms |
| `G9_EXIT_CODE_CUSTODY` | PASS 12.5 s | 2 × 60 immediate exits, 120/120 report exit 0 from the handed process handle |
| `G10_EVENT_STREAM_INTEGRITY` | PASS 8.7 s | 50 events paged (limit 2), full replay identical, offline window replayed once on reconnect |
| `G11_SUPERVISION_TIMERS` | PASS 13.2 s | 32/32 checks: timers due/deadline/cancel, `set_checkin` CAS + probes, grace expiry, `suspected_spin` vs `no_output_hint`, contract file progress |

## Upstream positioning

See `docs/UPSTREAM_DISCUSSION_9515_RFC.md` for a reply-ready RFC grounded in Discussions #9515/#1204 and the upstream self-contradiction between the "proven empty" guarantee and `JOB_OBJECT_LIMIT_BREAKAWAY_OK` on `win32-process` (0.3.0-rc.1/rc.2). Verified upstream gaps are tracked by `scripts/check-upstream-redlines.mjs`.

## Known limitations

- The WCT walk is bounded per walk (8 threads, `MAX_WCT_THREADS`) and rotates across rounds on a
  background worker, so a cycle is found once rotation reaches it, not necessarily in the first window;
  `health.wct_note` states `x/y` coverage honestly. `query_health` reports the last completed walk, not
  a live one. See `docs/WCT_WALK.md`.
- Output-only progress cannot tell a CPU-heavy compute job from a spin: without a `progress_contract`
  it only gets one `no_output_hint` (no escalation, lease keeps renewing); with a contract the declared
  files/log patterns decide. `SILENT_RENEW_LIMIT = 4` and `BUSY_NO_OUTPUT_LIMIT = 4` are defaults.
- The startup grace (default 5 min) is observe-only; at expiry a job with zero output progress gets one
  `startup_no_progress` and stops being auto-renewed until output progress returns.
- Check-in delivery is adapter-owned: the live TUI composition mounts no host `schedule` service, so the
  daemon owns the timers and the adapter wakes the owner through `ctx.agents` (`followup`/`inject`). A
  notice for a missing agent is logged and dropped; the model tool plugin (`dsh-win-jobd/tool`) needs
  the host to resolve `@deepseek-ai/dsh-tools` and a `jobs` provider exposing `watch`/`health`.
- `job_events` has no retention or cleanup: the event log grows with every job for the life of the
  state directory.
- The broker control round trip is bounded at 5 s for both write and read; a helper that keeps dripping
  bytes without a newline can still stretch the wait (`docs/BROKER_TIMEOUT.md`).
- Running the daemon inside an outer Job is detected and reported (`job_nesting` in the banner plus one
  stderr warning, policy `warn_continue`); the outer job's limits still apply to the daemon, the broker
  and every child (`docs/JOB_NESTING.md`).
- `cargo build --release` also builds the test fixtures `broker-sleeper`, `broker-wedged`, `wct-child`
  and `ffi-sleeper`; they are not part of the daemon contract.
- All measurements above are on Windows 11 `10.0.26300.10251`; other Windows builds are unverified.
