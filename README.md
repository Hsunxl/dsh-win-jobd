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
| **Kernel attribution** | `win-probes`: class-8 CPU + six-dimensional I/O counters, handle count, listening TCP ports, `GetConsoleMode(ENABLE_ECHO_INPUT)` + prompt regex -> `input_required`, online `Drain3` log-template livelock detection, WCT cycle detector (dedicated thread). |
| **Lease & watchdog** | `dsh-win-jobd`: periodic Tier-0 probe loop silently renews leases on real progress (CPU/IO/ports/output); no kill on stdout silence alone. Multi-signal stagnation/livelock transitions to `suspected_stall` and emits a `watchdog_escalation` event. Tier-1 verdict RPC (`apply_watchdog_verdict`) enforces strict `fencing_token` CAS (`-32009` on stale token) with four verdicts: `RENEW_LEASE`, `ESCALATE_INPUT_REQUIRED`, `NUDGE_FOREGROUND`, `TERMINATE_AND_POSTMORTEM`. |
| **Push monitor** | `monitor_job` wakes via condvar push on regex match, state change, or timeout (measured ~1 ms; replaces model-written sleep loops). |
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
  run-gates.mjs                  nine real-Win11-process acceptance gates (G1–G9)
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

- Rust tests: **250 passed / 0 failed** (`cargo test --workspace --offline`)
- Adapter Node tests: **104 passed / 0 failed**
- Privacy audit: **0 hits** across tracked files; commit authors neutral
- Acceptance gates (`node tools/run-gates.mjs --exe target/release/dsh-win-jobd.exe`): **9/9 PASS**
- Exit-code custody: the spawn reply hands the caller a duplicated process handle, so a child that
  exits before its pid could be opened still reports its code. Verified with 180/180 immediate-exit
  jobs and 2x50/50 concurrent `git status` jobs (`docs/FINDING_EXIT_CODE_OBSERVABILITY.md`).

| Gate | Result | Observed |
| --- | --- | --- |
| `G1_50_CONCURRENT_EOF_BROKER` | PASS 16.5 s | 52/52 accepted, 50/50 exit 0, 0 EOF hangs, broker handle delta 0 |
| `G2_CRASH_RECONCILE_STOP` | PASS 2.5 s | killed client, `reconcile` matches `process_seq`, `ActiveProcesses == 0` after stop |
| `G3_OUTPUT_QUOTA_BOMB` | PASS 34.1 s | log capped at exactly `16,777,216` B; job self-settled `cancelled` |
| `G4_TREE_IMMEDIATE_RMDIR` | PASS 0.5 s | `stop_ms=71`, `remove_dir_all` in 2 ms, 0 sharing violations |
| `G5_CONPTY_LIVE_RPC` | PASS 1.5 s | live ConPTY output over RPC, `0x03` stop -> `cancelled` |
| `G6_QUIET_CPU_AUTO_RENEW` | PASS 1.9 s | silent CPU worker renewed lease (token 6), completed — proves R8 |
| `G7_STALL_WATCHDOG_FENCING_CAS` | PASS 1.5 s | stale verdict `-32009`; valid `TERMINATE_AND_POSTMORTEM` sets `watchdog_terminated` |
| `G8_LIVELOCK_AND_PUSH_MONITOR` | PASS 2.6 s | `Drain3` livelock escalation; `monitor_job` regex wakeup < 5 ms |
| `G9_EXIT_CODE_CUSTODY` | PASS 2.6 s | 2 × 60 immediate exits, 120/120 report exit 0 from the handed process handle |

## Upstream positioning

See `docs/UPSTREAM_DISCUSSION_9515_RFC.md` for a reply-ready RFC grounded in Discussions #9515/#1204 and the upstream self-contradiction between the "proven empty" guarantee and `JOB_OBJECT_LIMIT_BREAKAWAY_OK` on `win32-process` (0.3.0-rc.1/rc.2). Verified upstream gaps are tracked by `scripts/check-upstream-redlines.mjs`.

## Known limitations

- WCT is unit-tested and wired, but runtime thread IDs are not yet plumbed through the probe loop, so `health.wct_is_cycle` is currently always `false` (`health.wct_note` says so).
- `SILENT_RENEW_LIMIT = 4` windows is an engineering default, not a frozen contract constant.
- `attach_events` is currently a replay tail; live push delivery of non-monitor events has not been independently tested outside the gates.
- Helper broker RPC reads are bounded (5 s, `REPLY_BUDGET_MS`); a helper that misses the deadline is
  killed and replaced on the next spawn. The bound is unit-tested against a silent pipe peer, not yet
  exercised against a deliberately wedged real helper (see `docs/HANDOVER.md` §9).
- `broker_is_job_free()` is a self-check, not a guard: if the daemon itself runs inside a Job, the broker joins it.
- All measurements above are on Windows 11 `10.0.26300.10251`; other Windows builds are unverified.
