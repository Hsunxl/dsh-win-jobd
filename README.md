# dsh-win-jobd

**Out-of-process Windows Job custody, kernel stall attribution, and provable quiescence for DeepSeek Harness.**

`dsh-win-jobd` is a per-user Windows daemon plus a thin Cordis `ctx.jobs` adapter. It takes process-tree ownership out of the agent host so that a hung or abandoned tool call can be reaped and **proven empty** even after the host and its runner are gone.

## Positioning: process custody, not a persistent shell

DSH 0.3.0-rc.2 ships two experimental features that sit next to this project but solve different problems: the persistent-terminal bundle (`@deepseek-ai/dsh-experimental-terminal-bundle` = `dsh-terminal` + `dsh-terminal-bash` + `dsh-tool-terminal`) and `dsh-timeline`. They compose with this daemon; they do not replace it.

| Concern | Shipped by DSH 0.3.0-rc.2 | `dsh-win-jobd` |
| --- | --- | --- |
| Interactive shell/REPL state across tool calls (`terminal_open/send/read/signal/close/list`) | Yes — persistent, owner-scoped terminal sessions | No — this project is not a terminal server |
| Task tree / progress reporting | `dsh-timeline` | Only supervision timers and check-ins (`job_watch`, `set_checkin`) |
| Background work surviving the harness process | No — `dsh-jobs-local` is in-process: *"Jobs are process-local — live execution and output rings die with the harness process"* (`dsh-jobs-local/README.md:142`) | Yes — out-of-process SQLite registry + Helper Broker; a restarted host or client can `reconcile` and `stop` a job |
| Host crash, `SIGKILL`, fatal OOM, native crash, power loss | Not covered — `dsh-subprocess-local` states those exits *"need an external supervisor"* (`README.md:66`, `:153`); Windows Jobs are still created with `JOB_OBJECT_LIMIT_BREAKAWAY_OK` (`dsh-win32-process/src/process.ts:345`) | Yes — Job custody lives in the daemon; `ActiveProcesses == 0` proof with retained process handles |
| Kernel-level stall attribution and fencing | No | Yes — probes, rotating WCT walk, lease/fencing-token CAS |

The official terminal bundle is explicit that its sessions are process-local: *"Sessions are process-local: they do not survive a harness restart."* (`dsh-terminal/README.md:12`, `:32`, `:134`). It covers the user-facing *"keep a command alive across tool calls and read/signal it"* scenario; it does not provide out-of-process custody, post-crash reaping, kernel attribution, or a proven-empty proof. The two layers fit together: the terminal tools' background sends are ordinary `ctx.jobs` jobs (`dsh-tool-terminal/lib/index.js:407-413`), so a deployment can keep the official terminal for interaction and run this daemon as the `ctx.jobs` backend for supervision and custody.

Two community plugins already cover the broader *user-facing* "keep a process running after DSH exits" workflow on Windows. They are useful neighbours, not this seam:

| Adjacent plugin | What it does | Why it is not `ctx.jobs` custody |
| --- | --- | --- |
| [`bgjobs`](https://github.com/bitsmug/dsh-bgjobs) | Submits a command to Windows Task Scheduler (`schtasks`), so it keeps running after DSH exits; live web panel, offline CLI/GUI, wait/notify, restart re-tracking | The Task Scheduler service owns the process. `schtasks /End` does not reach descendants; it falls back to `taskkill /PID /T /F` plus WMI command-line matching and polling. It holds no process handle, on the kill path cannot recover the task's real exit code (it writes a synthetic `killed` code), and its own docs warn that a failed probe can leave "invisible orphan processes". It is not a `ctx.jobs` backend. |
| [`dsh-service-console`](https://github.com/XX-Q/dsh-service-console) | Registers long-lived services and starts them through WMI `Win32_Process.Create`, deliberately outside the host Job; start/stop/list/probe | A service registry, not a job registry: no Job handle, no `JobRegistry` seam, no kernel attribution or proven-empty proof. |

If the requirement is only "run this command after DSH exits and show me the log", `bgjobs` is the smaller fit. This daemon is for deployments that need the official `ctx.jobs` contract plus kernel custody and a proven-empty proof; they are complementary, but neither plugin is a drop-in backend.

Other plugins cover narrower seams: they *declare a hang over* (`@argszero/cordis-plugin-tool-deadline-guard`), keep a process/port vault (`dsh-agent-processes`), or run a boot gate (`dsh-recovery`). `dsh-win-jobd` occupies the remaining seam explicitly named in [Discussion #9515](https://github.com/deepseek-ai/deepseek-harness/discussions/9515):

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
| **Bounded events & faithful projection** | `job_events` keeps at most `--event-retention-max` rows (default 50,000; `0` = unlimited), pruned in the append transaction without renumbering `seq`; `attach_events` reports `earliest_seq` / `latest_seq` / `truncated`, and the adapter warns once on a retention gap, accepts sequence jumps, projects `settled` / `reconciled` from payload `state` / `exit_code`, and keeps relaying while any event consumer is attached. |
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
  run-gates.mjs                  twelve real-Win11-process acceptance gates (G1–G12)
  host-context/                  real-host verification harness (verify-wake.mjs, verify-tools.mjs, check-route.mjs)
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

Run the twelve real-process acceptance gates against the release binary:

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

- Rust tests: **338 passed / 0 failed** (`cargo test --workspace --offline`, 43 test targets)
- Adapter Node tests: **164 passed / 0 failed** (`node --test test/` in `packages/dsh-win-jobd`)
- Privacy audit: **0 hits** across 159 files; commit authors neutral
- Acceptance gates (`node tools/run-gates.mjs --exe target/release/dsh-win-jobd.exe`): **12/12 PASS**
- Host-context verification: `verify-wake.mjs` **4/4** (the notice text + `source.kind = "win-jobd-checkin"` land in the real host's `GenerateOptions.messages` on idle `followup` and busy `inject`); `verify-tools.mjs` **4/4** (`job_watch`/`job_health` register on the real `ctx.tools`, appear in `GenerateOptions.tools`, execute through the real tool runtime into `set_checkin`/`query_health`, and stay inert under the local jobs provider); `check-route.mjs` PASS (`docs/HOST_CONTEXT_VERIFICATION.md`)
- Release binary: **1,369,088 B**
- Exit-code custody: the spawn reply hands the caller a duplicated process handle, so a child that
  exits before its pid could be opened still reports its code. Verified with 180/180 immediate-exit
  jobs and 2x50/50 concurrent `git status` jobs (`docs/FINDING_EXIT_CODE_OBSERVABILITY.md`).

| Gate | Result | Observed |
| --- | --- | --- |
| `G1_50_CONCURRENT_EOF_BROKER` | PASS 20.4 s | 52/52 accepted, 50/50 exit 0, 0 EOF hangs, broker pid live, server handle delta 1 |
| `G2_CRASH_RECONCILE_STOP` | PASS 2.7 s | killed client, `reconcile` matches `process_seq`, `ActiveProcesses == 0` after stop |
| `G3_OUTPUT_QUOTA_BOMB` | PASS 39.5 s | log capped at exactly `16,777,216` B; job self-settled `cancelled` |
| `G4_TREE_IMMEDIATE_RMDIR` | PASS 1.7 s | `stop_ms=1270`, `remove_dir_all` in 2 ms, 0 sharing violations |
| `G5_CONPTY_LIVE_RPC` | PASS 1.5 s | live ConPTY output over RPC, `0x03` stop -> `cancelled` (`stop_ms=1272`) |
| `G6_QUIET_CPU_AUTO_RENEW` | PASS 1.9 s | silent worker renewed its lease (token 5), completed — proves R8 |
| `G7_STALL_WATCHDOG_FENCING_CAS` | PASS 2.9 s | stale verdict `-32009`; valid `TERMINATE_AND_POSTMORTEM` sets `watchdog_terminated` |
| `G8_LIVELOCK_AND_PUSH_MONITOR` | PASS 3.9 s | `Drain3` livelock escalation; `monitor_job` regex wakeup 0 ms |
| `G9_EXIT_CODE_CUSTODY` | PASS 12.7 s | 2 × 60 immediate exits, 120/120 report exit 0 from the handed process handle |
| `G10_EVENT_STREAM_INTEGRITY` | PASS 11.1 s | 49 events paged (limit 2), full replay identical, offline window replayed once on reconnect |
| `G11_SUPERVISION_TIMERS` | PASS 20.4 s | 32/32 checks: timers due/deadline/cancel, `set_checkin` CAS + probes, grace expiry, `suspected_spin` vs `no_output_hint`, contract file progress |
| `G12_WCT_ROTATION_CYCLE` | PASS 5.3 s | 13/13 checks: rotation across >= 2 batches (threads 12, 8-thread batches), later-batch deadlock -> exactly one `wct_is_cycle` escalation, row stays `suspected_stall`, strict stop-settled `cancelled` |

## Upstream positioning

See `docs/UPSTREAM_DISCUSSION_9515_RFC.md` for a reply-ready RFC grounded in Discussions #9515/#1204 and the upstream self-contradiction between the "proven empty" guarantee and `JOB_OBJECT_LIMIT_BREAKAWAY_OK` on `win32-process` (0.3.0-rc.1/rc.2). Its §1a records why the 0.3.0-rc.2 persistent-terminal bundle and timeline do not close that gap. Verified upstream gaps are tracked by `scripts/check-upstream-redlines.mjs`.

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
- Check-in delivery is adapter-owned: the live TUI composition mounts no host `schedule` service, and the
  installed `dsh-schedule` package is durable user reminders (minimum 60 s interval), not a sub-minute
  timer, so the daemon owns timers and the adapter wakes the owner through `ctx.agents`
  (`followup`/`inject`). A notice for a missing agent is logged and dropped. The `dsh-win-jobd/tool`
  plugin (`job_watch`/`job_health`) is verified against the real installed tool runtime and a real agent
  turn (`tools/host-context/verify-tools.mjs`, 4/4); it needs `@deepseek-ai/dsh-tools` resolvable by the
  host and a `jobs` provider exposing `watch`/`health`, and stays inert under the local jobs provider.
- Event retention is count-based (`--event-retention-max`, default 50,000, `0` = unlimited): pruned events
  are gone for every client, and an adapter whose cursor fell behind `earliest_seq` logs one truncation
  warning and resumes from the retained tail (it cannot reconstruct the skipped events). While a
  controller or seam subscriber is attached the adapter keeps polling `attach_events` at `pollMs` even
  with zero local jobs; with neither attached the pump stops.
- Producer-side progress contracts are still model-declared (`job_watch`) or adapter-hook declared
  (`progressContractFor`): upstream `JobSpec` has no contract field, so a producer tool cannot pass one
  yet (deferred to the upstream discussion).
- The broker control round trip is bounded at 5 s for both write and read; a helper that keeps dripping
  bytes without a newline can still stretch the wait (`docs/BROKER_TIMEOUT.md`).
- Running the daemon inside an outer Job is detected and reported (`job_nesting` in the banner plus one
  stderr warning, policy `warn_continue`); the outer job's limits still apply to the daemon, the broker
  and every child (`docs/JOB_NESTING.md`).
- `cargo build --release` also builds the test fixtures `broker-sleeper`, `broker-wedged`, `wct-child`
  and `ffi-sleeper`; they are not part of the daemon contract.
- All measurements above are on Windows 11 `10.0.26300.10251`; other Windows builds are unverified.
