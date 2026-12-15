# GitHub Discussions RFC / reply for `deepseek-ai/deepseek-harness`

> Anchored on **Discussion #9515** (*Windows tool call hangs forever*) and **Discussion #1204** (*background jobs are in-memory*).
> Verified against `deepseek-ai/deepseek-harness` `master` at `0.3.0-rc.2` (`5cbf6b8`, 2026-12-14).
> Re-checked 2026-12-15 against the installed `0.3.0-rc.2` packages: the redlines in §2 still hold, and the new experimental terminal bundle/timeline do not close them (§1a).
> Totals refreshed 2026-12-16 after the wave-5 integration: 338 Rust / 164 Node / 12 gates.
> Companion project: `dsh-win-jobd` — *out-of-process Windows Job custody, kernel stall attribution, and provable quiescence*.

## 1. The gap that is still open

Four adjacent Windows/process problems already have community solutions, and we do **not** propose to duplicate them:

| Problem | Existing ecosystem work |
| --- | --- |
| Declaring a hung tool call over | `@argszero/cordis-plugin-tool-deadline-guard` (non-cooperative deadline cutoff in `tools/execute` / `tools/pre-execute` -> `TOOL_DEADLINE_EXCEEDED`) |
| Remembering what processes were started + port UI | `dsh-agent-processes` (Discussion #8718: persistent vault, start/stop/list/logs/wait-ready, port cleanup; no Windows Job custody) |
| Boot-time recovery / self-healing | `dsh-recovery` (Discussion #5555: out-of-process boot gate and intent reconciliation) |
| Running work after the host exits | [`bgjobs`](https://github.com/bitsmug/dsh-bgjobs) (Windows Task Scheduler-hosted commands, panel/CLI, restart re-tracking) and [`dsh-service-console`](https://github.com/XX-Q/dsh-service-console) (WMI `Win32_Process.Create` outside the host Job) |

The deadline guard's own author writes the remaining gap plainly: *"Ending the hang does not make the child go away… still needs reaping"* and *"The wedged phase is abandoned, not cancelled."* A wedged promise can be abandoned in-process, but only an external owner can actually reap the process tree and **prove** that it is gone.

**Why not `schtasks` or WMI?** The two "survives the host" plugins are the obvious alternatives, so the difference is deliberate. `bgjobs` hands the command to Task Scheduler: `schtasks /End` only ends the registered task root, not the descendants it started, and its fallback is `taskkill /PID /T /F` plus WMI command-line matching and polling. It does not create the process, so it holds no process handle; on the kill path it cannot recover the task's real exit code (it writes a synthetic `killed` code) ([source](https://github.com/bitsmug/dsh-bgjobs/blob/master/lib/kill-tree.js#L100-L112)), and its own docs warn that a failed probe can leave "invisible orphan processes". `dsh-service-console` starts services through WMI `Win32_Process.Create` specifically to leave the host Job; it is a service registry with start/stop/probe, not a custody layer. Neither exposes `ActiveProcesses == 0` plus retained member handles, class-8 I/O accounting, WCT, a durable `fencing_token` registry, or the `JobRegistry` contract. A deployment can use either for "keep my dev server alive after DSH exits" and still need this daemon for "prove the agent's process tree is gone". (`bgjobs` lists compatibility through `0.3.0-rc.1` and `dsh-service-console` was tested on `0.2.1-rc.2`; rc.2 compatibility is not assumed here.)

Discussion **#9515** (2026-10-12) records the exact Windows symptom: the runner is forked, IPC is connected, the `start` request is lost; `WindowsJobRunner` has no start timeout and `pendingCalls` has no watchdog (12 incidents, longest hang > 2 h). That is still present on `master`:

- `packages/subprocess/subprocess-local/src/spawn-runner.ts:227,256,267` — `startSeen` is only a one-shot guard; nothing times out while waiting for the start request.
- `packages/subprocess/subprocess-local/src/spawn-runner.ts:320` — once started, a 10 ms `setInterval(() => { this.poll() }, 10)` polls process exit.

Discussion **#1204** (2026-08-14) reports that background-job records live only in process memory, which is still true:

- `packages/jobs/jobs-local/src/index.ts:172` — `private store = new Map<JobId, TrackedJob>()`.

## 1a. What 0.3.0-rc.2 ships that is adjacent — and why it does not close the gap

Two 0.3.0-rc.2 additions are easy to mistake for this proposal's scope:

- **Persistent terminal** (`@deepseek-ai/dsh-experimental-terminal-bundle`: `dsh-terminal` + `dsh-terminal-bash` + `dsh-tool-terminal`) gives owner-scoped interactive shell/REPL sessions across tool calls (`terminal_open`, `terminal_send`, `terminal_read`, `terminal_signal`, `terminal_close`, `terminal_list`) and lets `terminal_send` hand long input to a background job. It is explicit that sessions are process-local: *"Sessions are process-local: they do not survive a harness restart."* (`dsh-terminal/README.md:12`, also `:32`, `:134`). Teardown waits for quiescence only while the host disposes normally (`dsh-terminal/README.md:88`); the ordinary Windows subprocess layer still says `SIGKILL`, fatal OOM, native crashes and power loss *"need an external supervisor"* (`dsh-subprocess-local/README.md:66`, `:153`).
- **Timeline** (`@deepseek-ai/dsh-timeline`): task-tree progress display and scheduled reports. Unrelated to process custody.

Background jobs stay in process: `dsh-jobs-local` says *"Jobs are process-local — live execution and output rings die with the harness process"* (`:142`, also `:32`), and `dsh-jobs` states the contract is in-process and a durable or cross-process backend *"must reshape identity, restart, ownership, and observation semantics"* (`:126`, `:57`). The Windows Job flags are unchanged in rc.2 (`dsh-win32-process/src/process.ts:345`).

Net: the terminal bundle covers the *user-facing* "keep a command alive across tool calls and read/signal it" workflow; it does not provide out-of-process custody, survival past host death, kernel attribution, or a proven-empty proof. `dsh-win-jobd` stays deliberately narrow and composes with it: the terminal's background sends are ordinary `ctx.jobs` jobs (`dsh-tool-terminal/lib/index.js:407-413`), so this daemon can be the `ctx.jobs` backend under the official terminal, while remaining the only layer that can reap and prove a tree empty after the host is gone.

## 2. Upstream self-contradiction: "proven empty" vs `BREAKAWAY_OK`

The archived native-containment design note states:

- `.agents/notes/archived/architecture/2026-08-28-subprocess-native-containment.md:3` — `Status: implemented`.
- `:18` — `waitForExit()` succeeds only after the process range is *proven empty*.
- `:34` — the runner's unnamed Job *"disallows active breakaway"*.

Yet on `0.3.0-rc.1` and `0.3.0-rc.2` (`master` `5cbf6b8`), every Job is created with breakaway enabled:

- `packages/subprocess/win32-process/src/abi.ts:38` — `JOB_OBJECT_LIMIT_BREAKAWAY_OK`.
- `packages/subprocess/win32-process/src/process.ts:345` — `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_BREAKAWAY_OK`.
- `packages/subprocess/win32-process/README.md:31` — explicitly documents that a child created with `CREATE_BREAKAWAY_FROM_JOB` can leave the Job.
- `packages/subprocess/win32-process/README.md:32` / `process.ts:609-621` — quiescence is read from `QueryInformationJobObject(JobObjectBasicAccountingInformation).ActiveProcesses == 0`.

So a descendant can leave the Job while still running, and the current `ActiveProcesses == 0` poll then declares the tree empty. (Both `BREAKAWAY_OK` and `SILENT_BREAKAWAY_OK` must be omitted; the latter silently breaks *all* children out. Windows 8+/11 supports nested Jobs natively as long as `JobObjectBasicUIRestrictions` is omitted.)

Other upstream `win32-process` gaps verified on `master` (`5cbf6b8`):

- **Non-atomic attach:** `spawnCurrentTokenJobProcess` creates suspended, then `AssignProcessToJobObject` (`process.ts:503`), then `ResumeThread` (`process.ts:511`); `README.md:77` acknowledges that a runner terminated between create and assign can leave the suspended target behind.
- **Multi-threaded handle-inheritance race:** `SetHandleInformation(handle, HANDLE_FLAG_INHERIT, ...)` is toggled around spawns (`process.ts:225,438,477`).
- **Synchronous pipe polling:** `drainPipe()` uses `PeekNamedPipe` + 1 ms sleeps (`process.ts:296-300`) instead of `FILE_FLAG_OVERLAPPED` + IOCP.
- **Missing kernel primitives (0 hits in `packages/subprocess`):**
  - `PROC_THREAD_ATTRIBUTE_JOB_LIST` (only in the desktop installer; `packages/` has 0 hits in subprocess code)
  - `PROC_THREAD_ATTRIBUTE_PARENT_PROCESS` (Helper Broker for zero-leak stdio handoff)
  - IOCP `CreateIoCompletionPort` / `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO`
  - `JobObjectBasicAndIoAccountingInformation` (class 8: CPU + six-field I/O counters)
  - `OpenThreadWaitChainSession` / `GetThreadWaitChain`
  - `GetConsoleMode` (`ENABLE_ECHO_INPUT` for password/interactive prompts)
  - Restart Manager (`RmStartSession` / `RmGetList`; directory locks need `NtQuerySystemInformation(0x40)` fallback)
  - `NtQueryInformationProcess(ProcessSequenceNumber = 92)` for pid-reuse-proof identity
  - persistence / `fencing_token` / lease semantics in `ctx.jobs`

## 3. Proposal: keep the seam thin, move Job custody into an out-of-process daemon

`ctx.jobs` and `ctx.subprocess` are official replaceable seams (`@deepseek-ai/dsh-jobs` `JobRegistry`, `@deepseek-ai/dsh-subprocess` `SubprocessRuntime`), and a profile can swap them without touching the host or third-party plugins:

- Default rows: `packages/bundle/base/cordis.patch.yml:96-97` (`id: jobs`, `name: '@deepseek-ai/dsh-jobs-local'`) and `:248-249` (`id: subprocess`).
- `vendor/cordis/src/reflect.ts:337` refuses a second provider for the same service; `vendor/include/src/patch.ts:156-158` treats `name` as an assertion, not an override. Override is "disable the default row by id, then insert the replacement".

### What `dsh-win-jobd` owns (out of process, per user/profile)

1. **Atomic Job custody:** `CreateProcessW` with `PROC_THREAD_ATTRIBUTE_JOB_LIST` (`0x0002000D`) + `KILL_ON_JOB_CLOSE` and without `BREAKAWAY_OK` / `SILENT_BREAKAWAY_OK` / `UIRestrictions`; Pipe jobs spawn through a single long-lived Helper Broker (`PROC_THREAD_ATTRIBUTE_PARENT_PROCESS` + serialized `DuplicateHandle` + `HANDLE_LIST`, always non-inheritable caller handles and immediate `DUPLICATE_CLOSE_SOURCE`).
2. **Durable registry + fencing:** SQLite WAL (`synchronous=NORMAL`, single writer) with `fencing_token` CAS for lease renewals and Tier-1 watchdog verdicts; boot-time `reconcile` verifies `(pid, process_seq, creation_time)` so a newly started host/client can stop a job after both host and runner died.
3. **Kernel attribution (`win-probes`):** class-8 CPU + six-dimensional I/O deltas, `GetProcessHandleCount`, `GetExtendedTcpTable` listening ports, `GetConsoleMode(ENABLE_ECHO_INPUT)` + prompt regex -> `input_required`, online `Drain3` template-novelty livelock detection, and WCT cycle checks on a dedicated thread. **No kill on stdout silence alone**: quiet CPU/disk work auto-renews its lease silently; only multi-signal stagnation/livelock/cycle escalates to `suspected_stall` and a short-context Tier-1 reviewer verdict (`RENEW_LEASE` / `ESCALATE_INPUT_REQUIRED` / `NUDGE_FOREGROUND` / `TERMINATE_AND_POSTMORTEM`, strict `-32009` stale-token rejection).
4. **Provable quiescence:**
   - `LaunchGate` (`RwLock`) excludes in-flight `CreateProcessW + JOB_LIST` from termination.
   - Graceful stage: `CTRL_BREAK_EVENT` for pipe children (child shares the daemon's console via `windowsHide`, never detached); `0x03` ConPTY input for ConPTY children (HPCON passed by value, null std handles, no `CREATE_NEW_PROCESS_GROUP`).
   - Sweep-and-Gate: enumerate and retain member `PROCESS_SYNCHRONIZE` handles via `JobObjectBasicProcessIdList` before `ActiveProcessLimit = 0` + `TerminateJobObject`; wait for `ActiveProcesses == 0` **and** all retained process handles to signal. IOCP `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO` is a wakeup hint only (not guaranteed delivery, and observed to fire before member EPROCESS rundown).
   - Output hard quota (`output_bytes_cap`) and `FILE_SHARE_READ | WRITE | DELETE` log sink so a trapped writer cannot pin the working directory.
5. **Verified Windows 11 behavior (`10.0.26300.10251`, `--release`, 1,369,088 B binary):**
   - Rust unit/integration tests: 338 passed / 0 failed (43 test targets); adapter Node tests: 164 passed / 0 failed.
   - Twelve live gates (`tools/run-gates.mjs`, G1–G12) all PASS, including 50 concurrent `git status` + 2 long jobs with 0 EOF hangs (server handle delta 1), crash -> reattach -> reconcile -> stop (`ActiveProcesses == 0`), 16 MiB output quota self-stop, 3-level tree stop -> immediate `remove_dir_all` (2 ms), live ConPTY RPC + `0x03` stop, silent CPU worker auto-renew across 5 renewals, stale watchdog verdict `-32009`, push `monitor_job` wakeup (0 ms measured), 120/120 immediate exits reporting exit 0 (G9), exact-once event paging/replay (G10), check-in timers/grace/probes (G11), and WCT rotation with a later-batch deadlock escalated exactly once (G12).

### Suggested minimal upstream changes (optional, complementary)

1. Stop setting `JOB_OBJECT_LIMIT_BREAKAWAY_OK` on default Jobs (or stop claiming `waitForExit()` proves the tree empty when it is set).
2. Add a start-request timeout / state watchdog in `WindowsJobRunner` for #9515.
3. Expose `waitForExit()` / Job queries that include class-8 I/O counters and member-handle rundown confirmation.

The daemon is standalone and can be adopted today through the existing `ctx.jobs` seam; upstream changes would only make the local built-in path safer when the daemon is not installed.

## 4. Quick verification checklist for maintainers

```sh
# 1. Confirm breakaway is unconditional on the current master
git grep -n "BREAKAWAY_OK" -- packages/subprocess/win32-process/src
# expect abi.ts definition + process.ts flags OR, no call sites clearing it

# 2. Confirm the six primitive families are absent from subprocess
git grep -nE "PROC_THREAD_ATTRIBUTE_JOB_LIST|JobObjectBasicAndIoAccountingInformation|ACTIVE_PROCESS_ZERO|OpenThreadWaitChainSession|GetConsoleMode|RmStartSession|ProcessSequenceNumber" -- packages/subprocess

# 3. Confirm startSeen has no timeout and jobs-local is an in-memory Map
git grep -n "startSeen\|setInterval" -- packages/subprocess/subprocess-local/src/spawn-runner.ts
git grep -n "new Map" -- packages/jobs/jobs-local/src/index.ts

# 4. Confirm seam swap points
git grep -n "id: jobs\|id: subprocess\|dsh-jobs-local\|dsh-subprocess-local" -- packages/bundle/base/cordis.patch.yml
```

Reproduce the breakaway hole: create a Job with `KILL_ON_JOB_CLOSE | BREAKAWAY_OK`, spawn a child that starts a grandchild with `CREATE_BREAKAWAY_FROM_JOB`, then read `JobObjectBasicAccountingInformation.ActiveProcesses`: it reaches `0` while the grandchild is still alive.
