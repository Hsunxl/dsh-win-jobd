# Windows: six Win32 capabilities `dsh-win32-process` cannot express, plus a proposal to move the deep water into a sidecar

> Issue draft for `deepseek-ai/deepseek-harness`.
> Every `<path>:<line>` below is relative to the **upstream** repository, not to
> the project that produced this draft: `packages/` holds the harness packages
> and `vendor/` holds the vendored cordis packages. Line numbers refer to the
> sources published inside the `0.3.0-rc.1` npm packages, which ship `src/`
> alongside `lib/`.
>
> Every reference was re-read against that published tree while the draft was
> finalised (`@deepseek-ai/dsh-win32-process`, `@deepseek-ai/dsh-jobs`,
> `@deepseek-ai/dsh-jobs-local`, `@deepseek-ai/dsh` `docs/` all report
> `0.3.0-rc.1`), so each number can be checked against an installed copy. Claims
> that rest on an experiment rather than on a source read carry the build they
> were measured on.
>
> **0.3.0-rc.2 check (2026-12-15, installed packages):** the experimental persistent-terminal bundle (`@deepseek-ai/dsh-experimental-terminal-bundle`: `dsh-terminal`, `dsh-terminal-bash`, `dsh-tool-terminal`) keeps interactive shell state across tool calls but declares *"Sessions are process-local: they do not survive a harness restart."* (`dsh-terminal/README.md:12`), and `dsh-timeline` is task-progress reporting. Background jobs remain in-process (`dsh-jobs-local/README.md:142`), the ordinary Windows subprocess layer still names an external supervisor for `SIGKILL`/fatal OOM/native crashes (`dsh-subprocess-local/README.md:153`), and Jobs are still created with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_BREAKAWAY_OK` (`dsh-win32-process/src/process.ts:345`). Nothing below is closed by those additions.

## Summary

On Windows the background-job path is built from
`packages/subprocess/win32-process` primitives plus the `ctx.jobs` and
`ctx.subprocess` seams. The primitives are careful, but they can only express a
subset of what job control needs, and one flag they always set makes "the job is
empty" an unsound claim. Three things are worth changing upstream:

1. **Drop the breakaway flag, and do not replace it with silent breakaway.**
   Every Job is created with
   `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_BREAKAWAY_OK`
   (`packages/subprocess/win32-process/src/process.ts:345`, constants at
   `packages/subprocess/win32-process/src/abi.ts:36-38`, documented at
   `packages/subprocess/win32-process/README.md:31`). Any descendant started
   with `CREATE_BREAKAWAY_FROM_JOB` leaves the job, so
   `ActiveProcesses == 0` no longer proves the tree is gone — and that is
   exactly the signal the runner polls
   (`packages/subprocess/win32-process/src/process.ts:609-621`).
   `JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK` is not the fix: it makes *every*
   child a member creates start outside the job without the caller asking, so
   it widens the hole instead of closing it. On Windows 8+ neither flag is
   needed for a job to nest inside another job.
2. **Make job membership atomic at creation.**
   `PROC_THREAD_ATTRIBUTE_JOB_LIST` exists for exactly this and the binding
   table cannot reach it, so the package creates the child suspended, assigns
   it, then resumes it, and documents the window that leaves behind.
3. **Externalize the rest.** Five further capabilities that Windows job control
   needs are absent. Rather than growing Koffi bindings indefinitely, move
   create/assign/reconcile into a per-user helper process behind local IPC and
   leave the DSH process with a thin seam implementation.

## What ships today

- One Koffi binding table over `kernel32.dll` and `advapi32.dll` only
  (`packages/subprocess/win32-process/src/ffi.ts:260-261`), exposing
  `CreateJobObjectW`, `SetInformationJobObject`, `QueryInformationJobObject`,
  `AssignProcessToJobObject`, `ResumeThread`, `TerminateJobObject`
  (`packages/subprocess/win32-process/src/ffi.ts:301-311`).
- A suspended create, then assign, then resume sequence
  (`packages/subprocess/win32-process/src/process.ts:503`,
  `packages/subprocess/win32-process/src/process.ts:511`, reached from both
  spawn entry points at
  `packages/subprocess/win32-process/src/process.ts:537-572`), with quiescence
  read by polling `JobObjectBasicAccountingInformation`
  (`packages/subprocess/win32-process/README.md:32`).
- Anonymous, blocking pipes drained by a `PeekNamedPipe` loop with a fixed
  delay (`packages/subprocess/win32-process/src/process.ts:287-317`).

## The six gaps

### 1. No creation-time atomic job membership

`PROC_THREAD_ATTRIBUTE_JOB_LIST` (`0x0002000D`) hands a Job handle to
`CreateProcessW` / `NtCreateUserProcess` inside the attribute list, so the child
is a job member before its first user instruction runs — the kernel performs the
assignment as part of creating the process, not after it. The package does not
use it because neither `InitializeProcThreadAttributeList` nor
`UpdateProcThreadAttribute` is bound
(`packages/subprocess/win32-process/src/ffi.ts:301-311`). It creates the child
suspended instead, assigns it, then resumes the initial thread
(`packages/subprocess/win32-process/src/process.ts:503`,
`packages/subprocess/win32-process/src/process.ts:511`), so a child exists before
it is contained. Suspension keeps target code from running early, but it does not
keep the child *inside the job*: if the runner is terminated in the interval
between create and assign, a suspended target survives with no Job — the package
says so itself (`packages/subprocess/win32-process/README.md:77`: *"an external
termination of the runner … can leave the suspended target behind. The package
does not claim atomic Job attachment"*). No reordering of the same three calls
closes that window; only an attribute list that names the Job does, because then
there is no interval in which the child is alive and unowned.

### 2. No Helper Broker, and no isolation of handle inheritance

Two mechanisms are missing and one broker supplies both.

*Handle inheritance is process-wide state.* `spawnJobProcess()` flips
`HANDLE_FLAG_INHERIT` on the runner's live stdio handles one at a time and calls
the create with `bInheritHandles = TRUE`
(`packages/subprocess/win32-process/src/process.ts:438`,
`packages/subprocess/win32-process/src/process.ts:477`, create arguments at
`packages/subprocess/win32-process/src/process.ts:193` and
`packages/subprocess/win32-process/src/process.ts:566`). The bits live on the
process handle table, not on a call, so a second spawn that enters
`CreateProcessW` inside the window opened by the first inherits the first child's
pipe handles as well. If the leaked handle is a sibling's stdout/stderr *write*
end, that pipe still has a live writer after the sibling exits: it never reports
`ERROR_BROKEN_PIPE`, the drain never sees EOF, and a job whose process is already
gone hangs its reader — the failure mode every caller of this package would
describe as "the output pipe never closed". Serialising the two calls with a
mutex would hide it in practice; it would not make it impossible.

A broker makes it impossible. `PROC_THREAD_ATTRIBUTE_PARENT_PROCESS` names the
broker as the parent, `DuplicateHandle(bInheritHandle = TRUE)` runs under one
mutex so only the handles of the child being created are inheritable,
`PROC_THREAD_ATTRIBUTE_HANDLE_LIST` restricts the inheritable set to that list,
and `DUPLICATE_CLOSE_SOURCE` releases the duplicated parent-side handle once the
create returns. No live handle of the runner is ever marked inheritable, so
concurrent spawns cannot observe each other's pipes, and the create-to-assign
failure mode from gap 1 disappears with it because the broker owns the Job before
the target exists.

*Readiness signalling is a timer.* `drainPipe()` polls `PeekNamedPipe` and sleeps
1 ms per iteration (`packages/subprocess/win32-process/src/process.ts:287-317`,
sleep at `packages/subprocess/win32-process/src/process.ts:310`), and the
`ReadFile` it calls is synchronous (`overlapped: null` at
`packages/subprocess/win32-process/src/ffi.ts:99`). The same drain over
`FILE_FLAG_OVERLAPPED` pipes plus an I/O completion port yields one completion
per chunk and no timer, and it makes an EOF deadline expressible: a timeout
becomes a timed wait on the port instead of a count of peek iterations that
costs 1 ms of latency each.

### 3. No class-8 I/O accounting

Only `JobObjectBasicAccountingInformation` (class 1,
`packages/subprocess/win32-process/src/abi.ts:40`) and
`JobObjectExtendedLimitInformation` (class 9,
`packages/subprocess/win32-process/src/abi.ts:42`) are bound. The six-field I/O
counter block (`JobObjectBasicAndIoAccountingInformation`, class 8: read/write/
other operations and read/write/other bytes) is unavailable, so a watchdog cannot
distinguish "quiet" from "blocked on a slow disk" without sampling the child's
own counters, which does not cover grandchildren.

### 4. No IOCP `ACTIVE_PROCESS_ZERO`, and no sound teardown fence

`JOBOBJECT_ASSOCIATE_COMPLETION_PORT` and `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO`
are not bound anywhere in the table
(`packages/subprocess/win32-process/src/ffi.ts:301-311`), so quiescence is
discovered by a poll loop (`packages/subprocess/win32-process/README.md:32`).
Teardown cannot be event-driven, and every stop ladder has to pick an arbitrary
number of ticks before it decides the tree is gone.

Measured on Windows 11 `10.0.26300.10251` while building a sidecar against this
package, three facts bound what a correct stop can rely on:

- `TerminateJobObject` returns with `ActiveProcesses == 0` — and
  `JobObjectBasicProcessIdList` empty — while the member `EPROCESS` handles are
  still finishing rundown, so `PROCESS_SYNCHRONIZE` handles taken on those
  members are still unsignalled at that moment. A stop that trusts
  `ActiveProcesses` therefore returns while the tree is still dying; a correct
  stop takes `PROCESS_SYNCHRONIZE` handles from `JobObjectBasicProcessIdList`
  *before* terminating and waits on those handles, and it guards spawn against
  terminate with an `RwLock` launch gate (spawns share it, terminate takes it
  exclusively) so no child can be created into a job that is being emptied.
- A completion port is a wake hint, not a fence. `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO`
  is documented as not guaranteed to arrive for every job notification, and
  `TerminateJobObject` does not wait for its members to finish exiting, so a
  message can only announce that a wait may now succeed. Keep the port for
  latency and the handle wait for correctness.
- Leases and fencing tokens are only meaningful where teardown is observable and
  survives the process that owns it: this sidecar persists each row to SQLite
  (`WAL`, `synchronous = NORMAL`) with a `fencing_token` and a liveness lease,
  while `dsh-jobs-local` keeps a volatile
  `Map` (`packages/jobs/jobs-local/src/index.ts:172`). A token minted against a
  map disappears with the map.

### 5. No Wait Chain Traversal, no `GetConsoleMode`

Nothing in the package can attribute a hang: `OpenThreadWaitChainSession` /
`GetThreadWaitChain` are absent, so a stalled tree cannot be described as
"waiting on process X, owning thread Y". `GetConsoleMode` is absent too, so an
echo-disabled console — a password prompt, the single most common reason a
command appears hung — is indistinguishable from silent work. Neither constant
appears in `packages/subprocess/win32-process/src/abi.ts:1-54`, and neither
binding appears in the table at
`packages/subprocess/win32-process/src/ffi.ts:301-311`.

### 6. No Restart Manager, no `NtQueryInformationProcess` identity

Lock-holder diagnosis needs `rstrtmgr.dll` (`RmStartSession` /
`RmRegisterResources` / `RmGetList`); durable identity needs
`NtQueryInformationProcess(ProcessSequenceNumber)`. The package loads only
`kernel32.dll` and `advapi32.dll`
(`packages/subprocess/win32-process/src/ffi.ts:260-261`), so the strongest
identity available is pid + creation time, and pid reuse cannot be excluded
across a reboot or a fast restart.

Measured on Windows 11 `10.0.26300.10251`, two facts decide what can replace
that:

- The Restart Manager is blind to directory locks. `RmGetList` reports no holder
  for a directory kept open by `ReadDirectoryChangesW`, so it cannot be the
  general lock probe — keep `NtQuerySystemInformation(0x40)`
  (`SystemExtendedHandleInformation`) as the fallback probe and treat the
  Restart Manager as an enrichment for file locks only.
- `NtQueryInformationProcess(ProcessSequenceNumber = 92)` on a handle opened
  while the target was alive and kept open after it exited returned
  `STATUS_SUCCESS` (`0x00000000`) with the same sequence number as before exit,
  so an exited process stays identifiable while a handle is held. That is still
  a read of live kernel state, not a durable record: capture the triple (pid,
  creation time, sequence number) at creation, persist it, and verify it at
  reconcile rather than re-deriving identity later.

## Breakaway is the wrong escape hatch, and silent breakaway is worse

`JOB_OBJECT_LIMIT_BREAKAWAY_OK` is set on **every** job
(`packages/subprocess/win32-process/src/process.ts:345`,
`packages/subprocess/win32-process/src/abi.ts:38`) and the README states the
consequence plainly: *"a child created with `CREATE_BREAKAWAY_FROM_JOB` can
leave the Job; ordinary descendants still inherit it"*
(`packages/subprocess/win32-process/README.md:31`).

That combination breaks the invariant every consumer relies on:

- `ActiveProcesses` reaching zero is treated as "the tree is gone"
  (`packages/subprocess/win32-process/src/process.ts:609-621`).
- With breakaway permitted, a tool that re-execs its own supervisor, or a
  launcher that breaks away on purpose, can leave the job while still running.
  The poll then reports quiescence on a live tree, and a stop that waits on it
  returns while grandchildren continue.

The obvious substitute is worse than the bug.
`JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK` does not keep new children in the job: it
makes every child a member creates start *outside* the job automatically, with no
`CREATE_BREAKAWAY_FROM_JOB` at the call site and nothing for the caller to opt
out of. It applies the hole to every descendant instead of the ones that ask for
it, so it cannot be offered as a mitigation.

What the code needs on Windows 8 and later is neither limit:

- omit both `JOB_OBJECT_LIMIT_BREAKAWAY_OK` and
  `JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK` from the job limits;
- a job still nests inside another job without either flag, so a sandbox that
  receives a child already inside an outer job does not need breakaway at all —
  it needs the outer job to be nestable, which is the caller's configuration;
- nesting works as long as the job does not carry `JobObjectBasicUIRestrictions`
  (class 4). The `AssignProcessToJobObject` contract requires that, when the
  process already belongs to a job, the target job be empty or part of that
  process's job hierarchy "and it cannot have UI limits set", so a job carrying
  `JOB_OBJECT_UILIMIT_*` cannot take part in nesting at all — which is exactly
  the shape a nested sandbox needs. Any limit-setting path must therefore read
  the current extended record, change only the flags it owns, and never set
  class 4.

If the flag is kept for compatibility instead, then `ActiveProcesses == 0` must
stop being treated as proof of quiescence: require a class-8 counter sample and
an `ACTIVE_PROCESS_ZERO` notification *and* a wait on member process handles.
That needs gaps 3 and 4, which is the argument for the split below.

## Proposal: externalize the deep water, keep a thin seam

The seams already permit this shape. Both are abstract services whose contract
is "subclass, implement, load as a plugin", with one implementation per context:
`docs/subsystems/jobs.md:454-456` and `docs/subsystems/subprocess.md:267-269`
(`packages/jobs/jobs/src/index.ts:89-97` shows the class and its service name).
An implementation may therefore be a client of another process.

Suggested split:

**Out of process (per-user broker, one long-lived process):**

- owns `CreateJobObject` handles for its whole lifetime, so a Job exists before
  any target does;
- creates children with `PROC_THREAD_ATTRIBUTE_JOB_LIST`,
  `PROC_THREAD_ATTRIBUTE_PARENT_PROCESS` and
  `PROC_THREAD_ATTRIBUTE_HANDLE_LIST`, so membership and handle inheritance are
  fixed at creation instead of after it, and on its own restart reconciles
  orphaned jobs before accepting new work;
- exposes class-8 counters, an `ACTIVE_PROCESS_ZERO` completion port, WCT
  attribution, `GetConsoleMode`, Restart Manager diagnosis, and
  `ProcessSequenceNumber` identity over an authenticated local transport;
- owns leases and fencing tokens, because only it can observe teardown
  completion.

**In the DSH process (thin, portable):**

- a `ctx.jobs`/`ctx.subprocess` implementation that validates the seam's
  arguments, maps them onto broker requests, and keeps a bounded mirror for the
  synchronous seam members;
- no Koffi, no Job handles, no process creation, and therefore no partially
  assigned children on a host crash.

This also removes the `win32-process` → `ctx.jobs` coupling that gap 1 forces
today: the mirror lives with the seam implementation, not with the ABI layer.

### One seam note that shaped this proposal

`ctx.jobs` is synchronous for reads — `read`, `readAt`, `list`, `get`
(`docs/subsystems/jobs.md:479-515`) — while `wait` is async
(`docs/subsystems/jobs.md:529-540`). Any out-of-process producer therefore has
to keep a local projection and a bounded output mirror, and the seam offers no
"here is a snapshot" entry point. If an async read surface (or a documented
snapshot contract) is acceptable, an out-of-process implementation gets simpler
for everyone.

## Compatibility notes

- Removing `JOB_OBJECT_LIMIT_BREAKAWAY_OK` is a behaviour change: a caller that
  relies on `CREATE_BREAKAWAY_FROM_JOB` today will start failing. It is worth a
  release-note entry and a migration note rather than a silent default. Do not
  migrate callers to `JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK`; it moves every
  descendant out of the job.
- A broker adds a first-run install step and a pipe ACL to review. Keeping the
  in-process path as a fallback preserves current behaviour on hosts where the
  broker cannot start.
- The composition layer supports the swap without editing default rows: a row's
  `name` is an assertion, not an override
  (`vendor/include/src/patch.ts:156-158`), and a second provider for the same
  service is refused (`vendor/cordis/src/reflect.ts:337`). So an override is
  "disable the default row by id, then insert the replacement", where the
  defaults are `packages/bundle/base/cordis.patch.yml:96-97` (jobs) and
  `packages/bundle/base/cordis.patch.yml:245-246` (subprocess).

## Maintainer verification checklist

1. **Confirm the flag is unconditional and load-bearing.**
   ```sh
   grep -rn "BREAKAWAY_OK" packages/subprocess/win32-process/src
   ```
   Expect exactly two hits: the constant in `abi.ts` and the flags `OR` in
   `process.ts`. Confirm no call site ever clears it.

2. **Confirm the missing capabilities are absent from the binding table.**
   ```sh
   grep -rniE "completionport|GetConsoleMode|WaitChain|RmStart|rstrtmgr|ntdll|NtQueryInformationProcess" \
     packages/subprocess/win32-process/src
   ```
   Expect no hits. Then confirm the accounting classes:
   `grep -n "JobObject" packages/subprocess/win32-process/src/abi.ts` — only
   classes 1 and 9 plus their layouts.

3. **Confirm neither breakaway limit is needed to nest.** Create an outer job,
   create a child inside it, then create an inner job and assign that child to
   it: `AssignProcessToJobObject` succeeds on Windows 8+ with no breakaway flag
   on either job. Now set `JOB_OBJECT_UILIMIT_*` through
   `JobObjectBasicUIRestrictions` on the inner job and repeat: expect
   `ERROR_ACCESS_DENIED` (5). Delete the UI limits and the assignment succeeds
   again — that pair is the whole nesting rule.

4. **Observe the assignment window.** Build the committed ABI probe from a
   source checkout (the npm tarball ships `src/` but no `verify/`, so
   `verify/abi-probe.cpp` comes from the repository) and run the breakaway
   experiment:
   ```sh
   g++ -std=c++20 -municode -O2 -o <tmp>/abi-probe.exe \
     packages/subprocess/win32-process/verify/abi-probe.cpp
   <tmp>/abi-probe.exe
   ```
   Then start a child under a job carrying
   `KILL_ON_JOB_CLOSE | BREAKAWAY_OK`, have that child spawn a grandchild with
   `CREATE_BREAKAWAY_FROM_JOB`, and sample
   `QueryInformationJobObject(JobObjectBasicAccountingInformation).ActiveProcesses`.
   Expect `0` while the grandchild is still running — the state the current
   runner reads as "tree is gone".
