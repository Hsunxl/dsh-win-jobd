# Windows: six Win32 capabilities `dsh-win32-process` cannot express, plus a proposal to move the deep water into a sidecar

> Issue draft for `deepseek-ai/deepseek-harness`.
> Every `<path>:<line>` below is relative to the **upstream** repository, not to
> the project that produced this draft: `packages/` holds the harness packages
> and `vendor/` holds the vendored cordis packages. Line numbers refer to the
> sources published inside the `0.3.0-rc.1` npm packages, which ship `src/`
> alongside `lib/`.

## Summary

On Windows the background-job path is built from
`packages/subprocess/win32-process` primitives plus the `ctx.jobs` and
`ctx.subprocess` seams. The primitives are careful, but they can only express a
subset of what job control needs, and one flag they always set makes "the job is
empty" an unsound claim. Two things are worth changing upstream:

1. **Fix the flag.** Every Job is created with
   `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_BREAKAWAY_OK`
   (`packages/subprocess/win32-process/src/process.ts:345`, constant at
   `packages/subprocess/win32-process/src/abi.ts:38`, documented at
   `packages/subprocess/win32-process/README.md:31`). Any descendant started
   with `CREATE_BREAKAWAY_FROM_JOB` leaves the job, so
   `ActiveProcesses == 0` no longer proves the tree is gone — and that is
   exactly the signal the runner polls
   (`packages/subprocess/win32-process/src/process.ts:609-621`).
2. **Externalize the rest.** Six capabilities that Windows job control needs
   are absent. Rather than growing Koffi bindings indefinitely, move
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
  `packages/subprocess/win32-process/src/process.ts:511`), with quiescence read
  by polling `JobObjectBasicAccountingInformation`
  (`packages/subprocess/win32-process/README.md:32`).

## The six gaps

### 1. No atomic JOB_LIST

There is no snapshot that answers "which jobs exist for this owner, and which
of them still hold processes" as one observation. `isJobEmpty()` reads the
48-byte basic accounting record one job at a time
(`packages/subprocess/win32-process/src/process.ts:609-621`,
`packages/subprocess/win32-process/src/abi.ts:44-46`), so a spawn that lands
between two reads is invisible to both. A registry that must answer
synchronously therefore needs its own mirror and a reconciliation pass, which
is state the harness should not have to invent per host.

### 2. No Helper Broker

The process that creates the child is also the process that assigns it to the
job and resumes it. If that process dies in the window between create and
assign, a suspended child survives with no job — the package documents this
itself (`packages/subprocess/win32-process/README.md:77`: *"an external
termination of the runner … can leave the suspended target behind. The package
does not claim atomic Job attachment"*). Only a separate, long-lived broker that
owns the Job handle before the target exists can close that window.

### 3. No class-8 I/O accounting

Only `JobObjectBasicAccountingInformation` (class 1,
`packages/subprocess/win32-process/src/abi.ts:40`) and
`JobObjectExtendedLimitInformation` (class 9,
`packages/subprocess/win32-process/src/abi.ts:42`) are bound. The six-field
I/O counter block (`JobObjectBasicAndIoAccountingInformation`, class 8:
read/write/other operations and read/write/other bytes) is unavailable, so a
watchdog cannot distinguish "quiet" from "blocked on a slow disk" without
sampling the child's own counters, which does not cover grandchildren.

### 4. No IOCP `ACTIVE_PROCESS_ZERO`

`JOBOBJECT_ASSOCIATE_COMPLETION_PORT` and
`JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO` are not bound anywhere in the table
(`packages/subprocess/win32-process/src/ffi.ts:301-311`), so quiescence is
discovered by a poll loop (`packages/subprocess/win32-process/README.md:32`).
Teardown cannot be event-driven, and every stop ladder has to pick an
arbitrary number of ticks before it decides the tree is gone.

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

## The breakaway flag conflicts with the teardown contract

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

Two possible fixes, in preference order:

1. Drop `JOB_OBJECT_LIMIT_BREAKAWAY_OK` from the default flags and use
   `JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK` only where a sandbox must escape an
   inherited job — silent breakaway keeps new children in the job, and an
   explicit opt-in makes the exception visible at the call site.
2. Keep the flag but stop treating `ActiveProcesses == 0` as proof of
   quiescence; require a class-8 counter sample and an
   `ACTIVE_PROCESS_ZERO` notification instead. That needs gaps 3 and 4, which is
   the argument for the split below.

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
- performs create-suspended → assign → resume, and on its own restart reconciles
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
  release-note entry and a migration note rather than a silent default.
- A broker adds a first-run install step and a pipe ACL to review. Keeping the
  in-process path as a fallback preserves current behaviour on hosts where the
  broker cannot start.
- The composition layer supports the swap without editing default rows: a row's
  `name` is an assertion, not an override
  (`vendor/include/src/patch.ts:156-158`), and a second provider for the same
  service is refused (`vendor/cordis/src/reflect.ts:337`). So an override is
  "disable the default row by id, then insert the replacement", where the
  defaults are `packages/bundle/base/cordis.patch.yml:96-97` (jobs) and
  `packages/bundle/base/cordis.patch.yml:248-249` (subprocess).

## Maintainer verification checklist

1. **Confirm the flag is unconditional and load-bearing.**
   ```sh
   grep -rn "BREAKAWAY_OK" packages/subprocess/win32-process/src
   ```
   Expect exactly two hits: the constant in `abi.ts` and the flags `OR` in
   `process.ts`. Confirm no call site ever clears it.

2. **Confirm the six capabilities are absent from the binding table.**
   ```sh
   grep -rniE "completionport|GetConsoleMode|WaitChain|RmStart|rstrtmgr|ntdll|NtQueryInformationProcess" \
     packages/subprocess/win32-process/src
   ```
   Expect no hits. Then confirm the accounting classes:
   `grep -n "JobObject" packages/subprocess/win32-process/src/abi.ts` — only
   classes 1 and 9 plus their layouts.

3. **Observe the quiescence hole.**
   Build the committed ABI probe from a source checkout (the npm tarball ships
   only `lib/`, so `verify/abi-probe.cpp` comes from the repository) and run the
   breakaway experiment:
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