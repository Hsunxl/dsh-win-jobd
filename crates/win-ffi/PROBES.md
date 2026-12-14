# win-ffi probes (measured, not assumed)

Host: Windows 11 `10.0.26300.10251`, rustc `1.100.1`, host triple `x86_64-pc-windows-gnu`,
`.cargo/config.toml` rustflags `-C link-self-contained=yes`. The crate has **no dependencies**;
every DLL is bound with `#[link(kind = "raw-dylib")]`.

Reproduce:

```
cargo test -p win-ffi --offline                                  # 37 lib + 5 smoke + P1 + P2
cargo test -p win-ffi --offline --test p1_sqlite -- --nocapture
cargo test -p win-ffi --offline --test p2_job_list_parent -- --nocapture
```

## P1 — `winsqlite3.dll`: WAL + prepared statements

Real experiment: temporary on-disk database, `PRAGMA journal_mode=WAL`, `PRAGMA synchronous=NORMAL`,
`CREATE TABLE`, prepared `INSERT` (`bind_int64` + `bind_text`), prepared `SELECT` readback, then a
close/reopen to prove WAL is persistent in the database header.

Measured output:

```
P1 winsqlite3 libversion = 3.53.4
P1: journal_mode=wal, synchronous=NORMAL, prepared insert/select OK, libversion=3.53.4
test result: ok. 1 passed; 0 failed
```

Conclusion: `winsqlite3.dll` (3.53.4) supports WAL and prepared statements; `journal_mode` reports
`wal` for the open connection and after reopen, `PRAGMA synchronous` reports `1` (NORMAL). The
registry can use `SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE` plus WAL and `busy_timeout`.

## P2 — where is `PROC_THREAD_ATTRIBUTE_JOB_LIST` resolved?

Setup: the caller is the test process; the parent is `ffi-sleeper.exe 30000` (same image as the
children). Every case passes `JOB_LIST = [job held by the caller]`; cases b/b2/c additionally pass
`PARENT_PROCESS = parent sleeper`. `DETACHED_PROCESS` avoids a console host in the job.

Measured output (one run; pids vary):

```
P2 caller(pid=30532) already in a job = true
P2 parent sleeper pid=23072
P2 a: JOB_LIST only: create=true last_error=0 is_in_job_before=Some(true) is_in_job_after=Some(true) child_ppid=Some(30532)
P2 b: JOB_LIST + PARENT_PROCESS (suspended): create=true last_error=0 is_in_job_before=Some(true) is_in_job_after=Some(true) child_ppid=Some(23072)
P2 b2: JOB_LIST + PARENT_PROCESS (running): create=true last_error=0 is_in_job_before=Some(true) is_in_job_after=Some(true) child_ppid=Some(23072)
P2 c: JOB_LIST + PARENT_PROCESS that is itself in a job: create=true last_error=0 is_in_job_before=Some(true) is_in_job_after=Some(true) child_ppid=Some(23072)
P2 parent-in-parent-job=Some(true) child-in-parent-job=Some(true)
test result: ok. 1 passed; 0 failed
```

Answer: **the Job handle in `JOB_LIST` is resolved by the caller** (the sidecar process that calls
`CreateProcessW`), not by the `PARENT_PROCESS` target. Evidence: in (b)/(b2) the child's real parent
is the sleeper (`child_ppid=23072`) yet the child is inside the job whose handle only the caller
holds; a parent-resolved handle could not have produced that membership. `CREATE_SUSPENDED` has no
effect on the resolution (member before and after `ResumeThread`).

Reliability on 26300: every `CreateProcessW` call in the four probe cases returned success with
`GetLastError = 0`; `IsProcessInJob` was stable before and after resume. Two invariants were
required and are now enforced by the wrapper:

1. Attribute *values* must outlive `CreateProcessW`, not just `UpdateProcThreadAttribute`.
   Passing a stack local for `PARENT_PROCESS` made the later `CreateProcessW` fail with
   `ERROR_INVALID_HANDLE (6)`; `AttributeList` now boxes the value so its address is stable.
2. The `PARENT_PROCESS` handle needs `PROCESS_CREATE_PROCESS`. A one-off probe opened the same
   parent three ways: `PROCESS_ALL_ACCESS` -> spawn OK, `PROCESS_CREATE_PROCESS` -> spawn OK,
   `PROCESS_QUERY_LIMITED_INFORMATION` -> `UpdateProcThreadAttribute` OK but `CreateProcessW`
   fails with `ERROR_ACCESS_DENIED (5)`.

Side effect the broker must know about: if the `PARENT_PROCESS` target is itself inside a job, the
child is additionally assigned to that job (case c: `child-in-parent-job=true`). The broker must not
already live in a job whose limits would leak into sidecar jobs, or it must accept the nesting.
Nested jobs are fine on this build: the caller was already in a job and `JOB_LIST` still applied.

Not concluded (no test, do not claim): behaviour when caller and parent live in different terminal
sessions, and whether a job-bound parent's job is joined when the caller cannot open that job.

## Additional measured facts baked into the implementation

### `NtQueryInformationProcess` process sequence number

`ProcessSequenceNumber` is class **92** on 26300 (class 91 is `STATUS_INVALID_INFO_CLASS`). It
requires a buffer of **exactly 8 bytes**: 128 bytes returns `STATUS_INFO_LENGTH_MISMATCH`; 8 bytes
returns the `ULONGLONG`. The value is a boot-wide monotonic counter: two consecutive spawns measured
`162072` then `162073`. `PROCESS_QUERY_LIMITED_INFORMATION` is sufficient.

### Wait-chain traversal lives in `advapi32.dll`

`GetProcAddress(kernel32, "OpenThreadWaitChainSession")` fails on 26300; `advapi32.dll` exports
`OpenThreadWaitChainSession`, `GetThreadWaitChain`, `CloseThreadWaitChainSession` and
`RegisterWaitChainCOMCallback`. The bindings are therefore in `sys::advapi32`.

### Wait-chain traversal is not concurrency-safe

A four-thread barrier probe calling `GetThreadWaitChain` concurrently returned
`ERROR_INVALID_PARAMETER (87)` and then crashed with `STATUS_ACCESS_VIOLATION` (`0xC0000005`).
Serializing all three WCT entry points through one process-wide mutex made 4 x 2000 iterations pass.
`wct` now takes that lock for `open`, `get_thread_wait_chain` and `close`.

### Job notifications and `GetQueuedCompletionStatus`

Matches the Windows docs and a packet dump: the message identifier arrives in
`lpNumberOfBytesTransferred`, the process id (or `0` for job-level events) in `lpOverlapped`, and the
association key in `lpCompletionKey`. Measured packets after `TerminateJobObject` on two children:
`{key=0x5EED, bytes=6 (NEW_PROCESS), overlapped=<child pid>}` twice, then
`{key=0x5EED, bytes=4 (ACTIVE_PROCESS_ZERO), overlapped=0}`. `CompletionPacket::job_notification()`
implements this mapping; it must only be used with keys that belong to a job association.

### `CREATE_NO_WINDOW` still creates a console host inside the job

Spawning two console children into a job with `CREATE_NO_WINDOW` made the job report 4 processes: the
two sleepers plus two `conhost.exe`. With `DETACHED_PROCESS` the job reports exactly 2. Probes and
the sidecar's `ActiveProcesses` accounting must either use `DETACHED_PROCESS` for pipe-mode jobs or
expect conhost to be part of the tree.

### ABI checks

`sys::tests::abi_sizes_match_windows_x64` asserts every structure size used across the FFI boundary
(`STARTUPINFOEXW` 112, `PROCESS_INFORMATION` 24, `OVERLAPPED` 32, `IO_COUNTERS` 48,
`JOBOBJECT_EXTENDED_LIMIT_INFORMATION` 144, `MIB_TCPROW_OWNER_PID` 24, `RM_PROCESS_INFO` 668,
`WAITCHAIN_NODE_INFO` 280, ...). The TCP row initially shipped 5 DWORDs instead of 6; the
`listen`-port probe caught it (empty result), and the owning-pid field fixed the mapping.
