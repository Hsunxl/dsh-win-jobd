# win-broker

Wave 1 unit W1: atomic Job membership, the helper broker, and the log quota.

```
cargo test -p win-broker --offline
```

## What this crate owns

| piece | entry point | contract |
| --- | --- | --- |
| atomic spawn | `spawn::spawn_atomic`, `spawn::spawn_with_flags` | R5: the child is born inside its Job |
| ConPTY spawn | `conpty_spawn::spawn_conpty`, `close_conpty_on_thread` | R4: no process group, `0x03` interrupt, dedicated close thread |
| log quota | `logsink::LogSink::start` | `output_bytes_cap`, one `Quota` event, drain to EOF |
| broker worker | `broker::run_broker_worker` | R5: duplicate, create with `PARENT_PROCESS`, close |

## Atomic membership

`spawn_atomic` uses `STARTUPINFOEXW` with `PROC_THREAD_ATTRIBUTE_JOB_LIST`, so the child is a Job
member before its first instruction. The three-step `CREATE_SUSPENDED` + `AssignProcessToJobObject`
sequence is *refused* (`CREATE_SUSPENDED` in the extra flags is an `InvalidRequest`), because a
suspended child that runs between the two calls is uncontained.

Measured facts it relies on (see `crates/win-ffi/PROBES.md`, probe P2):

- the Job handle in `JOB_LIST` is resolved in the process that calls `CreateProcessW`, not in the
  `PARENT_PROCESS`;
- attribute values must outlive the call (`win-ffi` boxes them; a stack local fails with
  `ERROR_INVALID_HANDLE`);
- `PARENT_PROCESS` needs `PROCESS_CREATE_PROCESS`;
- a `PARENT_PROCESS` that already lives in a Job drags the child into that Job as well.

Returned: `pid`, the identity triple `(pid, NtQueryInformationProcess(92), GetProcessTimes.creation)`,
the `JobObject` (ownership moves to the caller), and the parent read ends of the stdout/stderr pipes.
The child stdin is a pipe whose write end is closed immediately, so a child that reads stdin sees EOF
instead of blocking a test or a gate.

### `CREATE_NO_WINDOW` puts `conhost.exe` inside the Job

Pipe mode defaults to `CREATE_NEW_PROCESS_GROUP | CREATE_UNICODE_ENVIRONMENT` and deliberately
**omits** `CREATE_NO_WINDOW`: that flag would give the job its own hidden console, and a
`CTRL_BREAK_EVENT` raised from the sidecar then never reaches the child (measured: the raise returns
`TRUE` while the child handler never fires). Sharing the sidecar console keeps the polite stop path
real; stdio is redirected to pipes, so nothing leaks onto that console.

If a caller opts into `CREATE_NO_WINDOW` through `spawn_with_flags`, the measured consequence on
Windows 11 26300 is that the console host is itself a Job member. Therefore

- `ActiveProcesses` counts `conhost.exe` (a single console child reports 2, not 1),
- `ActiveProcesses` reaches zero a variable delay after the root process exits,
- gates and disposers must **poll for zero** instead of treating the root exit as the tree exit.

`spawn_with_flags(request, DETACHED_PROCESS)` gives a conhost-free Job when a test needs a
deterministic zero.

### Control pipe ACL and handle validation

The helper's control pipe is created with the same SDDL the server's main pipe uses,
`D:P(A;;GA;;;OW)(A;;GA;;;SY)` (owner and LocalSystem, full access). Without it the pipe would take
the creator's default DACL, which is not the same grant.

Spawn requests arrive as plain integers, so `plan_request` asks `GetHandleInformation` about every
non-sentinel stdio value and about a non-zero `job_handle`. A closed, forged or foreign value is
`ERR_INVALID_REQUEST` before it can reach `HANDLE_LIST` or `AssignProcessToJobObject`.

## Log quota

`LogSink::start(reader, log_path, cap, tx)` spawns one thread that loops on a blocking `ReadFile`:

- appends to `log_path` (parent directories created, opened with
  `FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE` so `read_output` and rotation never
  conflict with the writer),
- counts `output_bytes_written` (never above `cap`),
- on reaching `cap`: drops the rest, sends `LogEvent::Quota` exactly once, and keeps draining to EOF,
- sends `LogEvent::Ended { exit_code: None }` at EOF (the settler fills in the exit code),
- never panics: a broken pipe is EOF, and a full disk flips `write_failed()` while the drain continues
  so the child never blocks on a full pipe.

## ConPTY (measured caveat)

`spawn_conpty` creates the pseudo console, drops the parent copies of the console input *read* side and
console output *write* side immediately, spawns into the Job through `PSEUDOCONSOLE` + `JOB_LIST`,
and hands back the host pipe ends plus the console. `close_conpty_on_thread` closes the console on a
dedicated thread; `interrupt_conpty` writes the `0x03` byte instead of raising a console control
event.

**Measured limitation of this host (Windows 11 26300):** the child is created and joins the Job, but it
then exits with `STATUS_DLL_INIT_FAILED` (`0xC0000142`) and nothing reaches the console output pipe.
Reproduced with a bare `spawn_with_attributes` carrying only `PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE` — no
`JOB_LIST`, no Job object, stock `win-ffi` path — so it is not caused by this crate. `tests/conpty_spawn.rs`
therefore asserts the structural contract (spawn, identity, Job membership at creation, the `0x03`
interrupt, the dedicated-thread close, the Job emptying) and only asserts captured output when a console
actually attached.

## Broker worker

`dsh-win-jobd --broker-worker` runs `run_broker_worker(stdin, stdout)`: one JSON request per line,
one JSON reply per line, flushed per reply. A request is flat:

```json
{"command":"cmd.exe /c exit 0","cwd":"C:/temp","env":{"A":"1"},"job_handle":0,"stdio":[4,5,6],"flags":0}
```

A reply is `{"ok":bool,"pid":u32,"last_error":u32}` plus optional `error`, `process_seq` and
`creation_time_100ns` (read from the returned process handle, which closes the pid-recycling window).

The loop, all under one process-wide mutex:

1. `DuplicateHandle` the three stdio handles, inheritable, `DUPLICATE_SAME_ACCESS`,
2. `CreateProcessW(EXTENDED_STARTUPINFO_PRESENT)` with `PARENT_PROCESS` = this broker and
   `HANDLE_LIST` = exactly those three duplicates,
3. close the duplicates immediately with `DUPLICATE_CLOSE_SOURCE`.

`HANDLE_LIST` filtering (R5): every value `<= 0` is dropped (null, `INVALID_HANDLE_VALUE`, and the
negative pseudo-handle space including `GetCurrentProcess()` and the standard handles), repeats are
dropped, and a request that does not end up with three distinct live handles is answered `ok=false`
with `ERROR_INVALID_PARAMETER` instead of putting a dead value into the list. A negative `job_handle`
is refused for the same reason: it is a pseudo handle, not a Job.

The broker never creates or joins a Job of its own, so the only Job that can reach `JOB_LIST` is the
one the request names. `broker_is_job_free()` reports whether this process is job-free; if it is not,
every child it creates is nested in the broker Job too (measured, P2 case c).

## Redlines

`src/audit.rs` greps the sources of this crate (embedded with `include_str!`) and fails the test suite if
any forbidden constant comes back: the breakaway limits, UI restrictions, the job time limit and its
notification, `WaitForSingleObject`, `GenerateConsoleCtrlEvent`, the ctrl-c event, or a direct
`TerminateProcess` / `TerminateJobObject` call. Those checks are *negative*, so they read the
comment-stripped source: prose may explain a redline, code may not break it.

The positive half is asserted on behaviour, because a text scan is satisfied by a comment (the
`CREATE_NO_WINDOW` claim was documented as a default flag while the code omitted it, and the scan
still passed):

| redline | what the test reads |
| --- | --- |
| `JOB_LIST` / `PARENT_PROCESS` | the `SpawnOptions` handed to `CreateProcessW` (`spawn_options_for`), plus the child's real parent pid in `tests/broker_worker.rs` |
| `kill_on_close` | `QueryInformationJobObject` on the Job `managed_job()` creates: the flag must be the only limit set |
| `DUPLICATE_CLOSE_SOURCE` | the duplicate is queried with `GetHandleInformation` after the drop path and must be closed |
| `pseudo_console` / `0x03` | `conpty_creation_flags()` and `CONPTY_INTERRUPT_BYTE` values |
| log share mode | a plain `read_to_string` while `LogSink` still holds the write handle |

The frozen `docs/INTERFACES.md` signatures are still checked by compiling against them.

## Tests

| file | what it proves |
| --- | --- |
| `tests/spawn_atomic.rs` | `IsProcessInJob` is true right after the spawn; `ActiveProcesses` reaches zero (pipe mode with conhost, and `DETACHED_PROCESS` without); both output streams arrive; `CREATE_SUSPENDED` is refused |
| `tests/log_sink.rs` | 200 KiB through a 64 KiB cap: one `Quota`, log on disk equals the cap, `Bytes` stops at the cap, append keeps earlier bytes |
| `tests/broker_worker.rs` | one reply per request line, garbage lines answered and survived, `CREATE_SUSPENDED` refused, handle filtering, wire shape |
| `src/*` unit tests | flags per mode, `environment_block`, `cwd_string`, redline audit, frozen signatures |
