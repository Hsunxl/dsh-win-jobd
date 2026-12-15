# Job nesting: the daemon's own Job membership

Status: decided in wave 3 (task-2). Applies to `dsh-win-jobd --serve`.

## Decision: warn loudly and keep serving

When `dsh-win-jobd --serve` starts inside an existing Job, it:

1. prints one structured JSON warning line to stderr (before the boot fingerprint);
2. carries `"job_nesting":{"in_job":true,"policy":"warn_continue"}` in the one-line stdout
   banner;
3. **keeps serving** — no exit-code change, no request refused, no new CLI flag.

On a job-free host the banner field is `{"in_job":false,"policy":"warn_continue"}` and stderr
carries no `job_nesting` line. If `IsProcessInJob` itself fails, the daemon reports `in_job: null`
with `"detect_error":<win32 code>` and still serves: the probe is a diagnostic, not a guard.

The decision is recorded in `docs/JOBD_CLI.md` as an additive banner field and an additive stderr
diagnostic; the frozen keys (`pipe`, `token`, `lock`, `pid`, `proto_version`), the lock file and the
exit-code table (0, 2, 3, 4) are unchanged.

## Why not refuse to serve

- **A refusal would break every host that runs its process tree in a Job.** This is not
  hypothetical: in the wave-3 development host the tool shell, the test process and every daemon it
  spawned were already Job members (measured:
  `cargo test -p win-broker --offline --test broker_worker the_broker_can_report_whether_it_lives_in_a_job -- --nocapture`
  printed `note: this test process is job-free = false`). A process inside a Job cannot create a
  job-free child (`CREATE_BREAKAWAY_FROM_JOB` was attempted as a probe and the child still reported
  `IsProcessInJob = true`), so refusing would fail every real-process test and every gate launched
  from such a host. `tools/gate-client.mjs` and `packages/dsh-win-jobd` were left untouched and parse
  the additive banner as before (evidence below).
- **The frozen exit-code table has no "nested" code.** `docs/JOBD_CLI.md` freezes 0, 2, 3 and 4, and
  clients classify startup through those codes plus the first stderr JSON error line
  (`{"error":...,"message":...}`). A refusal would either overload an existing code or add a new one
  to a frozen contract and require JS changes outside this task's write scope.
- **Nested Jobs work on Windows 8+.** Measured on Windows 11 26300 (`crates/win-ffi/PROBES.md` P2):
  the caller was already in a Job and `PROC_THREAD_ATTRIBUTE_JOB_LIST` still placed the child in the
  requested Job (`create=true last_error=0 is_in_job_before/after=Some(true)` for all four cases).
  Refusing would trade a usable, now-visible configuration for an outage.
- **The sidecar's own containment proof is unaffected.** The per-job Job still contains every
  managed child; `ActiveProcesses == 0` on that Job remains proof for that Job. What changes is who
  else can kill the tree and what limits apply (below).

## What the daemon prints and where the code lives

Detection is the same kernel query `win_broker::broker_is_job_free()` makes:
`win_ffi::job::is_in_job(Handle::NULL, current_process)` (`IsProcessInJob(NULL, GetCurrentProcess)`).
The helper broker is a normal child of the daemon (`BrokerClient::start` passes no `JOB_LIST` of its
own), so it inherits the daemon's Job; "daemon in a Job" therefore implies "broker and managed
children in that Job too".

Stderr, exactly one line, only when nested or when the probe failed, compact JSON:

```json
{"event":"job_nesting","in_job":true,"level":"warn","message":"daemon is running inside an existing Job: the helper broker and every managed child inherit it, children sit in two Jobs, and the daemon dies with the outer Job; serving anyway (docs/JOB_NESTING.md)","policy":"warn_continue"}
```

When the query fails the line carries `"in_job":null` and `"detect_error":<raw Win32 code>`.

Banner (always present, additive):

```json
"job_nesting":{"in_job":true|false|null,"policy":"warn_continue"}
```

plus `"detect_error":<code>` inside the object when the probe failed.

The warning is printed **after** the banner and **before** the boot fingerprint, so startup-failure
paths (which print one JSON error line and exit) never emit it and keep their first-line contract.

Implementation: `crates/dsh-win-jobd/src/job_nesting.rs` (probe, banner field, diagnostic line, unit
tests); wired at the top of `serve_sidecar` in `crates/dsh-win-jobd/src/main.rs`.

## Consequences of running nested

- **Two Jobs per managed child.** Each child is a member of its per-job Job *and* of the outer Job
  (measured: `crates/win-ffi/PROBES.md` P2 case c — a parent inside a Job pulls its child into that
  Job as well; P2 also confirmed nested assignment works without any breakaway flag). Terminating the
  inner Job proves the inner tree empty; it does not remove the outer membership.
- **Daemon, broker and children die with the outer Job.** If the outer owner closes its Job with
  `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` or calls `TerminateJobObject`, the daemon, the helper broker
  and every managed child are killed together. There is no clean shutdown, no registry settle and no
  postmortem receipt; rows left in `spawning` / `working` / `uncertain` must be resolved by
  `reconcile` on the next start. The sidecar's own `KILL_ON_JOB_CLOSE` inner Job does not prevent
  this.
- **The outer Job's limits apply to everything.** Active-process, job-memory, process-memory and
  CPU-rate limits on the outer Job are charged for the daemon, the broker and all children (summed
  across the inner tree). A tight outer active-process cap can make `start_job` fail with
  `ERR_SPAWN_FAILED` even though the inner Job alone would have room.
- **No escape attempt.** The sidecar still sets neither `JOB_OBJECT_LIMIT_BREAKAWAY_OK` nor
  `JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK` (contract R3) and never passes `CREATE_BREAKAWAY_FROM_JOB`;
  the inner job has no UI restrictions, which is what keeps nesting legal. The daemon does not try to
  leave the outer Job.
- **`broker_is_job_free()` remains a self-check (wave-5 decision).** Nothing calls it at runtime:
  the helper broker is created without breakaway and receives no Job of its own, so its Job membership
  is identical to the daemon's and the daemon's startup `job_nesting` probe already covers both. The
  inheritance assumption is pinned by
  `tests/job_nesting.rs::helper_broker_inherits_the_daemons_job_membership`, and the `win-broker`
  test still asserts the self-check call works. If a future change ever spawns the broker in a
  breakaway Job of its own, the helper must call `broker_is_job_free()` before serving.

## Parser compatibility (no JS changes were needed)

- `tools/gate-client.mjs` (`launchSidecar`): reads the first stdout line, `JSON.parse`s it, requires
  `parsed.pipe` to be a non-empty string, and ignores every other key. stderr is accumulated
  verbatim and only reported in failure `detail` (`docs/GATES.md`); it is never parsed on a
  successful start.
- `packages/dsh-win-jobd/src/launch.mjs` (`readStartupBanner`): requires `banner.pipe`; reads
  `token`, `lock`, `pid` when present; extra banner keys are ignored; stderr is forwarded to
  `onStderr` with no parsing. `packages/dsh-win-jobd/src/pipe.mjs` reads the lock file, whose shape
  did not change.
- `tools/mock-sidecar.mjs` and the adapter tests use their own banner fixtures without
  `job_nesting`; the field is additive, so nothing there needs to change.

Runtime checks against the real binary (job-bound host, debug build):

```text
$ node <compat-check>.mjs   # imports the two parsers above
adapter readStartupBanner: accepted banner with job_nesting
gate-client launchSidecar: real banner parsed, in_job=true, stderr warning captured
```

and the adapter's own banner test still passes alone:

```text
$ node --test --test-name-pattern "launchSidecar reads the banner" test/wave2.test.mjs
✔ adapter: launchSidecar reads the banner from a --serve child with the same hidden options
ℹ pass 1 / fail 0
```

(The full adapter suite at the time of writing was red on an unrelated in-flight change to
`packages/dsh-win-jobd/src/registry.mjs` by another task; that file was not touched here.)

## Test evidence

All commands run from the repository root with `--offline` and `RUST_TEST_THREADS=2`.

### Unit tests (`crates/dsh-win-jobd/src/job_nesting.rs`)

`cargo test -p dsh-win-jobd --offline --lib job_nesting` — 4 passed, 0 failed:

- `detection_agrees_with_the_kernel_query`: `JobMembership::detect_current()` matches a direct
  `is_in_job(NULL, current_process)` call.
- `job_free_banner_is_false_and_emits_no_diagnostic`: banner field is exactly
  `{"in_job":false,"policy":"warn_continue"}` and `diagnostic_line()` is `None`.
- `in_job_banner_is_true_and_the_diagnostic_is_one_json_line`: banner field has `in_job:true`; the
  diagnostic is one line of valid JSON with `level=warn`, `event=job_nesting`,
  `policy=warn_continue`, `in_job=true` and a message naming the Job and the two-Job consequence.
- `an_unanswered_probe_is_reported_as_unknown_not_as_job_free`: `Unknown(5)` yields
  `in_job:null`, `detect_error:5` in both banner field and warning line.

### Real-process integration tests (`crates/dsh-win-jobd/tests/job_nesting.rs`)

`cargo test -p dsh-win-jobd --offline --test job_nesting -- --nocapture` — 3 passed, 0 failed
(0.66 s on the wave-5 run; the two startup tests include a 250 ms post-boot stderr drain):

- `a_nested_daemon_warns_in_stderr_and_banner_and_keeps_serving` launches the real binary with
  `win_ffi::process::spawn_with_attributes` and `PROC_THREAD_ATTRIBUTE_JOB_LIST = [test JobObject]`,
  so the daemon is born inside the test-created Job (no assign-after-spawn window), with
  `CREATE_NO_WINDOW` and piped stdio. It asserts: the kernel reports the daemon in the test Job and
  in some Job; the banner keeps the frozen keys and carries
  `job_nesting = {"in_job":true,"policy":"warn_continue"}`; stderr has exactly one `job_nesting`
  warning line (fields checked) followed by the unchanged boot fingerprint; the process is still
  alive (`GetExitCodeProcess == STILL_ACTIVE`); `hello` + `list_jobs` succeed over the real named
  pipe; teardown is `TerminateJobObject`.
- `a_plain_daemon_reports_whether_the_host_already_puts_it_in_a_job` launches the binary through a
  plain `std::process::Command` with no explicit Job. On a job-free host it asserts
  `job_nesting.in_job == false`, no `job_nesting` stderr line, and a serving handshake. **In the
  wave-3 development host the test host itself is inside a Job**, so the daemon inherits that Job and
  the same test asserts the inherited-membership branch (`in_job:true`, one warning line) instead and
  prints `note: the test host is inside a Job; asserting the inherited-nesting branch`. A job-bound
  process cannot create a job-free child, so the false branch is unreachable from such a host and the
  automated test adapts; it is pinned in-process by the
  `job_free_banner_is_false_and_emits_no_diagnostic` unit test and it runs unchanged on a job-free
  host.
- `helper_broker_inherits_the_daemons_job_membership` (wave 5) boots the nested daemon, issues one
  pipe-mode `start_job` so the helper broker child exists, finds the daemon's direct child through
  `win_ffi::snapshot::processes()`, opens it with `PROCESS_QUERY_LIMITED_INFORMATION`, and asserts
  `IsProcessInJob(NULL, broker)` and `IsProcessInJob(outer_job, broker)` are both true. This pins the
  assumption behind keeping `broker_is_job_free()` as a library self-check.

### Full package

`cargo test -p dsh-win-jobd --offline` — 0 failed:

```text
unittests src/lib.rs:        86 passed; 0 failed
unittests src/main.rs:        0 passed; 0 failed
tests/broker_timeout.rs:      1 passed; 0 failed   (another task's concurrent test file, present in the tree)
tests/cli_smoke.rs:           6 passed; 0 failed
tests/event_stream.rs:        2 passed; 0 failed   (another task's concurrent test file, present in the tree)
tests/job_nesting.rs:         2 passed; 0 failed
tests/watchdog_surface.rs:   14 passed; 0 failed
```

Note: the `cli_smoke` cases still pass in the job-bound host, including
`serve_banner_handshake_and_list_jobs_roundtrip` (parses the new banner) and
`unusable_state_dir_exits_4_with_a_json_error_line` / `a_second_sidecar_on_the_same_pipe_exits_3`
(require the first stderr line on startup failure to be the JSON error line; the warning is printed
only after a successful banner).

### Manual captures from the development host (debug binary)

Job-bound launch (the harness shell runs the daemon in its Job):

```text
stdout: {"job_nesting":{"in_job":true,"policy":"warn_continue"},"lock":"...\\jobd.lock.json","pid":16884,"pipe":"\\\\.\\pipe\\dsh-capture-...","proto_version":1,"token":"<64 hex chars>"}
stderr: {"event":"job_nesting","in_job":true,"level":"warn","message":"daemon is running inside an existing Job: the helper broker and every managed child inherit it, children sit in two Jobs, and the daemon dies with the outer Job; serving anyway (docs/JOB_NESTING.md)","policy":"warn_continue"}
        dsh-win-jobd: sqlite=3.53.4 (...\\winsqlite3.dll) probe_ms=3000 lease_ms=15000 state_dir=... pipe=\\.\pipe\\dsh-capture-...
```

Job-free launch of the same debug binary: because a process inside a Job cannot create a job-free
child, the daemon was created once through WMI (`Win32_Process.Create`, so it is a child of the WMI
provider host instead of the job-bound shell) and stopped after the banner:

```text
stdout: {"job_nesting":{"in_job":false,"policy":"warn_continue"},"lock":"...\\jobd.lock.json","pid":31296,"pipe":"\\\\.\\pipe\\dsh-wmi-...","proto_version":1,"token":"<64 hex chars>"}
stderr: dsh-win-jobd: sqlite=3.53.4 (...\\winsqlite3.dll) probe_ms=3000 lease_ms=15000 state_dir=... pipe=\\.\pipe\\dsh-wmi-...
```

That is the no-Job normal path observed end to end: `in_job:false` in the banner and no `job_nesting`
line on stderr (only the boot fingerprint). The WMI launch was a one-off verification, not part of
the automated test (it depends on the WMI service and would be fragile in CI); the automated test
adapts to the host's own membership as described above.

### Not verified / left for integration

- The automated integration test's job-free branch on a job-free host: the behavior itself is
  confirmed by the one-off WMI launch above and by unit tests; what remains unexercised here is that
  test branch itself, because the development host is Job-bound.
- `cargo build --release --offline` and gates G1–G9 on the release binary: left to the lead's
  integration run.
- `docs/HANDOVER.md` §8 (the `broker_is_job_free()` bullet) and §10 backlog item 2 still describe the
  pre-wave-3 state; they are outside this task's write scope.
- `crates/dsh-win-jobd/tests/cli_smoke.rs` could be extended to assert the new banner field on a
  normal boot; it is outside this task's write scope.
