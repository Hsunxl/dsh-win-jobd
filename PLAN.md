# dsh-win-jobd — plan

Out-of-process Windows Job custody, kernel stall attribution, and provable quiescence daemon for
DeepSeek Harness. It picks up where a deadline guard stops: the child tree is reaped and proven
empty even after the host and its runner are gone. Override the default `ctx.jobs` provider via
Cordis composition (`disabled: true` + `insert`); zero edits to DSH core or `dsh-flash-presets`.

## Constraints (hard)

- Rust only, `x86_64-pc-windows-gnu` host, `-C link-self-contained=yes` in `.cargo/config.toml`.
- Win32 through `#[link(kind = "raw-dylib")]`; no WinSDK `.lib`, no C compiler, no `cc` crate.
- SQLite through `winsqlite3.dll` (raw-dylib), WAL + `synchronous=NORMAL`, single writer.
- No dependency on any agent-host source tree; the JS adapter is a separate plugin package.
- Privacy: no user paths, private agent names, or private channel names in tracked files.

## Waves

| Wave | Units | Exit criteria |
| --- | --- | --- |
| W0 | `jobd-proto`, `win-ffi` | frozen enum/params, framing tests, FFI probes recorded |
| W1 | `win-broker` | atomic `JOB_LIST`, broker handoff, ConPTY/overlapped pipe, log quota |
| W1 | `win-probes` | class-8 I/O delta, handle count, listening ports, WCT cycle, echo-input, template novelty |
| W1 | `dsh-win-jobd` | SQLite registry + fencing CAS + reconcile + hardened pipe server + 3-stage shutdown |
| W1 | `packages/dsh-win-jobd` | `JobRegistry` subclass over the pipe + upstream issue draft |
| W2 | hardening + P1-B | 8 live gates on Win11 real processes, broker in serve, winsqlite3 System32 pin |

## Acceptance gates (G1-G9, real Win11 processes)

1. `G1_50_CONCURRENT_EOF` — 50 parallel short `git status` + 2 long jobs, 50/50 exit 0, no EOF hang.
2. `G2_CRASH_RECONCILE_STOP` — kill the client, reattach, `reconcile` matches `process_seq`, `stop_job` reaches `ActiveProcesses == 0`.
3. `G3_OUTPUT_QUOTA_BOMB` — tight log cap, flood, log on disk `<= cap + slack`, job stops itself.
4. `G4_TREE_IMMEDIATE_RMDIR` — 3-level tree holding cwd; right after `stop_job` returns `cancelled`, `remove_dir_all` succeeds.
## Status (wave 1 landed)

| Unit | Files | Tests |
| --- | --- | --- |
| `jobd-proto` (frozen contract) | 6 | 9 |
| `win-ffi` (raw-dylib bindings + 2 probes) | 22 | 46 |
| `win-broker` (atomic spawn, broker, log sink) | 14 | 48 |
| `win-probes` (class-8, ports, WCT, novelty) | 6 | 12 |
| `dsh-win-jobd` (registry, pipe server, stop) | 21 | 58 |
| `packages/dsh-win-jobd` (Node) | 20 | 90 (node --test) |

P0 gates on Windows `10.0.26300.10251`, real processes:

| Gate | Result | Observed |
| --- | --- | --- |
| G1 50 concurrent + 2 long | PASS 6.2 s | 52/52 accepted, 50/50 exit 0, `max_read_ms=42`, long jobs stoppable |
| G2 crash reconcile + stop | PASS 2.5 s | reattach, `process_seq_matched=true`, verdict `alive`, `active_processes_after == 0` |
| G3 output quota bomb | PASS 29.6 s | 16 MiB cap hit exactly (`peak == final == 16777216`), self-settled `cancelled` on quota |
| G4 tree immediate rmdir | PASS 0.46 s | 3-level tree, `stop_ms=69`, `rm` 2 ms after `stop_job` returned cancelled |

179 Rust tests plus 90 Node tests pass on the same tree (`cargo test --workspace --offline`).

## ConPTY (fixed, proven)

A child used to exit `0xC0000142` with an empty output pipe. Two shape errors were responsible and
both are now covered by `crates/win-broker/tests/conpty_live.rs`:

1. `PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE` takes the `HPCON` **by value** (`lpValue = hPC`, `cbSize = 8`).
   Handing over `&hpc` is what produced `STATUS_DLL_INIT_FAILED`, even with no Job and no other
   attribute.
2. The child needs `STARTF_USESTDHANDLES` with three null handles, or it runs with dead standard
   handles: shell detected (exit 0) but `echo` never reached the console, while `echo x > CONOUT$`
   did render — the console was attached, the std handles were not.

Evidence: `conpty_live` proves console output (`CONPTY_LIVE_READY`) and a `0x03` stop that empties
the Job. Inheritance stays off, and the pseudo console is not combined with `PARENT_PROCESS` or
`HANDLE_LIST`.

## Stop path

- Pipe jobs now share the sidecar console instead of asking for `CREATE_NO_WINDOW`; the polite
  `CTRL_BREAK` reaches the child, which is why `stop_ms` fell from ~6.2 s to 69 ms.
- `wait_for_empty` stops spending the budget once `ActiveProcesses` stops moving, so a tree that
  ignores the signal is swept after ~500 ms instead of blocking the full grace period.
- Terminate runs under the launch fence (`win-broker::fence`): spawns hold the gate shared across
  `CreateProcessW` + `JOB_LIST`, terminates hold it exclusive and wait for the member process
  handles to signal before `TerminateJobObject`.

## Wave-2 surfaces (landed)

| Surface | Contract |
| --- | --- |
| `winsqlite3` | resolved with `LoadLibraryExW(LOAD_LIBRARY_SEARCH_SYSTEM32)` + `GetProcAddress` vtable; measured module `C:\Windows\System32\winsqlite3.dll`, `3.53.4` |
| Pipe spawn | through a live broker worker (`PARENT_PROCESS` + serialised `DuplicateHandle` + `HANDLE_LIST` + `JOB_LIST`); ConPTY stays direct |
| Identity | `(pid, process_seq, creation_time)` verified before any signal or tree sweep |
| Lease | `--lease-ms` (default 15000) renewed on real progress; `--probe-interval-ms` (default 3000) |
| Watchdog | `working -> suspected_stall -> input_required`; verdicts applied by CAS on `fencing_token`, stale `-32009`; `TERMINATE_AND_POSTMORTEM` persists `failure_class=watchdog_terminated` |
| Monitor | `monitor_job` wakes on a condvar push: measured 0.90-1.04 ms, G8 watches it beat a competing reader |
| Adapter | `monitor()`, `writeStdin()`, `applyWatchdogVerdict()`, `watchdogReviewer`; spawns with `windowsHide`, never `detached` |

## Nine gates on the release binary

`node tools/run-gates.mjs --exe target/release/dsh-win-jobd.exe` on Windows `10.0.26300.10251`:

| Gate | Result | Observed |
| --- | --- | --- |
| G1_50_CONCURRENT_EOF_BROKER | PASS 15.6 s | 52 accepted, 50/50 exit 0, broker pid 660, handle delta 8 (limit 8) |
| G2_CRASH_RECONCILE_STOP | PASS 2.5 s | reattach, `process_seq_matched=true`, `active_after=0` |
| G3_OUTPUT_QUOTA_BOMB | PASS 40.3 s | peak == final == `16777216` |
| G4_TREE_IMMEDIATE_RMDIR | PASS 0.5 s | `stop_ms=68`, `rm_ms=3` |
| G5_CONPTY_LIVE_RPC | PASS 1.5 s | JSON-RPC conpty output, `0x03` stop, `stop_ms=1275` |
| G6_QUIET_CPU_AUTO_RENEW | PASS 1.9 s | `max_token=6`, `working>suspected_stall>completed` |
| G7_STALL_WATCHDOG_FENCING_CAS | PASS 1.7 s | stale verdict `-32009`, valid terminate sets `watchdog_terminated` |
| G8_LIVELOCK_AND_PUSH_MONITOR | PASS 2.5 s | Drain3 livelock escalated, monitor won by 1 ms |
| G9_EXIT_CODE_CUSTODY | PASS 2.6 s | 2x60 immediate exits, 120/120 exit 0 from the handed handle (fails 0/120 with the handoff disabled) |

Test totals on this tree: 250 Rust (`RUST_TEST_THREADS=2`, see `.cargo/config.toml`), 104 Node.

Wave 3 (in progress). The first item was a real defect found while adding a broker RPC timeout: a
child that exits before the daemon can open its pid lost its exit code, and the job settled `failed`
with `exit_code: null` although the child exited 0. The spawn reply now carries a process handle the
helper duplicated into the caller, which closes the race; `docs/FINDING_EXIT_CODE_OBSERVABILITY.md`
has the failure mode, the fix and the evidence. Gate G9 (`G9_EXIT_CODE_CUSTODY`) guards it: it sets
`DSH_JOBD_TEST_OPEN_DELAY_MS=120` so the daemon's pid fallback always runs after a fast child exits —
120/120 pass with the handoff, 0/120 without it. Next: the broker RPC timeout itself, and the rest of
the known-limitation list below.

## Known limitations (measured, not assumed)

- `WCT` never reports a cycle end to end: no thread id reaches the runtime, so `wct_is_cycle` is
  always false and `health.wct_note` says so. The rule and the CAS path are unit-tested only.
- The silent-job heartbeat budget (`SILENT_RENEW_LIMIT = 4` windows) is a reasoned default, not a
  contract constant; it is what keeps an alive-but-silent tree from being escalated immediately.
- G1's handle delta lands exactly on the contract limit of 8, so there is no margin: any new
  per-job handle would fail it.
- `cargo test --workspace` needs a bounded harness (`RUST_TEST_THREADS=2` is pinned in
  `.cargo/config.toml`): concurrent real-process tests otherwise steal each other's console events
  and one of them hangs past 60 s.
- Broker request/response reads are bounded at 5 s; a missed deadline stops the helper and the next
  spawn starts a fresh one. The wedged-helper path is unit-tested against a silent pipe peer only: no
  test wedges a real helper end to end.
- `broker_is_job_free()` is a self-check, not a guard: if the sidecar itself runs inside a Job the
  broker joins it and a spawned child would sit in two jobs.
