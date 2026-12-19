# dsh-win-jobd

Windows background-job sidecar: registry, hardened named-pipe server, three-stage shutdown.

This crate is the control plane of `docs/ARCHITECTURE.md`. It owns the SQLite registry, the
JSON-RPC listener, every managed Job object and the stop ladder; process creation and health
sampling live in the sibling crates and are reached through one seam (`src/backend.rs`).

## Layout

| module | contract area |
| --- | --- |
| `registry.rs` | §5 schema (verbatim columns), single writer thread, fencing CAS, `job_events` |
| `paths.rs` | `cwd_norm` normalization and the §6 prefix-quarantine rule |
| `token.rs`, `winrng.rs`, `uuid.rs`, `hexcodec.rs` | §2 handshake token (32 CSPRNG bytes), job ids |
| `lockfile.rs` | `jobd.lock.json` (`{pid, process_seq, pipe, token_hex, proto_version}`) |
| `pipe_server.rs` | §1 listener: overlapped byte mode, first instance, owner+SYSTEM DACL |
| `dispatch.rs` | §3/§4 the 11 methods, handshake gate, error codes |
| `lifecycle.rs` | `start_job` ordering, `query_health`, `reconcile`, log monitor |
| `stop.rs` | signal -> IOCP `ACTIVE_PROCESS_ZERO` -> two-pass Sweep-and-Gate -> disposer |
| `hub.rs` | per-job completion keys on one IOCP (R2) |
| `backend.rs` / `backend_win.rs` | the only place that names `win-broker` / `win-probes` |
| `args.rs`, `main.rs` | CLI surface and exit codes of `docs/JOBD_CLI.md` |

## `start_job` ordering (contract §5)

1. validate `cwd` (must exist) and refuse a `cwd_norm` overlapping an `uncertain` quarantine;
2. write the `spawning` row, `done_condition` included, default `fencing_token = 1`;
3. create the Job (`KILL_ON_JOB_CLOSE`), bind it to the IOCP under a fresh key, then
   `win_broker::spawn_atomic` (pipe mode) or `win_broker::spawn_conpty` (ConPTY);
4. start one `LogSink` per stream (`output_bytes_cap` enforced by the sink);
5. patch `root_pid` / `process_seq` / `creation_time_100ns` and flip to `working`;
6. a failure at any step settles the row `failed` with `failure_class = spawn`.

## State machine

`spawning -> working -> stopping -> cancelled` is the stop path; `working` also reaches
`completed`/`failed` from the log EOF settlement, and `stopping` reaches `uncertain` when the
budget is exhausted. `uncertain` quarantines `cwd_norm` until the detached disposer proves
`ActiveProcesses == 0`, which settles the row `cancelled` and lifts the quarantine.

## Stop ladder

1. `signal`: `CTRL_BREAK_EVENT` to the non-zero process group (pipe mode) or a single `0x03`
   byte on the ConPTY input pipe;
2. `active_process_zero`: `JobObjectBasicAccountingInformation.ActiveProcesses` is polled until it
   reaches zero or the tree stops moving. The completion-port `ACTIVE_PROCESS_ZERO` packet is a hub
   wake hint, not what this stage waits on (contract R2 forbids waiting on the job handle);
3. `sweep_and_gate` (two rounds): `SetInformationJobObject(ActiveProcessLimit = 0)` then
   `TerminateJobObject`, then re-check `ActiveProcesses`;
4. over budget: state `uncertain`, quarantine, and a detached disposer thread keeps re-gating
   until the kernel proves the tree is empty.

## Kernel redline self-check

The command patterns themselves live in `docs/REVIEW_CHECKLIST.md`; this crate holds no
occurrence of any forbidden symbol, so the greps for the job-time flag, the job-handle wait,
break-away, UI restrictions and the Ctrl-C event all come back empty. What is present instead:

| redline | evidence in this crate |
| --- | --- |
| no job-time limit | only `KILL_ON_JOB_CLOSE` and the `ActiveProcessLimit = 0` gate are set |
| no job-handle wait | waits exist only on the listener's manual-reset events (`wait_for_single`) and on the completion port (`hub.rs`) |
| no break-away / UI restriction | neither flag name appears; the Job comes from `win_ffi::job`, whose module does not export them |
| console interrupts | `GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, root_pid)` with a non-zero group, or a single `0x03` byte for ConPTY |
| handle inheritance | `security.attributes(false)` for the listener, default (non-inheritable) security for events, `std::fs` for files |

```bash
grep -rn "wait_for_single" crates/dsh-win-jobd/src      # pipe_server.rs (events only)
grep -rn "ACTIVE_PROCESS_ZERO" crates/dsh-win-jobd/src  # hub.rs + stop.rs
grep -rn "CTRL_BREAK_EVENT" crates/dsh-win-jobd/src     # stop.rs
grep -rn "0x03" crates/dsh-win-jobd/src                # stop.rs
grep -rn "attributes(false)" crates/dsh-win-jobd/src    # pipe_server.rs
```
## CLI

```bash
dsh-win-jobd --version                       # "dsh-win-jobd <ver> proto=1", exit 0
dsh-win-jobd --serve --state-dir <dir> [--pipe <name>] [--token-file <path>] [--log-level <lvl>]
dsh-win-jobd --broker-worker                 # internal helper child
```

`--serve` writes `registry.db` + `jobd.lock.json` in the state dir, prints exactly one JSON
banner line on stdout (`pipe`, `token`, `lock`, `pid`, `proto_version`) once the pipe is owned,
then serves until Ctrl-C. Exit codes: `0` clean, `2` bad arguments, `3` pipe already owned, `4`
registry open/migrate failed; startup failures print one JSON line on stderr.

## Notes and deliberate limits

- `Ctrl-C`/`Ctrl-Break` on the sidecar console sets the shutdown flag and runs the clean shutdown;
  the handler answers `FALSE` to close/logoff/shutdown so those keep their default action. Windows
  runs handlers last-in first-out, so the sidecar installs *only* this handler: the swallowing
  handler (`stop::install_ctrl_handler`) belongs to the helper broker child, which must survive a
  stray console event.
- `start_job.lease_ms` defaults to five minutes; the lease deadline is advisory bookkeeping
  (`renew_lease`), because contract R1 forbids a job-time limit.
- Pipe mode logs stdout authoritatively (quota + EOF settle) and merges stderr into the same
  append-only file through a second sink; the second sink pools the same cap, so a job that
  floods *both* streams can reach `2 x cap` on disk. `read_output` uses the file length, not the
  counters, so offsets always stay consistent.
- ConPTY stop writes `0x03` through the host write end returned by `win_broker::spawn_conpty`;
  the pseudo console itself is closed on a dedicated thread at teardown.
- `diagnose_lock` reports `supported: true` with `rm_session` notes; an unavailable Restart
  Manager session is `ERR_LOCK_DIAGNOSIS_UNSUPPORTED (-32011)`.

## Tests

```bash
cargo test -p dsh-win-jobd --offline
```

Unit tests cover the registry (insert/select/CAS/state machine/events/quarantine), path
normalization and prefix isolation, the token codec, the RPC surface (handshake gate, `-32601`,
`-32700`, `read_output` offsets), the notification hub, and an in-process loopback pipe test
(`pipe_server::tests::loopback_hello_and_list_jobs_roundtrip`). Real-process tests cover
`start_job` -> `working` -> `completed`, the `failed` spawn path, `stop_job` reaching
`active_processes_after == 0`, and a quota flood settling with `failure_class = quota`.
`tests/cli_smoke.rs` drives the real binary: `--version`, exit codes 2/3/4, the stdout banner,
the lock file, and a `hello` + `list_jobs` + `start_job` + `read_output` round trip.

## Privacy

No user names, no private agent or channel names, no absolute host paths: state lives under the
profile hash directory resolved at runtime, and every path in the tests comes from
`std::env::temp_dir()`.