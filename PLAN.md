# dsh-win-sidecar — plan

Windows background-job sidecar for DSH: an out-of-process control plane that owns process trees,
Job objects, leases, a durable registry, and multi-signal health probes, so the agent host never
blocks on a wall-clock timeout again.

## Constraints (hard)

- Rust only, `x86_64-pc-windows-gnu` host, `-C link-self-contained=yes` in `.cargo/config.toml`.
- Win32 through `#[link(kind = "raw-dylib")]`; no WinSDK `.lib`, no C compiler, no `cc` crate.
- SQLite through `winsqlite3.dll` (raw-dylib), WAL + `synchronous=NORMAL`, single writer.
- No dependency on any agent-host source tree; the JS adapter is a separate plugin package.
- Privacy: no user paths, private agent names, or private channel names in tracked files.

## Waves

| Wave | Units | Exit criteria |
| --- | --- | --- |
| W0 | `sidecar-proto`, `win-ffi` | frozen enum/params, framing tests, FFI probes recorded |
| W1 | `win-broker` | atomic `JOB_LIST`, broker handoff, ConPTY/overlapped pipe, log quota |
| W1 | `win-probes` | class-8 I/O delta, handle count, listening ports, WCT cycle, echo-input, template novelty |
| W1 | `dsh-win-sidecar` | SQLite registry + fencing CAS + reconcile + hardened pipe server + 3-stage shutdown |
| W1 | `packages/dsh-sidecar-adapter` | `JobRegistry` subclass over the pipe + upstream issue draft |
| W2 | integration | 4 P0 stress gates on real Win11 processes |

## P0 stress gates (acceptance, never toy tests)

1. `G1_50_CONCURRENT_EOF` — 50 parallel short `git status` + 2 long jobs, 50/50 exit 0, no EOF hang.
2. `G2_CRASH_RECONCILE_STOP` — kill the client, reattach, `reconcile` matches `process_seq`, `stop_job` reaches `ActiveProcesses == 0`.
3. `G3_OUTPUT_QUOTA_BOMB` — tight log cap, flood, log on disk `<= cap + slack`, job stops itself.
4. `G4_TREE_IMMEDIATE_RMDIR` — 3-level tree holding cwd; right after `stop_job` returns `cancelled`, `remove_dir_all` succeeds.
## Status (wave 1 landed)

| Unit | Files | Tests |
| --- | --- | --- |
| `sidecar-proto` (frozen contract) | 6 | 9 |
| `win-ffi` (raw-dylib bindings + 2 probes) | 22 | 46 |
| `win-broker` (atomic spawn, broker, log sink) | 14 | 48 |
| `win-probes` (class-8, ports, WCT, novelty) | 6 | 12 |
| `dsh-win-sidecar` (registry, pipe server, stop) | 21 | 58 |
| `packages/dsh-sidecar-adapter` (Node) | 20 | 90 (node --test) |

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

## Known limitations (measured, not assumed)

- `WCT` needs an explicit thread id (`sample_tree_detailed`), because the seam exposes no thread enumeration.
- Stderr shares the stdout log cap: a job flooding both streams can reach roughly twice the cap.
- `winsqlite3` is still a static import, so the loader resolves it before `main` runs; pinning it to
  `System32` would need a delay-load or `LoadLibraryEx` rewrite (wave 2).
- Wave-2 unverified: broker `DuplicateHandle`/`HANDLE_LIST` path is unit-tested but not wired into
  `--serve` (N4); `signal_pipe_group` and `process_tree_pids` still trust a bare pid (N6); the
  self-audit only scans `win-broker` (N7).
