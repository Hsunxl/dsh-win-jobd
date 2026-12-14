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
| G1 50 concurrent + 2 long | PASS ~14.6 s | 50/50 exit 0, no EOF hang, long jobs stoppable |
| G2 crash reconcile + stop | PASS ~6.7 s | reattach, `process_seq` matched, `active_processes_after == 0` |
| G3 output quota bomb | PASS ~32.3 s | 16 MiB cap hit exactly, log stayed at cap, self-settled `quota` |
| G4 tree immediate rmdir | PASS ~6.6 s | 3-level tree, `rm` 2 ms after `stop_job` returned cancelled |

## Known limitations (measured, not assumed)

- **ConPTY is not usable on this host**: a child created with `PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE`
  joins its Job and immediately exits `0xC0000142` (`STATUS_DLL_INIT_FAILED`) with no console output.
  Reproduced with a bare `win_ffi` spawn (no Job, no broker), so it is host/runtime level, not our code.
  Pipe mode is the verified path; `query_health.echo_input_disabled` is `None` without a console.
- `WCT` needs an explicit thread id (`sample_tree_detailed`), because the seam exposes no thread enumeration.
- Stderr shares the stdout log cap: a job flooding both streams can reach roughly twice the cap.
- Stop escalates after the polite signal fails: a stubborn tree costs the 5 s grace before the sweep.
