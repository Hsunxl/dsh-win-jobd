# Wait-chain (WCT) tree walk

Status: implemented and measured on Windows 11 `10.0.26300.10251`, `x86_64-pc-windows-gnu`, rustc
`1.100.1`. Everything below marked *measured* was observed on this host; the unproven parts are
listed in §8.

## 1. The gap this closes

Before this change `probe_loop.rs` hardcoded
`"wct_note": "no thread id is known for the tree; the wait-chain walk is skipped"`.
`backend.sample` called `win_probes::sample_tree`, which passed `root_thread_id = None`, so
`HealthSample.wct_cycle` was always `None` and `wct_is_cycle = silent >= 1 && sample.wct_cycle.unwrap_or(false)`
was always `false` at runtime. The WCT escalation rule, the `decide` branch and the CAS path were
unit-tested only; nothing ever reached them with a cycle.

The fix plumbs live thread ids of the job tree into the probe window: Toolhelp thread enumeration
filtered by job member pids, then a bounded, serialized `GetThreadWaitChain` batch.

## 2. Files changed

| File | Change |
| --- | --- |
| `crates/win-ffi/src/snapshot.rs` | `TH32CS_SNAPTHREAD` + `Thread32First/Next`; `ThreadEntry32` (28 B, `const` checked); `threads()` and `thread_ids_for_processes(&[u32])` (one snapshot, filtered to the caller's pids, ordered by pid input order then tid ascending; opens no thread handle). |
| `crates/win-ffi/src/job.rs` | Fixed `process_ids()` (class 3) layout: `JOBOBJECT_BASIC_PROCESS_ID_LIST` stores `ULONG_PTR` entries (`usize` stride, 8 B on x64). The old 4-byte stride read each entry's padding as a `0` pid and dropped tail members. Needed because the thread filter trusts those pids. |
| `crates/win-ffi/src/wct.rs` | `WaitChainSession::walk_threads(&[u32], flags)`: walks ids in order while holding `WCT_GATE` for the whole batch; `open`/`get`/`close` now share locked helpers; unit tests for batch order, invalid id degradation and 4-thread contention. |
| `crates/win-probes/src/sample.rs` | `MAX_WCT_THREADS = 8`, `WctTreeWalk`, `wct_tree_walk(job, root_pid)`, note formatting, unit tests. |
| `crates/win-probes/src/lib.rs` | Re-exports `wct_tree_walk`, `WctTreeWalk`, `MAX_WCT_THREADS`. |
| `crates/win-probes/src/bin/wct-child.rs` (+ `[[bin]]` in `Cargo.toml`) | Test fixture: `sleep [ms]`, `threads <n>`, `deadlock`, `cross <own> <other> <ready> <go>`. Silent on stdout/stderr. |
| `crates/win-probes/tests/wct_walk.rs` | Seven tests: real in-process cycle, live child no-cycle, deadlock child cycle, cross-process cycle, cap, concurrent walks, empty job. |
| `crates/dsh-win-jobd/src/probe_loop.rs` | `wct_for_window(job, root_pid, silent)`: walks only when `silent >= 1`; writes `sample.wct_cycle` and the persisted `wct_note`; unit tests (gating, empty job, real `cmd` child). |
| `docs/WCT_WALK.md` | This file. |

## 3. Algorithm

Contract §3 rule kept verbatim: the wait-chain walk only runs for a job that has already lost a
window. `probe_loop.rs` still computes `silent` as the quiet-window count carried into the current
window (read before this window's decision updates it), passes it to `wct_for_window`, and keeps
`wct_is_cycle = silent >= 1 && sample.wct_cycle.unwrap_or(false)` unchanged (the `silent >= 1` gate
was not relaxed, and a cycle from any other source is still gated).

Per window (`probe_loop::wct_for_window`):

1. `silent == 0` -> no walk, `cycle = None`, `wct_note = "wct: skipped (the job had not lost a window before this one); the wait-chain walk only runs after a lost window"`.
2. `silent >= 1` -> `win_probes::wct_tree_walk(&runtime.job, runtime.root_pid)`; its `cycle` overwrites `sample.wct_cycle` (so `HealthSample.wct_cycle` carries the walk verdict), its `note` becomes the health JSON `wct_note`.

`wct_tree_walk(job, root_pid)` (read-only, no signals; contract R7/R8):

1. Member pids from `JobObjectBasicProcessIdList` (class 3) via `job.process_ids()`.
   Error or empty -> `cycle = None` + a `wct:` note explaining why nothing was walked.
2. Order the pids deterministically: dedupe, sort ascending, move `root_pid` to the front when it
   is still a member.
3. `win_ffi::snapshot::thread_ids_for_processes(&ordered)`: one `TH32CS_SNAPTHREAD` snapshot,
   keep only threads whose owner is in `ordered`, order by pid input order and then ascending tid.
   No thread handle is opened.
4. No threads -> `cycle = None` + `"wct: no live threads found for N job process(es); wait-chain walk skipped"`.
5. Walked subset = first `min(threads_seen, MAX_WCT_THREADS)` ids (root process first, lowest tid
   first inside a process).
6. Open one synchronous session (`WaitChainSession::open(0)`) and call
   `session.walk_threads(&subset, WCT_OUT_OF_PROC_FLAG)`.
7. Aggregate: any `is_cycle` -> `Some(true)`; else at least one `Ok` -> `Some(false)`; else `None`.
   Per-thread errors are counted (a thread that exited between snapshot and query degrades to one
   failed entry, the rest still answer).
8. Note (stable prefix `wct:`), e.g.:
   - `wct: walked 4 of 4 thread(s) in 1 process(es); no cycle`
   - `wct: walked 8 of 16 thread(s) in 1 process(es) (capped at 8); no cycle`
   - `wct: walked 5 of 5 thread(s) in 1 process(es); cycle detected`
   - failures append `; N failed (last error: ...)`; when nothing answered append `; no wait-chain result`.

The decision order in `watchdog::decide` is untouched: Drain3 livelock, then `wct_is_cycle`
(`Decision::Escalate("wct_is_cycle")`, state `suspected_stall`, event `watchdog_escalation`), then
progress, prompt, echo, heartbeat, two-silent-windows. A cycle never kills (R8).

`sample_tree` / `sample_tree_with_notes` / `sample_tree_detailed` keep their previous semantics;
`query_health` still samples through `Backend::sample` and therefore does not itself run the tree
walk (§8).

## 4. Serialization

`crates/win-ffi/src/wct.rs` owns the only `WCT_GATE` (process-wide `Mutex<()>`). On this Windows
build concurrent `GetThreadWaitChain` calls corrupt each other (`ERROR_INVALID_PARAMETER`, then an
access violation; recorded in `crates/win-ffi/PROBES.md`).

- `open`, `get_thread_wait_chain` and `Drop` all hold the gate.
- `WaitChainSession::walk_threads` holds the gate once for the entire bounded batch, so another WCT
  caller (for example `diagnose_lock`) cannot interleave between the walks of one tree walk; it
  waits for at most one bounded batch.
- No WCT entry point is called raw outside `wct.rs`: `win-probes::wct_tree_walk` builds on
  `WaitChainSession::open` / `walk_threads`, and the existing single-thread helpers
  (`thread_wait_chain`, `wct_cycle_for_thread`) are unchanged behind the same gate.
- The probe loop runs one walk at a time on its single dedicated thread; the bound (§5) caps how
  long the gate can be held by a probe.

## 5. Bound and cost

- `MAX_WCT_THREADS = 8`: at most eight `GetThreadWaitChain` calls per walk; each call is itself
  capped by the OS at `WCT_MAX_NODE_COUNT = 16` nodes.
- One class-3 query, one Toolhelp thread snapshot, one WCT session open/close per walk.
- *Measured* per-call cost on this host: 15.5 ms (own thread), 16.7 ms / 15.8 ms (child thread,
  flags 0 / `WCT_OUT_OF_PROC_FLAG`). A full 8-thread batch is therefore ~130 ms worst case.
- Only windows with `silent >= 1` pay this; progressing jobs (`silent == 0`) do not walk at all.
  `silent` is the count carried into the window, so the first quiet window does not walk; the next
  window does.
- Deterministic order puts the root process first and its lowest tid (the initial/main thread)
  first, so the bounded subset always covers the root's main thread when the root has at most 8
  threads.

## 6. Flags: why `WCT_OUT_OF_PROC_FLAG`

Measured on a job holding two fixture processes deadlocked on two named mutexes (each process holds
one mutex and waits on the other's):

| Query | `flags = 0` | `flags = WCT_OUT_OF_PROC_FLAG` |
| --- | --- | --- |
| deadlocked thread in process A | `is_cycle = false`; chain = A's thread -> mutex -> B's thread (stops, cycle not closed) | `is_cycle = true`; 5-node chain closes back on A's tid |
| deadlocked helper thread in B | `is_cycle = false` | `is_cycle = true` |
| sleeping child thread | same 3-node chain | same 3-node chain |
| in-process two-thread mutex deadlock | `is_cycle = true` | `is_cycle = true` |

Conclusion: a cross-process cycle inside the job tree is only reported when the walk passes
`WCT_OUT_OF_PROC_FLAG`; same-process results are identical with and without it. `wct_tree_walk`
therefore uses `WCT_TREE_FLAGS = WCT_OUT_OF_PROC_FLAG`. The pre-existing explicit-thread helpers
(`thread_wait_chain`, `wct_cycle_for_thread`, `sample_tree_detailed(..., Some(tid))`) keep flags 0.

## 7. Evidence (measured)

### Static / unit / integration

```
RUST_TEST_THREADS=2 cargo test -p win-ffi --offline        # 47 lib + 15 integration, all pass
RUST_TEST_THREADS=2 cargo test -p win-probes --offline     # 10 lib + 11 integration, all pass
RUST_TEST_THREADS=2 cargo test -p dsh-win-jobd --offline   # 86 lib + 25 integration (broker_timeout 1, cli_smoke 6, event_stream 2, job_nesting 2, watchdog_surface 14), all pass
```

Selected measured lines (from `--nocapture`):

- `wct::tests::concurrent_walks_are_serialized_by_the_gate`: 4 threads x 20 batch walks, all `Ok`,
  no cycle (the wrapper previously crashed without the gate per `PROBES.md`).
- `snapshot::tests::thread_snapshot_contains_own_threads_and_filters_by_owner`: own pid's tids are
  sorted, contain the current and a freshly spawned thread, and a repeated pid does not duplicate.
- `job::tests::process_id_list_lists_every_member_without_padding_zeros`: a console child drags its
  console host into the job; all member pids are non-zero and unique (old 4-byte stride returned a
  `0` in the list).
- `win-probes/tests/wct_walk.rs` (each test spawns `wct-child` in a kill-on-close Job):
  - live child `sleep`: `WctTreeWalk { threads_seen: 4, threads_walked: 4, threads_failed: 0, cycle: Some(false), note: "wct: walked 4 of 4 thread(s) in 1 process(es); no cycle" }`
  - `threads 12`: `threads_seen: 16, threads_walked: 8, ... (capped at 8); no cycle`
  - `deadlock`: `threads_seen: 4, threads_walked: 4, cycle: Some(true), note: "...; cycle detected"`
  - `cross` pair: `threads_seen: 8, threads_walked: 8, cycle: Some(true), note: "wct: walked 8 of 8 thread(s) in 2 process(es); cycle detected"`
  - empty job: `threads_seen: 0, threads_walked: 0, cycle: None, note: "wct: no live processes in the job tree; wait-chain walk skipped"`
  - in-process two-thread mutex deadlock via `wct_cycle_for_thread`: `(Some(true), Some(true))`.
- `probe_loop::tests` (in `dsh-win-jobd` lib tests):
  - `silent = 0` -> skipped note, `cycle = None`, no "no thread id" text.
  - `silent = 1` on a real `cmd /c ping` child in a job -> `cycle = Some(false)`, measured note
    `wct: walked 1 of 1 thread(s) in 1 process(es); no cycle`.

### End-to-end, real `--serve` daemon (manual run, not a committed gate)

Debug binary, unique pipe and temporary state dir, `--probe-interval-ms 120 --lease-ms 300`; two
pipe-mode jobs through JSON-RPC: `"<repo>/target/debug/wct-child.exe" deadlock` and `"..." sleep 8000`.
Health observed via `query_health` and events via `attach_events(0)`:

- sleeper, after two quiet windows:
  `{"state":"working","silent_windows":2,"wct_is_cycle":false,"wct_note":"wct: walked 4 of 4 thread(s) in 1 process(es); no cycle"}`
- deadlock job, first window after a lost window:
  `{"state":"suspected_stall","silent_windows":2,"wct_is_cycle":true,"wct_note":"wct: walked 5 of 5 thread(s) in 1 process(es); cycle detected"}`
- the window before that still carried the gated note:
  `{"silent_windows":1,"wct_is_cycle":false,"wct_note":"wct: skipped (the job had not lost a window before this one); the wait-chain walk only runs after a lost window"}`
- `attach_events` contained `{"kind":"watchdog_escalation","reason":"wct_is_cycle","wct_is_cycle":true,"wct_note":"wct: walked 5 of 5 thread(s) in 1 process(es); cycle detected"}`
  for the deadlock job; its state became `suspected_stall` and nothing was killed (R8).
- Both jobs were force-stopped and the daemon shut down by the script; no process was left behind.

## 8. Not proven / residual risks

- **No committed gate/end-to-end test for the daemon path.** `win-probes` proves cycle detection
  through the exact production walk, `watchdog::decide` + CAS are unit-tested, and the manual run
  above shows the full daemon path, but there is no gate asserting `wct_is_cycle` escalation. A
  future gate can reuse `wct-child` (built by `cargo test -p win-probes` / `cargo build`).
- **Bound is a subset, not a proof.** `cycle = Some(false)` means "no cycle among the first 8
  threads ordered root-first"; a cycle whose only deadlocked threads fall outside the walked
  subset is missed. A chain longer than `WCT_MAX_NODE_COUNT` (16 nodes) is truncated by Windows and
  a cycle beyond the truncation is not reported.
- **Pid reuse race.** `process_ids()` and the Toolhelp thread snapshot are two separate queries; a
  member that exits and whose pid is reused in the gap could contribute another process's threads.
  Everything here is read-only; the worst case is a false `suspected_stall`, never a signal or
  kill, and no signal/sweep path uses the thread list.
- **Cross-process edges can leave the job.** With `WCT_OUT_OF_PROC_FLAG` a chain may include a
  non-job process that holds a lock the job waits on. That still means a job thread is deadlocked,
  which is the signal the rule wants, but the cycle is not restricted to job members.
- **Gate bypass.** The concurrency invariant holds only while every WCT caller uses
  `win_ffi::wct`. Today the raw `advapi32` WCT imports are called only inside `wct.rs`.
- **`query_health` does not refresh the tree walk.** `Backend::sample` still calls `sample_tree`
  (no explicit thread id), so a manual health query reports whatever the last probe window wrote
  for `wct_note` and leaves `HealthSample.wct_cycle` as the backend sample's `None`. Extending
  `Backend::sample` to return notes / accept a walk flag would touch `backend.rs` and
  `backend_win.rs`, which were outside this task's write scope.
- **`process_ids()` fix touches a shared helper.** `win-broker/src/fence.rs::wait_members_signaled`
  consumes `job::process_ids`; with the fix it sees every member without the spurious `0` (previously
  it counted one `vanished` and could wait on a truncated member list). `win-ffi` tests pass; the
  win-broker suite is left to the integrator (another owner was editing `win-broker` concurrently).
- **Docs to refresh by the integrator:** `README.md` (runtime WCT paragraph), `docs/HANDOVER.md`
  §8/§10 (known limitation and backlog item 1), `docs/INTERFACES.md` (new `win_ffi::snapshot` and
  `wct` APIs, `win_probes::wct_tree_walk`) and `docs/PROBES.md` (the `ULONG_PTR` layout finding and
  the cross-process cycle measurement).
