# Wait-chain (WCT) tree walk

Status: wave 3 walk plus wave 4 rotation/non-blocking worker and wave 5 `Backend` seam. The walk
itself was measured on Windows 11 `10.0.26300.10251`, `x86_64-pc-windows-gnu`, rustc `1.100.1`;
wave 5 only moves the same walk behind `Backend::walk_wct` (see §9). Everything
below marked *measured* was observed on this host; the unproven parts are listed in §8.

## 1. The gap this closes

Before wave 3 `probe_loop.rs` hardcoded a `no thread id is known` note: `backend.sample` called
`win_probes::sample_tree`, which passed `root_thread_id = None`, so `HealthSample.wct_cycle` was
always `None` and the `wct_is_cycle` escalation branch was unreachable at runtime.

Wave 3 plumbed live thread ids into the probe (`JobObject::process_ids` filtered through a
Toolhelp thread snapshot, then a bounded, serialized `GetThreadWaitChain` batch). Wave 4 closes
the two remaining holes:

- **Coverage:** the walk was capped at the *first* 8 threads forever, so a deadlock among later
  threads of a big job was never seen. It now rotates through batches with a per-job cursor.
- **Blocking:** an 8-thread walk costs ~130 ms, which is as long as a fast probe interval. The walk
  now runs on a dedicated background worker and lands its result into the next probe window, so
  the sample cadence never waits on `GetThreadWaitChain`.

## 2. Files changed (wave 4)

| File | Change |
| --- | --- |
| `crates/win-probes/src/sample.rs` | `WctTreeWalk` gains `walked_thread_ids`, `cursor`, `batch`; `wct_tree_walk(job, root_pid, cursor)` walks `min(total, MAX_WCT_THREADS)` threads starting at `cursor % total` with wrap-around and returns the advanced cursor; note format `wct: walked S/T thread(s) (batch B, cursor C), no cycle` / `, cycle found`; pure `rotation_window(total, cursor)` helper + unit tests. |
| `crates/win-probes/src/lib.rs` | Re-exports unchanged names; `WctTreeWalk` now carries the rotation fields. |
| `crates/win-probes/tests/wct_walk.rs` | Updated to the cursor signature and new note; added `rotation_visits_every_thread_and_reports_batch_and_cursor` (two-round rotation over 16 threads covers 16/16) and `rotation_finds_a_deadlock_that_only_lives_in_a_later_batch` (two processes in one job: root `threads 8` then `deadlock`). |
| `crates/dsh-win-jobd/src/probe_loop.rs` | Removed the synchronous `wct_for_window`; added `dsh-wct-worker` thread + channel (`WctRequest`, `WctState`), at most one outstanding walk per job, completion drained into `JobProbe` → health record (`wct_note`, `wct_scanned_threads`, `wct_total_threads`, `wct_cursor`) and the `wct_is_cycle` decision path only when the window still has no output progress; walks are requested only for output-quiet jobs and never during the startup grace. |
| `crates/dsh-win-jobd/src/watchdog.rs` | Output-only progress refactor: `wct_is_cycle` stays step 2 of `decide`; after `startup_no_progress` was emitted (or a `suspected_spin` escalation landed) a late cycle cannot emit new events. |
| `crates/dsh-win-jobd/tests/supervision.rs` | Daemon-level rotation coverage test (`wct_rotation_covers_every_thread_over_rounds_without_escalating`) and later-batch cycle escalation through the background worker (`wct_cycle_in_a_later_batch_escalates_through_the_background_worker`). |
| `docs/WCT_WALK.md` | This file. |

## 3. Algorithm

### Request rule (probe window)

Per window, after the decision is applied:

- A walk is requested only when the window had **no output progress** (quiet or busy-no-output) and
  the startup grace is not active. A job with output progress is never walked; grace renewal is
  observe-only and does not walk.
- At most one walk per job is in flight (`WctState.in_flight`); a second request in the same window
  is skipped until the worker finishes.
- The request carries the job's current rotation `cursor` (0 until a walk completes).

`dsh-wct-worker` (one dedicated thread per session): `rx.recv()` →
`shared.backend.walk_wct(&job, root_pid, cursor)` → map the returned `WctWalk` onto
`WctCompletion { cycle, scanned, total, cursor, batch, note }` in `WctState.completed[job_id]` and
clear `in_flight`. No probe window ever waits on the worker.

`ProbeShared` holds the session's `Arc<dyn Backend>`, so the worker never names `win_probes`.
`WindowsBackend::walk_wct` calls `win_probes::wct_tree_walk(job, root_pid, cursor)` and maps
`threads_seen`, `threads_walked`, `threads_failed`, `cycle`, `note`, `cursor`, `batch` one-to-one.
A backend that leaves the trait default returns a skipped result: zeroed `threads_seen`,
`threads_walked`, `threads_failed`, `cycle = None`, `batch = 0`, the input `cursor` unchanged, and
the note `wct: skipped (this backend does not sample wait chains); cursor <c>`.

### Completion landing (next probe window)

1. The probe drains `completed[job_id]`: `wct_note`, `wct_scanned_threads`, `wct_total_threads`,
   `wct_cursor` are persisted into `JobProbe` and written into every health record from then on
   (until the next completion).
2. `ProgressSignals.wct_is_cycle` is set only when the completed walk reported `Some(true)` **and**
   this window still has no output progress. If output progress resumed in the same window, the
   cycle result is recorded in `wct_note`/`wct_cursor` but discarded for escalation.
3. `decide` step 2 turns `wct_is_cycle` into `Escalate("wct_is_cycle")`: state `suspected_stall`,
   event `watchdog_escalation` (reason `wct_is_cycle`), `HealthSample`-style health record and a
   bounded tail excerpt. A cycle never kills (R8).
4. If `startup_no_progress` was already emitted for this job, or a suspected-spin escalation is
   already marked for the stall epoch, the window stays `Decision::Quiet`: a late cycle cannot
   emit a second event. Output progress resumes normal supervision.

### `wct_tree_walk(job, root_pid, cursor)` (read-only, no signals; contract R7/R8)

1. Member pids from `JobObjectBasicProcessIdList` (class 3) via `job.process_ids()`.
   Error or empty → `cycle = None`, `cursor`/`batch` 0 and a `wct:` note explaining why.
2. Order the pids deterministically: dedupe, sort ascending, move `root_pid` to the front when it
   is still a member.
3. `win_ffi::snapshot::thread_ids_for_processes(&ordered)`: one `TH32CS_SNAPTHREAD` snapshot, keep
   only threads whose owner is in `ordered`, order by pid input order and then ascending tid. No
   thread handle is opened. `threads_seen` is the live thread count of this snapshot (`total`).
4. No threads → `cycle = None`, `cursor` 0 and `wct: no live threads found for N job process(es); ...`.
5. Rotation window (`rotation_window(total, cursor)`): `start = cursor % total`,
   `batch = start / MAX_WCT_THREADS + 1`, `count = min(total, MAX_WCT_THREADS)`. The walked ids are
   `threads[(start + offset) % total]` for `offset in 0..count` (wraps at the end of the snapshot),
   and the next cursor is `(start + count) % total`.
6. Open one synchronous session (`WaitChainSession::open(0)`) and call
   `session.walk_threads(&walked_ids, WCT_OUT_OF_PROC_FLAG)`.
7. Aggregate: any `is_cycle` → `Some(true)`; else at least one `Ok` → `Some(false)`; else `None`.
   Per-thread errors are counted (a thread that exited between snapshot and query degrades to one
   failed entry, the rest still answer).
8. Note (stable prefix `wct:`), exactly one of:
   - `wct: walked 8/24 thread(s) (batch 2, cursor 16), no cycle`
   - `wct: walked 8/24 thread(s) (batch 2, cursor 16), cycle found`
   - failures append `; N failed (last error: ...)` before the verdict; when nothing answered the
     verdict is `; no wait-chain result`.
   - `wct: no live processes in the job tree; wait-chain walk skipped` /
     `wct: no live threads found for N job process(es); wait-chain walk skipped` /
     `wct: job member list unavailable: ...` / `wct: wait-chain session unavailable: ...` when the
     walk could not run (cursor stays at the batch start so the same batch is retried).

`wct: walked`, `thread(s)`, `no cycle` and `cycle` stay stable substrings for tests.

### Rotation guarantee

`total` live threads, `count = min(total, 8)` per walk. When `total > 8` the cursor advances by 8
modulo `total`; the start positions repeat after `total / gcd(total, 8)` walks, and over that cycle
every one of the `total` indices is covered (verified by `rotation_window` unit test for 9, 13, 15,
20, 24 and by the real 16-thread rotation test: 2 batches, 16/16 threads). A deadlock is therefore
reached within at most one rotation cycle, not just when it sits in the first 8 threads.

### `wct_note` state

Before any walk completes the health record carries
`wct: skipped (no output-quiet window yet); the wait-chain walk only runs after an output-quiet window`.
A requested walk that is still running leaves the previous note in place; the completion replaces
it (and `wct_scanned_threads`/`wct_total_threads`/`wct_cursor`) in the next window.

`sample_tree` / `sample_tree_with_notes` / `sample_tree_detailed` keep their previous semantics;
`query_health` still samples through `Backend::sample` and never runs the tree walk itself (§8).

## 4. Serialization and non-blocking worker

`crates/win-ffi/src/wct.rs` owns the only `WCT_GATE` (process-wide `Mutex<()>`). On this Windows
build concurrent `GetThreadWaitChain` calls corrupt each other (`ERROR_INVALID_PARAMETER`, then an
access violation; recorded in `crates/win-ffi/PROBES.md`).

- `open`, `get_thread_wait_chain` and `Drop` all hold the gate.
- `WaitChainSession::walk_threads` holds the gate once for the entire bounded batch, so another WCT
  caller (for example `diagnose_lock`) cannot interleave between the walks of one tree walk; it
  waits for at most one bounded batch (~130 ms).
- The probe loop does **not** call the walk on its sample thread. One `dsh-wct-worker` thread per
  session drains requests sequentially; the probe window only enqueues and drains a result map.
  `ProbeLoop::stop`/`Drop` close the request channel and join the worker, bounded by the batch in
  flight.
  The worker reaches the walk only through `Backend::walk_wct`; non-test `probe_loop.rs` code no
  longer references `win_probes::wct_tree_walk` (wave 5, §9).
- No WCT entry point is called raw outside `wct.rs`: `win-probes::wct_tree_walk` builds on
  `WaitChainSession::open` / `walk_threads`, and the existing single-thread helpers
  (`thread_wait_chain`, `wct_cycle_for_thread`) are unchanged behind the same gate.

## 5. Bound and cost

- `MAX_WCT_THREADS = 8`: at most eight `GetThreadWaitChain` calls per walk; each call is capped by
  the OS at `WCT_MAX_NODE_COUNT = 16` nodes. A rotation round over `total` threads takes
  `ceil(total / 8)` walks and costs about `ceil(total / 8) * 130 ms` of background worker time.
- One class-3 query, one Toolhelp thread snapshot, one WCT session open/close per walk.
- *Measured* per-call cost on this host: 15.5 ms (own thread), 16.7 ms / 15.8 ms (child thread,
  flags 0 / `WCT_OUT_OF_PROC_FLAG`). A full 8-thread batch is therefore ~130 ms worst case, now
  entirely off the probe window.
- Only output-quiet jobs request walks; a job with output progress in the window pays nothing, and
  a grace window pays nothing. A quiet job's first window establishes the baseline and requests the
  first walk; the completion lands in the next window (or later if the worker is busy).
- Deterministic order puts the root process first and its threads first, so batch 1 covers the root
  process's main thread whenever the root has at most 8 threads.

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
cargo test -p win-probes --offline                          # 15 lib + 12 integration (degradation 2, job_sampling 2, wct_walk 8), all pass
cargo test -p dsh-win-jobd --offline --lib                  # 96 unit tests incl. probe_loop + watchdog rotation/grace rules, all pass
cargo test -p dsh-win-jobd --offline --test supervision     # 13 tests incl. WCT rotation + later-batch cycle escalation, all pass
```

These counts are from the fresh wave 4 runs on this host (see `docs/PROBES.md` §10); the fresh
wave-5 re-runs of the WCT-related filters are listed in §9.

Selected measured lines (from `cargo test -p win-probes --offline --test wct_walk -- --nocapture --test-threads=1`):

- live child `sleep`: `WctTreeWalk { threads_seen: 4, threads_walked: 4, walked_thread_ids: [..4..], threads_failed: 0, cycle: Some(false), note: "wct: walked 4/4 thread(s) (batch 1, cursor 0), no cycle", cursor: 0, batch: 1 }`
- `threads 12` rotation:
  - batch 1: `threads_seen: 16, threads_walked: 8, cycle: Some(false), note: "wct: walked 8/16 thread(s) (batch 1, cursor 8), no cycle"`, `cursor: 8, batch: 1`
  - round 1: `threads_seen: 16, threads_walked: 8, cycle: Some(false), note: "wct: walked 8/16 thread(s) (batch 2, cursor 0), no cycle"`, `cursor: 0, batch: 2`
  - aggregate: `rotation: batches=2 walked=16 live=16` (every live thread visited)
- `deadlock`: `threads_seen: 4, threads_walked: 4, cycle: Some(true), note: "wct: walked 4/4 thread(s) (batch 1, cursor 0), cycle found"`
- `cross` pair: `threads_seen: 8, threads_walked: 8, cycle: Some(true), note: "wct: walked 8/8 thread(s) (batch 1, cursor 0), cycle found"`
- later-batch deadlock (root `threads 8`, second process `deadlock`):
  - batch 1: `threads_seen: 16, threads_walked: 8, cycle: Some(false), note: "wct: walked 8/16 thread(s) (batch 1, cursor 8), no cycle"`
  - batch 2: `threads_seen: 17, threads_walked: 8, cycle: Some(true), note: "wct: walked 8/17 thread(s) (batch 2, cursor 16), cycle found"`
- empty job: `threads_seen: 0, threads_walked: 0, cycle: None, note: "wct: no live processes in the job tree; wait-chain walk skipped"`, `cursor: 0, batch: 0`
- `wct_cycle_in_a_later_batch_escalates_through_the_background_worker` (`tests/supervision.rs`): a
  real daemon session with a 120 ms probe window starts `wct-child threads 8` and assigns a second
  `wct-child deadlock` to the same job; the background worker completes batch 1 (no cycle), then
  batch 2 (`cycle found`), and the next window escalates through the existing `wct_is_cycle` path: `watchdog_escalation`
  with `reason = "wct_is_cycle"`, state `suspected_stall`, health `wct_is_cycle = true`,
  `wct_note` containing `(batch 2` and `cycle found`, `wct_total_threads > 8`, never killed (R8).
- `wct_rotation_covers_every_thread_over_rounds_without_escalating` (`tests/supervision.rs`): over
  the daemon's real probe loop, the recorded `(wct_scanned_threads, wct_total_threads, wct_cursor)`
  windows cover every live thread index; no cycle, no escalation.

## 8. Not proven / residual risks

- **Cycle coverage is per rotation round, not per single window.** One walk still examines at most
  `min(total, 8)` threads; the verdict `Some(false)` of a single batch only covers that batch. A
  cycle in a later batch is reported once that batch is walked (within one rotation cycle), and the
  escalation only fires if the completion lands in a window that is still output-quiet. If the job
  resumes output progress, the cycle result is recorded in the health record but not escalated.
- **Rotation cadence.** A quiet job walks at most one batch per probe interval while the worker is
  busy; rotation latency is up to one cycle of walks (a few hundred ms to a couple of seconds for
  large jobs with a 3 s default window). During startup grace no walks are requested at all.
- **A chain longer than `WCT_MAX_NODE_COUNT` (16 nodes)** is truncated by Windows and a cycle beyond
  the truncation is not reported.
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
  (no explicit thread id), so a manual health query reports the last probe-completed walk fields
  merged from the stored health record (`wct_note`, `wct_scanned_threads`, `wct_total_threads`,
  `wct_cursor`) and leaves `HealthSample.wct_cycle` from the caller's own sample.
- **Worker shutdown** joins the WCT worker after closing the request channel; a queued walk is
  finished before the join returns (bounded by `ceil(queue_len) * 130 ms`), which keeps the
  `WCT_GATE` invariant but can lengthen `--serve` shutdown when many quiet jobs are queued at once.
- **Docs outside this scope:** `README.md` (runtime WCT paragraph), `docs/HANDOVER.md` §8/§10 and
  `docs/INTERFACES.md` are lead-owned; wave 5 mirrors the `Backend::walk_wct` / `WctWalk` signature
  there.

## 9. Wave 5 — walk behind the `Backend` seam

The walk no longer sits directly inside the probe loop: the sidecar reaches it through the same
`Backend` seam as spawn/log/health sampling. `win_probes::WctTreeWalk` / `wct_tree_walk` are
unchanged; only the call site and the result type the sidecar speaks are new.

| File | Change |
| --- | --- |
| `crates/dsh-win-jobd/src/backend.rs` | `WctWalk { threads_seen, threads_walked, threads_failed, cycle, note, cursor, batch }`; `Backend::walk_wct(&self, job, root_pid, cursor) -> WctWalk` with a default skipped result (`threads_seen`/`threads_walked`/`threads_failed` 0, `cycle: None`, `batch: 0`, input `cursor` unchanged, note `wct: skipped (this backend does not sample wait chains); cursor <c>`); unit test for the default. |
| `crates/dsh-win-jobd/src/backend_win.rs` | `WindowsBackend::walk_wct` calls `win_probes::wct_tree_walk` and maps the seven fields one-to-one; unit test over an empty anonymous job. |
| `crates/dsh-win-jobd/src/probe_loop.rs` | `ProbeShared` holds `Arc<dyn Backend>` from `Session::backend()`; `dsh-wct-worker` calls `shared.backend.walk_wct(...)` and maps `WctWalk` onto `WctCompletion`; no non-test reference to `win_probes::wct_tree_walk`; unit test for the mapping. Also (gate G12 find) every non-lease `Decision::Escalate` pins `lease_expires_at_ms` to `Some(now)`, and a probe-escalated `suspected_stall` row converts liveness renewals to `Quiet` (§9.1). |
| `crates/dsh-win-jobd/tests/supervision.rs` | `RealChildBackend::walk_wct` delegates to `win_probes::wct_tree_walk` so the rotation and later-batch cycle tests still exercise the real walk through the trait; `ScriptBackend::walk_wct` returns scripted `WctWalk`s (a sequence with the last entry repeating). New `probe_loop_worker_escalates_a_backend_wct_cycle` drives a scripted `cycle = Some(true)` through the probe loop's worker; new `suspected_stall_is_not_downgraded_by_liveness_renewals` drives cycle-then-clean walks on a CPU-busy scripted tree; both plus the real-fixture later-batch test use `assert_stall_holds_quietly` across >= 4 probe windows on a 60 s lease (one `wct_is_cycle` escalation, zero `lease_restored`/`settled`/post-escalation `auto_renewed`/`no_output_hint`, row stays `suspected_stall` with a pinned lease). The later-batch test now parses the batch index and requires `batch >= 2` instead of the flaky literal `(batch 2`. |
| `docs/WCT_WALK.md` | This section and the seam notes in §§3-4. |

### 9.1 Escalation ownership and liveness renewals

Gate G12 exposed two ways a stall verdict could be undone while the job stayed output-quiet:

1. **Lease deadline.** `wct_is_cycle` and `drain3_livelock` escalations took the `else` branch of
   `Decision::Escalate` and left the job's existing future lease deadline in place. `sweep_leases`
   in `session.rs` sees `suspected_stall` with a future deadline as a renewed row and calls
   `restore_lease` (`working` + `lease_restored`); the next completed walk then escalated again
   (duplicate `watchdog_escalation`, row flapping). Every escalation in that branch now sets
   `lease_expires_at_ms: Some(now)`, so the lease watchdog leaves the stalled row alone. An actual
   `renew_lease` still sets a future deadline and restores the row by design.
2. **Liveness renewals.** After an escalation, later windows without a fresh cycle report
   `Heartbeat`, `NoOutputHint` or `BusyNoOutputRenew`. On a `suspected_stall` row that this probe
   escalated (`window.escalation_emitted`), those decisions are converted to `Quiet`: no `working`
   transition, no lease extension, no `escalation_emitted` reset. `AutoRenew` (real output
   progress) and an explicit `renew_lease`/verdict still restore the row. A `suspected_stall` row
   that only expired its lease and never emitted an escalation keeps its liveness renewals:
   busy-no-output hint/renew extend the lease and the lease watchdog restores it (the busy-no-output
   profile asserted by `busy_no_output_without_contract_hints_once_and_stays_working`, whose 400 ms
   lease races its four 100 ms busy windows). Scoping the guard to escalated rows was deliberate:
   the blanket row-state guard made that existing test fail deterministically even when run alone.

Fresh wave-5 runs:

```
cargo test --offline -p dsh-win-jobd --lib probe_loop      # 5 passed; 0 failed
cargo test --offline -p dsh-win-jobd --test supervision    # 15 passed; 0 failed
cargo test --offline -p dsh-win-jobd --lib backend         # 5 passed; 0 failed
cargo test --offline -p dsh-win-jobd --lib                 # 106 passed; 0 failed
```

`--lib backend` matches the three `backend::tests`, the one `backend_win::tests` and
`probe_loop::tests::a_backend_walk_lands_in_the_worker_completion` (its name contains `backend`);
`--lib probe_loop` matches the four existing probe-loop tests plus that mapping test. The two
real-walk integration tests still pass through `RealChildBackend::walk_wct`; the later-batch test
was repeated fresh after fixing its batch assertion (`batch >= 2`). The fixtures start `conhost`
children that are job members too (2 threads each), so the deadlock process can land in batch 2
or batch 3 depending on the pids Windows assigns; `(batch 2` was therefore never deterministic.
