# Toolchain probes and supervision notes (recorded)

Host: Windows 11 `10.0.26300.10251`, rustc `1.100.1`, host triple `x86_64-pc-windows-gnu`.

## T1 — raw-dylib linking

`#[link(name = "kernel32", kind = "raw-dylib")] extern "system" { fn GetCurrentProcessId() -> u32; }`
and `#[link(name = "winsqlite3", kind = "raw-dylib")] extern "C" { fn sqlite3_libversion() -> *const c_char; }`
built and ran with `.cargo/config.toml` rustflags `-C link-self-contained=yes`:
`pid=<n>` and `sqlite3_libversion="3.53.4"`.

Consequence: no MSVC toolchain and no WinSDK import libraries are required; the sidecar builds on a
GNU-host rustc, and SQLite comes from `%SystemRoot%\System32\winsqlite3.dll`.

## T2 — `ProcessSequenceNumber` (class 92) after the process exited

Handle opened with `PROCESS_QUERY_LIMITED_INFORMATION`, read once while the child was alive, then
the child exited (`cmd /c exit 7`, handle kept open):

```
CLASS92 before=0x2b8e4 after=Ok(178404)
```

So the post-exit query returns `STATUS_SUCCESS` (`0x00000000`) and the same sequence number; it does
not degrade to `0xC000010A` (`STATUS_INVALID_PARAMETER`). Pinned by
`crates/win-ffi/tests/class92_after_exit.rs`, which fails if a future build changes either the status
or the value.

## T3 — `PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE` value shape

`lpValue` must be `hPC as *mut c_void` with `cbSize = 8`. Passing `&hpc` made every ConPTY child
exit `0xC0000142` with an empty output pipe; with the value passed directly, plus
`STARTF_USESTDHANDLES` and three null handles, the child console works (echo captured, `0x03`
stops the tree). See `crates/win-broker/tests/conpty_live.rs`.

## T4 — `JobObjectBasicProcessIdList` is an array of `ULONG_PTR` on x64

`process_ids()` read the class-3 pid list with a 4-byte stride. On x64 the entries are 8 bytes wide, so
every second entry decoded as a spurious `0` pid and the tail of the list was dropped: a job with two
live members reported `[pid, 0]`. Fixed to a `usize` stride; pinned by
`crates/win-ffi/src/job.rs::tests::process_id_list_lists_every_member_without_padding_zeros`, which
fails if a member is missing, a zero appears, or a pid repeats.

## T5 — `GetThreadWaitChain` cost and cross-process flags

Measured on this build: one `GetThreadWaitChain` call costs ~15.5–16.7 ms, and the call is not
concurrency-safe (two threads calling it at once corrupt each other with `ERROR_INVALID_PARAMETER`), so
`win_ffi::wct` serialises every walk behind one gate and `win-probes` caps a window at 8 threads
(worst case ~130 ms). Without `WCT_OUT_OF_PROC_FLAG` a chain that leaves the job reports `cycle=false`;
with the flag the same cross-process cycle closes as `cycle=true`. Same-process chains are identical
under both flags. In wave 4 the walk runs on a background worker with per-job rotation; see
`docs/WCT_WALK.md` and `crates/win-probes/tests/wct_walk.rs`.

---

# Wave 4 supervision rules

This part documents the daemon-side supervision semantics landed with wave 4 (§§4-7 of
`docs/WAVE4_SUPERVISION.md`): output-only progress, the progress contract, startup grace,
busy-no-output vs `suspected_spin`, WCT rotation and the optional probes.

## 6. Output-only progress and the progress contract

`watchdog::ProgressSignals` separates two ideas that used to be one:

- **`output_progress()`** — the only thing that renews as progress (`Decision::AutoRenew`), bumps
  the fencing token, sets `lease_expires_at_ms = now + lease_ms`, and resets both counters,
  `quiet_renewals` and the escalation/hint markers. It is true when any of these holds in the
  window:
  1. `stdout_delta_bytes > 0` (new log bytes; the first window compares against offset 0);
  2. a listening port appeared that the previous window did not have (`new_port`);
  3. the live job pid set gained a pid compared with the previous window
     (`process_tree_advanced`, from `JobObject::process_ids()`; the first non-empty snapshot is
     the baseline and never counts as progress by itself);
  4. the job's declared `progress_contract` was satisfied (`contract_satisfied`).
- **`resource_activity()`** — `cpu_delta_ms > 0 || io_bytes_delta > 0`. CPU and I/O are never
  progress and never reset counters; a window with resource activity and no output progress
  increments `busy_no_output_windows`, a window with neither increments `silent_windows`. Both
  counters, `quiet_renewals` and the escalation/hint markers reset together on output progress.

`watchdog::decide` order (contract §5; `escalation_emitted` / `startup_no_progress_emitted` are the
markers carried from `JobProbe`):

1. `drain3_livelock && stdout_delta_bytes > 0` → `Escalate("drain3_livelock")`;
2. `wct_is_cycle` → `Escalate("wct_is_cycle")`;
3. output progress → `AutoRenew`;
4. prompt at the tail → `InputRequired`;
5. `console_echo_disabled && is_quiet()` → `InputRequired("console echo disabled")`;
6. startup grace active → `GraceRenew`;
7. grace expired without output progress → `StartupNoProgress` (once);
8. `busy_no_output_windows >= BUSY_NO_OUTPUT_LIMIT (= 4)`:
   - with a declared contract → `Escalate("suspected_spin")` (once; then `Quiet` while
     `escalation_emitted` is true and output stays quiet);
   - without a contract → first window `NoOutputHint`, later windows `BusyNoOutputRenew`
     (`auto_renewed`, reason `liveness_busy_no_output`, no state transition);
9. `alive && is_quiet() && quiet_renewals < SILENT_RENEW_LIMIT (= 4)` → `Heartbeat`;
10. `silent_windows >= 2 && now_ms >= lease_expires_at_ms` →
    `Escalate("silent_windows_and_lease_expired")`;
11. otherwise `Quiet`.

If `startup_no_progress` has been emitted and the window is still without output progress, `decide`
returns `Quiet` before steps 1-10: no heartbeat, no auto-renew and no further escalation event until
output progress returns. The same no-new-events rule applies to a `suspected_spin` epoch after its
escalation landed. An external `renew_lease`/verdict can still move the row.

### Progress contract

`ProgressContract { files: Vec<String>, log_patterns: Vec<String> }` is stored on the job row and
replaced/cleared by `set_checkin`; both lists empty means no contract. Per window the probe loop:

- stats **only** the declared `files` (`win_probes::read_file_stamp`: exists + size + mtime ms) and
  compares each stamp with the previous window's snapshot kept in `JobProbe.contract_files`; the
  first observation of a path is a baseline, not progress; a changed length or mtime satisfies the
  contract. Nothing else on disk is read.
- matches the declared literal `log_patterns` **only** against raw bytes appended to the log in
  this window (`stdout_delta_bytes > 0`, offset `prev_stdout_bytes`, capped at 1 MiB per window);
  patterns are byte substrings (UTF-8), empty patterns are ignored. A pattern that already existed
  in older log bytes does not count, and an unrelated appended line does not satisfy the contract.
- a contract with both lists empty (`None` after normalization) leaves `contract_satisfied` false
  and `has_progress_contract` false.

### Busy-no-output hint vs `suspected_spin`

- No contract: the first window with `busy_no_output_windows >= 4` emits one `no_output_hint`
  event (`NoOutputHintEvent { job_id, fencing_token, busy_no_output_windows, threshold: 4, health,
  tail_excerpt }`) and applies `auto_renewed` with reason `liveness_busy_no_output`; later windows
  of the same busy epoch keep renewing liveness with that reason and emit nothing. The renewal
  keeps the row's state (`state: row.state`, no transition); the lease deadline moves to
  `now + lease_ms`, which lets the lease watchdog restore a row that had expired. 
- With a contract: the same threshold emits `watchdog_escalation` with reason `suspected_spin`, moves
  the row to `suspected_stall`, and sets `lease_expires_at_ms = Some(now)` so the lease watchdog
  does not restore it while the job stays output-quiet. `escalation_emitted` is set, later windows
  are `Quiet`, and output progress returns the row to `working` via `AutoRenew`.

### Health JSON keys

Every probe window persists `health_json` with the previous keys plus:

`output_progress`, `resource_activity`, `busy_no_output_windows`, `grace_active`,
`grace_expires_at_ms`, `has_progress_contract`, `contract_satisfied`, `process_tree_advanced`,
`new_port`, `wct_scanned_threads`, `wct_total_threads`, `wct_cursor`; and `memory` only when the
session runs with `--probe-memory` (`sample_memory: true`). `query_health` merges its fresh sample
into the stored record and keeps these probe-only keys.

## 7. Startup grace

`startup_grace_ms` is resolved per job (`start_job.startup_grace_ms`, default the server's
`--startup-grace-ms`, default `300000`; `0` disables grace entirely) and persisted on the row.

- While `startup_grace_ms > 0`, `output_progress_seen == false`, `now < created_at_ms + grace` and
  the window has no output progress: `Decision::GraceRenew` applies `auto_renewed` with reason
  `startup_grace`, bumps the token and moves the lease to `now + lease_ms` (state stays
  `spawning`/`working`). The window is observe-only: the quiet/busy counters do not advance, no
  hint/escalation/WCT walk is issued, and `quiet_renewals` is not consumed.
- The first window at/after `created_at_ms + grace` with no output progress ever seen:
  `Decision::StartupNoProgress` emits exactly one `startup_no_progress` event
  (`StartupNoProgressEvent { job_id, fencing_token, startup_grace_ms, elapsed_ms, health,
  tail_excerpt }`), transitions to `suspected_stall` and sets `lease_expires_at_ms = Some(now)` so
  the lease watchdog cannot restore it. `startup_no_progress_emitted` is set; every later quiet or
  busy-no-output window is `Quiet` — no heartbeat, no auto-renew, no escalation event — until
  output progress returns (`AutoRenew`, back to `working`).
- Output progress during grace ends grace for good: `AutoRenew` sets `output_progress_seen` and the
  normal output-only rules apply; counters start at zero.
- A prompt or disabled echo still yields `InputRequired` before the grace step, per the decision
  order; the row is never terminated by grace (R8).

## 8. Optional probes (`win-probes/src/optional.rs`, `win-ffi/src/psapi.rs`)

Two read-only probes with fixed JSON shapes:

- `memory_probe(process_ids: &[u32], now_ms: i64) -> Value`
  → `{ "working_set_bytes": u64, "processes": [{ "pid": u32, "working_set_bytes": u64 }] }`.
  Opens each pid with `PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_VM_READ` and calls
  `K32GetProcessMemoryInfo` (`kernel32` raw-dylib export; `PROCESS_MEMORY_COUNTERS` is 72 B on
  x64 / 40 B on x86, `cb` set from `size_of`). Duplicate pids are counted once; dead or
  inaccessible pids are skipped; `working_set_bytes` is the saturating sum of the answered
  processes.
- `files_probe(paths: &[String], now_ms: i64) -> Value`
  → `[{ "path": str, "exists": bool, "size_bytes": u64, "modified_at_ms": i64 | null }]`.
  `std::fs::metadata` per path; missing/unreadable → `exists: false`, `size_bytes: 0`,
  `modified_at_ms: null`. `win_probes::read_file_stamp`/`FileStamp` expose the same stamp without
  JSON for the periodic contract check.

`now_ms` is part of the fixed caller signature (the health record carries `sampled_at_ms`); it is
not echoed into the shapes. Both probes are only called on demand: `query_health` with
`probes: { memory, files }`, and `memory_probe` additionally each probe window when the daemon runs
with `--probe-memory` (then `health.memory` is present in every window). The default periodic path
does not sample memory. `win-ffi` tests `psapi::tests::own_working_set_is_positive_and_dead_pids_fail`
and `counters_struct_has_the_native_size`; `win-probes` tests the exact JSON shapes.

## 9. WCT rotation and the background worker

See `docs/WCT_WALK.md` for the full algorithm, rotation guarantee, measured numbers and residual
risks. Summary: `wct_tree_walk(job, root_pid, cursor)` walks the next batch of up to 8 live threads
starting at `cursor % total`, wraps, returns the advanced cursor; the note is
`wct: walked S/T thread(s) (batch B, cursor C), no cycle` (or `, cycle found`); only output-quiet
jobs request walks (never during grace, never with output progress), one walk at a time on the
`dsh-wct-worker` thread, and a completed cycle escalates via `wct_is_cycle` only when the landing
window is still output-quiet.

## 10. Verification commands (fresh on this host)

Targeted tests only (the lead runs the full workspace suite and gates):

```
cargo test -p win-ffi --offline
cargo test -p win-probes --offline
cargo test -p dsh-win-jobd --offline --lib
cargo test -p dsh-win-jobd --offline --test watchdog_surface
cargo test -p dsh-win-jobd --offline --test supervision
cargo test -p dsh-win-jobd --offline --test cli_smoke
```

Fresh results on this host (`RUST_TEST_THREADS=2` from `.cargo/config.toml`):

| Command | Result |
| --- | --- |
| `cargo test -p win-ffi --offline` | 49 lib + 15 integration (class92 1, dr4 4, ffi_smoke 5, n6 3, p1 1, p2 1) passed, 0 failed |
| `cargo test -p win-probes --offline` | 15 lib + 12 integration (degradation 2, job_sampling 2, wct_walk 8) passed, 0 failed |
| `cargo test -p dsh-win-jobd --offline --lib` | 96 passed, 0 failed |
| `cargo test -p dsh-win-jobd --offline --test watchdog_surface` | 14 passed, 0 failed |
| `cargo test -p dsh-win-jobd --offline --test supervision` | 13 passed, 0 failed |
| `cargo test -p dsh-win-jobd --offline --test cli_smoke` | 6 passed, 0 failed (added banner keys are additive) |

The full workspace suite, the remaining integration tests (`broker_timeout`, `event_stream`,
`job_nesting`, `checkin`) and `tools/run-gates.mjs` are owned by the lead and were not run here.

## 11. Honest limitations (compile/training workloads and the rest)

- **A compile or training job that is silent for minutes is treated as busy-no-output, not as
  progressing.** CPU/I/O are not progress. Without a progress contract it gets one
  `no_output_hint` and liveness renewals (`auto_renewed` reason `liveness_busy_no_output`) every
  window past the threshold — it is never escalated for that alone — but it will not be counted as
  output progress. With a declared contract that is never satisfied it escalates `suspected_spin`
  after 4 busy windows. For silent build/training jobs the honest setup is therefore either no
  contract (expect the hint) or a contract that names the real artifact/log marker the job writes
  (e.g. the output binary, checkpoint file, or a progress marker line).
- **The contract probe only sees declared paths/patterns.** Files are checked by length + modified
  time only (a rewrite that keeps both untouched would be missed; NTFS mtime resolution is
  sub-millisecond and a write updates it); `log_patterns` are matched against the bytes appended
  in the current window (up to 1 MiB per window; a pattern split across a log rotation/truncation
  or older than the window is not re-scanned).
- **Startup grace is per job and finite.** A job that never produces output and never declares a
  contract is escalated once at grace expiry and then stays `suspected_stall` (no renewals) until
  output progress returns or an external verdict/renew acts; the default 300 s grace means legacy
  tests and fast gates must pass `--startup-grace-ms 0` (or per-job `startup_grace_ms: 0`) when
  they intend to exercise the quiet rules.
- **Grace is not a progress proof.** A grace renewal keeps the lease alive, so a genuinely hung
  startup is only collected at grace expiry, not before.
- **WCT coverage is rotational.** See `docs/WCT_WALK.md` §8: a single batch is still partial, the
  cycle is reported within one rotation cycle, and a cycle is only escalated while the job is
  still output-quiet.
- **Memory sampling is off by default** and the working-set numbers come from
  `K32GetProcessMemoryInfo`; pids that refuse `PROCESS_VM_READ`/`OpenProcess` are silently skipped,
  so the sum is over accessible job processes, not a guarantee of every job member.
- **A watchdog stall is sticky until output progress or an explicit renewal (wave-5 fix).** Every
  probe-loop escalation (`suspected_spin`, `startup_no_progress`, `wct_is_cycle`, `drain3_livelock`,
  `silent_windows_and_lease_expired`) sets `lease_expires_at_ms` to `now`, so `sweep_leases` does
  not mistake the job's own still-future lease for a renewal and `restore_lease` only follows a real
  `renew_lease` (future deadline). While the row is `suspected_stall`, liveness decisions
  (`Heartbeat`, `GraceRenew`, `NoOutputHint`, `BusyNoOutputRenew`) are applied as `Quiet`: they do
  not extend the lease, flip the row back to `working`, or clear `escalation_emitted`. Only output
  progress (`AutoRenew`), an external `renew_lease`, or a Tier-1 verdict restores `working`.
- **Not verified here:** the full workspace suite and `tools/run-gates.mjs` are run by the lead;
  gate G11 and the adapter JS changes live outside this scope.