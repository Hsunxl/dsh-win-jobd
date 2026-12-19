# Sidecar contract v1 (frozen)

Everything in this file is wire-visible. Changing a name, code, or state here is a breaking change.

## 1. Transport

- Named pipe `\\.\pipe\dsh-win-jobd-v1-<owner-hash>-<profile-hash8>`; `DSH_JOBD_PIPE` overrides it (tests).
- Server: `PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED`; primary listener adds `FILE_FLAG_FIRST_PIPE_INSTANCE`;
  `PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS (0x8)`.
- Security: `SECURITY_ATTRIBUTES { bInheritHandle: 0, lpSecurityDescriptor: SDDL "D:P(A;;GA;;;OW)(A;;GA;;;SY)" }`
  (owner + local system only).
- Framing: `u32` little-endian payload length, then UTF-8 JSON-RPC 2.0; payload `<= 4_194_304` bytes.

## 2. Handshake

First frame must be `hello`. Token source: `%LOCALAPPDATA%\dsh-win-jobd\<profile-hash8>\jobd.lock.json`
with `{pid, process_seq, pipe, token_hex, proto_version: 1}`; `token_hex` is 32 CSPRNG bytes, lowercase hex.
Comparison is constant-time. Wrong token -> `ERR_UNAUTHENTICATED` (-32001) and the connection closes.
Wrong `proto_version` -> `ERR_UNSUPPORTED_PROTO` (-32002).

## 3. Error codes

| code | name | meaning |
| --- | --- | --- |
| -32700 | ERR_PARSE | malformed JSON |
| -32600 | ERR_INVALID_REQUEST | not a JSON-RPC request |
| -32601 | ERR_METHOD_NOT_FOUND | unknown method |
| -32001 | ERR_UNAUTHENTICATED | hello not done / bad token |
| -32002 | ERR_UNSUPPORTED_PROTO | proto_version mismatch |
| -32003 | ERR_JOB_NOT_FOUND | no such job / not owner |
| -32004 | ERR_INVALID_STATE | state does not allow the request |
| -32005 | ERR_OUTPUT_QUOTA | log byte cap hit |
| -32006 | ERR_SPAWN_FAILED | CreateProcessW / Job assignment failed |
| -32007 | ERR_PIPE_FAILED | pipe operation failed |
| -32008 | ERR_DB | registry persistence failed |
| -32009 | ERR_STALE_FENCING_TOKEN | CAS mismatch |
| -32010 | ERR_CWD_QUARANTINED | overlapping `cwd_norm` under an `uncertain` job |
| -32011 | ERR_LOCK_DIAGNOSIS_UNSUPPORTED | diagnosis backend unavailable |
| -32012 | ERR_NOT_IMPLEMENTED | deferred to a later wave |

## 4. Methods

`hello`, `start_job`, `read_output`, `query_health`, `renew_lease`, `stop_job`, `list_jobs`,
`remove_job`, `reconcile`, `attach_events`, `diagnose_lock`, and the additive wave-2/4 methods
`write_stdin`, `apply_watchdog_verdict`, `monitor_job`, `set_checkin`.
Shapes live in `crates/jobd-proto/src/types.rs`; that file is the normative definition.
Wave-4 supervision semantics are frozen in `docs/WAVE4_SUPERVISION.md` §1-§2 (see §8 below).
Wave-5 retention and reconciled-payload additions are additive to protocol v1 (see §9 below).

## 5. Persistence

`registry.db`, pragmas `journal_mode=WAL; synchronous=NORMAL; busy_timeout=5000; foreign_keys=ON;`,
single writer thread (all mutations serialize there).

`jobs` columns: `job_id TEXT PK` (UUID), `session_id`, `workspace_id`, `command`, `cwd`,
`cwd_norm`, `done_condition` (written **before** spawn), `mode` (`pipe|conpty`), `log_path`,
`output_bytes_written`, `output_bytes_cap` (default 536870912), `output_rotated`, `root_pid`,
`process_seq`, `creation_time_100ns`, `state`, `exit_code`, `failure_class`,
`incident_receipt_path`, `fencing_token` (default 1), `lease_expires_at_ms`,
`input_prompt_excerpt`, `health_json`, `created_at_ms`, `updated_at_ms`, `settled_at_ms`.

Wave-4 additive columns (older databases gain them with `ALTER TABLE jobs ADD COLUMN`):
`startup_grace_ms` (default 300000), `check_every_ms`, `expected_max_ms`, `next_check_due_ms`,
`deadline_at_ms`, `progress_contract_json`.

`job_events` columns: `seq INTEGER PK AUTOINCREMENT`, `job_id`, `ts_ms`, `fencing_token`, `kind`, `payload_json`.

Retention (wave 5, §9): the daemon keeps at most the newest `n` `job_events` rows ordered by
`seq` (`--event-retention-max <n>`, default `50000`, `0` = unlimited). Pruning runs inside the
same transaction as each appended event and once when the database is opened (so an oversized log
shrinks on the next start even without new events); `seq` stays monotonic (`AUTOINCREMENT` never
reuses numbers, so holes are expected at the front of the log) and `jobs` rows are never touched.

## 6. Fencing and quarantine

- Lease/watchdog mutations carry `expected_fencing_token`; mismatch -> `ERR_STALE_FENCING_TOKEN`.
- `renew_lease`, `reconcile` settlements, and non-forced `stop_job` increment `fencing_token`.
- `force_user_stop: true` always wins and increments `fencing_token`.
- `state == uncertain` quarantines `cwd_norm`; `start_job` whose `cwd_norm` shares a prefix with a
  quarantined path fails `ERR_CWD_QUARANTINED` until the detached disposer proves
  `ActiveProcesses == 0` or the identity triple is gone.

## 7. Kernel redlines (enforced in code, audited in review)

- R1: no `JOB_OBJECT_LIMIT_JOB_TIME`; leases are UTC wall clock via `SetWaitableTimer`.
- R2: never `WaitForSingleObject(hJob)`; bind the Job to an IOCP and wait
  `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO (4)`.
- R3: `KILL_ON_JOB_CLOSE (0x2000)`, `JOB_MEMORY (0x200)` only when capped,
  `CPU_RATE_CONTROL_ENABLE (0x1) | HARD_CAP (0x4)` under class 15 when `cpu_cap_pct` is set;
  no `BREAKAWAY_OK`, no `SILENT_BREAKAWAY_OK`, no `UIRestrictions`.
- R4: no `CTRL_C_EVENT` to a non-zero process group; pipe mode uses `CREATE_NEW_PROCESS_GROUP` +
  `CTRL_BREAK_EVENT`; ConPTY writes `0x03`, omits `CREATE_NEW_PROCESS_GROUP`, closes child
  `inputReadSide`/`outputWriteSide` immediately, and calls `ClosePseudoConsole` on a dedicated thread.
- R5: sidecar handles are never inheritable; a single `--broker-worker` child performs
  `DuplicateHandle` under a mutex, `CreateProcessW(EXTENDED_STARTUPINFO_PRESENT)`, then RAII
  `DUPLICATE_CLOSE_SOURCE`; the broker never holds its own Job handle (`HANDLE_LIST` filters
  `0`, `-1`, duplicates, and console pseudo handles).
- R6: identity is the triple `(pid, NtQueryInformationProcess(92), GetProcessTimes.creation)`.
- R7/R8: probes live in `crates/win-probes`; no kill on stdout silence alone.

## 8. Wave 4 additive surface (supervision timers and optional probes)

Additive to protocol version 1: old peers ignore the new optional fields. Normative semantics are in
`docs/WAVE4_SUPERVISION.md` §1-§2; the wire shapes are in `crates/jobd-proto/src/types.rs`.

- `start_job` accepts optional `startup_grace_ms`, `check_every_ms`, `expected_max_ms` and
  `progress_contract` (`{files: [string], log_patterns: [string]}`; both lists empty is the same as
  no contract). Timer values are `0..=2_592_000_000` (30 days); `0`/`None` means "not armed".
  Invalid values are `ERR_INVALID_REQUEST`. `StartJobResult` carries `next_check_due_ms` and
  `deadline_at_ms` when the corresponding timer was armed.
- `set_checkin` params: `{job_id, expected_fencing_token, check_every_ms?, expected_max_ms?, clear?,
  progress_contract?}`. Fencing CAS like `renew_lease`: mismatch -> `ERR_STALE_FENCING_TOKEN` with
  `data: {current_fencing_token, state}`; terminal job -> `ERR_INVALID_STATE`; missing job ->
  `ERR_JOB_NOT_FOUND`. Timer fields are tri-state: absent keeps the stored timer, `0` removes it,
  `> 0` (re)arms it at `now + n`. `clear: true` requires both timer fields absent and removes both
  timers (the progress contract stays unchanged when `progress_contract` is absent).
  `progress_contract` replaces the stored contract when present; an empty contract clears it.
  Result: `{job_id, fencing_token, check_every_ms?, expected_max_ms?, next_check_due_ms?,
  deadline_at_ms?, progress_contract?}` in force after the call.
- `JobView` gains the same optional `check_every_ms`, `expected_max_ms`, `next_check_due_ms`,
  `deadline_at_ms` and `progress_contract` fields.
- `query_health.health` always carries
  `checkin: {check_every_ms, expected_max_ms, next_check_due_ms, deadline_at_ms}` with nulls when a
  timer is unarmed. Optional `query_health.probes: {memory: bool, files: [string]}` adds
  `memory: {working_set_bytes, processes: [{pid, working_set_bytes}]}` only when
  `probes.memory` is true and `files: [{path, exists, size_bytes, modified_at_ms}]` only when
  `probes.files` is non-empty; both are absent otherwise.
- New `attach_events` kinds (event payload shapes):
  - `checkin_due`: `{job_id, fencing_token, due_at_ms, fired_at_ms, check_every_ms, missed_periods,
    next_check_due_ms, deadline_at_ms?, state}`. Overdue periods coalesce into one event:
    `due_at_ms` is the first missed due time, `missed_periods >= 1`, and `next_check_due_ms` is
    the first due time strictly after `fired_at_ms`.
  - `checkin_deadline`: `{job_id, fencing_token, deadline_at_ms, fired_at_ms, expected_max_ms,
    check_every_ms?, state}`. One-shot: firing clears `deadline_at_ms` and `expected_max_ms`
    (disarmed in `JobView`/`SetCheckinResult`); the periodic timer keeps rolling.
- When both timers are due in one scheduler tick (`CHECKIN_TICK_MS = 100`), `checkin_due` is
  appended first, then `checkin_deadline`. Events carry the row's fencing token and signal the
  in-process wake broadcast exactly like other event appends.
- Cancellation: a transition to `completed`, `failed` or `cancelled`, and `remove_job`, clear both
  timers in the same transaction; no `checkin_*` event is appended for a terminal or removed job
  afterwards. `stopping`, `suspected_stall`, `input_required` and `uncertain` do not cancel
  timers.
- Timers are persisted on the row, so overdue timers fire on the first scheduler tick after a
  daemon restart (with coalescing).

## 9. Wave 5 additive surface (event retention and reconciled payload)

Additive to protocol version 1: old peers ignore the new optional fields and keep working.

- `job_events` retention: `--event-retention-max <n>` (default `50000`, `0` disables pruning;
  non-numeric or negative values are bad arguments). When `n > 0`, the registry keeps at most
  the newest `n` rows ordered by `seq`: every append prunes inside its own transaction and an
  oversized log is pruned once when the database is opened, so it shrinks on the next start even
  without new events. Pruning never deletes an event newer than the newest `n` and never touches
  `jobs` rows. `seq` stays monotonic (`AUTOINCREMENT`), so pruned numbers are never reused and
  holes at the front of the log are expected. `events_since(since_seq, limit)` is unchanged: rows
  with `seq > since_seq` ascending, capped by the page limit; after pruning the first returned
  `seq` may be greater than `since_seq + 1`.
- `attach_events` result gains three additive fields:
  - `earliest_seq` (`i64`, omitted when the log is empty): smallest `seq` currently retained.
  - `latest_seq` (`i64`, omitted when the log is empty): largest `seq` currently retained (the
    last appended `seq`).
  - `truncated` (`bool`, always present, default `false`): `true` iff the log is non-empty and
    `since_seq + 1 < earliest_seq`, i.e. at least one event after the caller's cursor was pruned;
    `false` otherwise (including an empty log or `since_seq >= earliest_seq - 1`).
  Old clients that ignore the extra keys still see a valid `events` array; new clients treat a
  `truncated: true` page as a gap and continue from the returned `events`.
- `reconciled` event payload (written by `reconcile` when a gone job is settled) keeps every
  existing key (`verdict`, `previous_state`, `process_seq_mismatch`, `root_pid`, `process_seq`)
  and adds `state` (`cancelled` for `stopping`/`uncertain` rows, `failed` otherwise),
  `exit_code` (`null` on this path) and `failure_class` (`reconcile_gone`, or
  `reconcile_never_started` for a `spawning` row). The persisted row state matches `state`.
  `settled` events are unchanged.

## 10. Review-fix additive surface (health fencing token)

Additive to protocol version 1: one optional response field, no renamed method, error code or state.

- `query_health` result gains optional `fencing_token` (`u64`, omitted when unknown): the row's
  current token at answer time. A caller that follows a job by polling health can therefore quote a
  fresh token in `renew_lease`, `set_checkin`, `write_stdin`, `apply_watchdog_verdict` and
  `stop_job` without a separate `list_jobs`, and stops losing the fencing CAS to the watchdog's own
  renewals. A peer that ignores the field keeps working, and a daemon that omits it keeps being
  readable by a new adapter.
- `write_stdin` on a job that hit its output cap now answers `ERR_OUTPUT_QUOTA` (-32005, the code
  §3 already defines) instead of a generic `ERR_INVALID_STATE`, and it is checked before the
  terminal/state refusal so the caller learns why stdin is refused. The condition is the recorded
  `failure_class = "quota"` that the quota stop writes, not `output_bytes_written >= cap`: a job
  that fills its cap exactly and exits zero is a normal completion. The quota path itself is
  unchanged: the log monitor still appends `quota_exceeded` and force-stops the row, which settles
  `cancelled` with `failure_class = "quota"`. No method name, code or state is renamed, and the
  adapter keeps mapping -32005 to `JOB_LIMIT_REACHED`.
- `write_stdin` is a ConPTY-only surface: a pipe-mode child is created with its stdin write end
  closed (`win_broker::spawn::spawn_atomic`), so the call answers `ERR_INVALID_STATE` with a detail
  that names the mode and says interactive input needs a ConPTY job. The error code and the method
  name are unchanged; only the detail text and this documented scope are new. Because pipe is the
  default mode, a host that needs prompts must start the job with `mode: "conpty"`.
- Session scoping is now uniform, and it is additive: `session_id` stays optional everywhere.
  `list_jobs` filters by it (as before), `read_output` refuses a row owned by another session when
  `session_id` is given (`ERR_JOB_NOT_FOUND`, as before), and `attach_events` gains an optional
  `session_id` that scopes the page and its `earliest_seq`/`latest_seq` to that session's jobs. An
  omitted `session_id` keeps the unscoped operator view, so existing callers are unaffected; the
  adapter replays unscoped and filters by its own mirror.
- `start_job` refuses a `log_path` another row already owns (`ERR_INVALID_REQUEST` naming the
  owner). `read_output` derives the tail position from `file_len.max(output_bytes_written)`, so a
  shared log file let two jobs read each other's bytes; each job needs its own file. This is an
  additional refusal, not a new code or state.
- `record_output` / `record_health` are internal bookkeeping, not wire methods, and now run inside
  one transaction with a terminal-state guard: a settled row keeps the samples it settled with, so a
  late monitor observation cannot rewrite its counters or health record.
- `stop_job` answers `active_processes_after: null` when the call observed nothing: a row that had
  already settled before the call, and a row with no live Job handle (restart survivor, which lands
  `uncertain`). `0` keeps meaning "sampled, and the tree is empty", so a caller that treats `0` as
  proof can still do so. The key stays present (`null`, not omitted) and a numeric value is
  unchanged.
- A stop — `force_user_stop: true` included — never rewrites a row that already settled. "Force
  wins" in §6 refers to skipping the fencing CAS, not to replacing an earlier settlement: the first
  `settled` event, its `exit_code` and its `settled_at_ms` stand, and a stop that loses the race
  answers `ERR_INVALID_STATE` so the caller re-reads the row. Only `reconcile` may correct a
  terminal row, and it never moves `settled_at_ms`.
