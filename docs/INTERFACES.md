# Cross-crate interfaces (wave 1, frozen for the fan-out)

crates/dsh-win-jobd compiles against exactly these signatures. Sibling crates may add more,
but changing these is a breaking change for the integrator.

## win_ffi (landed, 44 tests)

- job::{JobObject, JobLimits, CpuRateLimit, create, assign, set_info, query_info, terminate, is_in_job, active_processes, query_basic_accounting, query_basic_and_io, io_counters}
- process::{SpawnOptions, ChildProcess, AttributeList, EnvironmentBlock, ProcessIdentity, spawn, spawn_with_attributes, process_identity, identity_from_handle, duplicate_handle}
- pipe::{NamedPipeOptions, create_named_pipe, connect_named_pipe, connect_to_named_pipe, read, write, get_overlapped_result, cancel_io, create_pipe, SecurityDescriptor}
- iocp::{CompletionPort, CompletionPacket, JobNotification, get_queued, JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO}
- conpty::{PseudoConsole, create, resize, close}；wct::{WaitChainSession, thread_wait_chain}
- sqlite::{Db, Stmt, Step, open, exec, prepare, journal_mode, set_journal_mode, busy_timeout, bind_*, step, column_*}
- timer::Timer；ntdll::process_sequence_number；tcp::listening_ports_for_pid；rm::{RestartManager, holders_of_file}；token::user_sid_string

## win_broker (W1 owns)

```rust
pub struct SpawnRequest {
    pub command: String,
    pub cwd: std::path::PathBuf,
    pub env: Vec<(String, String)>,
    pub job: win_ffi::job::JobObject,
    pub mode: jobd_proto::JobMode,
}

pub struct SpawnedProcess {
    pub pid: u32,
    pub identity: win_ffi::process::ProcessIdentity,
    pub job: win_ffi::job::JobObject,
    /// Handle to the child, so the exit code survives a child that exits immediately.
    pub process: win_ffi::sys::OwnedHandle,
    pub stdout: win_ffi::sys::OwnedHandle,
    pub stderr: win_ffi::sys::OwnedHandle,
}

pub fn spawn_atomic(req: SpawnRequest) -> Result<SpawnedProcess, BrokerError>;

pub enum LogEvent { Bytes(u64), Quota, Ended { exit_code: Option<i32> } }

pub struct LogSink;
impl LogSink {
    pub fn start(
        reader: win_ffi::sys::OwnedHandle,
        log_path: &std::path::Path,
        cap: u64,
        tx: std::sync::mpsc::Sender<LogEvent>,
    ) -> Result<Self, BrokerError>;
}

pub fn run_broker_worker(
    requests: impl std::io::BufRead + Send,
    replies: impl std::io::Write + Send,
) -> Result<(), BrokerError>;

/// Spawn reply: the helper duplicates the child into the caller's handle table before dropping its
/// own, and returns that caller-side value as `BrokerReply.process_handle`.
pub struct PipeSpawned { pub reply: BrokerReply, pub process: Option<win_ffi::sys::OwnedHandle> }
```

## win_probes (W2 owns)

```rust
pub fn sample_tree(job: &win_ffi::job::JobObject, root_pid: u32, now_ms: i64) -> jobd_proto::HealthSample;
pub fn novelty_tracker() -> NoveltyTracker;
impl NoveltyTracker { pub fn push_line(&mut self, line: &str); pub fn novelty(&self) -> f64; }

/// Bounded wait-chain walk over the job's threads (at most `MAX_WCT_THREADS = 8`).
pub struct WctTreeWalk { pub threads_walked: usize, pub threads_total: usize, pub processes: usize, pub cycle: Option<bool>, pub note: String }
pub fn wct_tree_walk(job: &win_ffi::job::JobObject, root_pid: u32) -> WctTreeWalk;
```

Supporting bindings added in wave 3:

```rust
// win_ffi::snapshot
pub struct ThreadEntry32 { pub thread_id: u32, pub owner_pid: u32, /* ... */ }
pub fn threads() -> Vec<ThreadEntry32>;
pub fn thread_ids_for_processes(pids: &[u32]) -> Vec<u32>;
// win_ffi::wct
impl WaitChainSession { pub fn walk_threads(&self, thread_ids: &[u32], flags: u32) -> Vec<(u32, Win32Result<WaitChain>)>; }
```

## dsh-win-jobd adapter additions (wave 4)

Additive to the installed `@deepseek-ai/dsh-jobs` seam; the wire shapes above are already frozen in
`crates/jobd-proto/src/types.rs`. The adapter modules live in `packages/dsh-win-jobd/src`.

### Client / RPC

- `METHODS.SET_CHECKIN = 'set_checkin'` (`src/rpc.mjs`, last entry of `METHOD_NAMES`).
- `SidecarClient.setCheckin(params)` (`src/client.mjs`): snake_case
  `{ job_id, expected_fencing_token, check_every_ms?, expected_max_ms?, clear?, progress_contract? }`;
  validates `*_ms` in `0..=MAX_CHECKIN_MS` (`30 days`), rejects `clear: true` combined with timer
  fields, and forwards an empty `progress_contract` to clear a stored contract.
- `SidecarClient.queryHealth(jobId, probes?)` accepts optional
  `probes: { memory?: boolean, files?: string[] }`; empty probes are omitted so the periodic path
  never probes.

### Registry surface (not part of `ctx.jobs`)

```js
await registry.watch(jobId, { owner?, checkEveryMs?, expectedMaxMs?, clear?, progressContract? })
  // -> wire SetCheckinResult; serialized outbox + 3-attempt stale-fencing retry; updates mirror
await registry.unwatch(jobId, { owner? })            // watch(..., { clear: true })
await registry.health(jobId, { owner?, probes? })    // -> wire QueryHealthResult
```

- Ownership uses `_expect(jobId, owner)` like other registry methods
  (`JOB_NOT_FOUND` / `JOB_FOREIGN_SESSION`).
- Mirror records/views carry `checkEveryMs`, `expectedMaxMs`, `nextCheckDueAt`, `deadlineAt`,
  `progressContract` (`{ files, log_patterns }` or `null`), populated from `start_job` params and
  reply (`next_check_due_ms` / `deadline_at_ms`), `set_checkin` results and `list_jobs` rows.
- `DEFAULT_CONFIG` additions: `checkEveryMs: null`, `expectedMaxMs: null`, `checkinFor: null`,
  `progressContractFor: null`, `startupGraceMs: null`, `startupGraceMsFor: null`,
  `checkinDelivery: 'wakeup'`, `maxCheckinWakes: 12`, `createUserMessage: null`. Invalid values
  throw at construction; invalid hook results throw synchronously from `start()` before anything
  registers.
- `_applyEvent` handles `checkin_due`, `checkin_deadline`, `startup_no_progress`,
  `no_output_hint` and `watchdog_escalation` reason `suspected_spin`; notices flush after each
  event batch through `ctx.get('agents')?.get(owner)` (`followup` idle + `wakeup`, else `inject`).
- Exports (`src/index.mjs` and package subpaths): `CHECKIN_SOURCE_KIND = 'win-jobd-checkin'`,
  `CHECKIN_DELIVERY`, `MAX_CHECKIN_MS`, `DEFAULT_MAX_CHECKIN_WAKES`, notice text/message builders
  in `dsh-win-jobd/checkin`, `CHECKIN_EVENT_KINDS` / `isCheckinEventKind` /
  `parseCheckinPayload` / `SUSPECTED_SPIN_REASON` from `src/watchdog.mjs`.

### Model tools

- `dsh-win-jobd/checkin-tool` (`src/checkin-tool.mjs`): pure
  `createCheckinTools({ defineTool, getJobs, now? })` -> definitions `[job_watch, job_health]`.
  `job_watch({ job_id, expected_max_ms?, check_every_ms?, clear?, progress_contract? })` returns
  text JSON of `watch()`; `job_health({ job_id, memory?, files? })` returns text JSON of
  `health()`. Both pass `exec.agent?.id` as `owner` and refuse with clear messages when the
  provider lacks the method.
- `dsh-win-jobd/tool` (`src/tool.mjs`): Cordis plugin `name = 'win-jobd-tool'`,
  `inject = ['tools']`, static `import { defineTool } from '@deepseek-ai/dsh-tools'` (optional
  peer dependency), registering the two tools only while the active `jobs` provider exposes
  `watch()` and `health()`.
- Message source: `{ kind: 'win-jobd-checkin', form: 'notice', summary }`; default message is a
  frozen `{ id, role: 'user', content: [{ type: 'text', text }], source }` (no host import).

## Wave 5 additions (frozen in `docs/WAVE5_HARDENING.md`)

### Daemon / wire

- `jobs`/`job_events` retention: `--event-retention-max <n>` on `--serve` (default `50_000`, `0` =
  unlimited), banner `event_retention_max`, boot line `event_retention_max=<n>`; pruning keeps the
  newest `n` rows by `seq` and never renumbers `seq`.
- `attach_events` result (additive to `AttachEventsResult`):
  `{ events, earliest_seq?: i64, latest_seq?: i64, truncated: bool }`; `truncated` is true iff the
  log is non-empty and `since_seq + 1 < earliest_seq` (events after the cursor were pruned).
- `reconciled` events keep their existing payload keys and add `state` (`cancelled|failed`),
  `exit_code: null` and `failure_class` (`reconcile_gone|reconcile_never_started`).
- `crates/dsh-win-jobd/src/backend.rs`: `pub struct WctWalk { threads_seen, threads_walked,
  threads_failed, cycle: Option<bool>, note, cursor, batch }` and
  `Backend::walk_wct(&self, job: &JobObject, root_pid: u32, cursor: usize) -> WctWalk` (default
  returns a skipped `wct:` note; `WindowsBackend` maps `win_probes::wct_tree_walk`). `probe_loop`'s
  background WCT worker calls `Backend::walk_wct` instead of `win_probes` directly.
- `win_probes::WctTreeWalk` / `wct_tree_walk(job, root_pid, cursor)` are unchanged in wave 5.

### Adapter (`packages/dsh-win-jobd`)

- Event projection: `settled` uses `payload_json.state/exit_code/failure_class` (fallback to the
  old local derivation when absent); `reconciled` is treated as a settle event with the same
  payload fields and a `previous_state` fallback for legacy daemons.
- Pump lifetime: `_pumpLoop` keeps relaying `attach_events` while any controller (`attachController`)
  or seam subscriber is attached, even with zero locally non-terminal jobs; it stops only when
  closed or when neither live jobs nor consumers remain.
- Retention gap: `SidecarClient.attachEvents` passes `earliest_seq` / `latest_seq` / `truncated`
  through; on `truncated: true` the registry logs one warning naming the skipped range and continues
  applying the returned events (seq jumps are accepted, never retried forever).
- Profile policy: adapter defaults stay off; `packages/dsh-win-jobd/README.md` documents the
  recommended `checkEveryMs` / `expectedMaxMs` / hook configuration and the tool plugin mount.

### Host-context / gates / tools

- `tools/host-context/verify-tools.mjs`: boots the real installed host stack + `WinJobdRegistry` +
  `dsh-win-jobd/tool` and proves registration, model-visible tool schemas and execution through the
  real tool path into `FakeSidecar`; evidence in `docs/HOST_CONTEXT_VERIFICATION.md`.
- Gate `G12_WCT_ROTATION_CYCLE` (`tools/gate-client.mjs`, real-only in `tools/run-gates.mjs`, budget
  120 s, launch args `--lease-ms 400 --probe-interval-ms 150 --startup-grace-ms 0`): phase A drives
  `wct-child threads 12` for rotation coverage (`wct_total_threads > 8`, `wct_scanned_threads <= 8`,
  >= 2 batches, `no cycle`, no escalation), phase B drives `wct-child deadlock` for exactly one
  `watchdog_escalation` with `reason: wct_is_cycle` and `suspected_stall` without killing the job.
- `tools/host-context/` remains the only place that loads installed host packages for verification;
  the production plugin (`src/tool.mjs`) keeps its static `@deepseek-ai/dsh-tools` import.
