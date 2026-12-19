//! Method names, lifecycle states, and every v1 request/response body.
//!
//! Fencing rule (contract, enforced by the registry):
//! `renew_lease`, `stop_job` (non-forced), and `reconcile` mutations carry
//! `expected_fencing_token`; a mismatch is `ERR_STALE_FENCING_TOKEN` (-32009).
//! `stop_job` with `force_user_stop: true` always wins and increments the token.
//! `state == uncertain` quarantines `cwd_norm`: overlapping `start_job` is
//! `ERR_CWD_QUARANTINED` (-32010) until the detached disposer proves
//! `ActiveProcesses == 0`.

use serde::{Deserialize, Serialize};

/// Every method name accepted on the wire.
pub mod methods {
    /// Handshake, must be the first request.
    pub const HELLO: &str = "hello";
    /// Spawn one managed job.
    pub const START_JOB: &str = "start_job";
    /// Pull log bytes by absolute offset.
    pub const READ_OUTPUT: &str = "read_output";
    /// Sample multi-signal health for one job.
    pub const QUERY_HEALTH: &str = "query_health";
    /// Extend a lease under fencing CAS.
    pub const RENEW_LEASE: &str = "renew_lease";
    /// Escalating stop.
    pub const STOP_JOB: &str = "stop_job";
    /// List jobs, optionally filtered by session.
    pub const LIST_JOBS: &str = "list_jobs";
    /// Drop a settled job record.
    pub const REMOVE_JOB: &str = "remove_job";
    /// Boot-time cross-session reconciliation.
    pub const RECONCILE: &str = "reconcile";
    /// Replay registry events after `since_seq`.
    pub const ATTACH_EVENTS: &str = "attach_events";
    /// Lock-holder diagnosis for a path.
    pub const DIAGNOSE_LOCK: &str = "diagnose_lock";
    /// Write bytes into the live stdin of a job waiting for input.
    pub const WRITE_STDIN: &str = "write_stdin";
    /// Apply one Tier-1 watchdog verdict under fencing CAS.
    pub const APPLY_WATCHDOG_VERDICT: &str = "apply_watchdog_verdict";
    /// Block until a regex matches new output or the job reaches a wake state.
    pub const MONITOR_JOB: &str = "monitor_job";
    /// Set or clear per-job check-in timers and progress contract under fencing CAS.
    pub const SET_CHECKIN: &str = "set_checkin";
}

/// Lifecycle state persisted in `jobs.state`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    /// Row written, process not yet confirmed created.
    Spawning,
    /// Process tree alive.
    Working,
    /// No progress signal in the last window; watchdog may collect it.
    SuspectedStall,
    /// The job is waiting for human input.
    InputRequired,
    /// Stop requested, teardown in progress.
    Stopping,
    /// Exited on its own; exit code recorded.
    Completed,
    /// Failed to start, or failed mid-flight.
    Failed,
    /// Terminal state after an explicit stop.
    Cancelled,
    /// Teardown exceeded the stop budget; detached disposer owns it.
    Uncertain,
}

impl JobState {
    /// True when no further transition may be applied.
    pub fn is_terminal(self) -> bool {
        matches!(self, JobState::Completed | JobState::Failed | JobState::Cancelled)
    }

    /// Canonical lowercase name stored in SQLite.
    pub fn as_str(self) -> &'static str {
        match self {
            JobState::Spawning => "spawning",
            JobState::Working => "working",
            JobState::SuspectedStall => "suspected_stall",
            JobState::InputRequired => "input_required",
            JobState::Stopping => "stopping",
            JobState::Completed => "completed",
            JobState::Failed => "failed",
            JobState::Cancelled => "cancelled",
            JobState::Uncertain => "uncertain",
        }
    }
}

/// Execution mode of one job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobMode {
    /// Pipes with a hidden console.
    Pipe,
    /// Pseudo console (ConPTY).
    Conpty,
}

/// `hello` request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HelloParams {
    /// 32-byte CSPRNG token, lowercase hex, read from `jobd.lock.json`.
    pub token: String,
    /// Free-form client name for diagnostics.
    pub client_name: String,
    /// Must equal [`crate::PROTO_VERSION`].
    pub proto_version: u32,
}

/// `hello` response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HelloResult {
    /// Negotiated version.
    pub proto_version: u32,
    /// Sidecar pid.
    pub pid: u32,
    /// Stable short hash of the current user, for diagnostics only.
    pub user_hash: String,
}

/// `start_job` request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StartJobParams {
    /// Owning session id (authorization boundary).
    pub session_id: String,
    /// Optional workspace id.
    #[serde(default)]
    pub workspace_id: Option<String>,
    /// Command line handed to the shell-free launcher.
    pub command: String,
    /// Working directory; must exist.
    pub cwd: String,
    /// Verifiable completion condition recorded before spawn.
    #[serde(default)]
    pub done_condition: String,
    /// Execution mode.
    pub mode: JobMode,
    /// Log file the sidecar writes; parent directories are created.
    pub log_path: String,
    /// Hard byte cap for the log; defaults to [`crate::DEFAULT_OUTPUT_BYTES_CAP`].
    #[serde(default)]
    pub output_bytes_cap: Option<u64>,
    /// Lease duration in milliseconds.
    #[serde(default)]
    pub lease_ms: Option<u64>,
    /// Extra environment variables layered over the sidecar environment.
    #[serde(default)]
    pub env: Option<std::collections::BTreeMap<String, String>>,
    /// Startup grace window in milliseconds; `0` disables it and `None` uses the server default.
    #[serde(default)]
    pub startup_grace_ms: Option<u64>,
    /// Periodic check-in cadence in milliseconds; `0` or `None` arms no periodic timer.
    #[serde(default)]
    pub check_every_ms: Option<u64>,
    /// Estimated maximum duration in milliseconds (deadline timer); `0` or `None` arms no deadline.
    #[serde(default)]
    pub expected_max_ms: Option<u64>,
    /// Progress contract declaring what counts as output progress for this job.
    #[serde(default)]
    pub progress_contract: Option<ProgressContract>,
}

/// What counts as output progress for one job (wave 4).
///
/// An empty contract (both lists empty) means "no contract": busy CPU/IO without output progress
/// produces a hint only, never an escalation.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProgressContract {
    /// Absolute file paths whose `len` or `mtime` change counts as output progress.
    #[serde(default)]
    pub files: Vec<String>,
    /// Literal substrings; a match in bytes appended since the previous window counts as progress.
    #[serde(default)]
    pub log_patterns: Vec<String>,
}

/// `start_job` response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StartJobResult {
    /// Registry id (UUID v4).
    pub job_id: String,
    /// State right after spawn, normally `working`.
    pub state: JobState,
    /// Root pid.
    pub root_pid: u32,
    /// Kernel process sequence number from `NtQueryInformationProcess(92)`.
    pub process_seq: u64,
    /// Creation time in 100ns units from `GetProcessTimes`.
    pub creation_time_100ns: u64,
    /// Current fencing token.
    pub fencing_token: u64,
    /// Absolute lease deadline in Unix milliseconds.
    pub lease_expires_at_ms: i64,
    /// First periodic check-in due time in Unix milliseconds, when a periodic timer was armed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_check_due_ms: Option<i64>,
    /// Deadline timer absolute time in Unix milliseconds, when a deadline timer was armed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_at_ms: Option<i64>,
}

/// `read_output` request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadOutputParams {
    /// Target job.
    pub job_id: String,
    /// Absolute byte offset to read from.
    pub offset_bytes: u64,
    /// Upper bound on returned bytes; servers clamp to 1 MiB.
    pub max_bytes: u32,
    /// Reading session, checked against the owner.
    ///
    /// When set, a row owned by another session is reported as `ERR_JOB_NOT_FOUND`; omitted keeps
    /// the unscoped operator view (same rule as `list_jobs` and `attach_events`).
    #[serde(default)]
    pub session_id: Option<String>,
}

/// `read_output` response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadOutputResult {
    /// Base64 payload.
    pub data_b64: String,
    /// Offset the payload starts at.
    pub offset_bytes: u64,
    /// Offset the next call should pass.
    pub next_offset: u64,
    /// Total bytes ever written for this job.
    pub total_written: u64,
    /// True when bytes in `[offset_bytes, total_written)` were dropped.
    pub truncated: bool,
    /// True when rotation happened.
    pub rotated: bool,
    /// Current job state.
    pub state: JobState,
    /// Exit code once settled.
    #[serde(default)]
    pub exit_code: Option<i32>,
}

/// `query_health` request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryHealthParams {
    /// Target job.
    pub job_id: String,
    /// Optional on-demand probes; absent keeps the default sampled record only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probes: Option<HealthProbes>,
}

/// Optional probes that run only when requested (never on the default periodic path).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthProbes {
    /// Sum working-set bytes of the live job tree, one process sample each.
    #[serde(default)]
    pub memory: bool,
    /// Absolute file paths whose existence, size and modification time are reported.
    #[serde(default)]
    pub files: Vec<String>,
}

/// Six-dimensional I/O counters from `JobObjectBasicAndIoAccountingInformation`.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct IoCounters {
    /// Read operations.
    pub read_operations: u64,
    /// Write operations.
    pub write_operations: u64,
    /// Other operations.
    pub other_operations: u64,
    /// Bytes read.
    pub read_bytes: u64,
    /// Bytes written.
    pub write_bytes: u64,
    /// Other bytes.
    pub other_bytes: u64,
}

/// One health sample for a job.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthSample {
    /// Job state at sample time.
    pub state: JobState,
    /// Active process count from the Job object.
    pub active_processes: u32,
    /// Total user+system CPU time in 100ns units.
    pub cpu_time_100ns: u64,
    /// I/O counters.
    pub io: IoCounters,
    /// Handle count of the root process.
    #[serde(default)]
    pub root_handle_count: Option<u32>,
    /// Listening TCP ports owned by the tree, when sampled.
    #[serde(default)]
    pub listening_ports: Vec<u16>,
    /// True when the wait-chain walk found a cycle.
    #[serde(default)]
    pub wct_cycle: Option<bool>,
    /// True when stdin echo was disabled (likely a password prompt).
    #[serde(default)]
    pub echo_input_disabled: Option<bool>,
    /// Online log-template novelty score in `[0,1]`, when sampled.
    #[serde(default)]
    pub drain3_novelty: Option<f64>,
    /// Sampling timestamp in Unix milliseconds.
    pub sampled_at_ms: i64,
}

/// `query_health` response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryHealthResult {
    /// Target job.
    pub job_id: String,
    /// Health record for the job (contract §3).
    ///
    /// Carries the six sampled signals of `HealthSample` plus the keys only the watchdog probe
    /// can produce (`drain3_livelock`, `silent_windows`, the per-window deltas), so a caller sees
    /// the same record that is persisted in `health_json` instead of a probe-blind sample.
    pub health: serde_json::Value,
    /// Current fencing token of the row, when known.
    ///
    /// Additive to the v1 wire (clients that ignore it keep working, and the key is omitted rather
    /// than sent as `null`). A caller that follows a job by polling health can refresh the token
    /// here instead of issuing a separate `list_jobs`, which is what keeps a verdict or a stop from
    /// being refused with `ERR_STALE_FENCING_TOKEN` after a watchdog renewal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fencing_token: Option<u64>,
}

/// `renew_lease` request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RenewLeaseParams {
    /// Target job.
    pub job_id: String,
    /// Fencing CAS: must equal the stored token.
    pub expected_fencing_token: u64,
    /// New lease duration in milliseconds.
    pub lease_ms: u64,
}

/// `renew_lease` response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RenewLeaseResult {
    /// Incremented fencing token.
    pub fencing_token: u64,
    /// New absolute deadline in Unix milliseconds.
    pub lease_expires_at_ms: i64,
}

/// `set_checkin` request (wave 4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetCheckinParams {
    /// Target job.
    pub job_id: String,
    /// Fencing CAS: must equal the stored token.
    pub expected_fencing_token: u64,
    /// Periodic cadence in milliseconds: `Some(n>0)` arms/replaces at `now + n`, `Some(0)` removes,
    /// `None` keeps the timer unchanged.
    #[serde(default)]
    pub check_every_ms: Option<u64>,
    /// Estimated maximum duration in milliseconds: `Some(n>0)` arms/replaces the deadline at
    /// `now + n`, `Some(0)` removes it, `None` keeps it unchanged.
    #[serde(default)]
    pub expected_max_ms: Option<u64>,
    /// Remove both timers; both timer fields must be absent when true.
    #[serde(default)]
    pub clear: bool,
    /// Replace the progress contract when present; an empty contract clears it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress_contract: Option<ProgressContract>,
}

/// `set_checkin` response (wave 4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetCheckinResult {
    /// Target job.
    pub job_id: String,
    /// Fencing token after the call.
    pub fencing_token: u64,
    /// Periodic cadence in force after the call, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_every_ms: Option<u64>,
    /// Estimated maximum duration in force after the call, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_max_ms: Option<u64>,
    /// Next periodic check due time in Unix milliseconds, when a periodic timer is armed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_check_due_ms: Option<i64>,
    /// Deadline timer in Unix milliseconds, when a deadline timer is armed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_at_ms: Option<i64>,
    /// Progress contract in force after the call, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress_contract: Option<ProgressContract>,
}

/// `stop_job` request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StopJobParams {
    /// Target job.
    pub job_id: String,
    /// A user stop always wins and increments the token.
    #[serde(default)]
    pub force_user_stop: bool,
    /// Fencing CAS for non-forced stops.
    #[serde(default)]
    pub expected_fencing_token: Option<u64>,
    /// Reason recorded in `failure_class`/events.
    #[serde(default)]
    pub reason: Option<String>,
}

/// One teardown stage result.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StopStage {
    /// Stage label: `signal`, `active_process_zero`, `sweep_and_gate`, `detached_disposer`.
    pub stage: String,
    /// Stage outcome.
    pub ok: bool,
    /// Milliseconds spent.
    pub elapsed_ms: u64,
}

/// `stop_job` response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StopJobResult {
    /// Final state after the stop attempt.
    pub state: JobState,
    /// `ActiveProcesses` observed after teardown, or `null` when the call observed nothing.
    ///
    /// `0` is the proof of an empty tree. A stop that had no Job handle to sample (a row that
    /// survived a restart, or one that had already settled) answers `null` instead of `0`, because
    /// a caller reads `0` as "the tree is gone" and that call never proved it.
    #[serde(default)]
    pub active_processes_after: Option<u32>,
    /// Stage log.
    pub stages: Vec<StopStage>,
}

/// One job projection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobView {
    /// Registry id.
    pub job_id: String,
    /// Owner session.
    pub session_id: String,
    /// Command line.
    pub command: String,
    /// Working directory.
    pub cwd: String,
    /// Lifecycle state.
    pub state: JobState,
    /// Fencing token.
    pub fencing_token: u64,
    /// Lease deadline in Unix milliseconds.
    pub lease_expires_at_ms: i64,
    /// Absolute log path.
    pub log_path: String,
    /// Bytes written so far.
    pub output_bytes_written: u64,
    /// Root pid.
    #[serde(default)]
    pub root_pid: Option<u32>,
    /// Exit code once settled.
    #[serde(default)]
    pub exit_code: Option<i32>,
    /// Creation timestamp in Unix milliseconds.
    pub created_at_ms: i64,
    /// Last update timestamp in Unix milliseconds.
    pub updated_at_ms: i64,
    /// Periodic check-in cadence in milliseconds, when armed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_every_ms: Option<u64>,
    /// Estimated maximum duration in milliseconds, when armed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_max_ms: Option<u64>,
    /// Next periodic check due time in Unix milliseconds, when armed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_check_due_ms: Option<i64>,
    /// Deadline timer in Unix milliseconds, when armed and not yet fired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_at_ms: Option<i64>,
    /// Progress contract in force, when one was declared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress_contract: Option<ProgressContract>,
}

/// `list_jobs` request.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListJobsParams {
    /// When set, only that session tree.
    #[serde(default)]
    pub session_id: Option<String>,
}

/// `list_jobs` response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListJobsResult {
    /// Projections in creation order.
    pub jobs: Vec<JobView>,
}

/// `remove_job` request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoveJobParams {
    /// Target job.
    pub job_id: String,
    /// Fencing CAS; required unless the job is already settled.
    #[serde(default)]
    pub expected_fencing_token: Option<u64>,
}

/// `remove_job` response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoveJobResult {
    /// True when a row was deleted.
    pub removed: bool,
}

/// `reconcile` request (empty object).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReconcileParams {}

/// Verdict for one reconciled job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileVerdict {
    /// Identity triple still matches a live process.
    Alive,
    /// Process is gone; the row was settled.
    Gone,
    /// Cannot decide; left untouched.
    Unknown,
}

/// Per-job reconcile outcome.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconciledJob {
    /// Target job.
    pub job_id: String,
    /// Verdict.
    pub verdict: ReconcileVerdict,
    /// True when the kernel sequence number matched.
    pub process_seq_matched: bool,
}

/// `reconcile` response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileResult {
    /// Per-job verdicts.
    pub reconciled: Vec<ReconciledJob>,
    /// Quarantined normalized cwd prefixes.
    pub quarantined_cwd: Vec<String>,
}

/// `attach_events` request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttachEventsParams {
    /// Replay from this sequence number (exclusive).
    pub since_seq: i64,
    /// Upper bound on returned events; servers clamp to 1000.
    #[serde(default)]
    pub limit: Option<u32>,
    /// When set, only events of jobs owned by that session (additive to v1).
    ///
    /// Omitted means the unscoped operator view, which is what the pre-review callers get; a caller
    /// that names a session only ever sees its own rows, `earliest_seq`/`latest_seq` included.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
}

/// One registry event.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegistryEvent {
    /// Monotonic sequence.
    pub seq: i64,
    /// Owning job.
    pub job_id: String,
    /// Timestamp in Unix milliseconds.
    pub ts_ms: i64,
    /// Fencing token at emission time.
    pub fencing_token: u64,
    /// Event kind, e.g. `registered` / `settled` / `lease_renewed`.
    pub kind: String,
    /// JSON payload.
    pub payload_json: String,
}

/// `attach_events` response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttachEventsResult {
    /// Events after `since_seq`.
    pub events: Vec<RegistryEvent>,
    /// Smallest `seq` currently retained; omitted when the log is empty (wave 5).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub earliest_seq: Option<i64>,
    /// Largest `seq` currently retained; omitted when the log is empty (wave 5).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_seq: Option<i64>,
    /// True iff the log is non-empty and `since_seq + 1 < earliest_seq`, i.e. at least one event
    /// after the caller's cursor was pruned (wave 5).
    #[serde(default)]
    pub truncated: bool,
}

/// `diagnose_lock` request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiagnoseLockParams {
    /// Path to inspect.
    pub path: String,
}

/// One lock holder.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LockHolder {
    /// Process id.
    pub pid: u32,
    /// Kernel sequence number, when resolvable.
    #[serde(default)]
    pub process_seq: Option<u64>,
    /// Image name, when resolvable.
    #[serde(default)]
    pub image: Option<String>,
}

/// `diagnose_lock` response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiagnoseLockResult {
    /// True when the diagnosis backend ran at full fidelity.
    pub supported: bool,
    /// Holders found.
    pub holders: Vec<LockHolder>,
    /// Backend notes (e.g. `rm_session`, `nt_handle_scan`, `unsupported`).
    pub notes: Vec<String>,
}


// ------------------------------------------------------- wave-2 surface ----

/// `write_stdin` request (contract §2.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteStdinParams {
    /// Target job.
    pub job_id: String,
    /// Bytes to write, standard padded base64.
    pub data_b64: String,
    /// Fencing CAS; when present it must equal the stored token.
    #[serde(default)]
    pub expected_fencing_token: Option<u64>,
}

/// `write_stdin` response (contract §2.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteStdinResult {
    /// Target job.
    pub job_id: String,
    /// Bytes actually handed to the stdin pipe.
    pub bytes_written: u32,
    /// State after the write; an `input_required` answer moves the job back to `working`.
    pub state: JobState,
    /// Fencing token after the write (incremented when the job left `input_required`).
    pub fencing_token: u64,
}

/// One Tier-1 watchdog verdict (contract §2.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WatchdogVerdict {
    /// Renew the lease and bump the token; `suspected_stall` returns to `working`.
    RenewLease,
    /// The job is blocked on a human answer.
    EscalateInputRequired,
    /// Ask the host to move the job to the foreground.
    NudgeForeground,
    /// Stop the tree, settle `cancelled` and record a postmortem receipt.
    TerminateAndPostmortem,
}

impl WatchdogVerdict {
    /// Canonical wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            WatchdogVerdict::RenewLease => "RENEW_LEASE",
            WatchdogVerdict::EscalateInputRequired => "ESCALATE_INPUT_REQUIRED",
            WatchdogVerdict::NudgeForeground => "NUDGE_FOREGROUND",
            WatchdogVerdict::TerminateAndPostmortem => "TERMINATE_AND_POSTMORTEM",
        }
    }
}

/// `apply_watchdog_verdict` request (contract §2.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplyWatchdogVerdictParams {
    /// Target job.
    pub job_id: String,
    /// Fencing CAS: a mismatch is `ERR_STALE_FENCING_TOKEN` and changes nothing.
    pub expected_fencing_token: u64,
    /// Verdict to apply atomically.
    pub verdict: WatchdogVerdict,
    /// `RENEW_LEASE` lease extension; defaults to the configured lease.
    #[serde(default)]
    pub extend_ms: Option<u64>,
    /// Excerpt stored for `ESCALATE_INPUT_REQUIRED`.
    #[serde(default)]
    pub prompt_excerpt: Option<String>,
    /// Why the reviewer chose this verdict; recorded in the event payload.
    #[serde(default)]
    pub reason: String,
}

/// `apply_watchdog_verdict` response (contract §2.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplyWatchdogVerdictResult {
    /// Target job.
    pub job_id: String,
    /// Verdict that was applied.
    pub verdict: WatchdogVerdict,
    /// State after the verdict.
    pub state: JobState,
    /// Fencing token after the verdict.
    pub fencing_token: u64,
    /// New lease deadline, present for verdicts that extend the lease.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_expires_at_ms: Option<i64>,
    /// True when the verdict ran the three-stage stop.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped: Option<bool>,
    /// `failure_class` recorded by the verdict, when it recorded one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_class: Option<String>,
}

/// Why a `monitor_job` call returned (contract §2.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MonitorWakeReason {
    /// The pattern matched a log line.
    RegexMatch,
    /// The job entered one of `wake_states`.
    StateChange,
    /// `timeout_ms` elapsed first.
    Timeout,
}

/// `monitor_job` request (contract §2.3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MonitorJobParams {
    /// Target job.
    pub job_id: String,
    /// Absolute log offset to scan from; defaults to `0`.
    #[serde(default)]
    pub from_offset: Option<u64>,
    /// Pattern to match against log lines.
    #[serde(default)]
    pub regex_pattern: Option<String>,
    /// States that end the wait.
    #[serde(default)]
    pub wake_states: Option<Vec<JobState>>,
    /// Upper bound on the wait, in milliseconds.
    pub timeout_ms: u64,
}

/// `monitor_job` response (contract §2.3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MonitorJobResult {
    /// True when a pattern matched or a wake state was reached.
    pub matched: bool,
    /// Which condition ended the wait.
    pub reason: MonitorWakeReason,
    /// The line the pattern matched, when it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matched_line: Option<String>,
    /// Offset the next `monitor_job` call should pass as `from_offset`.
    pub next_offset: u64,
    /// Job state at return.
    pub state: JobState,
    /// Fencing token at return.
    pub fencing_token: u64,
}

/// `data` payload carried by `ERR_STALE_FENCING_TOKEN` (contract §2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StaleFencingTokenData {
    /// Token stored right now; the caller must retry with this value.
    pub current_fencing_token: u64,
    /// State the row is in right now.
    pub state: JobState,
}

/// `attach_events` kind: the job is waiting for a human answer (contract §2.4).
pub const EVENT_INPUT_REQUIRED: &str = "input_required";
/// `attach_events` kind: the watchdog escalated a suspected stall (contract §2.4).
pub const EVENT_WATCHDOG_ESCALATION: &str = "watchdog_escalation";
/// `attach_events` kind: the host was asked to foreground the job (contract §2.4).
pub const EVENT_FOREGROUND_NUDGE: &str = "foreground_nudge";
/// `attach_events` kind: a periodic check-in timer is due (wave 4).
pub const EVENT_CHECKIN_DUE: &str = "checkin_due";
/// `attach_events` kind: the estimated-max-duration deadline fired (wave 4).
pub const EVENT_CHECKIN_DEADLINE: &str = "checkin_deadline";
/// `attach_events` kind: the startup grace window expired without output progress (wave 4).
pub const EVENT_STARTUP_NO_PROGRESS: &str = "startup_no_progress";
/// `attach_events` kind: busy CPU/IO without output progress and no declared contract (wave 4).
pub const EVENT_NO_OUTPUT_HINT: &str = "no_output_hint";

/// Payload of [`EVENT_INPUT_REQUIRED`] (contract §2.4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputRequiredEvent {
    /// Target job.
    pub job_id: String,
    /// Fencing token at emission time.
    pub fencing_token: u64,
    /// Bounded excerpt of the prompt the job is blocked on.
    pub prompt_excerpt: String,
    /// Why the watchdog concluded the job needs input.
    pub reason: String,
}

/// Payload of [`EVENT_WATCHDOG_ESCALATION`] (contract §2.4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchdogEscalationEvent {
    /// Target job.
    pub job_id: String,
    /// Fencing token at emission time.
    pub fencing_token: u64,
    /// Why the watchdog escalated.
    pub reason: String,
    /// The probe record that produced the escalation.
    pub health: serde_json::Value,
    /// Bounded tail excerpt of the job log.
    pub tail_excerpt: String,
}

/// Payload of [`EVENT_FOREGROUND_NUDGE`] (contract §2.4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForegroundNudgeEvent {
    /// Target job.
    pub job_id: String,
    /// Fencing token at emission time.
    pub fencing_token: u64,
    /// Why the host should foreground the job.
    pub reason: String,
}

/// Payload of [`EVENT_CHECKIN_DUE`] (wave 4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckinDueEvent {
    /// Target job.
    pub job_id: String,
    /// Fencing token at emission time.
    pub fencing_token: u64,
    /// Absolute due time this event accounts for (the first overdue due time).
    pub due_at_ms: i64,
    /// When the daemon emitted the event.
    pub fired_at_ms: i64,
    /// Periodic cadence in force.
    pub check_every_ms: u64,
    /// Number of due periods coalesced into this event (`>= 1`; `1` means on time).
    pub missed_periods: u64,
    /// Next periodic due time strictly after `fired_at_ms`.
    pub next_check_due_ms: i64,
    /// Deadline timer in force at emission time, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_at_ms: Option<i64>,
    /// Job state at emission time.
    pub state: JobState,
}

/// Payload of [`EVENT_CHECKIN_DEADLINE`] (wave 4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckinDeadlineEvent {
    /// Target job.
    pub job_id: String,
    /// Fencing token at emission time.
    pub fencing_token: u64,
    /// The deadline that just elapsed, in Unix milliseconds.
    pub deadline_at_ms: i64,
    /// When the daemon emitted the event.
    pub fired_at_ms: i64,
    /// The estimated maximum duration that armed this deadline.
    pub expected_max_ms: u64,
    /// Periodic cadence still in force at emission time, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_every_ms: Option<u64>,
    /// Job state at emission time.
    pub state: JobState,
}

/// Payload of [`EVENT_STARTUP_NO_PROGRESS`] (wave 4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartupNoProgressEvent {
    /// Target job.
    pub job_id: String,
    /// Fencing token at emission time.
    pub fencing_token: u64,
    /// Startup grace window that just elapsed, in milliseconds.
    pub startup_grace_ms: u64,
    /// Age of the job at emission, in milliseconds.
    pub elapsed_ms: u64,
    /// Health record of the window that ended the grace.
    pub health: serde_json::Value,
    /// Bounded tail excerpt of the job log.
    pub tail_excerpt: String,
}

/// Payload of [`EVENT_NO_OUTPUT_HINT`] (wave 4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoOutputHintEvent {
    /// Target job.
    pub job_id: String,
    /// Fencing token at emission time.
    pub fencing_token: u64,
    /// Consecutive windows with resource activity and no output progress.
    pub busy_no_output_windows: u32,
    /// Threshold that triggered the hint.
    pub threshold: u32,
    /// Health record of the triggering window.
    pub health: serde_json::Value,
    /// Bounded tail excerpt of the job log.
    pub tail_excerpt: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn job_state_roundtrips_through_wire_names() {
        for state in [JobState::Spawning, JobState::SuspectedStall, JobState::Uncertain] {
            let json = serde_json::to_string(&state).unwrap();
            let back: JobState = serde_json::from_str(&json).unwrap();
            assert_eq!(back, state);
            assert_eq!(json.trim_matches('"'), state.as_str());
        }
    }

    #[test]
    fn start_job_params_require_contract_fields() {
        let text = r#"{"session_id":"s1","command":"cmd /c echo hi","cwd":"C:/tmp","mode":"pipe","log_path":"C:/tmp/a.log"}"#;
        let p: StartJobParams = serde_json::from_str(text).unwrap();
        assert_eq!(p.mode, JobMode::Pipe);
        assert_eq!(p.output_bytes_cap, None);
        assert!(p.done_condition.is_empty());
    }
}

/// Wave-2 surface: the shapes `apply_watchdog_verdict`, `monitor_job` and `write_stdin` freeze.
#[cfg(test)]
mod wave2_tests {
    use super::*;

    #[test]
    fn wave2_method_names_are_frozen() {
        assert_eq!(methods::WRITE_STDIN, "write_stdin");
        assert_eq!(methods::APPLY_WATCHDOG_VERDICT, "apply_watchdog_verdict");
        assert_eq!(methods::MONITOR_JOB, "monitor_job");
    }

    #[test]
    fn input_required_is_a_wire_state() {
        let json = serde_json::to_string(&JobState::InputRequired).unwrap();
        assert_eq!(json, "\"input_required\"");
        assert_eq!(JobState::InputRequired.as_str(), "input_required");
        assert!(!JobState::InputRequired.is_terminal());
        let back: JobState = serde_json::from_str(&json).unwrap();
        assert_eq!(back, JobState::InputRequired);
    }

    #[test]
    fn write_stdin_roundtrips_and_defaults_the_token_to_none() {
        let params: WriteStdinParams =
            serde_json::from_str(r#"{"job_id":"j1","data_b64":"aGk="}"#).unwrap();
        assert_eq!(params.job_id, "j1");
        assert_eq!(params.expected_fencing_token, None);
        let with_token: WriteStdinParams =
            serde_json::from_str(r#"{"job_id":"j1","data_b64":"aGk=","expected_fencing_token":7}"#)
                .unwrap();
        assert_eq!(with_token.expected_fencing_token, Some(7));

        let result = WriteStdinResult {
            job_id: "j1".to_string(),
            bytes_written: 2,
            state: JobState::Working,
            fencing_token: 8,
        };
        let text = serde_json::to_string(&result).unwrap();
        assert!(text.contains("\"bytes_written\":2"), "{text}");
        assert!(text.contains("\"fencing_token\":8"), "{text}");
        assert!(text.contains("\"state\":\"working\""), "{text}");
        let back: WriteStdinResult = serde_json::from_str(&text).unwrap();
        assert_eq!(back, result);
    }

    #[test]
    fn watchdog_verdicts_use_the_frozen_spellings() {
        let cases = [
            (WatchdogVerdict::RenewLease, "RENEW_LEASE"),
            (WatchdogVerdict::EscalateInputRequired, "ESCALATE_INPUT_REQUIRED"),
            (WatchdogVerdict::NudgeForeground, "NUDGE_FOREGROUND"),
            (WatchdogVerdict::TerminateAndPostmortem, "TERMINATE_AND_POSTMORTEM"),
        ];
        for (verdict, name) in cases {
            assert_eq!(verdict.as_str(), name);
            let json = serde_json::to_string(&verdict).unwrap();
            assert_eq!(json, format!("\"{name}\""));
            let back: WatchdogVerdict = serde_json::from_str(&json).unwrap();
            assert_eq!(back, verdict);
        }
    }

    #[test]
    fn apply_watchdog_verdict_roundtrips_and_omits_absent_optionals() {
        let text = r#"{"job_id":"j2","expected_fencing_token":4,"verdict":"RENEW_LEASE",
                      "reason":"class-8 cpu delta","extend_ms":900}"#;
        let params: ApplyWatchdogVerdictParams = serde_json::from_str(text).unwrap();
        assert_eq!(params.verdict, WatchdogVerdict::RenewLease);
        assert_eq!(params.extend_ms, Some(900));
        assert_eq!(params.prompt_excerpt, None);
        let back: ApplyWatchdogVerdictParams =
            serde_json::from_str(&serde_json::to_string(&params).unwrap()).unwrap();
        assert_eq!(back, params);

        let result = ApplyWatchdogVerdictResult {
            job_id: "j2".to_string(),
            verdict: WatchdogVerdict::RenewLease,
            state: JobState::Working,
            fencing_token: 5,
            lease_expires_at_ms: Some(1_700_000_000_000),
            stopped: None,
            failure_class: None,
        };
        let text = serde_json::to_string(&result).unwrap();
        assert!(!text.contains("stopped"), "{text}");
        assert!(!text.contains("failure_class"), "{text}");
        assert!(text.contains("\"lease_expires_at_ms\":1700000000000"), "{text}");
    }

    #[test]
    fn stop_job_result_distinguishes_zero_from_unproven() {
        // B3: `0` is the proof; `null` is "this call observed nothing". A v1 peer still decodes
        // both, and a number keeps `Some(0)` so the existing `== 0` checks in the gates hold.
        let zero: StopJobResult =
            serde_json::from_str(r#"{"state":"cancelled","active_processes_after":0,"stages":[]}"#)
                .unwrap();
        assert_eq!(zero.active_processes_after, Some(0));
        let unproven: StopJobResult =
            serde_json::from_str(r#"{"state":"uncertain","active_processes_after":null,"stages":[]}"#)
                .unwrap();
        assert_eq!(unproven.active_processes_after, None);
        // The key stays present when unknown: a client reading it must see `null`, not a number.
        let text = serde_json::to_string(&unproven).unwrap();
        assert!(text.contains("\"active_processes_after\":null"), "{text}");
    }

    #[test]
    fn query_health_fencing_token_is_additive_to_v1() {
        // A v1 reply carries no token and still decodes; encoding an unknown token omits the key.
        let v1: QueryHealthResult =
            serde_json::from_str(r#"{"job_id":"j4","health":{"state":"working"}}"#).unwrap();
        assert_eq!(v1.fencing_token, None);
        let text = serde_json::to_string(&v1).unwrap();
        assert!(!text.contains("fencing_token"), "{text}");

        let with_token = QueryHealthResult {
            job_id: "j4".to_string(),
            health: serde_json::json!({"state": "working"}),
            fencing_token: Some(7),
        };
        let text = serde_json::to_string(&with_token).unwrap();
        assert!(text.contains("\"fencing_token\":7"), "{text}");
        let back: QueryHealthResult = serde_json::from_str(&text).unwrap();
        assert_eq!(back.fencing_token, Some(7));
        assert_eq!(back.job_id, "j4");
    }

    #[test]
    fn monitor_job_roundtrips_with_wake_states_and_reasons() {
        let text = r#"{"job_id":"j3","from_offset":12,"regex_pattern":"ERROR-7",
                      "wake_states":["suspected_stall","input_required"],"timeout_ms":1500}"#;
        let params: MonitorJobParams = serde_json::from_str(text).unwrap();
        assert_eq!(params.from_offset, Some(12));
        assert_eq!(
            params.wake_states.as_deref(),
            Some(&[JobState::SuspectedStall, JobState::InputRequired][..])
        );
        assert_eq!(params.timeout_ms, 1500);
        let back: MonitorJobParams =
            serde_json::from_str(&serde_json::to_string(&params).unwrap()).unwrap();
        assert_eq!(back, params);

        for (reason, name) in [
            (MonitorWakeReason::RegexMatch, "regex_match"),
            (MonitorWakeReason::StateChange, "state_change"),
            (MonitorWakeReason::Timeout, "timeout"),
        ] {
            assert_eq!(serde_json::to_string(&reason).unwrap(), format!("\"{name}\""));
        }

        let result = MonitorJobResult {
            matched: true,
            reason: MonitorWakeReason::RegexMatch,
            matched_line: Some("ERROR-7 boom".to_string()),
            next_offset: 42,
            state: JobState::Working,
            fencing_token: 3,
        };
        let text = serde_json::to_string(&result).unwrap();
        assert!(text.contains("\"matched_line\":\"ERROR-7 boom\""), "{text}");
        assert!(text.contains("\"next_offset\":42"), "{text}");
        let timeout_result = MonitorJobResult {
            matched: false,
            reason: MonitorWakeReason::Timeout,
            matched_line: None,
            next_offset: 42,
            state: JobState::Working,
            fencing_token: 3,
        };
        assert!(!serde_json::to_string(&timeout_result)
            .unwrap()
            .contains("matched_line"));
    }

    #[test]
    fn stale_fencing_token_error_carries_the_current_token_and_state() {
        let data = StaleFencingTokenData {
            current_fencing_token: 9,
            state: JobState::SuspectedStall,
        };
        let error = crate::JsonRpcError::new(
            crate::ErrorCode::StaleFencingToken,
            Some(serde_json::to_value(&data).unwrap()),
        );
        assert_eq!(error.code, -32009);
        assert_eq!(error.message, "ERR_STALE_FENCING_TOKEN");
        let value = serde_json::to_value(&error).unwrap();
        assert_eq!(value["data"]["current_fencing_token"], 9);
        assert_eq!(value["data"]["state"], "suspected_stall");
        let back: StaleFencingTokenData =
            serde_json::from_value(value["data"].clone()).unwrap();
        assert_eq!(back, data);
    }

    #[test]
    fn event_payloads_match_the_contract_shapes() {
        let input = InputRequiredEvent {
            job_id: "j4".to_string(),
            fencing_token: 2,
            prompt_excerpt: "Password:".to_string(),
            reason: "console echo disabled while idle".to_string(),
        };
        let value = serde_json::to_value(&input).unwrap();
        assert_eq!(EVENT_INPUT_REQUIRED, "input_required");
        assert_eq!(value["prompt_excerpt"], "Password:");

        let escalation = WatchdogEscalationEvent {
            job_id: "j4".to_string(),
            fencing_token: 2,
            reason: "silent_windows >= 2 and lease expired".to_string(),
            health: serde_json::json!({"silent_windows": 2, "cpu_delta_ms": 0}),
            tail_excerpt: "waiting".to_string(),
        };
        let value = serde_json::to_value(&escalation).unwrap();
        assert_eq!(EVENT_WATCHDOG_ESCALATION, "watchdog_escalation");
        assert_eq!(value["health"]["silent_windows"], 2);

        let nudge = ForegroundNudgeEvent {
            job_id: "j4".to_string(),
            fencing_token: 3,
            reason: "reviewer asked".to_string(),
        };
        assert_eq!(EVENT_FOREGROUND_NUDGE, "foreground_nudge");
        assert_eq!(serde_json::to_value(&nudge).unwrap()["reason"], "reviewer asked");
    }
}

/// Wave-5 additive fields on `attach_events` (contract §9).
#[cfg(test)]
mod wave5_tests {
    use super::*;

    fn event(seq: i64) -> RegistryEvent {
        RegistryEvent {
            seq,
            job_id: "j1".to_string(),
            ts_ms: 1,
            fencing_token: 1,
            kind: "registered".to_string(),
            payload_json: "{}".to_string(),
        }
    }

    #[test]
    fn attach_events_result_defaults_the_retention_fields_for_old_peers() {
        // A pre-wave-5 server omitted all three fields: deserialization keeps working.
        let old: AttachEventsResult = serde_json::from_str(r#"{"events":[]}"#).unwrap();
        assert!(old.events.is_empty());
        assert_eq!(old.earliest_seq, None);
        assert_eq!(old.latest_seq, None);
        assert!(!old.truncated);
    }

    #[test]
    fn attach_events_result_omits_absent_bounds_and_keeps_truncated() {
        let empty = AttachEventsResult {
            events: Vec::new(),
            earliest_seq: None,
            latest_seq: None,
            truncated: false,
        };
        let value = serde_json::to_value(&empty).unwrap();
        assert!(value.get("earliest_seq").is_none(), "{value}");
        assert!(value.get("latest_seq").is_none(), "{value}");
        assert_eq!(value["truncated"], serde_json::json!(false));

        let page = AttachEventsResult {
            events: vec![event(7), event(8)],
            earliest_seq: Some(7),
            latest_seq: Some(8),
            truncated: true,
        };
        let value = serde_json::to_value(&page).unwrap();
        assert_eq!(value["earliest_seq"], serde_json::json!(7));
        assert_eq!(value["latest_seq"], serde_json::json!(8));
        assert_eq!(value["truncated"], serde_json::json!(true));
        let back: AttachEventsResult = serde_json::from_value(value).unwrap();
        assert_eq!(back.events.len(), 2);
        assert_eq!(back.earliest_seq, Some(7));
        assert_eq!(back.latest_seq, Some(8));
        assert!(back.truncated);
    }
}
