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
    /// 32-byte CSPRNG token, lowercase hex, read from `sidecar.lock.json`.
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
    /// Latest sample.
    pub health: HealthSample,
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
    /// Stage label: `signal`, `iocp_wait`, `sweep_and_gate`, `detached_disposer`.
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
    /// `ActiveProcesses` observed after teardown.
    pub active_processes_after: u32,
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
