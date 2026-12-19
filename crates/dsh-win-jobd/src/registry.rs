//! SQLite registry: schema, single-writer thread, fencing CAS and the event log.
//!
//! Contract §5 (verbatim column names, one column is not negotiable) and §6 (fencing CAS). Every
//! mutation runs on the one writer thread, inside `BEGIN IMMEDIATE`, and appends exactly one
//! `job_events` row whenever a job changes state. Reads are funnelled through the same thread so
//! a caller never observes a half-applied transition.
//!
//! Time is always Unix milliseconds (`unix_ms_now`), never `FILETIME` ticks and never local time.

use std::any::Any;
use std::path::Path;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use jobd_proto::{JobMode, JobState, RegistryEvent};
use win_ffi::sqlite::{Db, SqliteError, Stmt, Step};

use crate::hub::WakeHub;

/// Column list shared by every `SELECT`, so row decoding has one source of truth.
const JOB_COLUMNS: &str = "job_id, session_id, workspace_id, command, cwd, cwd_norm, done_condition, \
     mode, log_path, output_bytes_written, output_bytes_cap, output_rotated, root_pid, process_seq, \
     creation_time_100ns, state, exit_code, failure_class, incident_receipt_path, fencing_token, \
     lease_expires_at_ms, input_prompt_excerpt, health_json, created_at_ms, updated_at_ms, settled_at_ms, \
     startup_grace_ms, check_every_ms, expected_max_ms, next_check_due_ms, deadline_at_ms, \
     progress_contract_json";

/// Wave-4 columns added to the §5 `jobs` table; older databases gain them by `ALTER TABLE`.
const WAVE4_JOB_COLUMNS: &[(&str, &str)] = &[
    ("startup_grace_ms", "INTEGER NOT NULL DEFAULT 300000"),
    ("check_every_ms", "INTEGER"),
    ("expected_max_ms", "INTEGER"),
    ("next_check_due_ms", "INTEGER"),
    ("deadline_at_ms", "INTEGER"),
    ("progress_contract_json", "TEXT"),
];

/// Schema of contract §5. `IF NOT EXISTS` makes boot idempotent; the columns are frozen.
const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS jobs (
    job_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    workspace_id TEXT,
    command TEXT NOT NULL,
    cwd TEXT NOT NULL,
    cwd_norm TEXT NOT NULL,
    done_condition TEXT NOT NULL,
    mode TEXT NOT NULL,
    log_path TEXT NOT NULL,
    output_bytes_written INTEGER NOT NULL DEFAULT 0,
    output_bytes_cap INTEGER NOT NULL DEFAULT 536870912,
    output_rotated INTEGER NOT NULL DEFAULT 0,
    root_pid INTEGER,
    process_seq INTEGER,
    creation_time_100ns INTEGER,
    state TEXT NOT NULL,
    exit_code INTEGER,
    failure_class TEXT,
    incident_receipt_path TEXT,
    fencing_token INTEGER NOT NULL DEFAULT 1,
    lease_expires_at_ms INTEGER,
    input_prompt_excerpt TEXT,
    health_json TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    settled_at_ms INTEGER,
    startup_grace_ms INTEGER NOT NULL DEFAULT 300000,
    check_every_ms INTEGER,
    expected_max_ms INTEGER,
    next_check_due_ms INTEGER,
    deadline_at_ms INTEGER,
    progress_contract_json TEXT
);
CREATE INDEX IF NOT EXISTS idx_jobs_session ON jobs(session_id, created_at_ms);
CREATE INDEX IF NOT EXISTS idx_jobs_state ON jobs(state);
CREATE INDEX IF NOT EXISTS idx_jobs_cwd_norm ON jobs(cwd_norm);
CREATE TABLE IF NOT EXISTS job_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id TEXT NOT NULL,
    ts_ms INTEGER NOT NULL,
    fencing_token INTEGER NOT NULL,
    kind TEXT NOT NULL,
    payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_job_events_job ON job_events(job_id, seq);
"#;

/// Registry failure, mapped to a JSON-RPC error by the dispatcher.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegistryError {
    /// SQLite or I/O failure (wire code `ERR_DB`).
    Db(String),
    /// The request carries values the registry refuses (wire code `ERR_INVALID_REQUEST`).
    InvalidRequest(String),
    /// `expected_fencing_token` did not match (`ERR_STALE_FENCING_TOKEN`).
    StaleFencingToken,
    /// No such job (`ERR_JOB_NOT_FOUND`).
    NotFound(String),
    /// The row is not in a state that allows the mutation (`ERR_INVALID_STATE`).
    InvalidState(String),
    /// The writer thread is gone, so no further mutation can be serialized (`ERR_DB`).
    WriterGone,
}

impl core::fmt::Display for RegistryError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            RegistryError::Db(detail) => write!(f, "registry: {detail}"),
            RegistryError::InvalidRequest(detail) => write!(f, "invalid request: {detail}"),
            RegistryError::StaleFencingToken => f.write_str("stale fencing token"),
            RegistryError::NotFound(job_id) => write!(f, "job not found: {job_id}"),
            RegistryError::InvalidState(detail) => write!(f, "invalid state: {detail}"),
            RegistryError::WriterGone => f.write_str("registry writer thread is gone"),
        }
    }
}

impl std::error::Error for RegistryError {}

impl From<SqliteError> for RegistryError {
    fn from(error: SqliteError) -> Self {
        RegistryError::Db(error.to_string())
    }
}

/// One persisted job row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobRow {
    /// UUID v4.
    pub job_id: String,
    /// Owning session.
    pub session_id: String,
    /// Optional workspace id.
    pub workspace_id: Option<String>,
    /// Command line.
    pub command: String,
    /// Working directory as provided.
    pub cwd: String,
    /// Normalized comparison form of `cwd`.
    pub cwd_norm: String,
    /// Completion condition, written before spawn.
    pub done_condition: String,
    /// `pipe` or `conpty`.
    pub mode: JobMode,
    /// Absolute log path.
    pub log_path: String,
    /// Bytes written so far.
    pub output_bytes_written: u64,
    /// Hard cap for the log.
    pub output_bytes_cap: u64,
    /// True when the log was rotated.
    pub output_rotated: bool,
    /// Root pid once spawned.
    pub root_pid: Option<u32>,
    /// Kernel process sequence number.
    pub process_seq: Option<u64>,
    /// Creation time in 100ns units.
    pub creation_time_100ns: Option<u64>,
    /// Lifecycle state.
    pub state: JobState,
    /// Exit code once known.
    pub exit_code: Option<i32>,
    /// Machine-readable failure class (`quota`, `spawn`, ...).
    pub failure_class: Option<String>,
    /// Reserved for the quarantine receipt.
    pub incident_receipt_path: Option<String>,
    /// Current fencing token.
    pub fencing_token: u64,
    /// Absolute lease deadline in Unix milliseconds.
    pub lease_expires_at_ms: i64,
    /// Excerpt of the pending input prompt.
    pub input_prompt_excerpt: Option<String>,
    /// Last `HealthSample` as JSON.
    pub health_json: Option<String>,
    /// Creation timestamp.
    pub created_at_ms: i64,
    /// Last update timestamp.
    pub updated_at_ms: i64,
    /// Settlement timestamp.
    pub settled_at_ms: Option<i64>,
    /// Resolved startup grace window in milliseconds (`0` disables it; wave 4).
    pub startup_grace_ms: u64,
    /// Periodic check-in cadence in milliseconds, when a periodic timer is armed (wave 4).
    pub check_every_ms: Option<u64>,
    /// Estimated maximum duration in milliseconds, when a deadline timer is armed (wave 4).
    pub expected_max_ms: Option<u64>,
    /// Next periodic check-in due time in Unix milliseconds (wave 4).
    pub next_check_due_ms: Option<i64>,
    /// Deadline timer in Unix milliseconds; armed only until it fires (wave 4).
    pub deadline_at_ms: Option<i64>,
    /// Progress contract in force, when one was declared (wave 4).
    pub progress_contract: Option<jobd_proto::ProgressContract>,
}

impl JobRow {
    /// True when the row is in a terminal state (`completed`/`failed`/`cancelled`).
    pub fn is_settled(&self) -> bool {
        self.state.is_terminal() || self.settled_at_ms.is_some()
    }

    /// Identity triple, when the row has been spawned.
    pub fn identity(&self) -> Option<(u32, u64, u64)> {
        match (self.root_pid, self.process_seq, self.creation_time_100ns) {
            (Some(pid), Some(seq), Some(creation)) => Some((pid, seq, creation)),
            _ => None,
        }
    }

    /// Wire projection used by `list_jobs`.
    pub fn to_view(&self) -> jobd_proto::JobView {
        jobd_proto::JobView {
            job_id: self.job_id.clone(),
            session_id: self.session_id.clone(),
            command: self.command.clone(),
            cwd: self.cwd.clone(),
            state: self.state,
            fencing_token: self.fencing_token,
            lease_expires_at_ms: self.lease_expires_at_ms,
            log_path: self.log_path.clone(),
            output_bytes_written: self.output_bytes_written,
            root_pid: self.root_pid,
            exit_code: self.exit_code,
            created_at_ms: self.created_at_ms,
            updated_at_ms: self.updated_at_ms,
            check_every_ms: self.check_every_ms,
            expected_max_ms: self.expected_max_ms,
            next_check_due_ms: self.next_check_due_ms,
            deadline_at_ms: self.deadline_at_ms,
            progress_contract: self.progress_contract.clone(),
        }
    }
}

/// Everything `start_job` writes before the spawn happens.
#[derive(Debug, Clone)]
pub struct NewJob {
    /// UUID v4 assigned by the caller.
    pub job_id: String,
    /// Owning session.
    pub session_id: String,
    /// Optional workspace id.
    pub workspace_id: Option<String>,
    /// Command line.
    pub command: String,
    /// Working directory as provided.
    pub cwd: String,
    /// Normalized comparison form.
    pub cwd_norm: String,
    /// Completion condition, already known before spawn (contract §5).
    pub done_condition: String,
    /// Execution mode.
    pub mode: JobMode,
    /// Absolute log path.
    pub log_path: String,
    /// Hard byte cap.
    pub output_bytes_cap: u64,
    /// Absolute lease deadline.
    pub lease_expires_at_ms: i64,
    /// Creation timestamp.
    pub created_at_ms: i64,
    /// Resolved startup grace window in milliseconds (wave 4).
    pub startup_grace_ms: u64,
    /// Periodic check-in cadence in milliseconds, when armed (wave 4).
    pub check_every_ms: Option<u64>,
    /// Estimated maximum duration in milliseconds, when armed (wave 4).
    pub expected_max_ms: Option<u64>,
    /// Absolute first periodic check-in due time, when armed (wave 4).
    pub next_check_due_ms: Option<i64>,
    /// Absolute deadline timer time, when armed (wave 4).
    pub deadline_at_ms: Option<i64>,
    /// Progress contract, when declared (wave 4).
    pub progress_contract: Option<jobd_proto::ProgressContract>,
}

/// One requested state change; the registry applies CAS, the update and the event atomically.
///
/// A row that already settled refuses the transition with [`RegistryError::InvalidState`] unless
/// [`Transition::allow_terminal`] is set. Only `reconcile` settlements and forced user stops pass
/// that flag: a stop that arrived after the row settled must not append a second `settled` event
/// that contradicts the first one.
#[derive(Debug, Clone)]
pub struct Transition {
    /// Target job.
    pub job_id: String,
    /// Fencing CAS when `Some` (contract §6).
    pub expected_fencing_token: Option<u64>,
    /// Increment `fencing_token` as part of the transition.
    pub bump_fencing_token: bool,
    /// New state.
    pub state: JobState,
    /// Exit code to record, when known.
    pub exit_code: Option<i32>,
    /// Failure class to record, when known.
    pub failure_class: Option<String>,
    /// Incident receipt path to record, when known.
    pub incident_receipt_path: Option<String>,
    /// Mark the row as settled at `now_ms`.
    pub settle: bool,
    /// Event kind recorded in `job_events`.
    pub event_kind: String,
    /// Event payload (JSON text).
    pub event_payload_json: String,
    /// Timestamp for both the row and the event.
    pub now_ms: i64,
    /// Allow the transition to rewrite a row that already reached a terminal state.
    ///
    /// Reserved for `reconcile` settlements, the one writer that may correct a row after the fact
    /// because it proves what happened to the process tree (contract §6). A stop — forced or not —
    /// leaves it `false`: the first settlement stands, so a late stop cannot replace `completed`
    /// with `cancelled`, append a second `settled` event, or leave `settled_at_ms` naming an
    /// instant the row no longer describes.
    pub allow_terminal: bool,
}

/// One fencing-checked verdict transition (contract §2.2).
///
/// Stricter than [`Transition`] on purpose: the expected token is mandatory, the lease deadline and
/// the input excerpt can move in the same transaction, and a terminal row is refused unless
/// `allow_terminal` is set (the postmortem receipt lands after the stop already settled the row).
#[derive(Debug, Clone)]
pub struct VerdictTransition {
    /// Target job.
    pub job_id: String,
    /// Fencing CAS: a mismatch is [`RegistryError::StaleFencingToken`] and mutates nothing.
    pub expected_fencing_token: u64,
    /// New state.
    pub state: JobState,
    /// Increment `fencing_token` as part of the verdict.
    pub bump_fencing_token: bool,
    /// New absolute lease deadline, when the verdict moves it.
    pub lease_expires_at_ms: Option<i64>,
    /// New `input_prompt_excerpt`, when the verdict sets one.
    pub input_prompt_excerpt: Option<String>,
    /// Clear `input_prompt_excerpt` (a human answered, or the job moved on).
    pub clear_input_prompt_excerpt: bool,
    /// Latest health record, written in the same transaction when present.
    pub health_json: Option<String>,
    /// Mark the row settled at `now_ms`.
    pub settle: bool,
    /// `failure_class` to record.
    pub failure_class: Option<String>,
    /// Incident/postmortem receipt path to record.
    pub incident_receipt_path: Option<String>,
    /// Event kind appended to `job_events`.
    pub event_kind: String,
    /// Event payload (JSON text).
    pub event_payload_json: String,
    /// Timestamp for the row and the event.
    pub now_ms: i64,
    /// Allow a verdict on a row that already settled (postmortem bookkeeping only).
    pub allow_terminal: bool,
}

// ------------------------------------------------------------------ actor ----

type TaskResult = Result<Box<dyn Any + Send>, RegistryError>;
type Task = Box<dyn FnOnce(&mut RegistryConn) -> TaskResult + Send>;

/// One `attach_events` page plus the retention bounds of the log (wave 5 §1.3).
#[derive(Debug, Clone)]
pub struct EventPage {
    /// Events with `seq > since_seq`, ascending, capped by the page limit.
    pub events: Vec<RegistryEvent>,
    /// Smallest `seq` currently retained; `None` when the log is empty.
    pub earliest_seq: Option<i64>,
    /// Largest `seq` currently retained; `None` when the log is empty.
    pub latest_seq: Option<i64>,
    /// True iff the log is non-empty and `since_seq + 1 < earliest_seq`.
    pub truncated: bool,
}

struct TaskEnvelope {
    task: Task,
    reply: Sender<TaskResult>,
}

enum Message {
    Task(TaskEnvelope),
    Shutdown,
}

/// Handle to the single writer thread. Cheap to clone through an `Arc`.
pub struct Registry {
    tx: Mutex<Sender<Message>>,
    join: Mutex<Option<JoinHandle<()>>>,
    wake: Arc<WakeHub>,
}

impl Registry {
    /// Open (or create) the registry at `path` with the default event retention cap.
    pub fn open(path: &Path) -> Result<Self, RegistryError> {
        Self::open_with_event_retention(path, crate::session::DEFAULT_EVENT_RETENTION_MAX)
    }

    /// Open (or create) the registry at `path` and start the writer thread.
    ///
    /// `event_retention_max` caps the retained `job_events` rows (`0` = unlimited): an oversized
    /// log is pruned at open, and every append prunes inside its own transaction (wave 5 §1.1).
    /// Returns only after the schema is migrated, so a caller that gets `Ok` may assume the rows
    /// exist; a failure here is the CLI exit code 4 path.
    pub fn open_with_event_retention(
        path: &Path,
        event_retention_max: u64,
    ) -> Result<Self, RegistryError> {
        let (tx, rx) = channel::<Message>();
        let (ready_tx, ready_rx) = channel::<Result<(), RegistryError>>();
        let owned_path = path.to_path_buf();
        let join = std::thread::Builder::new()
            .name("dsh-registry-writer".to_string())
            .spawn(move || writer_loop(&owned_path, event_retention_max, rx, ready_tx))
            .map_err(|error| RegistryError::Db(format!("spawn writer thread: {error}")))?;
        match ready_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                tx: Mutex::new(tx),
                join: Mutex::new(Some(join)),
                wake: Arc::new(WakeHub::new()),
            }),
            Ok(Err(error)) => {
                let _ = join.join();
                Err(error)
            }
            Err(_) => {
                let _ = join.join();
                Err(RegistryError::Db("writer thread died during init".to_string()))
            }
        }
    }

    /// Open a registry under `state_dir/registry.db` with the default retention cap.
    pub fn open_in(state_dir: &Path) -> Result<Self, RegistryError> {
        Self::open_in_with_event_retention(state_dir, crate::session::DEFAULT_EVENT_RETENTION_MAX)
    }

    /// Open a registry under `state_dir/registry.db` with an explicit retention cap.
    pub fn open_in_with_event_retention(
        state_dir: &Path,
        event_retention_max: u64,
    ) -> Result<Self, RegistryError> {
        std::fs::create_dir_all(state_dir)
            .map_err(|error| RegistryError::Db(format!("create state dir: {error}")))?;
        Self::open_with_event_retention(&state_dir.join(crate::REGISTRY_FILE), event_retention_max)
    }

    /// Run `task` on the writer thread and return its value.
    pub fn call<T, F>(&self, task: F) -> Result<T, RegistryError>
    where
        T: Send + 'static,
        F: FnOnce(&mut RegistryConn) -> Result<T, RegistryError> + Send + 'static,
    {
        let (reply_tx, reply_rx) = channel::<TaskResult>();
        let boxed: Task = Box::new(move |conn: &mut RegistryConn| {
            task(conn).map(|value| Box::new(value) as Box<dyn Any + Send>)
        });
        let sender = {
            let guard = self.tx.lock().map_err(|_| RegistryError::WriterGone)?;
            guard.clone()
        };
        sender
            .send(Message::Task(TaskEnvelope {
                task: boxed,
                reply: reply_tx,
            }))
            .map_err(|_| RegistryError::WriterGone)?;
        match reply_rx.recv() {
            Ok(Ok(boxed)) => boxed
                .downcast::<T>()
                .map(|value| *value)
                .map_err(|_| RegistryError::Db("reply type mismatch".to_string())),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(RegistryError::WriterGone),
        }
    }

    /// The in-process wake broadcast (contract §2.3).
    ///
    /// Producers signal it from the log monitor (each chunk) and from every mutation below, so a
    /// `monitor_job` waiter never polls.
    pub fn wake(&self) -> Arc<WakeHub> {
        Arc::clone(&self.wake)
    }

    /// Like [`Self::call`], but signals the wake broadcast once the mutation committed.
    ///
    /// Only mutations use this: a read must not look like a state change to a waiter.
    fn call_signalled<T, F>(&self, task: F) -> Result<T, RegistryError>
    where
        T: Send + 'static,
        F: FnOnce(&mut RegistryConn) -> Result<T, RegistryError> + Send + 'static,
    {
        let value = self.call(task)?;
        self.wake.signal();
        Ok(value)
    }

    // --- typed operations: every one of these runs on the writer thread -------------------

    /// Insert the `spawning` row plus its `registered` event.
    pub fn insert_job(&self, job: NewJob) -> Result<JobRow, RegistryError> {
        self.call_signalled(move |conn| conn.insert_job(&job))
    }

    /// Move a `spawning` row to `working` with the identity triple (no token bump).
    pub fn mark_working(
        &self,
        job_id: &str,
        identity: (u32, u64, u64),
        now_ms: i64,
    ) -> Result<JobRow, RegistryError> {
        let job_id = job_id.to_string();
        self.call_signalled(move |conn| conn.mark_working(&job_id, identity, now_ms))
    }

    /// Apply one transition with optional fencing CAS.
    pub fn apply(&self, transition: Transition) -> Result<JobRow, RegistryError> {
        self.call_signalled(move |conn| conn.apply(&transition))
    }

    /// Apply one fencing-checked verdict atomically (contract §2.2).
    ///
    /// The CAS, the token bump, the state, the lease, the input excerpt, the health record and the
    /// event all commit together, so a caller can never observe half a verdict.
    pub fn apply_verdict(&self, verdict: VerdictTransition) -> Result<JobRow, RegistryError> {
        self.call_signalled(move |conn| conn.apply_verdict(&verdict))
    }

    /// Record log progress (not a state change, so no event row).
    pub fn record_output(
        &self,
        job_id: &str,
        total_bytes: u64,
        rotated: bool,
        now_ms: i64,
    ) -> Result<(), RegistryError> {
        let job_id = job_id.to_string();
        self.call(move |conn| conn.record_output(&job_id, total_bytes, rotated, now_ms))
    }

    /// Persist the latest health sample JSON.
    pub fn record_health(
        &self,
        job_id: &str,
        health_json: &str,
        now_ms: i64,
    ) -> Result<(), RegistryError> {
        let job_id = job_id.to_string();
        let health_json = health_json.to_string();
        self.call(move |conn| conn.record_health(&job_id, &health_json, now_ms))
    }

    /// Append one event without changing the row (quota evidence, audit notes).
    pub fn record_event(
        &self,
        job_id: &str,
        kind: &str,
        payload_json: &str,
        now_ms: i64,
    ) -> Result<(), RegistryError> {
        let job_id = job_id.to_string();
        let kind = kind.to_string();
        let payload_json = payload_json.to_string();
        self.call_signalled(move |conn| conn.record_event(&job_id, &kind, &payload_json, now_ms))
    }

    /// `renew_lease`: CAS, bump the token and move the deadline.
    pub fn renew_lease(
        &self,
        job_id: &str,
        expected_fencing_token: u64,
        lease_ms: u64,
        now_ms: i64,
    ) -> Result<(u64, i64), RegistryError> {
        let job_id = job_id.to_string();
        self.call_signalled(move |conn| {
            conn.renew_lease(&job_id, expected_fencing_token, lease_ms, now_ms)
        })
    }

    /// `set_checkin`: fencing CAS plus tri-state check-in timers and the progress contract (wave 4).
    pub fn set_checkin(
        &self,
        job_id: &str,
        expected_fencing_token: u64,
        check_every_ms: Option<u64>,
        expected_max_ms: Option<u64>,
        clear: bool,
        progress_contract: Option<jobd_proto::ProgressContract>,
        now_ms: i64,
    ) -> Result<JobRow, RegistryError> {
        let job_id = job_id.to_string();
        self.call_signalled(move |conn| {
            conn.set_checkin(
                &job_id,
                expected_fencing_token,
                check_every_ms,
                expected_max_ms,
                clear,
                progress_contract,
                now_ms,
            )
        })
    }

    /// Fire every due check-in/deadline timer of non-terminal rows in one transaction (wave 4).
    ///
    /// A tick with nothing due signals nothing, so an idle scheduler never looks like a state
    /// change to a `monitor_job` waiter; a tick that appended events signals the wake broadcast
    /// exactly like the other event-appending mutations.
    pub fn sweep_checkins(&self, now_ms: i64) -> Result<usize, RegistryError> {
        let emitted = self.call(move |conn| conn.sweep_checkins(now_ms))?;
        if emitted > 0 {
            self.wake.signal();
        }
        Ok(emitted)
    }

    /// Fetch one row.
    pub fn get_job(&self, job_id: &str) -> Result<Option<JobRow>, RegistryError> {
        let job_id = job_id.to_string();
        self.call(move |conn| conn.get_job(&job_id))
    }

    /// List rows, optionally restricted to one session.
    pub fn list_jobs(&self, session_id: Option<&str>) -> Result<Vec<JobRow>, RegistryError> {
        let session_id = session_id.map(|value| value.to_string());
        self.call(move |conn| conn.list_jobs(session_id.as_deref()))
    }

    /// Every row that has not settled yet.
    pub fn unsettled_jobs(&self) -> Result<Vec<JobRow>, RegistryError> {
        self.call(|conn| conn.unsettled_jobs())
    }

    /// Replay events after `since_seq`, capped at `limit`.
    pub fn events_since(
        &self,
        since_seq: i64,
        limit: u32,
    ) -> Result<Vec<RegistryEvent>, RegistryError> {
        self.call(move |conn| conn.events_since(since_seq, limit))
    }

    /// Replay events after `since_seq`, plus the log's retention bounds and truncation flag.
    pub fn attach_events(&self, since_seq: i64, limit: u32) -> Result<EventPage, RegistryError> {
        self.attach_events_for(since_seq, limit, None)
    }

    /// `attach_events` scoped to one session (additive review behaviour).
    ///
    /// `session` scopes the page *and* the bounds to that session's jobs; `None` keeps the unscoped
    /// operator view. The two-argument [`Registry::attach_events`] is the `None` case.
    pub fn attach_events_for(
        &self,
        since_seq: i64,
        limit: u32,
        session: Option<&str>,
    ) -> Result<EventPage, RegistryError> {
        let session = session.map(str::to_string);
        self.call(move |conn| conn.attach_events(since_seq, limit, session.as_deref()))
    }

    /// Normalized cwds currently quarantined by an `uncertain` job.
    pub fn quarantined_cwd(&self) -> Result<Vec<String>, RegistryError> {
        self.call(|conn| conn.quarantined_cwd())
    }

    /// Delete one row, honouring an optional fencing CAS. Appends a `removed` event.
    pub fn delete_job(
        &self,
        job_id: &str,
        expected_fencing_token: Option<u64>,
        now_ms: i64,
    ) -> Result<bool, RegistryError> {
        let job_id = job_id.to_string();
        self.call_signalled(move |conn| conn.delete_job(&job_id, expected_fencing_token, now_ms))
    }

    /// Stop the writer thread and wait for it.
    pub fn shutdown(&self) {
        let sender = match self.tx.lock() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };
        let _ = sender.send(Message::Shutdown);
        let handle = match self.join.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }
}

impl Drop for Registry {
    fn drop(&mut self) {
        let sender = match self.tx.lock() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };
        let _ = sender.send(Message::Shutdown);
        let handle = match self.join.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }
}

fn writer_loop(
    path: &Path,
    event_retention_max: u64,
    rx: Receiver<Message>,
    ready: Sender<Result<(), RegistryError>>,
) {
    let mut conn = match RegistryConn::open_with_event_retention(path, event_retention_max) {
        Ok(conn) => {
            let _ = ready.send(Ok(()));
            conn
        }
        Err(error) => {
            let _ = ready.send(Err(error));
            return;
        }
    };
    while let Ok(message) = rx.recv() {
        match message {
            Message::Shutdown => break,
            Message::Task(envelope) => {
                let result = (envelope.task)(&mut conn);
                let _ = envelope.reply.send(result);
            }
        }
    }
    let _ = conn.db.exec("PRAGMA wal_checkpoint(TRUNCATE);");
}

// ------------------------------------------------------------ connection ----

/// The writer thread's exclusive SQLite connection. No other thread may hold one.
pub struct RegistryConn {
    db: Db,
    /// Cap on retained `job_events` rows; `0` disables pruning (wave 5 §1.1).
    event_retention_max: u64,
}

impl RegistryConn {
    /// Open the database with the default `job_events` retention cap.
    pub fn open(path: &Path) -> Result<Self, RegistryError> {
        Self::open_with_event_retention(path, crate::session::DEFAULT_EVENT_RETENTION_MAX)
    }

    /// Open the database, apply the contract pragmas, migrate the schema and prune
    /// `job_events` down to `event_retention_max` rows (wave 5 §1.1).
    pub fn open_with_event_retention(
        path: &Path,
        event_retention_max: u64,
    ) -> Result<Self, RegistryError> {
        let text = path
            .to_str()
            .ok_or_else(|| RegistryError::Db("registry path is not valid UTF-8".to_string()))?;
        let db = Db::open(text).map_err(RegistryError::from)?;
        let mode = db.set_journal_mode("WAL").map_err(RegistryError::from)?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(RegistryError::Db(format!(
                "journal_mode stayed {mode}, WAL is required"
            )));
        }
        db.exec("PRAGMA synchronous=NORMAL;").map_err(RegistryError::from)?;
        db.exec("PRAGMA foreign_keys=ON;").map_err(RegistryError::from)?;
        db.busy_timeout(5_000).map_err(RegistryError::from)?;
        db.exec(SCHEMA_SQL).map_err(RegistryError::from)?;
        migrate_jobs_schema(&db)?;
        prune_events(&db, event_retention_max)?;
        Ok(Self {
            db,
            event_retention_max,
        })
    }

    /// Apply every mutation of `body` inside one `BEGIN IMMEDIATE` transaction.
    fn in_transaction<T, F>(&mut self, body: F) -> Result<T, RegistryError>
    where
        F: FnOnce(&Db) -> Result<T, RegistryError>,
    {
        self.db.exec("BEGIN IMMEDIATE;").map_err(RegistryError::from)?;
        match body(&self.db) {
            Ok(value) => match self.db.exec("COMMIT;") {
                Ok(()) => Ok(value),
                Err(error) => {
                    // SQLite keeps the transaction open when COMMIT fails (busy, I/O error), so
                    // the next BEGIN would fail with "cannot start a transaction within a
                    // transaction". Roll back explicitly before reporting the failure; the write
                    // is dropped either way, and a later mutation must be able to start clean.
                    let _ = self.db.exec("ROLLBACK;");
                    Err(RegistryError::from(error))
                }
            },
            Err(error) => {
                let _ = self.db.exec("ROLLBACK;");
                Err(error)
            }
        }
    }

    /// Insert the pre-spawn row and its `registered` event.
    pub fn insert_job(&mut self, job: &NewJob) -> Result<JobRow, RegistryError> {
        let progress_contract = normalize_progress_contract(job.progress_contract.clone());
        let progress_contract_json = match progress_contract.as_ref() {
            Some(contract) => Some(serde_json::to_string(contract).map_err(|error| {
                RegistryError::Db(format!("serialize progress_contract: {error}"))
            })?),
            None => None,
        };
        let sql = format!(
            "INSERT INTO jobs (job_id, session_id, workspace_id, command, cwd, cwd_norm, \
             done_condition, mode, log_path, output_bytes_written, output_bytes_cap, \
             output_rotated, root_pid, process_seq, creation_time_100ns, state, exit_code, \
             failure_class, incident_receipt_path, fencing_token, lease_expires_at_ms, \
             input_prompt_excerpt, health_json, created_at_ms, updated_at_ms, settled_at_ms, \
             startup_grace_ms, check_every_ms, expected_max_ms, next_check_due_ms, deadline_at_ms, \
             progress_contract_json) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, \
                     ?, ?, ?, ?, ?, ?)"
        );
        let mode = mode_str(job.mode);
        let retention = self.event_retention_max;
        self.in_transaction(|db| {
            // One log file belongs to one job: `read_output` derives the tail position from
            // `file_len.max(output_bytes_written)`, so a shared path would let two jobs read each
            // other's bytes. The probe and the insert share the transaction, so two concurrent
            // starts cannot both pass it.
            let duplicate = {
                let mut probe = db
                    .prepare("SELECT job_id FROM jobs WHERE log_path = ? LIMIT 1")
                    .map_err(RegistryError::from)?;
                probe
                    .bind_text(1, &job.log_path)
                    .map_err(RegistryError::from)?;
                match probe.step().map_err(RegistryError::from)? {
                    Step::Row => Some(column_text(&probe, 0)),
                    Step::Done => None,
                }
            };
            if let Some(owner) = duplicate {
                return Err(RegistryError::InvalidRequest(format!(
                    "log_path {} already belongs to job {owner}; every job needs its own log file",
                    job.log_path
                )));
            }
            let mut stmt = db.prepare(&sql).map_err(RegistryError::from)?;
            {
                let mut binder = Binder::new(&mut stmt);
                binder.text(&job.job_id)?;
                binder.text(&job.session_id)?;
                binder.opt_text(job.workspace_id.as_deref())?;
                binder.text(&job.command)?;
                binder.text(&job.cwd)?;
                binder.text(&job.cwd_norm)?;
                binder.text(&job.done_condition)?;
                binder.text(mode)?;
                binder.text(&job.log_path)?;
                binder.int(0)?;
                binder.int(job.output_bytes_cap as i64)?;
                binder.int(0)?;
                binder.opt_int(None)?;
                binder.opt_int(None)?;
                binder.opt_int(None)?;
                binder.text(JobState::Spawning.as_str())?;
                binder.opt_int(None)?;
                binder.opt_text(None)?;
                binder.opt_text(None)?;
                binder.int(1)?;
                binder.int(job.lease_expires_at_ms)?;
                binder.opt_text(None)?;
                binder.opt_text(None)?;
                binder.int(job.created_at_ms)?;
                binder.int(job.created_at_ms)?;
                binder.opt_int(None)?;
                binder.int(job.startup_grace_ms as i64)?;
                binder.opt_int(job.check_every_ms.map(|value| value as i64))?;
                binder.opt_int(job.expected_max_ms.map(|value| value as i64))?;
                binder.opt_int(job.next_check_due_ms)?;
                binder.opt_int(job.deadline_at_ms)?;
                binder.opt_text(progress_contract_json.as_deref())?;
                binder.finish()?;
            }
            drop(stmt);
            let payload = serde_json::json!({
                "state": JobState::Spawning.as_str(),
                "mode": mode,
                "cwd_norm": job.cwd_norm,
                "done_condition": job.done_condition,
                "output_bytes_cap": job.output_bytes_cap,
                "lease_expires_at_ms": job.lease_expires_at_ms,
            })
            .to_string();
            append_event(
                db,
                retention,
                &job.job_id,
                job.created_at_ms,
                1,
                "registered",
                &payload,
            )?;
            fetch_job(db, &job.job_id)?.ok_or_else(|| {
                RegistryError::Db("row vanished right after insert".to_string())
            })
        })
    }

    /// Move `spawning` to `working` and record the identity triple.
    pub fn mark_working(
        &mut self,
        job_id: &str,
        identity: (u32, u64, u64),
        now_ms: i64,
    ) -> Result<JobRow, RegistryError> {
        let (pid, process_seq, creation_time) = identity;
        let retention = self.event_retention_max;
        self.in_transaction(|db| {
            let row = fetch_job(db, job_id)?.ok_or_else(|| RegistryError::NotFound(job_id.to_string()))?;
            if row.state != JobState::Spawning {
                return Err(RegistryError::InvalidState(format!(
                    "{job_id} is {} and cannot become working",
                    row.state.as_str()
                )));
            }
            let mut stmt = db
                .prepare(
                    "UPDATE jobs SET state = ?, root_pid = ?, process_seq = ?, \
                     creation_time_100ns = ?, updated_at_ms = ? WHERE job_id = ?",
                )
                .map_err(RegistryError::from)?;
            {
                let mut binder = Binder::new(&mut stmt);
                binder.text(JobState::Working.as_str())?;
                binder.int(pid as i64)?;
                binder.int(process_seq as i64)?;
                binder.int(creation_time as i64)?;
                binder.int(now_ms)?;
                binder.text(job_id)?;
                binder.finish()?;
            }
            drop(stmt);
            let payload = serde_json::json!({
                "state": JobState::Working.as_str(),
                "root_pid": pid,
                "process_seq": process_seq,
                "creation_time_100ns": creation_time,
            })
            .to_string();
            append_event(
                db,
                retention,
                job_id,
                now_ms,
                row.fencing_token,
                "working",
                &payload,
            )?;
            fetch_job(db, job_id)?.ok_or_else(|| RegistryError::NotFound(job_id.to_string()))
        })
    }

    /// Apply one transition atomically: CAS, row update, event append.
    pub fn apply(&mut self, transition: &Transition) -> Result<JobRow, RegistryError> {
        let job_id = transition.job_id.clone();
        let now_ms = transition.now_ms;
        let retention = self.event_retention_max;
        self.in_transaction(|db| {
            let row = fetch_job(db, &job_id)?
                .ok_or_else(|| RegistryError::NotFound(job_id.clone()))?;
            if let Some(expected) = transition.expected_fencing_token {
                if expected != row.fencing_token {
                    return Err(RegistryError::StaleFencingToken);
                }
            }
            // The CAS runs first so a stale token is still reported as such; only then does the
            // terminal guard decide whether this writer may rewrite an already settled row.
            if row.state.is_terminal() && !transition.allow_terminal {
                return Err(RegistryError::InvalidState(format!(
                    "{job_id} is {} and accepts no further transition",
                    row.state.as_str()
                )));
            }
            let next_token = if transition.bump_fencing_token {
                row.fencing_token + 1
            } else {
                row.fencing_token
            };
            let settled_at = if transition.settle { Some(now_ms) } else { None };
            let terminal = transition.state.is_terminal();
            let mut stmt = db
                .prepare(
                    "UPDATE jobs SET state = ?, exit_code = COALESCE(?, exit_code), \
                     failure_class = COALESCE(?, failure_class), \
                     incident_receipt_path = COALESCE(?, incident_receipt_path), \
                     settled_at_ms = COALESCE(?, settled_at_ms), fencing_token = ?, \
                     check_every_ms = CASE WHEN ? THEN NULL ELSE check_every_ms END, \
                     expected_max_ms = CASE WHEN ? THEN NULL ELSE expected_max_ms END, \
                     next_check_due_ms = CASE WHEN ? THEN NULL ELSE next_check_due_ms END, \
                     deadline_at_ms = CASE WHEN ? THEN NULL ELSE deadline_at_ms END, \
                     progress_contract_json = CASE WHEN ? THEN NULL ELSE progress_contract_json END, \
                     updated_at_ms = ? WHERE job_id = ?",
                )
                .map_err(RegistryError::from)?;
            {
                let mut binder = Binder::new(&mut stmt);
                binder.text(transition.state.as_str())?;
                binder.opt_int(transition.exit_code.map(|value| value as i64))?;
                binder.opt_text(transition.failure_class.as_deref())?;
                binder.opt_text(transition.incident_receipt_path.as_deref())?;
                binder.opt_int(settled_at)?;
                binder.int(next_token as i64)?;
                for _ in 0..5 {
                    binder.int(i64::from(terminal))?;
                }
                binder.int(now_ms)?;
                binder.text(&job_id)?;
                binder.finish()?;
            }
            drop(stmt);
            append_event(
                db,
                retention,
                &job_id,
                now_ms,
                next_token,
                &transition.event_kind,
                &transition.event_payload_json,
            )?;
            fetch_job(db, &job_id)?.ok_or_else(|| RegistryError::NotFound(job_id.clone()))
        })
    }

    /// Apply one verdict atomically: CAS, token bump, state, lease, excerpt, health, event.
    ///
    /// A stale token returns [`RegistryError::StaleFencingToken`] before any write happens, so a
    /// Tier-1 verdict that lost the race leaves the row byte-identical (contract §2.2).
    pub fn apply_verdict(&mut self, verdict: &VerdictTransition) -> Result<JobRow, RegistryError> {
        let job_id = verdict.job_id.clone();
        let now_ms = verdict.now_ms;
        let retention = self.event_retention_max;
        self.in_transaction(|db| {
            let row = fetch_job(db, &job_id)?
                .ok_or_else(|| RegistryError::NotFound(job_id.clone()))?;
            if row.fencing_token != verdict.expected_fencing_token {
                return Err(RegistryError::StaleFencingToken);
            }
            if row.state.is_terminal() && !verdict.allow_terminal {
                return Err(RegistryError::InvalidState(format!(
                    "{job_id} is {} and accepts no further verdict",
                    row.state.as_str()
                )));
            }
            let next_token = if verdict.bump_fencing_token {
                row.fencing_token + 1
            } else {
                row.fencing_token
            };
            let settled_at = if verdict.settle { Some(now_ms) } else { None };
            let terminal = verdict.state.is_terminal();
            let mut stmt = db
                .prepare(
                    "UPDATE jobs SET state = ?, fencing_token = ?, \
                     lease_expires_at_ms = COALESCE(?, lease_expires_at_ms), \
                     input_prompt_excerpt = CASE WHEN ? THEN NULL ELSE COALESCE(?, input_prompt_excerpt) END, \
                     health_json = COALESCE(?, health_json), \
                     failure_class = COALESCE(?, failure_class), \
                     incident_receipt_path = COALESCE(?, incident_receipt_path), \
                     settled_at_ms = COALESCE(?, settled_at_ms), updated_at_ms = ? \
                     , check_every_ms = CASE WHEN ? THEN NULL ELSE check_every_ms END \
                     , expected_max_ms = CASE WHEN ? THEN NULL ELSE expected_max_ms END \
                     , next_check_due_ms = CASE WHEN ? THEN NULL ELSE next_check_due_ms END \
                     , deadline_at_ms = CASE WHEN ? THEN NULL ELSE deadline_at_ms END \
                     , progress_contract_json = CASE WHEN ? THEN NULL ELSE progress_contract_json END \
                     WHERE job_id = ?",
                )
                .map_err(RegistryError::from)?;
            {
                let mut binder = Binder::new(&mut stmt);
                binder.text(verdict.state.as_str())?;
                binder.int(next_token as i64)?;
                binder.opt_int(verdict.lease_expires_at_ms)?;
                binder.int(i64::from(verdict.clear_input_prompt_excerpt))?;
                binder.opt_text(verdict.input_prompt_excerpt.as_deref())?;
                binder.opt_text(verdict.health_json.as_deref())?;
                binder.opt_text(verdict.failure_class.as_deref())?;
                binder.opt_text(verdict.incident_receipt_path.as_deref())?;
                binder.opt_int(settled_at)?;
                binder.int(now_ms)?;
                for _ in 0..5 {
                    binder.int(i64::from(terminal))?;
                }
                binder.text(&job_id)?;
                binder.finish()?;
            }
            drop(stmt);
            append_event(
                db,
                retention,
                &job_id,
                now_ms,
                next_token,
                &verdict.event_kind,
                &verdict.event_payload_json,
            )?;
            fetch_job(db, &job_id)?.ok_or_else(|| RegistryError::NotFound(job_id.clone()))
        })
    }
    /// Record log progress without touching the event log.
    ///
    /// Runs inside one transaction with a terminal-state guard: a settled row's counters are
    /// evidence, so a late observation (a monitor that outlived the settlement, or a duplicate
    /// report) is refused instead of rewriting the record.
    pub fn record_output(
        &mut self,
        job_id: &str,
        total_bytes: u64,
        rotated: bool,
        now_ms: i64,
    ) -> Result<(), RegistryError> {
        self.in_transaction(|db| {
            let row = fetch_job(db, job_id)?
                .ok_or_else(|| RegistryError::NotFound(job_id.to_string()))?;
            if row.state.is_terminal() {
                return Err(RegistryError::InvalidState(format!(
                    "{job_id} is {} and takes no more output accounting",
                    row.state.as_str()
                )));
            }
            let mut stmt = db
                .prepare(
                    "UPDATE jobs SET output_bytes_written = ?, output_rotated = ?, updated_at_ms = ? \
                     WHERE job_id = ?",
                )
                .map_err(RegistryError::from)?;
            {
                let mut binder = Binder::new(&mut stmt);
                binder.int(total_bytes as i64)?;
                binder.int(i64::from(rotated))?;
                binder.int(now_ms)?;
                binder.text(job_id)?;
                binder.finish()?;
            }
            Ok(())
        })
    }

    /// Append one event using the row's current fencing token.
    pub fn record_event(
        &mut self,
        job_id: &str,
        kind: &str,
        payload_json: &str,
        now_ms: i64,
    ) -> Result<(), RegistryError> {
        let retention = self.event_retention_max;
        self.in_transaction(|db| {
            let row = fetch_job(db, job_id)?
                .ok_or_else(|| RegistryError::NotFound(job_id.to_string()))?;
            append_event(
                db,
                retention,
                job_id,
                now_ms,
                row.fencing_token,
                kind,
                payload_json,
            )
        })
    }

    /// Persist the latest health sample, refusing to rewrite a settled row's record.
    pub fn record_health(
        &mut self,
        job_id: &str,
        health_json: &str,
        now_ms: i64,
    ) -> Result<(), RegistryError> {
        self.in_transaction(|db| {
            let row = fetch_job(db, job_id)?
                .ok_or_else(|| RegistryError::NotFound(job_id.to_string()))?;
            if row.state.is_terminal() {
                return Err(RegistryError::InvalidState(format!(
                    "{job_id} is {} and keeps its settled health record",
                    row.state.as_str()
                )));
            }
            let mut stmt = db
                .prepare("UPDATE jobs SET health_json = ?, updated_at_ms = ? WHERE job_id = ?")
                .map_err(RegistryError::from)?;
            {
                let mut binder = Binder::new(&mut stmt);
                binder.text(health_json)?;
                binder.int(now_ms)?;
                binder.text(job_id)?;
                binder.finish()?;
            }
            Ok(())
        })
    }

    /// Fencing CAS plus a new lease deadline; increments the token.
    pub fn renew_lease(
        &mut self,
        job_id: &str,
        expected_fencing_token: u64,
        lease_ms: u64,
        now_ms: i64,
    ) -> Result<(u64, i64), RegistryError> {
        let deadline = now_ms.saturating_add(lease_ms as i64);
        let retention = self.event_retention_max;
        self.in_transaction(|db| {
            let row = fetch_job(db, job_id)?.ok_or_else(|| RegistryError::NotFound(job_id.to_string()))?;
            if row.fencing_token != expected_fencing_token {
                return Err(RegistryError::StaleFencingToken);
            }
            if row.state.is_terminal() {
                return Err(RegistryError::InvalidState(format!(
                    "{job_id} is {} and has no lease",
                    row.state.as_str()
                )));
            }
            let next_token = row.fencing_token + 1;
            let mut stmt = db
                .prepare(
                    "UPDATE jobs SET fencing_token = ?, lease_expires_at_ms = ?, updated_at_ms = ? \
                     WHERE job_id = ?",
                )
                .map_err(RegistryError::from)?;
            {
                let mut binder = Binder::new(&mut stmt);
                binder.int(next_token as i64)?;
                binder.int(deadline)?;
                binder.int(now_ms)?;
                binder.text(job_id)?;
                binder.finish()?;
            }
            drop(stmt);
            let payload = serde_json::json!({
                "fencing_token": next_token,
                "lease_expires_at_ms": deadline,
                "lease_ms": lease_ms,
            })
            .to_string();
            append_event(
                db,
                retention,
                job_id,
                now_ms,
                next_token,
                "lease_renewed",
                &payload,
            )?;
            Ok((next_token, deadline))
        })
    }

    /// Update check-in timers and the progress contract under fencing CAS (wave 4).
    ///
    /// Timer fields are tri-state: `None` keeps the stored timer, `Some(0)` removes it, `Some(n>0)`
    /// (re)arms it at `now_ms + n`. `clear` removes both timers and refuses timer fields.
    /// `progress_contract` replaces the stored contract when present; an empty contract clears it.
    pub fn set_checkin(
        &mut self,
        job_id: &str,
        expected_fencing_token: u64,
        check_every_ms: Option<u64>,
        expected_max_ms: Option<u64>,
        clear: bool,
        progress_contract: Option<jobd_proto::ProgressContract>,
        now_ms: i64,
    ) -> Result<JobRow, RegistryError> {
        if clear && (check_every_ms.is_some() || expected_max_ms.is_some()) {
            return Err(RegistryError::InvalidRequest(
                "clear: true requires check_every_ms and expected_max_ms to be absent".to_string(),
            ));
        }
        for (name, value) in [
            ("check_every_ms", check_every_ms),
            ("expected_max_ms", expected_max_ms),
        ] {
            if let Some(ms) = value {
                if ms > crate::checkin::MAX_CHECKIN_MS {
                    return Err(RegistryError::InvalidRequest(format!(
                        "{name} must be 0..={} (0 removes the timer)",
                        crate::checkin::MAX_CHECKIN_MS
                    )));
                }
            }
        }
        self.in_transaction(|db| {
            let row = fetch_job(db, job_id)?
                .ok_or_else(|| RegistryError::NotFound(job_id.to_string()))?;
            if row.fencing_token != expected_fencing_token {
                return Err(RegistryError::StaleFencingToken);
            }
            if row.state.is_terminal() {
                return Err(RegistryError::InvalidState(format!(
                    "{job_id} is {} and accepts no check-in timers",
                    row.state.as_str()
                )));
            }
            let mut check_every = row.check_every_ms;
            let mut next_due = row.next_check_due_ms;
            let mut expected_max = row.expected_max_ms;
            let mut deadline = row.deadline_at_ms;
            if clear {
                check_every = None;
                next_due = None;
                expected_max = None;
                deadline = None;
            } else {
                match check_every_ms {
                    None => {}
                    Some(0) => {
                        check_every = None;
                        next_due = None;
                    }
                    Some(ms) => {
                        check_every = Some(ms);
                        next_due = Some(now_ms.saturating_add(ms as i64));
                    }
                }
                match expected_max_ms {
                    None => {}
                    Some(0) => {
                        expected_max = None;
                        deadline = None;
                    }
                    Some(ms) => {
                        expected_max = Some(ms);
                        deadline = Some(now_ms.saturating_add(ms as i64));
                    }
                }
            }
            let next_contract = match progress_contract {
                Some(contract) => normalize_progress_contract(Some(contract)),
                None => row.progress_contract.clone(),
            };
            let contract_json = match next_contract.as_ref() {
                Some(contract) => Some(serde_json::to_string(contract).map_err(|error| {
                    RegistryError::Db(format!("serialize progress_contract: {error}"))
                })?),
                None => None,
            };
            let mut stmt = db
                .prepare(
                    "UPDATE jobs SET check_every_ms = ?, expected_max_ms = ?, next_check_due_ms = ?, \
                     deadline_at_ms = ?, progress_contract_json = ?, updated_at_ms = ? \
                     WHERE job_id = ?",
                )
                .map_err(RegistryError::from)?;
            {
                let mut binder = Binder::new(&mut stmt);
                binder.opt_int(check_every.map(|value| value as i64))?;
                binder.opt_int(expected_max.map(|value| value as i64))?;
                binder.opt_int(next_due)?;
                binder.opt_int(deadline)?;
                binder.opt_text(contract_json.as_deref())?;
                binder.int(now_ms)?;
                binder.text(job_id)?;
                binder.finish()?;
            }
            drop(stmt);
            fetch_job(db, job_id)?
                .ok_or_else(|| RegistryError::NotFound(job_id.to_string()))
        })
    }

    /// Fire every due timer for non-terminal rows inside one transaction (wave 4).
    ///
    /// A due periodic timer rolls forward and emits one coalesced `checkin_due`; a due deadline
    /// emits one `checkin_deadline` and disarms (`deadline_at_ms` and `expected_max_ms`). When
    /// both are due in one transaction the periodic event is appended first.
    pub fn sweep_checkins(&mut self, now_ms: i64) -> Result<usize, RegistryError> {
        let sql = format!(
            "SELECT {JOB_COLUMNS} FROM jobs \
             WHERE state NOT IN ('completed', 'failed', 'cancelled') \
               AND (next_check_due_ms <= ? OR deadline_at_ms <= ?) \
             ORDER BY created_at_ms, job_id"
        );
        let retention = self.event_retention_max;
        self.in_transaction(|db| {
            let mut stmt = db.prepare(&sql).map_err(RegistryError::from)?;
            stmt.bind_int64(1, now_ms).map_err(RegistryError::from)?;
            stmt.bind_int64(2, now_ms).map_err(RegistryError::from)?;
            let due_rows = collect_rows(&mut stmt)?;
            drop(stmt);
            let mut emitted = 0usize;
            for row in &due_rows {
                emitted += fire_checkins(db, retention, row, now_ms)?;
            }
            Ok(emitted)
        })
    }

    /// Fetch one row by id.
    pub fn get_job(&mut self, job_id: &str) -> Result<Option<JobRow>, RegistryError> {
        fetch_job(&self.db, job_id)
    }

    /// List rows in creation order, optionally restricted to one session.
    pub fn list_jobs(&mut self, session_id: Option<&str>) -> Result<Vec<JobRow>, RegistryError> {
        let (sql, params): (String, Option<&str>) = match session_id {
            Some(_) => (
                format!("SELECT {JOB_COLUMNS} FROM jobs WHERE session_id = ? ORDER BY created_at_ms, job_id"),
                session_id,
            ),
            None => (
                format!("SELECT {JOB_COLUMNS} FROM jobs ORDER BY created_at_ms, job_id"),
                None,
            ),
        };
        let mut stmt = self.db.prepare(&sql).map_err(RegistryError::from)?;
        if let Some(session) = params {
            stmt.bind_text(1, session).map_err(RegistryError::from)?;
        }
        collect_rows(&mut stmt)
    }

    /// Rows that still own kernel resources: not terminal and not settled.
    pub fn unsettled_jobs(&mut self) -> Result<Vec<JobRow>, RegistryError> {
        let sql = format!(
            "SELECT {JOB_COLUMNS} FROM jobs WHERE settled_at_ms IS NULL \
             AND state NOT IN ('completed', 'failed', 'cancelled') \
             ORDER BY created_at_ms, job_id"
        );
        let mut stmt = self.db.prepare(&sql).map_err(RegistryError::from)?;
        collect_rows(&mut stmt)
    }

    /// Replay events after `since_seq`.
    pub fn events_since(
        &mut self,
        since_seq: i64,
        limit: u32,
    ) -> Result<Vec<RegistryEvent>, RegistryError> {
        let bounded = limit.clamp(1, crate::MAX_EVENT_PAGE) as i64;
        let mut stmt = self
            .db
            .prepare(
                "SELECT seq, job_id, ts_ms, fencing_token, kind, payload_json FROM job_events \
                 WHERE seq > ? ORDER BY seq ASC LIMIT ?",
            )
            .map_err(RegistryError::from)?;
        stmt.bind_int64(1, since_seq).map_err(RegistryError::from)?;
        stmt.bind_int64(2, bounded).map_err(RegistryError::from)?;
        let mut events = Vec::new();
        loop {
            match stmt.step().map_err(RegistryError::from)? {
                Step::Row => events.push(RegistryEvent {
                    seq: stmt.column_int64(0),
                    job_id: column_text(&stmt, 1),
                    ts_ms: stmt.column_int64(2),
                    fencing_token: stmt.column_int64(3) as u64,
                    kind: column_text(&stmt, 4),
                    payload_json: column_text(&stmt, 5),
                }),
                Step::Done => break,
            }
        }
        Ok(events)
    }

    /// Replay events after `since_seq`, plus the log's retention bounds and gap flag (wave 5 §1.3).
    ///
    /// Both the page and the bounds are read inside one writer-thread task, so they describe the
    /// same serialization point.
    pub fn attach_events(
        &mut self,
        since_seq: i64,
        limit: u32,
        session: Option<&str>,
    ) -> Result<EventPage, RegistryError> {
        let events = self.events_since_for(since_seq, limit, session)?;
        let (earliest_seq, latest_seq) = event_seq_bounds_for(&self.db, session)?;
        let truncated =
            earliest_seq.is_some_and(|earliest| since_seq.saturating_add(1) < earliest);
        Ok(EventPage {
            events,
            earliest_seq,
            latest_seq,
            truncated,
        })
    }

    /// `events_since` restricted to one session's jobs when `session` is set.
    pub fn events_since_for(
        &mut self,
        since_seq: i64,
        limit: u32,
        session: Option<&str>,
    ) -> Result<Vec<RegistryEvent>, RegistryError> {
        let bounded = limit.clamp(1, crate::MAX_EVENT_PAGE) as i64;
        let mut events = Vec::new();
        match session {
            None => {
                let mut stmt = self
                    .db
                    .prepare(
                        "SELECT seq, job_id, ts_ms, fencing_token, kind, payload_json FROM job_events \
                         WHERE seq > ? ORDER BY seq ASC LIMIT ?",
                    )
                    .map_err(RegistryError::from)?;
                stmt.bind_int64(1, since_seq).map_err(RegistryError::from)?;
                stmt.bind_int64(2, bounded).map_err(RegistryError::from)?;
                loop {
                    match stmt.step().map_err(RegistryError::from)? {
                        Step::Row => events.push(RegistryEvent {
                            seq: stmt.column_int64(0),
                            job_id: column_text(&stmt, 1),
                            ts_ms: stmt.column_int64(2),
                            fencing_token: stmt.column_int64(3) as u64,
                            kind: column_text(&stmt, 4),
                            payload_json: column_text(&stmt, 5),
                        }),
                        Step::Done => break,
                    }
                }
            }
            Some(session_id) => {
                let mut stmt = self
                    .db
                    .prepare(
                        "SELECT e.seq, e.job_id, e.ts_ms, e.fencing_token, e.kind, e.payload_json \
                         FROM job_events e JOIN jobs j ON j.job_id = e.job_id \
                         WHERE e.seq > ? AND j.session_id = ? ORDER BY e.seq ASC LIMIT ?",
                    )
                    .map_err(RegistryError::from)?;
                stmt.bind_int64(1, since_seq).map_err(RegistryError::from)?;
                stmt.bind_text(2, session_id).map_err(RegistryError::from)?;
                stmt.bind_int64(3, bounded).map_err(RegistryError::from)?;
                loop {
                    match stmt.step().map_err(RegistryError::from)? {
                        Step::Row => events.push(RegistryEvent {
                            seq: stmt.column_int64(0),
                            job_id: column_text(&stmt, 1),
                            ts_ms: stmt.column_int64(2),
                            fencing_token: stmt.column_int64(3) as u64,
                            kind: column_text(&stmt, 4),
                            payload_json: column_text(&stmt, 5),
                        }),
                        Step::Done => break,
                    }
                }
            }
        }
        Ok(events)
    }

    /// `cwd_norm` of every job currently in `uncertain` (contract §6 quarantine).
    pub fn quarantined_cwd(&mut self) -> Result<Vec<String>, RegistryError> {
        let mut stmt = self
            .db
            .prepare(
                "SELECT cwd_norm FROM jobs WHERE state = 'uncertain' ORDER BY created_at_ms, job_id",
            )
            .map_err(RegistryError::from)?;
        let mut out = Vec::new();
        loop {
            match stmt.step().map_err(RegistryError::from)? {
                Step::Row => out.push(column_text(&stmt, 0)),
                Step::Done => break,
            }
        }
        Ok(out)
    }

    /// Delete one row after an optional CAS; appends a `removed` event.
    pub fn delete_job(
        &mut self,
        job_id: &str,
        expected_fencing_token: Option<u64>,
        now_ms: i64,
    ) -> Result<bool, RegistryError> {
        let retention = self.event_retention_max;
        self.in_transaction(|db| {
            let Some(row) = fetch_job(db, job_id)? else {
                return Ok(false);
            };
            if let Some(expected) = expected_fencing_token {
                if expected != row.fencing_token {
                    return Err(RegistryError::StaleFencingToken);
                }
            } else if !row.is_settled() {
                return Err(RegistryError::InvalidState(format!(
                    "{job_id} is {} and still owns kernel resources",
                    row.state.as_str()
                )));
            }
            let payload = serde_json::json!({
                "state": row.state.as_str(),
                "final": true,
            })
            .to_string();
            append_event(
                db,
                retention,
                job_id,
                now_ms,
                row.fencing_token,
                "removed",
                &payload,
            )?;
            let mut stmt = db
                .prepare("DELETE FROM jobs WHERE job_id = ?")
                .map_err(RegistryError::from)?;
            {
                let mut binder = Binder::new(&mut stmt);
                binder.text(job_id)?;
                binder.finish()?;
            }
            drop(stmt);
            Ok(db.changes() > 0)
        })
    }
}

// ------------------------------------------------------------------ helpers ----

/// Bind parameters in declaration order; the cursor keeps `?` placeholders and columns aligned.
struct Binder<'a, 'db> {
    stmt: &'a mut Stmt<'db>,
    next: i32,
}

impl<'a, 'db> Binder<'a, 'db> {
    fn new(stmt: &'a mut Stmt<'db>) -> Self {
        Self { stmt, next: 1 }
    }

    fn text(&mut self, value: &str) -> Result<(), RegistryError> {
        self.stmt.bind_text(self.next, value).map_err(RegistryError::from)?;
        self.next += 1;
        Ok(())
    }

    fn opt_text(&mut self, value: Option<&str>) -> Result<(), RegistryError> {
        match value {
            Some(text) => self.text(text),
            None => {
                self.stmt.bind_null(self.next).map_err(RegistryError::from)?;
                self.next += 1;
                Ok(())
            }
        }
    }

    fn int(&mut self, value: i64) -> Result<(), RegistryError> {
        self.stmt.bind_int64(self.next, value).map_err(RegistryError::from)?;
        self.next += 1;
        Ok(())
    }

    fn opt_int(&mut self, value: Option<i64>) -> Result<(), RegistryError> {
        match value {
            Some(number) => self.int(number),
            None => {
                self.stmt.bind_null(self.next).map_err(RegistryError::from)?;
                self.next += 1;
                Ok(())
            }
        }
    }

    /// Execute the statement. A prepared `INSERT`/`UPDATE`/`DELETE` only runs on `step`, so every
    /// binding sequence must end here; forgetting it would silently discard the write.
    fn finish(&mut self) -> Result<(), RegistryError> {
        match self.stmt.step().map_err(RegistryError::from)? {
            Step::Done | Step::Row => Ok(()),
        }
    }
}

fn mode_str(mode: JobMode) -> &'static str {
    match mode {
        JobMode::Pipe => "pipe",
        JobMode::Conpty => "conpty",
    }
}

/// Collapse the "empty contract" spelling to `None`: both lists empty means no contract (wave 4).
pub fn normalize_progress_contract(
    contract: Option<jobd_proto::ProgressContract>,
) -> Option<jobd_proto::ProgressContract> {
    contract.filter(|value| !value.files.is_empty() || !value.log_patterns.is_empty())
}

/// Add the wave-4 columns to a `jobs` table created by an older schema (idempotent).
fn migrate_jobs_schema(db: &Db) -> Result<(), RegistryError> {
    let mut stmt = db
        .prepare("PRAGMA table_info(jobs);")
        .map_err(RegistryError::from)?;
    let mut existing: Vec<String> = Vec::new();
    loop {
        match stmt.step().map_err(RegistryError::from)? {
            Step::Row => existing.push(column_text(&stmt, 1)),
            Step::Done => break,
        }
    }
    drop(stmt);
    for (name, ddl) in WAVE4_JOB_COLUMNS {
        if !existing.iter().any(|column| column == name) {
            db.exec(&format!("ALTER TABLE jobs ADD COLUMN {name} {ddl};"))
                .map_err(RegistryError::from)?;
        }
    }
    Ok(())
}

fn parse_mode(text: &str) -> JobMode {
    match text {
        "conpty" => JobMode::Conpty,
        _ => JobMode::Pipe,
    }
}

/// Parse the canonical lowercase state name back into [`JobState`].
pub fn parse_state(text: &str) -> Option<JobState> {
    let state = match text {
        "spawning" => JobState::Spawning,
        "working" => JobState::Working,
        "suspected_stall" => JobState::SuspectedStall,
        "input_required" => JobState::InputRequired,
        "stopping" => JobState::Stopping,
        "completed" => JobState::Completed,
        "failed" => JobState::Failed,
        "cancelled" => JobState::Cancelled,
        "uncertain" => JobState::Uncertain,
        _ => return None,
    };
    Some(state)
}

fn column_text(stmt: &Stmt<'_>, index: i32) -> String {
    stmt.column_text(index).unwrap_or_default()
}

fn column_opt_text(stmt: &Stmt<'_>, index: i32) -> Option<String> {
    match stmt.column_type(index) {
        win_ffi::sqlite::SQLITE_NULL => None,
        _ => Some(column_text(stmt, index)),
    }
}

fn column_opt_int(stmt: &Stmt<'_>, index: i32) -> Option<i64> {
    match stmt.column_type(index) {
        win_ffi::sqlite::SQLITE_NULL => None,
        _ => Some(stmt.column_int64(index)),
    }
}

fn decode_row(stmt: &Stmt<'_>) -> Result<JobRow, RegistryError> {
    let state_name = column_text(stmt, 15);
    let state = parse_state(&state_name).ok_or_else(|| {
        RegistryError::Db(format!("unknown job state in row: {state_name}"))
    })?;
    let progress_contract = match column_opt_text(stmt, 31) {
        Some(text) => Some(serde_json::from_str::<jobd_proto::ProgressContract>(&text).map_err(
            |error| RegistryError::Db(format!("invalid progress_contract_json: {error}")),
        )?),
        None => None,
    };
    Ok(JobRow {
        job_id: column_text(stmt, 0),
        session_id: column_text(stmt, 1),
        workspace_id: column_opt_text(stmt, 2),
        command: column_text(stmt, 3),
        cwd: column_text(stmt, 4),
        cwd_norm: column_text(stmt, 5),
        done_condition: column_text(stmt, 6),
        mode: parse_mode(&column_text(stmt, 7)),
        log_path: column_text(stmt, 8),
        output_bytes_written: stmt.column_int64(9) as u64,
        output_bytes_cap: stmt.column_int64(10) as u64,
        output_rotated: stmt.column_int64(11) != 0,
        root_pid: column_opt_int(stmt, 12).map(|value| value as u32),
        process_seq: column_opt_int(stmt, 13).map(|value| value as u64),
        creation_time_100ns: column_opt_int(stmt, 14).map(|value| value as u64),
        state,
        exit_code: column_opt_int(stmt, 16).map(|value| value as i32),
        failure_class: column_opt_text(stmt, 17),
        incident_receipt_path: column_opt_text(stmt, 18),
        fencing_token: stmt.column_int64(19) as u64,
        lease_expires_at_ms: stmt.column_int64(20),
        input_prompt_excerpt: column_opt_text(stmt, 21),
        health_json: column_opt_text(stmt, 22),
        created_at_ms: stmt.column_int64(23),
        updated_at_ms: stmt.column_int64(24),
        settled_at_ms: column_opt_int(stmt, 25),
        startup_grace_ms: stmt.column_int64(26) as u64,
        check_every_ms: column_opt_int(stmt, 27).map(|value| value as u64),
        expected_max_ms: column_opt_int(stmt, 28).map(|value| value as u64),
        next_check_due_ms: column_opt_int(stmt, 29),
        deadline_at_ms: column_opt_int(stmt, 30),
        progress_contract,
    })
}

fn fetch_job(db: &Db, job_id: &str) -> Result<Option<JobRow>, RegistryError> {
    let sql = format!("SELECT {JOB_COLUMNS} FROM jobs WHERE job_id = ?");
    let mut stmt = db.prepare(&sql).map_err(RegistryError::from)?;
    stmt.bind_text(1, job_id).map_err(RegistryError::from)?;
    match stmt.step().map_err(RegistryError::from)? {
        Step::Row => Ok(Some(decode_row(&stmt)?)),
        Step::Done => Ok(None),
    }
}

fn collect_rows(stmt: &mut Stmt<'_>) -> Result<Vec<JobRow>, RegistryError> {
    let mut rows = Vec::new();
    loop {
        match stmt.step().map_err(RegistryError::from)? {
            Step::Row => rows.push(decode_row(stmt)?),
            Step::Done => break,
        }
    }
    Ok(rows)
}

fn append_event(
    db: &Db,
    retention_max: u64,
    job_id: &str,
    ts_ms: i64,
    fencing_token: u64,
    kind: &str,
    payload_json: &str,
) -> Result<(), RegistryError> {
    let mut stmt = db
        .prepare(
            "INSERT INTO job_events (job_id, ts_ms, fencing_token, kind, payload_json) \
             VALUES (?, ?, ?, ?, ?)",
        )
        .map_err(RegistryError::from)?;
    {
        let mut binder = Binder::new(&mut stmt);
        binder.text(job_id)?;
        binder.int(ts_ms)?;
        binder.int(fencing_token as i64)?;
        binder.text(kind)?;
        binder.text(payload_json)?;
        binder.finish()?;
    }
    prune_events(db, retention_max)
}

/// Enforce the `job_events` retention cap (wave 5 §1.2).
///
/// Keeps at most the newest `retention_max` rows ordered by `seq`; `0` removes nothing. The
/// `(n + 1)`-th newest row marks the cutoff, so a log with at most `n` rows deletes nothing.
/// `seq` is `AUTOINCREMENT`, so deleted sequence numbers are never reused and the only holes
/// are at the front of the log. `jobs` rows are never touched.
fn prune_events(db: &Db, retention_max: u64) -> Result<(), RegistryError> {
    if retention_max == 0 {
        return Ok(());
    }
    let offset = i64::try_from(retention_max).unwrap_or(i64::MAX);
    let mut stmt = db
        .prepare(
            "DELETE FROM job_events WHERE seq <= \
             (SELECT seq FROM job_events ORDER BY seq DESC LIMIT 1 OFFSET ?)",
        )
        .map_err(RegistryError::from)?;
    stmt.bind_int64(1, offset).map_err(RegistryError::from)?;
    match stmt.step().map_err(RegistryError::from)? {
        Step::Done | Step::Row => Ok(()),
    }
}

/// Smallest and largest retained `job_events.seq`, or `(None, None)` when the log is empty.
fn event_seq_bounds(db: &Db) -> Result<(Option<i64>, Option<i64>), RegistryError> {
    let mut stmt = db
        .prepare("SELECT MIN(seq), MAX(seq) FROM job_events")
        .map_err(RegistryError::from)?;
    match stmt.step().map_err(RegistryError::from)? {
        Step::Row => Ok((column_opt_int(&stmt, 0), column_opt_int(&stmt, 1))),
        Step::Done => Ok((None, None)),
    }
}

/// `(MIN(seq), MAX(seq))` over one session's events, or over the whole log when `session` is None.
fn event_seq_bounds_for(
    db: &Db,
    session: Option<&str>,
) -> Result<(Option<i64>, Option<i64>), RegistryError> {
    let Some(session_id) = session else {
        return event_seq_bounds(db);
    };
    let mut stmt = db
        .prepare(
            "SELECT MIN(e.seq), MAX(e.seq) FROM job_events e \
             JOIN jobs j ON j.job_id = e.job_id WHERE j.session_id = ?",
        )
        .map_err(RegistryError::from)?;
    stmt.bind_text(1, session_id).map_err(RegistryError::from)?;
    match stmt.step().map_err(RegistryError::from)? {
        Step::Row => Ok((column_opt_int(&stmt, 0), column_opt_int(&stmt, 1))),
        Step::Done => Ok((None, None)),
    }
}

/// Emit the due timer events for one non-terminal row and persist the rolled/disarmed state.
fn fire_checkins(
    db: &Db,
    retention_max: u64,
    row: &JobRow,
    now_ms: i64,
) -> Result<usize, RegistryError> {
    let mut next_due = row.next_check_due_ms;
    let mut expected_max = row.expected_max_ms;
    let mut deadline = row.deadline_at_ms;
    let mut emitted = 0usize;
    let mut changed = false;
    if let (Some(cadence), Some(due_ms)) = (row.check_every_ms, row.next_check_due_ms) {
        if cadence > 0 && due_ms <= now_ms {
            let elapsed = now_ms.saturating_sub(due_ms) as u64;
            let missed_periods = elapsed / cadence + 1;
            let next = due_ms
                .saturating_add((missed_periods as i64).saturating_mul(cadence as i64));
            let payload = jobd_proto::CheckinDueEvent {
                job_id: row.job_id.clone(),
                fencing_token: row.fencing_token,
                due_at_ms: due_ms,
                fired_at_ms: now_ms,
                check_every_ms: cadence,
                missed_periods,
                next_check_due_ms: next,
                deadline_at_ms: row.deadline_at_ms,
                state: row.state,
            };
            let payload_json = serde_json::to_string(&payload).map_err(|error| {
                RegistryError::Db(format!("serialize checkin_due: {error}"))
            })?;
            append_event(
                db,
                retention_max,
                &row.job_id,
                now_ms,
                row.fencing_token,
                jobd_proto::EVENT_CHECKIN_DUE,
                &payload_json,
            )?;
            next_due = Some(next);
            emitted += 1;
            changed = true;
        }
    }
    match (deadline, expected_max) {
        (Some(deadline_ms), Some(max_ms)) if deadline_ms <= now_ms => {
            let payload = jobd_proto::CheckinDeadlineEvent {
                job_id: row.job_id.clone(),
                fencing_token: row.fencing_token,
                deadline_at_ms: deadline_ms,
                fired_at_ms: now_ms,
                expected_max_ms: max_ms,
                check_every_ms: row.check_every_ms,
                state: row.state,
            };
            let payload_json = serde_json::to_string(&payload).map_err(|error| {
                RegistryError::Db(format!("serialize checkin_deadline: {error}"))
            })?;
            append_event(
                db,
                retention_max,
                &row.job_id,
                now_ms,
                row.fencing_token,
                jobd_proto::EVENT_CHECKIN_DEADLINE,
                &payload_json,
            )?;
            deadline = None;
            expected_max = None;
            emitted += 1;
            changed = true;
        }
        (Some(_), Some(_)) | (None, None) => {}
        _ => {
            // A half-armed deadline is not a timer: disarm it instead of leaving a stuck row.
            deadline = None;
            expected_max = None;
            changed = true;
        }
    }
    if changed {
        let mut stmt = db
            .prepare(
                "UPDATE jobs SET check_every_ms = ?, expected_max_ms = ?, next_check_due_ms = ?, \
                 deadline_at_ms = ?, updated_at_ms = ? WHERE job_id = ?",
            )
            .map_err(RegistryError::from)?;
        {
            let mut binder = Binder::new(&mut stmt);
            binder.opt_int(row.check_every_ms.map(|value| value as i64))?;
            binder.opt_int(expected_max.map(|value| value as i64))?;
            binder.opt_int(next_due)?;
            binder.opt_int(deadline)?;
            binder.int(now_ms)?;
            binder.text(&row.job_id)?;
            binder.finish()?;
        }
    }
    Ok(emitted)
}

/// Helpers shared by the crate's tests: throwaway state directories under the OS temp dir.
#[cfg(test)]
pub mod tests_support {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    /// Unique temp directory; callers remove it when done.
    pub fn temp_dir(tag: &str) -> PathBuf {
        let unique = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "dsh-jobd-test-{tag}-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::{normalize_cwd, paths_overlap};
    use super::tests_support::temp_dir;

    fn new_job(job_id: &str, session: &str, cwd: &str, now: i64) -> NewJob {
        NewJob {
            job_id: job_id.to_string(),
            session_id: session.to_string(),
            workspace_id: None,
            command: "cmd /c echo hello".to_string(),
            cwd: cwd.to_string(),
            cwd_norm: normalize_cwd(cwd),
            done_condition: "exit_code == 0".to_string(),
            mode: JobMode::Pipe,
            log_path: format!("{cwd}\\job.log"),
            output_bytes_cap: jobd_proto::DEFAULT_OUTPUT_BYTES_CAP,
            lease_expires_at_ms: now + 60_000,
            created_at_ms: now,
            startup_grace_ms: 0,
            check_every_ms: None,
            expected_max_ms: None,
            next_check_due_ms: None,
            deadline_at_ms: None,
            progress_contract: None,
        }
    }

    fn open_registry(tag: &str) -> (std::path::PathBuf, Registry) {
        let dir = temp_dir(tag);
        let registry = Registry::open_in(&dir).expect("open registry");
        (dir, registry)
    }

    #[test]
    fn insert_then_select_roundtrips_every_column() {
        let (dir, registry) = open_registry("insert");
        let now = crate::unix_ms_now();
        let inserted = registry
            .insert_job(new_job("job-1", "session-1", "C:/Work/Job1", now))
            .expect("insert");
        assert_eq!(inserted.state, JobState::Spawning);
        assert_eq!(inserted.cwd_norm, "c:\\work\\job1");
        assert_eq!(inserted.done_condition, "exit_code == 0");
        assert_eq!(inserted.fencing_token, 1);
        assert_eq!(inserted.output_bytes_cap, jobd_proto::DEFAULT_OUTPUT_BYTES_CAP);
        assert_eq!(inserted.mode, JobMode::Pipe);
        assert_eq!(inserted.root_pid, None);

        let fetched = registry.get_job("job-1").expect("select").expect("row");
        assert_eq!(fetched, inserted);
        assert!(registry.get_job("nope").expect("select").is_none());
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn state_machine_walks_spawning_working_stopping_cancelled() {
        let (dir, registry) = open_registry("states");
        let now = crate::unix_ms_now();
        registry
            .insert_job(new_job("job-2", "session-1", "C:/Work/Job2", now))
            .expect("insert");

        let working = registry
            .mark_working("job-2", (4321, 77, 133_000_000_000), now + 1)
            .expect("mark working");
        assert_eq!(working.state, JobState::Working);
        assert_eq!(working.root_pid, Some(4321));
        assert_eq!(working.process_seq, Some(77));

        let stopping = registry
            .apply(Transition {
                job_id: "job-2".to_string(),
                expected_fencing_token: Some(1),
                bump_fencing_token: true,
                state: JobState::Stopping,
                exit_code: None,
                failure_class: None,
                incident_receipt_path: None,
                settle: false,
                event_kind: "stopping".to_string(),
                event_payload_json: "{\"reason\":\"user\"}".to_string(),
                now_ms: now + 2,
                allow_terminal: false,
            })
            .expect("stopping");
        assert_eq!(stopping.state, JobState::Stopping);
        assert_eq!(stopping.fencing_token, 2);

        let cancelled = registry
            .apply(Transition {
                job_id: "job-2".to_string(),
                expected_fencing_token: Some(2),
                bump_fencing_token: true,
                state: JobState::Cancelled,
                exit_code: Some(1),
                failure_class: Some("user_stop".to_string()),
                incident_receipt_path: None,
                settle: true,
                event_kind: "settled".to_string(),
                event_payload_json: "{\"state\":\"cancelled\"}".to_string(),
                now_ms: now + 3,
                allow_terminal: false,
            })
            .expect("cancelled");
        assert_eq!(cancelled.state, JobState::Cancelled);
        assert!(cancelled.is_settled());
        assert_eq!(cancelled.settled_at_ms, Some(now + 3));
        assert_eq!(cancelled.fencing_token, 3);

        // A terminal row cannot be moved to `working` again.
        assert!(matches!(
            registry.mark_working("job-2", (1, 2, 3), now + 4),
            Err(RegistryError::InvalidState(_))
        ));

        let events = registry.events_since(0, 100).expect("events");
        let kinds: Vec<&str> = events.iter().map(|event| event.kind.as_str()).collect();
        assert_eq!(kinds, vec!["registered", "working", "stopping", "settled"]);
        assert!(events.iter().all(|event| event.job_id == "job-2"));
        assert_eq!(events.last().unwrap().fencing_token, 3);
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_settled_row_refuses_a_plain_transition_except_a_reconcile_settlement() {
        let (dir, registry) = open_registry("transition-terminal");
        let now = crate::unix_ms_now();
        registry
            .insert_job(new_job("job-t", "session-1", "C:/Work/JobT", now))
            .expect("insert");
        let first = registry
            .apply(Transition {
                job_id: "job-t".to_string(),
                expected_fencing_token: None,
                bump_fencing_token: true,
                state: JobState::Cancelled,
                exit_code: None,
                failure_class: Some("user_stop".to_string()),
                incident_receipt_path: None,
                settle: true,
                event_kind: "settled".to_string(),
                event_payload_json: "{\"state\":\"cancelled\"}".to_string(),
                now_ms: now + 1,
                allow_terminal: false,
            })
            .expect("first settle");
        assert_eq!(first.fencing_token, 2);

        // A stale token is still reported as a CAS failure on a terminal row, so the stop path can
        // tell "you lost the fencing race" apart from "the row already settled".
        assert!(matches!(
            registry.apply(Transition {
                job_id: "job-t".to_string(),
                expected_fencing_token: Some(1),
                bump_fencing_token: true,
                state: JobState::Failed,
                exit_code: Some(2),
                failure_class: Some("exit_code:2".to_string()),
                incident_receipt_path: None,
                settle: true,
                event_kind: "settled".to_string(),
                event_payload_json: "{}".to_string(),
                now_ms: now + 2,
                allow_terminal: true,
            }),
            Err(RegistryError::StaleFencingToken)
        ));

        // A second plain settle (the log monitor after a stop already settled the row) is refused
        // and writes nothing, so the event stream keeps exactly one `settled` row.
        assert!(matches!(
            registry.apply(Transition {
                job_id: "job-t".to_string(),
                expected_fencing_token: None,
                bump_fencing_token: true,
                state: JobState::Failed,
                exit_code: Some(2),
                failure_class: Some("exit_code:2".to_string()),
                incident_receipt_path: None,
                settle: true,
                event_kind: "settled".to_string(),
                event_payload_json: "{\"state\":\"failed\"}".to_string(),
                now_ms: now + 3,
                allow_terminal: false,
            }),
            Err(RegistryError::InvalidState(_))
        ));
        let row = registry.get_job("job-t").expect("select").expect("row");
        assert_eq!(row.state, JobState::Cancelled);
        assert_eq!(row.failure_class.as_deref(), Some("user_stop"));
        assert_eq!(
            registry.events_since(0, 100).expect("events").len(),
            2,
            "a refused transition must not append an event"
        );

        // `reconcile` keeps its explicit pass and may rewrite the settled row.
        let reconciled = registry
            .apply(Transition {
                job_id: "job-t".to_string(),
                expected_fencing_token: None,
                bump_fencing_token: true,
                state: JobState::Cancelled,
                exit_code: None,
                failure_class: Some("reconcile_gone".to_string()),
                incident_receipt_path: None,
                settle: true,
                event_kind: "reconciled".to_string(),
                event_payload_json: "{}".to_string(),
                now_ms: now + 4,
                allow_terminal: true,
            })
            .expect("reconcile settlement");
        assert_eq!(reconciled.fencing_token, 3);
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn stale_fencing_token_is_rejected_without_mutating_the_row() {
        let (dir, registry) = open_registry("cas");
        let now = crate::unix_ms_now();
        registry
            .insert_job(new_job("job-3", "session-1", "C:/Work/Job3", now))
            .expect("insert");
        registry
            .renew_lease("job-3", 1, 30_000, now + 1)
            .expect("first renew");
        assert!(matches!(
            registry.renew_lease("job-3", 1, 30_000, now + 2),
            Err(RegistryError::StaleFencingToken)
        ));
        let row = registry.get_job("job-3").expect("select").expect("row");
        assert_eq!(row.fencing_token, 2);
        assert_eq!(row.lease_expires_at_ms, now + 1 + 30_000);

        assert!(matches!(
            registry.apply(Transition {
                job_id: "job-3".to_string(),
                expected_fencing_token: Some(1),
                bump_fencing_token: true,
                state: JobState::Stopping,
                exit_code: None,
                failure_class: None,
                incident_receipt_path: None,
                settle: false,
                event_kind: "stopping".to_string(),
                event_payload_json: "{}".to_string(),
                now_ms: now + 3,
                allow_terminal: false,
            }),
            Err(RegistryError::StaleFencingToken)
        ));
        let after = registry.get_job("job-3").expect("select").expect("row");
        assert_eq!(after.state, JobState::Spawning);
        assert_eq!(after.fencing_token, 2);
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn events_replay_respects_since_seq_and_page_limit() {
        let (dir, registry) = open_registry("events");
        let now = crate::unix_ms_now();
        for index in 0..5 {
            let job_id = format!("job-{index}");
            registry
                .insert_job(new_job(&job_id, "session-1", &format!("C:/Work/Job{index}"), now + index))
                .expect("insert");
        }
        let all = registry.events_since(0, 100).expect("all events");
        assert_eq!(all.len(), 5);
        assert!(all.windows(2).all(|pair| pair[0].seq < pair[1].seq));
        let tail = registry.events_since(all[2].seq, 100).expect("tail");
        assert_eq!(tail.len(), 2);
        assert_eq!(tail[0].seq, all[3].seq);
        let page = registry.events_since(0, 2).expect("page");
        assert_eq!(page.len(), 2);
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn uncertain_job_quarantines_its_cwd_prefix() {
        let (dir, registry) = open_registry("quarantine");
        let now = crate::unix_ms_now();
        registry
            .insert_job(new_job("job-u", "session-1", "C:/Work/Shared", now))
            .expect("insert");
        registry
            .apply(Transition {
                job_id: "job-u".to_string(),
                expected_fencing_token: None,
                bump_fencing_token: false,
                state: JobState::Uncertain,
                exit_code: None,
                failure_class: Some("stop_budget_exceeded".to_string()),
                incident_receipt_path: None,
                settle: false,
                event_kind: "uncertain".to_string(),
                event_payload_json: "{}".to_string(),
                now_ms: now + 1,
                allow_terminal: false,
            })
            .expect("uncertain");
        let quarantined = registry.quarantined_cwd().expect("quarantine list");
        assert_eq!(quarantined, vec!["c:\\work\\shared".to_string()]);
        assert!(quarantined.iter().any(|entry| paths_overlap(entry, &normalize_cwd("C:/Work/Shared/child"))));
        assert!(!quarantined.iter().any(|entry| paths_overlap(entry, &normalize_cwd("C:/Work/SharedOther"))));
        assert!(!quarantined.iter().any(|entry| paths_overlap(entry, &normalize_cwd("C:/Elsewhere"))));
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn list_jobs_filters_by_session_and_orders_by_creation() {
        let (dir, registry) = open_registry("list");
        let now = crate::unix_ms_now();
        registry
            .insert_job(new_job("job-a", "session-1", "C:/A", now + 2))
            .expect("insert a");
        registry
            .insert_job(new_job("job-b", "session-2", "C:/B", now + 1))
            .expect("insert b");
        let all = registry.list_jobs(None).expect("list all");
        assert_eq!(
            all.iter().map(|row| row.job_id.as_str()).collect::<Vec<_>>(),
            vec!["job-b", "job-a"]
        );
        let filtered = registry.list_jobs(Some("session-1")).expect("list session");
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].job_id, "job-a");
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn delete_job_requires_a_settled_row_or_a_matching_token() {
        let (dir, registry) = open_registry("delete");
        let now = crate::unix_ms_now();
        registry
            .insert_job(new_job("job-d", "session-1", "C:/D", now))
            .expect("insert");
        assert!(matches!(
            registry.delete_job("job-d", None, now + 1),
            Err(RegistryError::InvalidState(_))
        ));
        assert!(matches!(
            registry.delete_job("job-d", Some(9), now + 1),
            Err(RegistryError::StaleFencingToken)
        ));
        assert!(registry.delete_job("job-d", Some(1), now + 2).expect("delete"));
        assert!(registry.get_job("job-d").expect("select").is_none());
        assert!(!registry.delete_job("job-d", None, now + 3).expect("second delete"));
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn unsettled_jobs_skips_settled_rows() {
        let (dir, registry) = open_registry("unsettled");
        let now = crate::unix_ms_now();
        registry
            .insert_job(new_job("job-live", "session-1", "C:/Live", now))
            .expect("insert live");
        registry
            .insert_job(new_job("job-dead", "session-1", "C:/Dead", now + 1))
            .expect("insert dead");
        registry
            .apply(Transition {
                job_id: "job-dead".to_string(),
                expected_fencing_token: None,
                bump_fencing_token: true,
                state: JobState::Completed,
                exit_code: Some(0),
                failure_class: None,
                incident_receipt_path: None,
                settle: true,
                event_kind: "settled".to_string(),
                event_payload_json: "{}".to_string(),
                now_ms: now + 2,
                allow_terminal: false,
            })
            .expect("complete dead");
        let unsettled = registry.unsettled_jobs().expect("unsettled");
        assert_eq!(unsettled.len(), 1);
        assert_eq!(unsettled[0].job_id, "job-live");
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn wave4_columns_are_migrated_on_an_old_jobs_table() {
        let dir = temp_dir("migrate");
        let path = dir.join(crate::REGISTRY_FILE);
        {
            let db = Db::open(path.to_str().expect("utf8 path")).expect("open raw db");
            db.exec(
                "CREATE TABLE jobs (job_id TEXT PRIMARY KEY, session_id TEXT NOT NULL, \
                 workspace_id TEXT, command TEXT NOT NULL, cwd TEXT NOT NULL, cwd_norm TEXT NOT NULL, \
                 done_condition TEXT NOT NULL, mode TEXT NOT NULL, log_path TEXT NOT NULL, \
                 output_bytes_written INTEGER NOT NULL DEFAULT 0, \
                 output_bytes_cap INTEGER NOT NULL DEFAULT 536870912, \
                 output_rotated INTEGER NOT NULL DEFAULT 0, root_pid INTEGER, process_seq INTEGER, \
                 creation_time_100ns INTEGER, state TEXT NOT NULL, exit_code INTEGER, \
                 failure_class TEXT, incident_receipt_path TEXT, \
                 fencing_token INTEGER NOT NULL DEFAULT 1, lease_expires_at_ms INTEGER, \
                 input_prompt_excerpt TEXT, health_json TEXT, created_at_ms INTEGER NOT NULL, \
                 updated_at_ms INTEGER NOT NULL, settled_at_ms INTEGER);",
            )
            .expect("old schema");
            let now = crate::unix_ms_now();
            let insert = format!(
                "INSERT INTO jobs (job_id, session_id, command, cwd, cwd_norm, done_condition, \
                 mode, log_path, state, lease_expires_at_ms, created_at_ms, updated_at_ms) \
                 VALUES ('job-old', 's1', 'cmd /c echo hi', 'C:/Work', 'c:/work', '', 'pipe', \
                 'C:/Work/job.log', 'working', {}, {now}, {now});",
                now + 60_000
            );
            db.exec(&insert).expect("old row");
        }
        let registry = Registry::open_in(&dir).expect("open migrated registry");
        let row = registry.get_job("job-old").expect("select").expect("row");
        assert_eq!(row.startup_grace_ms, 300_000, "old rows get the default grace");
        assert_eq!(row.check_every_ms, None);
        assert_eq!(row.expected_max_ms, None);
        assert_eq!(row.next_check_due_ms, None);
        assert_eq!(row.deadline_at_ms, None);
        assert_eq!(row.progress_contract, None);
        // The additive columns are writable after the ALTER TABLE migration.
        let updated = registry
            .set_checkin("job-old", 1, Some(1_000), Some(2_000), false, None, row.created_at_ms)
            .expect("set_checkin on a migrated row");
        assert_eq!(updated.check_every_ms, Some(1_000));
        assert_eq!(updated.next_check_due_ms, Some(row.created_at_ms + 1_000));
        assert_eq!(updated.deadline_at_ms, Some(row.created_at_ms + 2_000));
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Fencing-checked verdicts and the wake broadcast they raise (contract §2.2/§2.3).
#[cfg(test)]
mod verdict_tests {
    use super::*;
    use crate::paths::normalize_cwd;
    use crate::registry::tests_support::temp_dir;

    fn insert(registry: &Registry, job_id: &str, now: i64) -> JobRow {
        registry
            .insert_job(NewJob {
                job_id: job_id.to_string(),
                session_id: "s1".to_string(),
                workspace_id: None,
                command: "cmd /c ping -n 30 127.0.0.1 >nul".to_string(),
                cwd: "C:/Work/Job".to_string(),
                cwd_norm: normalize_cwd("C:/Work/Job"),
                done_condition: "exit_code == 0".to_string(),
                mode: JobMode::Pipe,
                log_path: "C:/Work/Job/job.log".to_string(),
                output_bytes_cap: 1 << 20,
                lease_expires_at_ms: now + 1_000,
                created_at_ms: now,
                startup_grace_ms: 0,
                check_every_ms: None,
                expected_max_ms: None,
                next_check_due_ms: None,
                deadline_at_ms: None,
                progress_contract: None,
            })
            .expect("insert")
    }

    fn verdict(kind: &str, state: JobState) -> VerdictTransition {
        VerdictTransition {
            job_id: "job-v".to_string(),
            expected_fencing_token: 1,
            state,
            bump_fencing_token: true,
            lease_expires_at_ms: None,
            input_prompt_excerpt: None,
            clear_input_prompt_excerpt: false,
            health_json: None,
            settle: false,
            failure_class: None,
            incident_receipt_path: None,
            event_kind: kind.to_string(),
            event_payload_json: "{}".to_string(),
            now_ms: 1_000,
            allow_terminal: false,
        }
    }

    #[test]
    fn a_verdict_bumps_the_token_and_moves_lease_health_and_excerpt_atomically() {
        let dir = temp_dir("verdict-apply");
        let registry = Registry::open_in(&dir).expect("registry");
        let now = crate::unix_ms_now();
        insert(&registry, "job-v", now);

        let mut request = verdict("renewed", JobState::Working);
        request.lease_expires_at_ms = Some(now + 5_000);
        request.health_json = Some("{\"silent_windows\":0}".to_string());
        request.clear_input_prompt_excerpt = true;
        request.now_ms = now + 10;
        let row = registry.apply_verdict(request).expect("verdict");
        assert_eq!(row.state, JobState::Working);
        assert_eq!(row.fencing_token, 2);
        assert_eq!(row.lease_expires_at_ms, now + 5_000);
        assert_eq!(row.health_json.as_deref(), Some("{\"silent_windows\":0}"));

        let events = registry.events_since(0, 100).expect("events");
        let kinds: Vec<&str> = events.iter().map(|event| event.kind.as_str()).collect();
        assert_eq!(kinds, vec!["registered", "renewed"]);
        assert_eq!(events.last().unwrap().fencing_token, 2);
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_transition_bump_is_exactly_one_and_the_event_advertises_it() {
        // L4: `stop.rs` writes `stopping.fencing_token + 1` into the `uncertain` payload, so the
        // "a bump adds exactly one" rule is pinned here instead of being assumed.
        let dir = temp_dir("transition-bump");
        let registry = Registry::open_in(&dir).expect("registry");
        let now = crate::unix_ms_now();
        let inserted = insert(&registry, "job-u", now);
        let applied = registry
            .apply(Transition {
                job_id: "job-u".to_string(),
                expected_fencing_token: None,
                bump_fencing_token: true,
                state: JobState::Uncertain,
                exit_code: None,
                failure_class: None,
                incident_receipt_path: None,
                settle: false,
                event_kind: "uncertain".to_string(),
                event_payload_json: "{}".to_string(),
                now_ms: now + 5,
                allow_terminal: false,
            })
            .expect("transition");
        assert_eq!(applied.fencing_token, inserted.fencing_token + 1);
        let events = registry.events_since(0, 10).expect("events");
        assert_eq!(events.last().unwrap().fencing_token, applied.fencing_token);
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_settled_row_refuses_late_output_and_health_records() {
        let dir = temp_dir("terminal-record-guard");
        let registry = Registry::open_in(&dir).expect("registry");
        let now = crate::unix_ms_now();
        insert(&registry, "job-done", now);
        registry
            .apply(Transition {
                job_id: "job-done".to_string(),
                expected_fencing_token: None,
                bump_fencing_token: true,
                state: JobState::Cancelled,
                exit_code: Some(1),
                failure_class: None,
                incident_receipt_path: None,
                settle: true,
                event_kind: "settled".to_string(),
                event_payload_json: "{}".to_string(),
                now_ms: now + 1,
                allow_terminal: false,
            })
            .expect("settle");
        let error = registry
            .record_output("job-done", 999, false, now + 2)
            .expect_err("a settled row takes no more output accounting");
        assert!(matches!(error, RegistryError::InvalidState(_)), "{error:?}");
        let error = registry
            .record_health("job-done", "{}", now + 2)
            .expect_err("a settled row keeps its health record");
        assert!(matches!(error, RegistryError::InvalidState(_)), "{error:?}");
        let row = registry.get_job("job-done").expect("select").expect("row");
        assert_eq!(row.output_bytes_written, 0, "the counter was not rewritten");
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_second_job_cannot_reuse_a_log_path() {
        // Two rows behind one log file would cross-read through
        // `file_len.max(output_bytes_written)` in `read_output`, so the registry refuses the second
        // row instead of letting the sidecar disambiguate later.
        let dir = temp_dir("duplicate-log-path");
        let registry = Registry::open_in(&dir).expect("registry");
        let now = crate::unix_ms_now();
        insert(&registry, "job-first", now);
        let error = registry
            .insert_job(NewJob {
                job_id: "job-second".to_string(),
                session_id: "s1".to_string(),
                workspace_id: None,
                command: "cmd /c exit 0".to_string(),
                cwd: "C:/Work/Job".to_string(),
                cwd_norm: normalize_cwd("C:/Work/Job"),
                done_condition: "exit_code == 0".to_string(),
                mode: JobMode::Pipe,
                log_path: "C:/Work/Job/job.log".to_string(),
                output_bytes_cap: 1_048_576,
                lease_expires_at_ms: now + 60_000,
                created_at_ms: now,
                startup_grace_ms: 0,
                check_every_ms: None,
                expected_max_ms: None,
                next_check_due_ms: None,
                deadline_at_ms: None,
                progress_contract: None,
            })
            .expect_err("a second job must not share the log file");
        match error {
            RegistryError::InvalidRequest(detail) => {
                assert!(detail.contains("log_path"), "{detail}");
                assert!(detail.contains("job-first"), "{detail}");
            }
            other => panic!("expected InvalidRequest, got {other:?}"),
        }
        assert!(registry.get_job("job-second").expect("select").is_none());
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn attach_events_scopes_to_one_session() {
        // The session rule is shared by list_jobs, read_output and attach_events: a named session
        // only sees rows it owns, and omitting the session keeps the unscoped operator view.
        let dir = temp_dir("attach-session-scope");
        let registry = Registry::open_in(&dir).expect("registry");
        let now = crate::unix_ms_now();
        insert(&registry, "job-a", now);
        registry
            .apply(Transition {
                job_id: "job-a".to_string(),
                expected_fencing_token: None,
                bump_fencing_token: true,
                state: JobState::Working,
                exit_code: None,
                failure_class: None,
                incident_receipt_path: None,
                settle: false,
                event_kind: "working".to_string(),
                event_payload_json: "{}".to_string(),
                now_ms: now + 1,
                allow_terminal: false,
            })
            .expect("transition");

        let own = registry
            .attach_events_for(0, 100, Some("s1"))
            .expect("own page");
        assert!(!own.events.is_empty());
        assert!(own.events.iter().all(|event| event.job_id == "job-a"));
        assert_eq!(own.latest_seq, own.events.last().map(|event| event.seq));

        let foreign = registry
            .attach_events_for(0, 100, Some("s2"))
            .expect("foreign page");
        assert!(foreign.events.is_empty(), "a foreign session sees no events");
        assert_eq!(foreign.earliest_seq, None);
        assert_eq!(foreign.latest_seq, None);

        let unscoped = registry.attach_events(0, 100).expect("operator page");
        assert_eq!(
            unscoped.events.len(),
            own.events.len(),
            "the two-argument form stays unscoped"
        );
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_stale_verdict_token_changes_nothing() {
        let dir = temp_dir("verdict-stale");
        let registry = Registry::open_in(&dir).expect("registry");
        let now = crate::unix_ms_now();
        let inserted = insert(&registry, "job-v", now);
        let mut request = verdict("escalated", JobState::SuspectedStall);
        request.expected_fencing_token = inserted.fencing_token + 4;
        request.lease_expires_at_ms = Some(now + 99_000);
        request.input_prompt_excerpt = Some("Password:".to_string());
        request.now_ms = now + 10;
        assert_eq!(
            registry.apply_verdict(request),
            Err(RegistryError::StaleFencingToken)
        );

        let row = registry.get_job("job-v").expect("select").expect("row");
        assert_eq!(row, inserted, "a stale verdict must not touch the row");
        let events = registry.events_since(0, 100).expect("events");
        assert_eq!(events.len(), 1, "a stale verdict must not append an event");
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_settled_row_refuses_a_verdict_unless_the_write_is_postmortem_bookkeeping() {
        let dir = temp_dir("verdict-terminal");
        let registry = Registry::open_in(&dir).expect("registry");
        let now = crate::unix_ms_now();
        insert(&registry, "job-v", now);
        let settled = registry
            .apply(Transition {
                job_id: "job-v".to_string(),
                expected_fencing_token: None,
                bump_fencing_token: true,
                state: JobState::Cancelled,
                exit_code: None,
                failure_class: Some("watchdog_terminated".to_string()),
                incident_receipt_path: None,
                settle: true,
                event_kind: "settled".to_string(),
                event_payload_json: "{}".to_string(),
                now_ms: now + 1,
                allow_terminal: false,
            })
            .expect("settle");
        assert_eq!(settled.fencing_token, 2);

        let mut request = verdict("renewed", JobState::Working);
        request.expected_fencing_token = settled.fencing_token;
        request.bump_fencing_token = false;
        assert!(matches!(
            registry.apply_verdict(request.clone()),
            Err(RegistryError::InvalidState(_))
        ));

        let mut receipt = request;
        receipt.allow_terminal = true;
        receipt.state = JobState::Cancelled;
        receipt.incident_receipt_path = Some("C:/state/postmortems/job-v.json".to_string());
        receipt.event_kind = "postmortem".to_string();
        let row = registry.apply_verdict(receipt).expect("postmortem");
        assert_eq!(row.state, JobState::Cancelled);
        assert_eq!(
            row.incident_receipt_path.as_deref(),
            Some("C:/state/postmortems/job-v.json")
        );
        assert_eq!(row.failure_class.as_deref(), Some("watchdog_terminated"));
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mutations_advance_the_wake_generation_and_reads_do_not() {
        let dir = temp_dir("verdict-wake");
        let registry = Registry::open_in(&dir).expect("registry");
        let wake = registry.wake();
        let now = crate::unix_ms_now();
        let before_insert = wake.generation();
        insert(&registry, "job-v", now);
        let after_insert = wake.generation();
        assert!(after_insert > before_insert, "insert must signal");

        let _ = registry.get_job("job-v").expect("select");
        let _ = registry.unsettled_jobs().expect("list");
        assert_eq!(wake.generation(), after_insert, "reads must not signal");

        let mut request = verdict("renewed", JobState::Working);
        request.now_ms = now + 2;
        let _ = registry.apply_verdict(request).expect("verdict");
        assert!(wake.generation() > after_insert, "a verdict must signal");
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_terminal_verdict_clears_both_timers_while_a_non_terminal_one_keeps_them() {
        let dir = temp_dir("verdict-checkin");
        let registry = Registry::open_in(&dir).expect("registry");
        let now = crate::unix_ms_now();
        insert(&registry, "job-v", now);
        let contract = jobd_proto::ProgressContract {
            files: vec!["C:/out/x".to_string()],
            log_patterns: Vec::new(),
        };
        let armed = registry
            .set_checkin("job-v", 1, Some(1_000), Some(2_000), false, Some(contract), now)
            .expect("arm timers");
        assert_eq!(armed.check_every_ms, Some(1_000));
        assert_eq!(armed.next_check_due_ms, Some(now + 1_000));
        assert_eq!(armed.deadline_at_ms, Some(now + 2_000));

        // A non-terminal verdict (suspected_stall) leaves the timers and contract untouched.
        let escalated = registry
            .apply_verdict(verdict("escalated", JobState::SuspectedStall))
            .expect("escalate");
        assert_eq!(escalated.state, JobState::SuspectedStall);
        assert_eq!(escalated.check_every_ms, Some(1_000));
        assert_eq!(escalated.expected_max_ms, Some(2_000));
        assert_eq!(escalated.next_check_due_ms, Some(now + 1_000));
        assert_eq!(escalated.deadline_at_ms, Some(now + 2_000));
        assert!(escalated.progress_contract.is_some());

        // A terminal verdict clears both timers and the progress contract in the same transaction.
        let mut terminal = verdict("settled", JobState::Cancelled);
        terminal.expected_fencing_token = escalated.fencing_token;
        terminal.settle = true;
        let settled = registry.apply_verdict(terminal).expect("settle");
        assert_eq!(settled.state, JobState::Cancelled);
        assert_eq!(settled.check_every_ms, None);
        assert_eq!(settled.expected_max_ms, None);
        assert_eq!(settled.next_check_due_ms, None);
        assert_eq!(settled.deadline_at_ms, None);
        assert_eq!(settled.progress_contract, None);
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// `job_events` retention: append-time pruning, open-time pruning and the `attach_events`
/// bounds/truncation contract (wave 5 §1.1-§1.3).
#[cfg(test)]
mod retention_tests {
    use super::*;
    use crate::paths::normalize_cwd;
    use crate::registry::tests_support::temp_dir;

    fn open_with(tag: &str, retention_max: u64) -> (std::path::PathBuf, Registry) {
        let dir = temp_dir(tag);
        let registry =
            Registry::open_in_with_event_retention(&dir, retention_max).expect("open registry");
        (dir, registry)
    }

    fn insert_one(registry: &Registry, job_id: &str) {
        let now = crate::unix_ms_now();
        registry
            .insert_job(NewJob {
                job_id: job_id.to_string(),
                session_id: "s1".to_string(),
                workspace_id: None,
                command: "cmd /c echo retention".to_string(),
                cwd: "C:/Work/Retention".to_string(),
                cwd_norm: normalize_cwd("C:/Work/Retention"),
                done_condition: String::new(),
                mode: JobMode::Pipe,
                log_path: "C:/Work/Retention/job.log".to_string(),
                output_bytes_cap: 1 << 20,
                lease_expires_at_ms: now + 60_000,
                created_at_ms: now,
                startup_grace_ms: 0,
                check_every_ms: None,
                expected_max_ms: None,
                next_check_due_ms: None,
                deadline_at_ms: None,
                progress_contract: None,
            })
            .expect("insert");
    }

    fn append_notes(registry: &Registry, job_id: &str, count: usize) {
        let now = crate::unix_ms_now();
        for index in 0..count {
            registry
                .record_event(
                    job_id,
                    "note",
                    &format!("{{\"index\":{index}}}"),
                    now + index as i64,
                )
                .expect("record_event");
        }
    }

    fn seqs(page: &EventPage) -> Vec<i64> {
        page.events.iter().map(|event| event.seq).collect()
    }

    #[test]
    fn appending_beyond_the_cap_prunes_oldest_rows_and_keeps_seq_monotonic() {
        let (dir, registry) = open_with("retention-prune", 5);
        insert_one(&registry, "job-ret"); // seq 1 (registered)
        append_notes(&registry, "job-ret", 12); // seq 2..=13

        let page = registry.attach_events(0, 1_000).expect("attach");
        assert_eq!(seqs(&page), vec![9, 10, 11, 12, 13], "newest 5 of 13 survive");
        assert!(page.events.windows(2).all(|pair| pair[0].seq < pair[1].seq));
        assert_eq!(page.earliest_seq, Some(9));
        assert_eq!(page.latest_seq, Some(13));
        assert!(page.truncated);
        assert!(page.events.iter().all(|event| event.job_id == "job-ret"));
        assert_eq!(page.events[0].kind, "note");

        // The next append gets seq 14: pruned sequence numbers are never reused.
        append_notes(&registry, "job-ret", 1);
        let page = registry.attach_events(0, 1_000).expect("attach after append");
        assert_eq!(seqs(&page), vec![10, 11, 12, 13, 14]);
        assert_eq!(page.earliest_seq, Some(10));
        assert_eq!(page.latest_seq, Some(14));

        // `events_since` after pruning returns the surviving tail; the job row is untouched.
        let tail = registry
            .events_since(page.latest_seq.expect("latest") - 2, 100)
            .expect("events_since");
        assert_eq!(
            tail.iter().map(|event| event.seq).collect::<Vec<_>>(),
            vec![13, 14]
        );
        assert!(registry.get_job("job-ret").expect("select").is_some());
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn attach_events_bounds_and_truncation_follow_the_cursor_rule() {
        // Empty log: no bounds reported and never truncated, whatever the cursor is.
        let (empty_dir, empty) = open_with("retention-empty", 4);
        let page = empty.attach_events(0, 100).expect("empty attach");
        assert!(page.events.is_empty());
        assert_eq!(page.earliest_seq, None);
        assert_eq!(page.latest_seq, None);
        assert!(!page.truncated);
        assert!(!empty.attach_events(41, 100).expect("empty attach").truncated);
        empty.shutdown();
        let _ = std::fs::remove_dir_all(&empty_dir);

        // 10 events total, cap 4: retained seq 7..=10.
        let (dir, registry) = open_with("retention-bounds", 4);
        insert_one(&registry, "job-bounds"); // seq 1
        append_notes(&registry, "job-bounds", 9); // seq 2..=10

        // Cursor before earliest: at least one event after the cursor was pruned.
        let before = registry.attach_events(0, 100).expect("before earliest");
        assert_eq!(seqs(&before), vec![7, 8, 9, 10]);
        assert_eq!(before.earliest_seq, Some(7));
        assert_eq!(before.latest_seq, Some(10));
        assert!(before.truncated);

        // Cursor at earliest - 1: the gap is empty, so the page is not truncated.
        let edge = registry.attach_events(6, 100).expect("earliest - 1");
        assert_eq!(seqs(&edge), vec![7, 8, 9, 10]);
        assert!(!edge.truncated);

        // Cursor inside the retained range.
        let inside = registry.attach_events(8, 100).expect("inside");
        assert_eq!(seqs(&inside), vec![9, 10]);
        assert_eq!(inside.earliest_seq, Some(7));
        assert_eq!(inside.latest_seq, Some(10));
        assert!(!inside.truncated);

        // The page limit trims the page but never the bounds or the gap flag.
        let paged = registry.attach_events(0, 2).expect("paged");
        assert_eq!(seqs(&paged), vec![7, 8]);
        assert_eq!(paged.earliest_seq, Some(7));
        assert_eq!(paged.latest_seq, Some(10));
        assert!(paged.truncated);

        // Cursor at latest: empty page, bounds still reported, not truncated.
        let done = registry.attach_events(10, 100).expect("at latest");
        assert!(done.events.is_empty());
        assert_eq!(done.earliest_seq, Some(7));
        assert_eq!(done.latest_seq, Some(10));
        assert!(!done.truncated);
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn zero_retention_keeps_every_event() {
        let (dir, registry) = open_with("retention-zero", 0);
        insert_one(&registry, "job-zero"); // seq 1
        append_notes(&registry, "job-zero", 20); // seq 2..=21

        let page = registry.attach_events(0, 1_000).expect("attach");
        assert_eq!(page.events.len(), 21);
        assert_eq!(page.events.first().map(|event| event.seq), Some(1));
        assert_eq!(page.events.last().map(|event| event.seq), Some(21));
        assert_eq!(page.earliest_seq, Some(1));
        assert_eq!(page.latest_seq, Some(21));
        assert!(!page.truncated);
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reopening_an_oversized_database_prunes_at_open_without_new_events() {
        let dir = temp_dir("retention-reopen");
        {
            let unlimited = Registry::open_in_with_event_retention(&dir, 0).expect("open unlimited");
            insert_one(&unlimited, "job-reopen"); // seq 1
            append_notes(&unlimited, "job-reopen", 15); // seq 2..=16
            let page = unlimited.attach_events(0, 1_000).expect("attach");
            assert_eq!(page.events.len(), 16);
            unlimited.shutdown();
        }

        // Reopen with cap 4: the pre-existing oversized log shrinks before any append happens.
        let pruned = Registry::open_in_with_event_retention(&dir, 4).expect("reopen capped");
        let page = pruned.attach_events(0, 1_000).expect("attach at open");
        assert_eq!(seqs(&page), vec![13, 14, 15, 16]);
        assert_eq!(page.earliest_seq, Some(13));
        assert_eq!(page.latest_seq, Some(16));
        assert!(page.truncated, "events 1..=12 were pruned");
        assert!(pruned.get_job("job-reopen").expect("select").is_some());

        // The next append continues at seq 17 and prunes 13 in the same transaction.
        append_notes(&pruned, "job-reopen", 1);
        let page = pruned.attach_events(0, 1_000).expect("attach after append");
        assert_eq!(seqs(&page), vec![14, 15, 16, 17]);
        pruned.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// B2: no stop may rewrite a settlement it did not perform.
    ///
    /// `stop_job --force` used to pass `allow_terminal`, so a forced stop that lost the race to a
    /// natural exit replaced `completed` with `cancelled`, appended a second `settled` event and
    /// left `settled_at_ms` naming the earlier instant. The write must be refused instead, and the
    /// one writer that may correct a terminal row (reconcile) must keep that instant.
    #[test]
    fn a_late_forced_stop_cannot_rewrite_a_settled_row() {
        let (dir, registry) = open_registry("forced-rewrite");
        let now = crate::unix_ms_now();
        registry
            .insert_job(new_job("job-f", "session-1", "C:/Work", now))
            .expect("insert");
        let settled = registry
            .apply(Transition {
                job_id: "job-f".to_string(),
                expected_fencing_token: None,
                bump_fencing_token: true,
                state: JobState::Completed,
                exit_code: Some(0),
                failure_class: None,
                incident_receipt_path: None,
                settle: true,
                event_kind: "settled".to_string(),
                event_payload_json: "{\"state\":\"completed\"}".to_string(),
                now_ms: now + 1,
                allow_terminal: false,
            })
            .expect("natural settlement");
        let settled_at = settled.settled_at_ms.expect("settled_at_ms");
        let events_before = registry.events_since(0, 100).expect("events").len();

        // What a forced stop writes after the race: same shape, `allow_terminal` off.
        let late = registry.apply(Transition {
            job_id: "job-f".to_string(),
            expected_fencing_token: None,
            bump_fencing_token: true,
            state: JobState::Cancelled,
            exit_code: None,
            failure_class: Some("stop:forced".to_string()),
            incident_receipt_path: None,
            settle: true,
            event_kind: "settled".to_string(),
            event_payload_json: "{\"state\":\"cancelled\"}".to_string(),
            now_ms: now + 2,
            allow_terminal: false,
        });
        assert!(matches!(late, Err(RegistryError::InvalidState(_))));
        let row = registry.get_job("job-f").expect("select").expect("row");
        assert_eq!(row.state, JobState::Completed, "the first settlement stands");
        assert_eq!(row.exit_code, Some(0), "and keeps its exit code");
        assert_eq!(row.settled_at_ms, Some(settled_at), "and its settlement instant");
        assert_eq!(
            registry.events_since(0, 100).expect("events").len(),
            events_before,
            "a refused write appends nothing"
        );

        // Reconcile is the one correction path, and it never moves the settlement instant.
        let corrected = registry
            .apply(Transition {
                job_id: "job-f".to_string(),
                expected_fencing_token: None,
                bump_fencing_token: true,
                state: JobState::Failed,
                exit_code: None,
                failure_class: Some("reconcile_gone".to_string()),
                incident_receipt_path: None,
                settle: true,
                event_kind: "reconciled".to_string(),
                event_payload_json: "{}".to_string(),
                now_ms: now + 3,
                allow_terminal: true,
            })
            .expect("reconcile may rewrite the terminal row");
        assert_eq!(corrected.state, JobState::Failed);
        assert_eq!(
            corrected.settled_at_ms,
            Some(settled_at),
            "settled_at_ms is write-once"
        );
        registry.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
