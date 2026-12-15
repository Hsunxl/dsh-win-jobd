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
     lease_expires_at_ms, input_prompt_excerpt, health_json, created_at_ms, updated_at_ms, settled_at_ms";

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
    settled_at_ms INTEGER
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
            check_every_ms: None,
            expected_max_ms: None,
            next_check_due_ms: None,
            deadline_at_ms: None,
            progress_contract: None,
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
}

/// One requested state change; the registry applies CAS, the update and the event atomically.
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
    /// Open (or create) the registry at `path` and start the writer thread.
    ///
    /// Returns only after the schema is migrated, so a caller that gets `Ok` may assume the rows
    /// exist; a failure here is the CLI exit code 4 path.
    pub fn open(path: &Path) -> Result<Self, RegistryError> {
        let (tx, rx) = channel::<Message>();
        let (ready_tx, ready_rx) = channel::<Result<(), RegistryError>>();
        let owned_path = path.to_path_buf();
        let join = std::thread::Builder::new()
            .name("dsh-registry-writer".to_string())
            .spawn(move || writer_loop(&owned_path, rx, ready_tx))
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

    /// Open a registry under `state_dir/registry.db`.
    pub fn open_in(state_dir: &Path) -> Result<Self, RegistryError> {
        std::fs::create_dir_all(state_dir)
            .map_err(|error| RegistryError::Db(format!("create state dir: {error}")))?;
        Self::open(&state_dir.join(crate::REGISTRY_FILE))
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

fn writer_loop(path: &Path, rx: Receiver<Message>, ready: Sender<Result<(), RegistryError>>) {
    let mut conn = match RegistryConn::open(path) {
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
}

impl RegistryConn {
    /// Open the database, apply the contract pragmas and migrate the schema.
    pub fn open(path: &Path) -> Result<Self, RegistryError> {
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
        Ok(Self { db })
    }

    /// Apply every mutation of `body` inside one `BEGIN IMMEDIATE` transaction.
    fn in_transaction<T, F>(&mut self, body: F) -> Result<T, RegistryError>
    where
        F: FnOnce(&Db) -> Result<T, RegistryError>,
    {
        self.db.exec("BEGIN IMMEDIATE;").map_err(RegistryError::from)?;
        match body(&self.db) {
            Ok(value) => {
                self.db.exec("COMMIT;").map_err(RegistryError::from)?;
                Ok(value)
            }
            Err(error) => {
                let _ = self.db.exec("ROLLBACK;");
                Err(error)
            }
        }
    }

    /// Insert the pre-spawn row and its `registered` event.
    pub fn insert_job(&mut self, job: &NewJob) -> Result<JobRow, RegistryError> {
        let sql = format!(
            "INSERT INTO jobs (job_id, session_id, workspace_id, command, cwd, cwd_norm, \
             done_condition, mode, log_path, output_bytes_written, output_bytes_cap, \
             output_rotated, root_pid, process_seq, creation_time_100ns, state, exit_code, \
             failure_class, incident_receipt_path, fencing_token, lease_expires_at_ms, \
             input_prompt_excerpt, health_json, created_at_ms, updated_at_ms, settled_at_ms) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        );
        let mode = mode_str(job.mode);
        self.in_transaction(|db| {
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
            append_event(db, &job.job_id, job.created_at_ms, 1, "registered", &payload)?;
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
            append_event(db, job_id, now_ms, row.fencing_token, "working", &payload)?;
            fetch_job(db, job_id)?.ok_or_else(|| RegistryError::NotFound(job_id.to_string()))
        })
    }

    /// Apply one transition atomically: CAS, row update, event append.
    pub fn apply(&mut self, transition: &Transition) -> Result<JobRow, RegistryError> {
        let job_id = transition.job_id.clone();
        let now_ms = transition.now_ms;
        self.in_transaction(|db| {
            let row = fetch_job(db, &job_id)?
                .ok_or_else(|| RegistryError::NotFound(job_id.clone()))?;
            if let Some(expected) = transition.expected_fencing_token {
                if expected != row.fencing_token {
                    return Err(RegistryError::StaleFencingToken);
                }
            }
            let next_token = if transition.bump_fencing_token {
                row.fencing_token + 1
            } else {
                row.fencing_token
            };
            let settled_at = if transition.settle { Some(now_ms) } else { None };
            let mut stmt = db
                .prepare(
                    "UPDATE jobs SET state = ?, exit_code = COALESCE(?, exit_code), \
                     failure_class = COALESCE(?, failure_class), \
                     incident_receipt_path = COALESCE(?, incident_receipt_path), \
                     settled_at_ms = COALESCE(?, settled_at_ms), fencing_token = ?, \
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
                binder.int(now_ms)?;
                binder.text(&job_id)?;
                binder.finish()?;
            }
            drop(stmt);
            append_event(
                db,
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
            let mut stmt = db
                .prepare(
                    "UPDATE jobs SET state = ?, fencing_token = ?, \
                     lease_expires_at_ms = COALESCE(?, lease_expires_at_ms), \
                     input_prompt_excerpt = CASE WHEN ? THEN NULL ELSE COALESCE(?, input_prompt_excerpt) END, \
                     health_json = COALESCE(?, health_json), \
                     failure_class = COALESCE(?, failure_class), \
                     incident_receipt_path = COALESCE(?, incident_receipt_path), \
                     settled_at_ms = COALESCE(?, settled_at_ms), updated_at_ms = ? \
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
                binder.text(&job_id)?;
                binder.finish()?;
            }
            drop(stmt);
            append_event(
                db,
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
    pub fn record_output(
        &mut self,
        job_id: &str,
        total_bytes: u64,
        rotated: bool,
        now_ms: i64,
    ) -> Result<(), RegistryError> {
        let mut stmt = self
            .db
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
    }

    /// Append one event using the row's current fencing token.
    pub fn record_event(
        &mut self,
        job_id: &str,
        kind: &str,
        payload_json: &str,
        now_ms: i64,
    ) -> Result<(), RegistryError> {
        self.in_transaction(|db| {
            let row = fetch_job(db, job_id)?
                .ok_or_else(|| RegistryError::NotFound(job_id.to_string()))?;
            append_event(db, job_id, now_ms, row.fencing_token, kind, payload_json)
        })
    }

    /// Persist the latest health sample.
    pub fn record_health(
        &mut self,
        job_id: &str,
        health_json: &str,
        now_ms: i64,
    ) -> Result<(), RegistryError> {
        let mut stmt = self
            .db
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
            append_event(db, job_id, now_ms, next_token, "lease_renewed", &payload)?;
            Ok((next_token, deadline))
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
            append_event(db, job_id, now_ms, row.fencing_token, "removed", &payload)?;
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
    Ok(())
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
            })
            .expect("complete dead");
        let unsettled = registry.unsettled_jobs().expect("unsettled");
        assert_eq!(unsettled.len(), 1);
        assert_eq!(unsettled[0].job_id, "job-live");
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
}
