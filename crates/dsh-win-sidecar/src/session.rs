//! Long-lived server state: configuration, the job runtime map and the notification hub.
//!
//! One `Session` per `--serve` process. It is shared (`Arc`) by the accept loop, every connection
//! thread and the per-job log monitors, so all mutable state sits behind `Mutex`/atomics and every
//! registry mutation still funnels through the one writer thread.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};

use sidecar_proto::JobMode;
use win_ffi::job::JobObject;
use win_ffi::process::ProcessIdentity;
use win_ffi::sys::OwnedHandle;

use crate::backend::{Backend, LogGuard, LogSignal};
use crate::hub::NotificationHub;
use crate::paths::paths_overlap;
use crate::registry::{Registry, RegistryError};

/// Default lease when `start_job.lease_ms` is omitted: five minutes.
pub const DEFAULT_LEASE_MS: u64 = 300_000;

/// Everything the server needs that is decided at startup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionConfig {
    /// Directory holding `registry.db` and `sidecar.lock.json`.
    pub state_dir: PathBuf,
    /// Fully qualified pipe name.
    pub pipe_name: String,
    /// Expected handshake token (64 lowercase hex characters).
    pub token_hex: String,
    /// This process id.
    pub pid: u32,
    /// Stable short hash of the current user, echoed by `hello`.
    pub user_hash: String,
    /// Total budget for the three-stage stop.
    pub stop_budget_ms: u64,
}

impl SessionConfig {
    /// Path of `registry.db` inside the state directory.
    pub fn registry_path(&self) -> PathBuf {
        self.state_dir.join(crate::REGISTRY_FILE)
    }

    /// Path of `sidecar.lock.json` inside the state directory.
    pub fn lock_path(&self) -> PathBuf {
        self.state_dir.join(crate::LOCK_FILE)
    }
}

/// Handle to one live job: its Job object, identity triple and log plumbing.
pub struct JobRuntime {
    /// Registry id.
    pub job_id: String,
    /// Execution mode.
    pub mode: JobMode,
    /// The Job object that owns the tree (contract R3: `KILL_ON_JOB_CLOSE`).
    pub job: JobObject,
    /// Root pid.
    pub root_pid: u32,
    /// Identity triple.
    pub identity: ProcessIdentity,
    /// Completion-port key of this job in the hub.
    pub notification_key: usize,
    /// Absolute log path.
    pub log_path: PathBuf,
    /// Hard byte cap.
    pub output_bytes_cap: u64,
    /// ConPTY input pipe, when the broker exposed one (used to write `0x03`).
    pub conpty_input: Mutex<Option<OwnedHandle>>,
    /// Pseudo console handle; closed off-thread at teardown.
    pub conpty_console: Mutex<Option<win_ffi::conpty::PseudoConsole>>,
    /// Query-only handle on the root process, kept so the exit code survives the pipe EOF.
    pub process: Mutex<Option<OwnedHandle>>,
    /// Keeps the log sink alive while the job runs.
    pub log_guard: Mutex<Option<LogGuard>>,
    /// Signals channel sender, kept open for the lifetime of the runtime.
    pub signals: Mutex<Option<Sender<LogSignal>>>,
    settled: AtomicBool,
}

impl JobRuntime {
    /// Build a runtime for one spawned child.
    pub fn new(
        job_id: String,
        mode: JobMode,
        job: JobObject,
        root_pid: u32,
        identity: ProcessIdentity,
        notification_key: usize,
        log_path: PathBuf,
        output_bytes_cap: u64,
        signals: Sender<LogSignal>,
    ) -> Self {
        Self {
            job_id,
            mode,
            job,
            root_pid,
            identity,
            notification_key,
            log_path,
            output_bytes_cap,
            conpty_input: Mutex::new(None),
            conpty_console: Mutex::new(None),
            process: Mutex::new(None),
            log_guard: Mutex::new(None),
            signals: Mutex::new(Some(signals)),
            settled: AtomicBool::new(false),
        }
    }

    /// First caller wins; later settlement attempts must be dropped.
    pub fn claim_settlement(&self) -> bool {
        !self.settled.swap(true, Ordering::SeqCst)
    }

    /// True once a settlement was claimed.
    pub fn is_settled(&self) -> bool {
        self.settled.load(Ordering::SeqCst)
    }

    /// Live process count of the tree, `0` when the query fails (the tree is gone).
    pub fn active_processes(&self) -> u32 {
        self.job.active_processes().unwrap_or(0)
    }

    /// Attach the ConPTY input pipe so the stop path can write `0x03`.
    pub fn set_conpty_input(&self, handle: OwnedHandle) {
        if let Ok(mut guard) = self.conpty_input.lock() {
            *guard = Some(handle);
        }
    }

    /// Store the pseudo console handle for teardown.
    pub fn set_conpty_console(&self, console: win_ffi::conpty::PseudoConsole) {
        if let Ok(mut guard) = self.conpty_console.lock() {
            *guard = Some(console);
        }
    }

    /// Keep a query-only handle on the root process for exit-code collection.
    pub fn set_process_handle(&self, handle: OwnedHandle) {
        if let Ok(mut guard) = self.process.lock() {
            *guard = Some(handle);
        }
    }

    /// Root exit code, or `None` while it still runs (`STILL_ACTIVE`) or when unreadable.
    pub fn exit_code(&self) -> Option<i32> {
        let guard = match self.process.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let handle = guard.as_ref()?;
        match win_ffi::process::exit_code(handle.handle()) {
            Ok(code) if code != win_ffi::sys::STILL_ACTIVE => Some(code as i32),
            _ => None,
        }
    }

    /// Take the pseudo console handle, if any, so it can be closed off-thread.
    pub fn take_conpty_console(&self) -> Option<win_ffi::conpty::PseudoConsole> {
        match self.conpty_console.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        }
    }
}

/// Why a session could not start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionError {
    /// Registry open/migrate failed (CLI exit code 4).
    Registry(String),
    /// Completion port or thread creation failed.
    Runtime(String),
    /// State directory could not be created.
    Io(String),
}

impl core::fmt::Display for SessionError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            SessionError::Registry(detail) => write!(f, "registry: {detail}"),
            SessionError::Runtime(detail) => write!(f, "runtime: {detail}"),
            SessionError::Io(detail) => write!(f, "io: {detail}"),
        }
    }
}

impl std::error::Error for SessionError {}

impl From<RegistryError> for SessionError {
    fn from(error: RegistryError) -> Self {
        SessionError::Registry(error.to_string())
    }
}

/// The shared server state.
pub struct Session {
    cfg: SessionConfig,
    registry: Arc<Registry>,
    backend: Arc<dyn Backend>,
    hub: Arc<NotificationHub>,
    jobs: Mutex<HashMap<String, Arc<JobRuntime>>>,
    next_key: AtomicUsize,
    shutting_down: AtomicBool,
}

impl Session {
    /// Open the registry, start the hub and return the shared session.
    pub fn new(cfg: SessionConfig, backend: Arc<dyn Backend>) -> Result<Arc<Self>, SessionError> {
        std::fs::create_dir_all(&cfg.state_dir)
            .map_err(|error| SessionError::Io(format!("create state dir: {error}")))?;
        let registry = Registry::open(&cfg.registry_path())?;
        let hub = NotificationHub::start().map_err(SessionError::Runtime)?;
        Ok(Arc::new(Self {
            cfg,
            registry: Arc::new(registry),
            backend,
            hub: Arc::new(hub),
            jobs: Mutex::new(HashMap::new()),
            next_key: AtomicUsize::new(1),
            shutting_down: AtomicBool::new(false),
        }))
    }

    /// Startup configuration.
    pub fn config(&self) -> &SessionConfig {
        &self.cfg
    }

    /// Registry handle.
    pub fn registry(&self) -> &Arc<Registry> {
        &self.registry
    }

    /// Backend seam (`win-broker` + `win-probes`).
    pub fn backend(&self) -> &Arc<dyn Backend> {
        &self.backend
    }

    /// Notification hub.
    pub fn hub(&self) -> &Arc<NotificationHub> {
        &self.hub
    }

    /// Allocate the next completion-port key.
    pub fn next_notification_key(&self) -> usize {
        self.next_key.fetch_add(1, Ordering::SeqCst)
    }

    /// Register a runtime after a successful spawn.
    pub fn insert_runtime(self: &Arc<Self>, runtime: Arc<JobRuntime>) {
        if let Ok(mut jobs) = self.jobs.lock() {
            jobs.insert(runtime.job_id.clone(), runtime);
        }
    }

    /// Look up a live runtime.
    pub fn runtime(&self, job_id: &str) -> Option<Arc<JobRuntime>> {
        self.jobs
            .lock()
            .ok()
            .and_then(|jobs| jobs.get(job_id).cloned())
    }

    /// Forget a runtime (the job settled, or its tree is gone).
    pub fn remove_runtime(&self, job_id: &str) -> Option<Arc<JobRuntime>> {
        self.jobs.lock().ok().and_then(|mut jobs| jobs.remove(job_id))
    }

    /// Every live runtime, in unspecified order.
    pub fn runtimes(&self) -> Vec<Arc<JobRuntime>> {
        self.jobs
            .lock()
            .map(|jobs| jobs.values().cloned().collect())
            .unwrap_or_default()
    }

    /// Contract §6: a quarantined `cwd_norm` prefix blocks `start_job`.
    ///
    /// Returns the quarantining path when the requested cwd overlaps it.
    pub fn quarantine_conflict(&self, cwd_norm: &str) -> Result<Option<String>, RegistryError> {
        for quarantined in self.registry.quarantined_cwd()? {
            if paths_overlap(&quarantined, cwd_norm) {
                return Ok(Some(quarantined));
            }
        }
        Ok(None)
    }

    /// Mark the process as shutting down (the accept loop then stops taking clients).
    pub fn begin_shutdown(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
    }

    /// True once a clean shutdown was requested.
    pub fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::SeqCst)
    }

    /// Stop the hub thread and the registry writer, in that order.
    pub fn shutdown(&self) {
        self.begin_shutdown();
        self.hub.shutdown();
        self.registry.shutdown();
    }

    /// State directory.
    pub fn state_dir(&self) -> &Path {
        &self.cfg.state_dir
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::UnavailableBackend;
    use crate::registry::tests_support::temp_dir;

    fn test_session(tag: &str) -> (PathBuf, Arc<Session>) {
        let dir = temp_dir(tag);
        let cfg = SessionConfig {
            state_dir: dir.clone(),
            pipe_name: "\\\\.\\pipe\\dsh-sidecar-test".to_string(),
            token_hex: "ab".repeat(32),
            pid: std::process::id(),
            user_hash: "deadbeef".to_string(),
            stop_budget_ms: 1_000,
        };
        let session = Session::new(cfg, Arc::new(UnavailableBackend::default())).expect("session");
        (dir, session)
    }

    #[test]
    fn session_opens_registry_and_hub() {
        let (dir, session) = test_session("session-open");
        assert!(session.config().registry_path().exists());
        assert!(session.runtimes().is_empty());
        assert!(session.next_notification_key() > 0);
        assert!(session.next_notification_key() < session.next_notification_key());
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn quarantine_conflict_uses_prefix_isolation() {
        let (dir, session) = test_session("session-quarantine");
        let now = crate::unix_ms_now();
        session
            .registry()
            .insert_job(crate::registry::NewJob {
                job_id: "job-q".to_string(),
                session_id: "s1".to_string(),
                workspace_id: None,
                command: "cmd /c echo q".to_string(),
                cwd: "C:/Work/Shared".to_string(),
                cwd_norm: crate::paths::normalize_cwd("C:/Work/Shared"),
                done_condition: String::new(),
                mode: JobMode::Pipe,
                log_path: "C:/Work/Shared/job.log".to_string(),
                output_bytes_cap: 1024,
                lease_expires_at_ms: now + 1_000,
                created_at_ms: now,
            })
            .expect("insert");
        session
            .registry()
            .apply(crate::registry::Transition {
                job_id: "job-q".to_string(),
                expected_fencing_token: None,
                bump_fencing_token: false,
                state: sidecar_proto::JobState::Uncertain,
                exit_code: None,
                failure_class: Some("stop_budget_exceeded".to_string()),
                incident_receipt_path: None,
                settle: false,
                event_kind: "uncertain".to_string(),
                event_payload_json: "{}".to_string(),
                now_ms: now + 1,
            })
            .expect("uncertain");

        assert_eq!(
            session.quarantine_conflict("c:\\work\\shared\\child").expect("query"),
            Some("c:\\work\\shared".to_string())
        );
        assert_eq!(
            session.quarantine_conflict("c:\\work\\sharedother").expect("query"),
            None
        );
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}