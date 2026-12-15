//! Long-lived server state: configuration, timing, the job runtime map, the notification hub and
//! the probe loop.
//!
//! One `Session` per `--serve` process. It is shared (`Arc`) by the accept loop, every connection
//! thread, the per-job log monitors and the probe thread, so all mutable state sits behind
//! `Mutex`/atomics and every registry mutation still funnels through the one writer thread.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::thread::JoinHandle;
use std::time::Duration;

use jobd_proto::{JobMode, JobState};
use win_ffi::job::JobObject;
use win_ffi::process::ProcessIdentity;
use win_ffi::sys::OwnedHandle;

use crate::backend::{Backend, LogGuard, LogSignal};
use crate::checkin::CheckinScheduler;
use crate::hub::{NotificationHub, WakeHub};
use crate::probe_loop::ProbeLoop;
use crate::paths::paths_overlap;
use crate::registry::{JobRow, Registry, RegistryError, Transition};

/// Default probe cadence when `--probe-interval-ms` is omitted (contract §4).
pub const DEFAULT_PROBE_INTERVAL_MS: u64 = 3_000;

/// Smallest accepted probe cadence (contract §4).
pub const MIN_PROBE_INTERVAL_MS: u64 = 50;

/// Default lease when neither `--lease-ms` nor `start_job.lease_ms` says otherwise (contract §4).
pub const DEFAULT_LEASE_MS: u64 = 15_000;

/// Smallest accepted lease (contract §4).
pub const MIN_LEASE_MS: u64 = 100;

/// Default startup grace window in milliseconds (`--startup-grace-ms`, wave 4).
pub const DEFAULT_STARTUP_GRACE_MS: u64 = 300_000;

/// Default cap on retained `job_events` rows (`--event-retention-max`, wave 5 §1.1).
///
/// The registry keeps the newest `n` rows; `0` disables pruning (unlimited).
pub const DEFAULT_EVENT_RETENTION_MAX: u64 = 50_000;

/// Idle cadence of the lease watchdog, in milliseconds.
///
/// It is also the upper bound on how long a renewed lease takes to pull a `suspected_stall` row
/// back to `working`: `renew_lease` on the wire only moves the deadline and bumps the token
/// (contract §6), so the watchdog is what restores the state.
pub const LEASE_POLL_MS: u64 = 500;

/// Longest single timer wait, so a shutdown never waits out a lease far in the future.
const LEASE_WAIT_CAP_MS: u64 = 250;

/// Everything the server needs that is decided at startup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionConfig {
    /// Directory holding `registry.db` and `jobd.lock.json`.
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

    /// Path of `jobd.lock.json` inside the state directory.
    pub fn lock_path(&self) -> PathBuf {
        self.state_dir.join(crate::LOCK_FILE)
    }
}

/// Lease and probe timing decided by the command line (contract §4).
///
/// Both values are clamped to their documented minimum, so a harness that passes a value below it
/// still gets a working sidecar instead of a startup failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimingConfig {
    /// Probe window in milliseconds.
    pub probe_interval_ms: u64,
    /// Lease handed to `start_job` when the request omits `lease_ms`, and extended by verdicts.
    pub lease_ms: u64,
    /// Startup grace window in milliseconds; `0` disables the grace (wave 4).
    pub startup_grace_ms: u64,
    /// Include the working-set memory probe in every probe window (`--probe-memory`, wave 4).
    pub sample_memory: bool,
}

impl Default for TimingConfig {
    fn default() -> Self {
        Self {
            probe_interval_ms: DEFAULT_PROBE_INTERVAL_MS,
            lease_ms: DEFAULT_LEASE_MS,
            startup_grace_ms: DEFAULT_STARTUP_GRACE_MS,
            sample_memory: false,
        }
    }
}

impl TimingConfig {
    /// Clamp both values to their contract minimums; wave 4 fields keep their defaults.
    pub fn clamped(probe_interval_ms: u64, lease_ms: u64) -> Self {
        Self {
            probe_interval_ms: probe_interval_ms.max(MIN_PROBE_INTERVAL_MS),
            lease_ms: lease_ms.max(MIN_LEASE_MS),
            ..Self::default()
        }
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
    stop_claimed: AtomicBool,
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
            stop_claimed: AtomicBool::new(false),
        }
    }

    /// Claim the settlement on behalf of a stop.
    ///
    /// A delivered polite signal now really ends the tree, so the log monitor would settle the row
    /// as `failed(exit_code: ...)` moments before the stop transition runs. The stop claims the row
    /// first and the monitor then drops its EOF settle, which keeps `cancelled` authoritative.
    pub fn claim_stop(&self) -> bool {
        !self.stop_claimed.swap(true, Ordering::SeqCst)
    }

    /// True once a stop owns this row's settlement.
    pub fn is_stop_claimed(&self) -> bool {
        self.stop_claimed.load(Ordering::SeqCst)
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
    timing: TimingConfig,
    registry: Arc<Registry>,
    backend: Arc<dyn Backend>,
    hub: Arc<NotificationHub>,
    jobs: Mutex<HashMap<String, Arc<JobRuntime>>>,
    next_key: AtomicUsize,
    shutting_down: AtomicBool,
    lease_watchdog_stop: Arc<AtomicBool>,
    lease_watchdog: Mutex<Option<JoinHandle<()>>>,
    checkin: Mutex<Option<CheckinScheduler>>,
    probe: OnceLock<Arc<ProbeLoop>>,
}

impl Session {
    /// Open the registry and the hub with the contract-default timing.
    pub fn new(cfg: SessionConfig, backend: Arc<dyn Backend>) -> Result<Arc<Self>, SessionError> {
        Self::start(cfg, backend, TimingConfig::default())
    }

    /// Open the registry, start the hub, the lease watchdog, the probe loop and the check-in
    /// scheduler.
    pub fn start(
        cfg: SessionConfig,
        backend: Arc<dyn Backend>,
        timing: TimingConfig,
    ) -> Result<Arc<Self>, SessionError> {
        Self::start_with_event_retention(
            cfg,
            backend,
            timing,
            DEFAULT_EVENT_RETENTION_MAX,
        )
    }

    /// Like [`Self::start`], with the `job_events` retention cap resolved from
    /// `--event-retention-max` (wave 5 §1.1): the registry prunes oldest rows to keep at most
    /// `event_retention_max` newest rows; `0` disables pruning.
    pub fn start_with_event_retention(
        cfg: SessionConfig,
        backend: Arc<dyn Backend>,
        timing: TimingConfig,
        event_retention_max: u64,
    ) -> Result<Arc<Self>, SessionError> {
        std::fs::create_dir_all(&cfg.state_dir)
            .map_err(|error| SessionError::Io(format!("create state dir: {error}")))?;
        let registry =
            Registry::open_with_event_retention(&cfg.registry_path(), event_retention_max)?;
        let hub = NotificationHub::start().map_err(SessionError::Runtime)?;
        let session = Arc::new(Self {
            cfg,
            timing,
            registry: Arc::new(registry),
            backend,
            hub: Arc::new(hub),
            jobs: Mutex::new(HashMap::new()),
            next_key: AtomicUsize::new(1),
            shutting_down: AtomicBool::new(false),
            lease_watchdog_stop: Arc::new(AtomicBool::new(false)),
            lease_watchdog: Mutex::new(None),
            checkin: Mutex::new(None),
            probe: OnceLock::new(),
        });
        session.start_lease_watchdog();
        session.start_probe_loop();
        session.start_checkin_scheduler();
        Ok(session)
    }

    /// Startup configuration.
    pub fn config(&self) -> &SessionConfig {
        &self.cfg
    }

    /// Lease and probe timing this session runs with (contract §4).
    pub fn timing(&self) -> TimingConfig {
        self.timing
    }

    /// The probe loop, once it started.
    pub fn probe(&self) -> Option<Arc<ProbeLoop>> {
        self.probe.get().cloned()
    }

    /// The in-process wake broadcast `monitor_job` blocks on.
    pub fn wake(&self) -> Arc<WakeHub> {
        self.registry.wake()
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

    /// Stop the probe loop, the check-in scheduler, the lease watchdog, the hub thread and the
    /// registry writer, in that order: all three timers write to the registry, so they must be
    /// joined before it closes.
    pub fn shutdown(&self) {
        self.begin_shutdown();
        if let Some(probe) = self.probe.get() {
            probe.stop();
        }
        self.stop_checkin_scheduler();
        self.stop_lease_watchdog();
        self.hub.shutdown();
        self.registry.shutdown();
    }

    /// Start the lease watchdog (contract R1).
    ///
    /// The thread only reads the registry and applies lease transitions, so it can never block a
    /// stop, and it holds a `Weak` so an abandoned session is not kept alive by its own watchdog.
    fn start_lease_watchdog(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let stop = Arc::clone(&self.lease_watchdog_stop);
        let spawned = std::thread::Builder::new()
            .name("dsh-lease-watchdog".to_string())
            .spawn(move || lease_watchdog_loop(weak, stop));
        match spawned {
            Ok(handle) => {
                if let Ok(mut slot) = self.lease_watchdog.lock() {
                    *slot = Some(handle);
                }
            }
            Err(error) => {
                eprintln!("dsh-win-jobd: lease watchdog did not start: {error}");
            }
        }
    }

    /// Start the probe loop (contract §3).
    fn start_probe_loop(self: &Arc<Self>) {
        let probe = ProbeLoop::start(self);
        if self.probe.set(probe).is_err() {
            eprintln!("dsh-win-jobd: probe loop was already started");
        }
    }

    /// Start the check-in scheduler (wave 4 §2), after the probe loop.
    fn start_checkin_scheduler(self: &Arc<Self>) {
        let scheduler = CheckinScheduler::start(self);
        match self.checkin.lock() {
            Ok(mut slot) => *slot = Some(scheduler),
            Err(poisoned) => *poisoned.into_inner() = Some(scheduler),
        }
    }

    /// Ask the check-in scheduler to stop and join it before the registry writer closes.
    fn stop_checkin_scheduler(&self) {
        let scheduler = match self.checkin.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(scheduler) = scheduler {
            scheduler.stop();
        }
    }

    /// Ask the lease watchdog to stop and wait for the pass it is in.
    fn stop_lease_watchdog(&self) {
        self.lease_watchdog_stop.store(true, Ordering::SeqCst);
        let handle = match self.lease_watchdog.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }

    /// State directory.
    pub fn state_dir(&self) -> &Path {
        &self.cfg.state_dir
    }
}

// ----------------------------------------------------------- lease watchdog ----

/// Body of the lease watchdog (contract R1).
///
/// Each pass expires the rows whose deadline has passed and restores the rows that were renewed
/// while marked `suspected_stall`, then arms an absolute UTC `SetWaitableTimer` deadline for the
/// earliest lease and blocks on the timer handle - never on a job handle (R2), never with a job
/// time limit (R1). A lease warns; it does not kill (R7/R8).
fn lease_watchdog_loop(session: Weak<Session>, stop: Arc<AtomicBool>) {
    let timer = win_ffi::timer::Timer::high_resolution();
    if let Err(error) = timer.as_ref() {
        eprintln!("dsh-win-jobd: lease watchdog has no waitable timer: {error}");
    }
    while !stop.load(Ordering::SeqCst) {
        let Some(session) = session.upgrade() else {
            return;
        };
        let now = crate::unix_ms_now();
        let next_wake = sweep_leases(&session, now);
        // Drop the handle before blocking so a stopping session is not kept alive by its own
        // watchdog.
        drop(session);
        let wait_ms = (next_wake - now).max(1) as u64;
        let bounded_ms = wait_ms.min(LEASE_WAIT_CAP_MS).max(1);
        match timer.as_ref() {
            Ok(timer) => {
                let deadline = crate::unix_ms_now().saturating_add(wait_ms as i64);
                let _ = timer.set_deadline_unix_ms(deadline, 0);
                let _ = timer.wait(bounded_ms as u32);
            }
            // Degraded mode (no timer): the same cadence, without the kernel deadline.
            Err(_) => std::thread::sleep(Duration::from_millis(bounded_ms)),
        }
    }
}

/// One watchdog pass; returns the absolute Unix-ms time of the next wake.
fn sweep_leases(session: &Session, now: i64) -> i64 {
    let mut next_wake = now.saturating_add(LEASE_POLL_MS as i64);
    let rows = match session.registry().unsettled_jobs() {
        Ok(rows) => rows,
        Err(error) => {
            eprintln!("dsh-win-jobd: lease watchdog cannot read the registry: {error}");
            return next_wake;
        }
    };
    for row in &rows {
        match row.state {
            JobState::Working if row.lease_expires_at_ms <= now => expire_lease(session, row, now),
            JobState::Working => next_wake = next_wake.min(row.lease_expires_at_ms),
            // `renew_lease` itself only moves the deadline and bumps the token, so a renewed
            // row leaves `suspected_stall` on the first pass that sees the new deadline.
            JobState::SuspectedStall if row.lease_expires_at_ms > now => {
                restore_lease(session, row, now)
            }
            _ => {}
        }
    }
    next_wake
}

/// Record `lease_expired` and move the row to `suspected_stall` (no kill: R7/R8).
///
/// The fencing CAS is the token read above, so a renewal or a stop that lands first wins and this
/// pass is dropped instead of overwriting newer state.
fn expire_lease(session: &Session, row: &JobRow, now: i64) {
    let payload = serde_json::json!({
        "state": JobState::SuspectedStall.as_str(),
        "previous_state": JobState::Working.as_str(),
        "lease_expires_at_ms": row.lease_expires_at_ms,
        "observed_at_ms": now,
        "late_by_ms": now.saturating_sub(row.lease_expires_at_ms),
        "killed": false,
    })
    .to_string();
    match session.registry().apply(Transition {
        job_id: row.job_id.clone(),
        expected_fencing_token: Some(row.fencing_token),
        bump_fencing_token: false,
        state: JobState::SuspectedStall,
        exit_code: None,
        failure_class: None,
        incident_receipt_path: None,
        settle: false,
        event_kind: "lease_expired".to_string(),
        event_payload_json: payload,
        now_ms: now,
        allow_terminal: false,
    }) {
        Ok(_) => eprintln!(
            "dsh-win-jobd: lease expired for job {} (deadline {}); no kill",
            row.job_id, row.lease_expires_at_ms
        ),
        // A concurrent renewal or stop owns the row now; the next pass re-reads it.
        Err(RegistryError::StaleFencingToken) => {}
        Err(error) => eprintln!("dsh-win-jobd: lease_expired transition failed: {error}"),
    }
}

/// Pull a `suspected_stall` row back to `working` after a successful `renew_lease`.
fn restore_lease(session: &Session, row: &JobRow, now: i64) {
    let payload = serde_json::json!({
        "state": JobState::Working.as_str(),
        "previous_state": JobState::SuspectedStall.as_str(),
        "lease_expires_at_ms": row.lease_expires_at_ms,
        "restored_at_ms": now,
    })
    .to_string();
    match session.registry().apply(Transition {
        job_id: row.job_id.clone(),
        expected_fencing_token: Some(row.fencing_token),
        bump_fencing_token: false,
        state: JobState::Working,
        exit_code: None,
        failure_class: None,
        incident_receipt_path: None,
        settle: false,
        event_kind: "lease_restored".to_string(),
        event_payload_json: payload,
        now_ms: now,
        allow_terminal: false,
    }) {
        Ok(_) => eprintln!(
            "dsh-win-jobd: lease renewed for job {}; back to working",
            row.job_id
        ),
        Err(RegistryError::StaleFencingToken) => {}
        Err(error) => eprintln!("dsh-win-jobd: lease_restored transition failed: {error}"),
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
            pipe_name: "\\\\.\\pipe\\dsh-jobd-test".to_string(),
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
                startup_grace_ms: 0,
                check_every_ms: None,
                expected_max_ms: None,
                next_check_due_ms: None,
                deadline_at_ms: None,
                progress_contract: None,
            })
            .expect("insert");
        session
            .registry()
            .apply(crate::registry::Transition {
                job_id: "job-q".to_string(),
                expected_fencing_token: None,
                bump_fencing_token: false,
                state: jobd_proto::JobState::Uncertain,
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
