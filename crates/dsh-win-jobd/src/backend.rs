//! The single seam between the sidecar and its sibling crates.
//!
//! `win-broker` owns process creation (atomic `JOB_LIST`), the log sink and the helper child;
//! `win-probes` owns the six-signal health sample. Both are frozen by `docs/INTERFACES.md`, so the
//! sidecar talks to them through these three methods only, and the concrete implementation lives
//! in `backend_win.rs`.
//!
//! The trait keeps the registry, the pipe server and the stop ladder testable on their own.

use std::any::Any;
use std::path::Path;
use std::sync::mpsc::Sender;
use std::sync::Arc;

use jobd_proto::{HealthSample, JobMode, JobState};
use win_ffi::job::JobObject;
use win_ffi::process::ProcessIdentity;
use win_ffi::sys::OwnedHandle;

/// One spawn request handed to the broker.
pub struct SpawnSpec {
    /// Command line, already validated by the caller.
    pub command: String,
    /// Working directory that must already exist.
    pub cwd: std::path::PathBuf,
    /// Extra environment layered over the sidecar environment.
    pub env: Vec<(String, String)>,
    /// Pipe or ConPTY mode.
    pub mode: JobMode,
}

/// One spawned child: identity triple, job, and the reader ends of its stdio.
pub struct SpawnedChild {
    /// Root pid.
    pub pid: u32,
    /// Identity triple from the kernel (contract R6).
    pub identity: ProcessIdentity,
    /// The job the broker created the process inside.
    pub job: JobObject,
    /// Query handle to the root process, handed over at spawn time.
    ///
    /// Kept because the pid alone is not durable: a child that exits before anyone opens the pid
    /// leaves no process object to query, and its exit code is then unobtainable.
    pub process: Option<OwnedHandle>,
    /// stdout reader end.
    pub stdout: Option<OwnedHandle>,
    /// stderr reader end; None when the broker merged it into stdout.
    pub stderr: Option<OwnedHandle>,
    /// ConPTY host write end, when the job runs in a pseudo console.
    pub conpty_input: Option<OwnedHandle>,
    /// Pseudo console handle, closed on a dedicated thread at teardown.
    pub conpty_console: Option<win_ffi::conpty::PseudoConsole>,
}

/// Signals the log sink reports back to the session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogSignal {
    /// Absolute bytes written so far for this job.
    Bytes(u64),
    /// The configured cap was crossed; the job must stop with failure_class=quota.
    Quota {
        /// Configured cap in bytes.
        cap: u64,
        /// Bytes already written when the cap was crossed.
        written: u64,
    },
    /// The reader side reached end of file: the root process is gone.
    Ended {
        /// Exit code when the broker could observe it.
        exit_code: Option<i32>,
    },
}

/// Keeps a log sink alive for as long as the job runtime exists.
pub struct LogGuard {
    inner: Box<dyn Any + Send>,
}

impl LogGuard {
    /// Wrap a sibling-owned sink handle.
    pub fn new<T: Any + Send>(sink: T) -> Self {
        Self {
            inner: Box::new(sink),
        }
    }

    /// Downcast for tests and diagnostics.
    pub fn downcast_ref<T: Any>(&self) -> Option<&T> {
        self.inner.downcast_ref::<T>()
    }
}

/// Process control, log plumbing and health sampling.
pub trait Backend: Send + Sync + 'static {
    /// Create the child inside `job` and return its identity plus stdio readers.
    fn spawn(&self, spec: SpawnSpec, job: JobObject) -> Result<SpawnedChild, String>;

    /// Start the log writer for `child`; it reports progress through `signals`.
    fn start_log(
        &self,
        child: &mut SpawnedChild,
        log_path: &Path,
        cap: u64,
        signals: Sender<LogSignal>,
    ) -> Result<LogGuard, String>;

    /// Sample the six health signals for one job (never kills anything, R7/R8).
    fn sample(&self, job: &JobObject, root_pid: u32, now_ms: i64) -> HealthSample;

    /// Close a pseudo console off the calling thread (blocking Win32 call).
    fn close_conpty(&self, console: win_ffi::conpty::PseudoConsole);
}

/// Production backend: `win-broker` for spawn/log and `win-probes` for health sampling.
pub fn default_backend() -> Arc<dyn Backend> {
    Arc::new(crate::backend_win::WindowsBackend)
}

/// Run the internal helper broker child (`--broker-worker`).
///
/// The helper is spawned only by the server; `win-broker` duplicates the three stdio handles,
/// creates the child with `PARENT_PROCESS` + `HANDLE_LIST`, then closes the duplicates (R5).
pub fn run_helper_broker(control: Option<&str>) -> Result<(), String> {
    let _ = control;
    crate::backend_win::run_helper_broker()
}

/// Placeholder used while the sibling crates are still scaffolds.
///
/// It refuses to spawn (so no stray process can be created) and reports an idle all-zero sample,
/// so `query_health` still answers instead of hanging.
pub struct UnavailableBackend {
    /// Reason reported by `spawn`.
    pub reason: String,
}

impl Default for UnavailableBackend {
    fn default() -> Self {
        Self {
            reason: "backend unavailable: win-broker is not linked yet".to_string(),
        }
    }
}

impl Backend for UnavailableBackend {
    fn spawn(&self, _spec: SpawnSpec, _job: JobObject) -> Result<SpawnedChild, String> {
        Err(self.reason.clone())
    }

    fn start_log(
        &self,
        _child: &mut SpawnedChild,
        _log_path: &Path,
        _cap: u64,
        _signals: Sender<LogSignal>,
    ) -> Result<LogGuard, String> {
        Err(self.reason.clone())
    }

    fn sample(&self, _job: &JobObject, _root_pid: u32, now_ms: i64) -> HealthSample {
        HealthSample {
            state: JobState::Working,
            active_processes: 0,
            cpu_time_100ns: 0,
            io: jobd_proto::IoCounters::default(),
            root_handle_count: None,
            listening_ports: Vec::new(),
            wct_cycle: None,
            echo_input_disabled: None,
            drain3_novelty: None,
            sampled_at_ms: now_ms,
        }
    }

    fn close_conpty(&self, console: win_ffi::conpty::PseudoConsole) {
        // No conpty job can exist on this backend; dropping closes the handle.
        drop(console);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placeholder_backend_refuses_to_spawn() {
        let backend = UnavailableBackend::default();
        let job = JobObject::anonymous().expect("job object");
        assert!(backend.spawn(SpawnSpec {
            command: "cmd /c echo hi".to_string(),
            cwd: std::env::temp_dir(),
            env: Vec::new(),
            mode: JobMode::Pipe,
        }, job).is_err());
    }

    #[test]
    fn log_guard_wraps_and_downcasts() {
        let guard = LogGuard::new(41u32);
        assert_eq!(guard.downcast_ref::<u32>(), Some(&41));
        assert!(guard.downcast_ref::<u64>().is_none());
    }
}