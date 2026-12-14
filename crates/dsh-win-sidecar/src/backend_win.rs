//! Production wiring for `win-broker` (spawn, log quota) and `win-probes` (health sampling).
//!
//! This module is the only place in the crate that names a sibling type. Every call below is a
//! frozen wave-1 interface from `docs/INTERFACES.md`:
//!
//! - `spawn_atomic(SpawnRequest) -> SpawnedProcess` for pipe-mode jobs (atomic `JOB_LIST`);
//! - `spawn_conpty(SpawnRequest, ConsoleSize) -> SpawnedConpty` for pseudo-console jobs;
//! - `LogSink::start(reader, log_path, cap, tx)` for the log pump and its quota signal;
//! - `sample_tree(job, root_pid, now_ms) -> HealthSample` for `query_health`;
//! - `run_broker_worker(requests, replies)` for the internal `--broker-worker` child.

use std::path::Path;
use std::sync::mpsc::Sender;

use sidecar_proto::{HealthSample, JobMode};
use win_broker::{
    close_conpty_on_thread, run_broker_worker, spawn_atomic, spawn_conpty, LogEvent, LogSink,
    SpawnRequest,
};
use win_ffi::conpty::{ConsoleSize, PseudoConsole};
use win_ffi::job::JobObject;

use crate::backend::{Backend, LogGuard, LogSignal, SpawnedChild, SpawnSpec};

/// Console geometry handed to `CreatePseudoConsole` (characters).
const CONPTY_COLUMNS: i16 = 120;
/// Console rows handed to `CreatePseudoConsole`.
const CONPTY_ROWS: i16 = 30;

/// The real backend: `win-broker` + `win-probes`.
pub struct WindowsBackend;

impl Backend for WindowsBackend {
    fn spawn(&self, spec: SpawnSpec, job: JobObject) -> Result<SpawnedChild, String> {
        let mode = spec.mode;
        let request = SpawnRequest {
            command: spec.command,
            cwd: spec.cwd,
            env: spec.env,
            job,
            mode,
        };
        match mode {
            JobMode::Pipe => {
                let spawned = spawn_atomic(request).map_err(|error| error.to_string())?;
                Ok(SpawnedChild {
                    pid: spawned.pid,
                    identity: spawned.identity,
                    job: spawned.job,
                    stdout: Some(spawned.stdout),
                    stderr: Some(spawned.stderr),
                    conpty_input: None,
                    conpty_console: None,
                })
            }
            JobMode::Conpty => {
                let spawned =
                    spawn_conpty(request, ConsoleSize::new(CONPTY_COLUMNS, CONPTY_ROWS))
                        .map_err(|error| error.to_string())?;
                Ok(SpawnedChild {
                    pid: spawned.pid,
                    identity: spawned.identity,
                    job: spawned.job,
                    stdout: Some(spawned.output),
                    stderr: None,
                    conpty_input: Some(spawned.input),
                    conpty_console: Some(spawned.console),
                })
            }
        }
    }

    fn start_log(
        &self,
        child: &mut SpawnedChild,
        log_path: &Path,
        cap: u64,
        signals: Sender<LogSignal>,
    ) -> Result<LogGuard, String> {
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| "spawn returned no stdout reader".to_string())?;
        let (event_tx, event_rx) = std::sync::mpsc::channel::<LogEvent>();
        let primary = LogSink::start(stdout, log_path, cap, event_tx)
            .map_err(|error| format!("log sink: {error}"))?;

        // Bridge `win-broker::LogEvent` onto this crate's backend-free `LogSignal`.
        let monitor = signals.clone();
        std::thread::Builder::new()
            .name("dsh-log-bridge".to_string())
            .stack_size(128 * 1024)
            .spawn(move || {
                for event in event_rx {
                    let signal = match event {
                        LogEvent::Bytes(total) => LogSignal::Bytes(total),
                        LogEvent::Quota => LogSignal::Quota { cap, written: 0 },
                        LogEvent::Ended { exit_code } => LogSignal::Ended { exit_code },
                    };
                    if monitor.send(signal).is_err() {
                        break;
                    }
                }
            })
            .map_err(|error| format!("log bridge thread: {error}"))?;

        match child.stderr.take() {
            Some(stderr) => {
                // stderr is merged into the same append-only log. Its sink keeps the pooled cap and
                // its own quota signal; its EOF is not authoritative for the job, so the events are
                // drained and dropped instead of settling the row.
                let (secondary_tx, secondary_rx) = std::sync::mpsc::channel::<LogEvent>();
                let secondary = LogSink::start(stderr, log_path, cap, secondary_tx)
                    .map_err(|error| format!("stderr log sink: {error}"))?;
                std::thread::Builder::new()
                    .name("dsh-log-stderr-drain".to_string())
                    .stack_size(128 * 1024)
                    .spawn(move || {
                        for event in secondary_rx {
                            if let LogEvent::Quota = event {
                                let _ = signals.send(LogSignal::Quota { cap, written: 0 });
                            }
                        }
                    })
                    .map_err(|error| format!("stderr drain thread: {error}"))?;
                Ok(LogGuard::new((primary, secondary)))
            }
            None => Ok(LogGuard::new(primary)),
        }
    }

    fn sample(&self, job: &JobObject, root_pid: u32, now_ms: i64) -> HealthSample {
        win_probes::sample_tree(job, root_pid, now_ms)
    }

    fn close_conpty(&self, console: PseudoConsole) {
        // `ClosePseudoConsole` blocks until the console thread drains; never block a request thread.
        let _ = close_conpty_on_thread(console);
    }
}

/// Run the helper broker child (`--broker-worker`) over the inherited stdin/stdout pipes.
pub fn run_helper_broker() -> Result<(), String> {
    // `BufReader<Stdin>` and `Stdout` are `Send`; the locked guards are not, and `Stdin` alone
    // does not implement `BufRead`.
    let requests = std::io::BufReader::new(std::io::stdin());
    run_broker_worker(requests, std::io::stdout()).map_err(|error| error.to_string())
}
