//! Production wiring for `win-broker` (spawn, log quota) and `win-probes` (health sampling).
//!
//! This module is the only place in the crate that names a sibling type. Every call below is a
//! frozen interface from `docs/INTERFACES.md`:
//!
//! - `spawn_atomic(SpawnRequest) -> SpawnedProcess` for the in-process fallback path;
//! - `spawn_conpty(SpawnRequest, ConsoleSize) -> SpawnedConpty` for pseudo-console jobs;
//! - `LogSink::start(reader, log_path, cap, tx)` for the log pump and its quota signal;
//! - `sample_tree(job, root_pid, now_ms) -> HealthSample` for `query_health`;
//! - `wct_tree_walk(job, root_pid, cursor) -> WctTreeWalk` for the rotating wait-chain walk;
//! - `run_broker_worker(requests, replies)` for the internal `--broker-worker` child.
//!
//! Pipe-mode spawns go through one long-lived helper broker child (contract R5): the sidecar lives
//! in no Job here, but a child created in-process would still be born from the process that holds
//! the Job bookkeeping, and only a Job-free helper can hand a child a `JOB_LIST` without also
//! dragging it into a Job of the helper's own. ConPTY jobs stay in-process: the pseudo console is a
//! handle this process must own anyway, and no `JOB_LIST` handoff is involved.

use std::path::Path;
use std::sync::mpsc::Sender;
use std::sync::{Mutex, OnceLock};

use jobd_proto::{HealthSample, JobMode};
use win_broker::broker::{BrokerClient, BrokerWorkerSpec, ControlChannel, PipeSpawn};
use win_broker::{
    close_conpty_on_thread, run_broker_worker, spawn_atomic, spawn_conpty, LogEvent, LogSink,
    SpawnRequest,
};
use win_ffi::conpty::ConsoleSize;
use win_ffi::job::JobObject;
use win_ffi::pipe::create_pipe;
use win_ffi::process::ProcessIdentity;

use crate::backend::{Backend, LogGuard, LogSignal, SpawnedChild, SpawnSpec, WctWalk};

/// Console geometry handed to `CreatePseudoConsole` (characters).
const CONPTY_COLUMNS: i16 = 120;
/// Console rows handed to `CreatePseudoConsole`.
const CONPTY_ROWS: i16 = 30;

/// Environment switch that puts pipe-mode spawns back on the in-process path.
///
/// It exists for diagnosis only (a helper that cannot be started on a machine still leaves the
/// sidecar able to run), and it is deliberately an environment variable rather than a CLI flag: the
/// `--serve` command line is frozen and `--serve` must default to the broker.
const IN_PROCESS_SWITCH: &str = "DSH_JOBD_SPAWN";
/// Value of [`IN_PROCESS_SWITCH`] that selects the in-process path.
const IN_PROCESS_VALUE: &str = "inproc";

/// The helper broker, started on first pipe-mode spawn and reused until the process exits.
static BROKER: OnceLock<Mutex<Option<BrokerClient>>> = OnceLock::new();

/// The real backend: `win-broker` + `win-probes`.
pub struct WindowsBackend;

impl Backend for WindowsBackend {
    fn spawn(&self, spec: SpawnSpec, job: JobObject) -> Result<SpawnedChild, String> {
        let mode = spec.mode;
        match mode {
            JobMode::Pipe => {
                if in_process_fallback() {
                    return spawn_pipe_in_process(spec, job);
                }
                spawn_pipe_through_broker(spec, job)
            }
            JobMode::Conpty => {
                let request = SpawnRequest {
                    command: spec.command,
                    cwd: spec.cwd,
                    env: spec.env,
                    job,
                    mode,
                };
                let spawned =
                    spawn_conpty(request, ConsoleSize::new(CONPTY_COLUMNS, CONPTY_ROWS))
                        .map_err(|error| error.to_string())?;
                Ok(SpawnedChild {
                    pid: spawned.pid,
                    identity: spawned.identity,
                    job: spawned.job,
                    process: Some(spawned.process),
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

    fn walk_wct(&self, job: &JobObject, root_pid: u32, cursor: usize) -> WctWalk {
        let walk = win_probes::wct_tree_walk(job, root_pid, cursor);
        WctWalk {
            threads_seen: walk.threads_seen,
            threads_walked: walk.threads_walked,
            threads_failed: walk.threads_failed,
            cycle: walk.cycle,
            note: walk.note,
            cursor: walk.cursor,
            batch: walk.batch,
        }
    }

    fn close_conpty(&self, console: win_ffi::conpty::PseudoConsole) {
        // `ClosePseudoConsole` blocks until the console thread drains; never block a request thread.
        let _ = close_conpty_on_thread(console);
    }
}

// ------------------------------------------------------- pipe-mode spawns ----

/// True when pipe-mode spawns must stay in this process.
///
/// Two cases, both deliberate:
/// - a unit test of this crate, where `std::env::current_exe()` is the libtest harness and cannot
///   act as a `--broker-worker` child (the integration tests and `--serve` link the library
///   without `cfg(test)` and always use the helper);
/// - the diagnostic environment switch, for a machine where the helper cannot be started at all.
pub fn in_process_fallback() -> bool {
    cfg!(test)
        || matches!(std::env::var(IN_PROCESS_SWITCH), Ok(value) if value.eq_ignore_ascii_case(IN_PROCESS_VALUE))
}

/// Spawn one pipe-mode child through the helper broker (the `--serve` default).
///
/// The three child ends are created here - they have to be, the parent read ends are what this
/// process feeds to the log sink - and then handed to the helper, which duplicates them into its own
/// table, creates the child with `JOB_LIST` + `HANDLE_LIST` + `PARENT_PROCESS`, and closes its
/// duplicates. The sidecar keeps no copy of a child end: an open write end here would keep the stdout
/// pipe from ever reporting end-of-file, and a stop would then wait out its whole budget.
fn spawn_pipe_through_broker(spec: SpawnSpec, job: JobObject) -> Result<SpawnedChild, String> {
    let (stdin_read, stdin_write) =
        create_pipe(0, false).map_err(|error| format!("stdin pipe: {error}"))?;
    let (stdout_read, stdout_write) =
        create_pipe(0, false).map_err(|error| format!("stdout pipe: {error}"))?;
    let (stderr_read, stderr_write) =
        create_pipe(0, false).map_err(|error| format!("stderr pipe: {error}"))?;

    let request = PipeSpawn {
        command: &spec.command,
        cwd: &spec.cwd,
        env: &spec.env,
        job: job.handle(),
        stdio: [
            stdin_read.handle(),
            stdout_write.handle(),
            stderr_write.handle(),
        ],
        flags: win_broker::default_creation_flags(JobMode::Pipe),
    };
    let spawned = with_broker(|client| client.spawn_pipe(request));
    // The child owns its ends now, and the handoff duplicates are gone either way.
    drop(stdin_read);
    drop(stdin_write);
    drop(stdout_write);
    drop(stderr_write);
    let spawned = spawned?;
    let reply = &spawned.reply;
    if !reply.ok {
        return Err(reply.error.clone().unwrap_or_else(|| {
            format!("helper broker rejected the spawn (error {})", reply.last_error)
        }));
    }
    let identity = ProcessIdentity {
        pid: reply.pid,
        process_seq: reply.process_seq.unwrap_or(0),
        creation_time_100ns: reply.creation_time_100ns.unwrap_or(0),
    };
    if identity.pid == 0 || identity.process_seq == 0 || identity.creation_time_100ns == 0 {
        // Without the triple the tree cannot be fenced (contract R6): kill it instead of adopting it.
        {
            let _fence = win_broker::fence::LAUNCH_GATE.terminate_scope();
            let _ = job.terminate(1);
        }
        return Err("helper broker reply carried no identity triple; the job was terminated".to_string());
    }
    Ok(SpawnedChild {
        pid: reply.pid,
        identity,
        job,
        process: spawned.process,
        stdout: Some(stdout_read),
        stderr: Some(stderr_read),
        conpty_input: None,
        conpty_console: None,
    })
}

/// Spawn one pipe-mode child in this process (diagnostic fallback only).
fn spawn_pipe_in_process(spec: SpawnSpec, job: JobObject) -> Result<SpawnedChild, String> {
    let request = SpawnRequest {
        command: spec.command,
        cwd: spec.cwd,
        env: spec.env,
        job,
        mode: JobMode::Pipe,
    };
    let spawned = spawn_atomic(request).map_err(|error| error.to_string())?;
    Ok(SpawnedChild {
        pid: spawned.pid,
        identity: spawned.identity,
        job: spawned.job,
        process: Some(spawned.process),
        stdout: Some(spawned.stdout),
        stderr: Some(spawned.stderr),
        conpty_input: None,
        conpty_console: None,
    })
}

// --------------------------------------------------------- helper broker ----

/// The helper slot; `None` means "not started yet, or stopped".
fn broker_slot() -> &'static Mutex<Option<BrokerClient>> {
    BROKER.get_or_init(|| Mutex::new(None))
}

/// Run one action against the live helper, starting it when needed.
///
/// The slot is a mutex because a handle handoff is process-global: two concurrent spawns that
/// duplicated by handle value without serialising could hand a child the other spawn's stdout.
/// The helper serialises its own side with the same reasoning (see `win-broker`'s spawn lock).
fn with_broker<T>(
    action: impl FnOnce(&mut BrokerClient) -> Result<T, win_broker::BrokerError>,
) -> Result<T, String> {
    let mut slot = broker_slot()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if slot.as_mut().is_some_and(|client| !client.is_alive()) {
        // A helper that exited cannot serve; dropping the client is safe and frees its handles.
        *slot = None;
    }
    if slot.is_none() {
        let client = BrokerClient::start(worker_spec()?)
            .map_err(|error| format!("helper broker start: {error}"))?;
        *slot = Some(client);
    }
    let client = slot.as_mut().expect("the helper was just started");
    match action(client) {
        Ok(value) => Ok(value),
        Err(error) => {
            let detail = error.to_string();
            // A helper that died mid-request is replaced by the next call.
            if !client.is_alive() {
                *slot = None;
            }
            Err(format!("helper broker: {detail}"))
        }
    }
}

/// How to start this executable as the helper child.
fn worker_spec() -> Result<BrokerWorkerSpec, String> {
    let program = std::env::current_exe()
        .map_err(|error| format!("helper broker: cannot resolve the sidecar executable: {error}"))?;
    Ok(BrokerWorkerSpec {
        program,
        args: vec!["--broker-worker".to_string()],
        env: Vec::new(),
        control: ControlChannel::CliArgument("--control"),
    })
}

/// Process id of the helper broker, once it exists.
///
/// Exposed for gates and diagnostics: the helper is a child of this process and its handle counts
/// are part of the release contract (`G1`).
pub fn broker_child_pid() -> Option<u32> {
    let slot = broker_slot().lock().ok()?;
    slot.as_ref().map(BrokerClient::pid)
}

/// Stop the helper broker, if one is running.
///
/// `BrokerClient::drop` asks the helper to shut down and stops it outright when it does not answer.
/// A `--serve` process also ends the helper without calling this: the helper's watchdog exits it as
/// soon as the parent process object is signaled.
pub fn shutdown_broker() {
    let mut slot = broker_slot()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    *slot = None;
}

// ---------------------------------------------------- broker worker child ----

/// Run the helper broker child (`--broker-worker`).
///
/// Two transports are accepted: a control pipe named by `--control` (what the sidecar uses, so the
/// protocol never shares the child's stdout) and the inherited stdin/stdout pair (the documented
/// `--broker-worker` shape, kept so the child stays runnable by hand).
pub fn run_helper_broker() -> Result<(), String> {
    // A stray console control event aimed at the shared console must never kill the helper: it owns
    // the only path that can create a Job-free child, and its death would fail every later spawn.
    crate::stop::install_ctrl_handler();
    if let Some(name) = control_pipe_argument() {
        return win_broker::broker::serve_control_pipe(&name).map_err(|error| error.to_string());
    }
    // `BufReader<Stdin>` and `Stdout` are `Send`; the locked guards are not, and `Stdin` alone
    // does not implement `BufRead`.
    let requests = std::io::BufReader::new(std::io::stdin());
    run_broker_worker(requests, std::io::stdout()).map_err(|error| error.to_string())
}

/// Read `--control <pipe>` out of this process' own command line.
///
/// `main.rs` already parses the flag and hands it to `backend::run_helper_broker(control)`, but that
/// seam is frozen (`docs/INTERFACES.md`) and drops the value, so the worker reads its own argv. The
/// flag is part of the documented CLI surface, and this function is its only consumer.
fn control_pipe_argument() -> Option<String> {
    let mut args = std::env::args().skip(1);
    while let Some(argument) = args.next() {
        if let Some(value) = argument.strip_prefix("--control=") {
            if !value.is_empty() {
                return Some(value.to_string());
            }
        }
        if argument == "--control" {
            return args.next().filter(|value| !value.is_empty());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows_backend_maps_the_real_walk_fields_one_to_one() {
        let job = JobObject::anonymous().expect("job object");
        let walk = WindowsBackend.walk_wct(&job, 0, 0);
        assert_eq!(walk.threads_seen, 0);
        assert_eq!(walk.threads_walked, 0);
        assert_eq!(walk.threads_failed, 0);
        assert_eq!(walk.cycle, None);
        assert_eq!(walk.cursor, 0);
        assert_eq!(walk.batch, 0);
        assert!(walk.note.starts_with("wct:"), "{}", walk.note);
        assert!(walk.note.contains("no live processes"), "{}", walk.note);
    }
}
