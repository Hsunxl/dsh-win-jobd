//! `dsh-win-jobd` entry point: `--serve`, `--broker-worker`, `--version`.
//!
//! Exit codes are contractual (`docs/JOBD_CLI.md`): `0` clean shutdown, `2` bad arguments,
//! `3` the pipe is already owned by another sidecar for this profile, `4` registry open/migrate
//! failed. A `--serve` startup failure prints one JSON error line to stderr so a harness can tell
//! startup failure from a hang. Running inside an outer Job is a warning, not a failure: the
//! banner carries `job_nesting` and stderr gets one structured warning line (`docs/JOB_NESTING.md`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use dsh_win_jobd::args::{self, CliCommand, ExitCode, ServeArgs};
use dsh_win_jobd::backend;
use dsh_win_jobd::job_nesting::JobMembership;
use dsh_win_jobd::lockfile::LockFile;
use dsh_win_jobd::paths;
use dsh_win_jobd::pipe_server::{PipeServer, ServeError};
use dsh_win_jobd::session::{Session, SessionConfig};
use dsh_win_jobd::token;
use win_ffi::sys;

/// Shutdown flag published by the console control handler.
static SHUTDOWN: OnceLock<Arc<AtomicBool>> = OnceLock::new();

fn main() {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let code = run(&arguments);
    std::process::exit(code.code());
}

fn run(arguments: &[String]) -> ExitCode {
    let command = match args::parse(arguments) {
        Ok(command) => command,
        Err(error) => {
            eprintln!("dsh-win-jobd: {error}");
            return ExitCode::BadArguments;
        }
    };
    match command {
        CliCommand::Version => {
            println!(
                "dsh-win-jobd {} proto={}",
                env!("CARGO_PKG_VERSION"),
                dsh_win_jobd::PROTO_VERSION
            );
            ExitCode::Ok
        }
        CliCommand::BrokerWorker(worker) => match backend::run_helper_broker(worker.control.as_deref()) {
            Ok(()) => ExitCode::Ok,
            Err(detail) => {
                eprintln!("{}", json_error("broker_worker_failed", &detail));
                ExitCode::BadArguments
            }
        },
        CliCommand::Serve(serve) => serve_sidecar(serve),
    }
}

fn serve_sidecar(serve: ServeArgs) -> ExitCode {
    // Diagnostic only: detection never refuses service (docs/JOB_NESTING.md).
    let job_membership = JobMembership::detect_current();
    let pipe_name = match serve.pipe.as_deref() {
        Some(name) => paths::pipe_path(name),
        None => paths::resolve_pipe_name(),
    };
    let token_hex = match token::resolve_token(serve.token_file.as_deref()) {
        Ok(token_hex) => token_hex,
        Err(error) => {
            return startup_failure(ExitCode::BadArguments, "bad_token_file", &error.to_string());
        }
    };
    let config = SessionConfig {
        state_dir: serve.state_dir.clone(),
        pipe_name: pipe_name.clone(),
        token_hex: token_hex.clone(),
        pid: std::process::id(),
        user_hash: paths::owner_hash8(),
        stop_budget_ms: dsh_win_jobd::DEFAULT_STOP_BUDGET_MS.max(1),
    };
    let session = match Session::start_with_event_retention(
        config,
        backend::default_backend(),
        serve.timing(),
        serve.event_retention_max,
    ) {
        Ok(session) => session,
        Err(error) => {
            return startup_failure(ExitCode::RegistryFailed, "registry_failed", &error.to_string());
        }
    };

    let shutdown = Arc::new(AtomicBool::new(false));
    let server = Arc::new(PipeServer::new(
        Arc::clone(&session),
        pipe_name.clone(),
        token_hex.clone(),
        Arc::clone(&shutdown),
    ));
    let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<(), ServeError>>();
    let server_thread = {
        let server = Arc::clone(&server);
        std::thread::Builder::new()
            .name("dsh-pipe-accept".to_string())
            .spawn(move || server.serve_with_ready(Some(ready_tx)))
    };
    let server_thread = match server_thread {
        Ok(handle) => handle,
        Err(error) => {
            session.shutdown();
            return startup_failure(ExitCode::RegistryFailed, "thread_failed", &error.to_string());
        }
    };
    match ready_rx.recv_timeout(Duration::from_secs(15)) {
        Ok(Ok(())) => {}
        Ok(Err(ServeError::AlreadyOwned)) => {
            session.begin_shutdown();
            session.shutdown();
            return startup_failure(
                ExitCode::PipeOwned,
                "pipe_owned",
                "another sidecar already owns this pipe for the current profile",
            );
        }
        Ok(Err(error)) => {
            session.begin_shutdown();
            session.shutdown();
            let _ = server_thread.join();
            return startup_failure(ExitCode::RegistryFailed, "pipe_failed", &error.to_string());
        }
        Err(_) => {
            session.begin_shutdown();
            session.shutdown();
            let _ = server_thread.join();
            return startup_failure(ExitCode::RegistryFailed, "pipe_timeout", "pipe never became ready");
        }
    }

    let lock_path = LockFile::path_in(&serve.state_dir);
    let process_seq = win_ffi::process::process_identity(std::process::id())
        .map(|identity| identity.process_seq)
        .unwrap_or(0);
    let lock = LockFile {
        pid: std::process::id(),
        process_seq,
        pipe: pipe_name.clone(),
        token_hex: token_hex.clone(),
        proto_version: dsh_win_jobd::PROTO_VERSION,
    };
    if let Err(error) = lock.write(&lock_path) {
        session.shutdown();
        let _ = shutdown.swap(true, Ordering::SeqCst);
        let _ = server_thread.join();
        return startup_failure(ExitCode::RegistryFailed, "lock_file_failed", &error.to_string());
    }

    // Exactly one JSON line on stdout, then silence: harnesses parse this banner.
    let timing = serve.timing();
    let banner = serde_json::json!({
        "pipe": pipe_name,
        "token": token_hex,
        "lock": lock_path.to_string_lossy(),
        "pid": std::process::id(),
        "proto_version": dsh_win_jobd::PROTO_VERSION,
        "job_nesting": job_membership.banner_field(),
        "startup_grace_ms": timing.startup_grace_ms,
        "sample_memory": timing.sample_memory,
        "event_retention_max": serve.event_retention_max,
    });
    println!("{banner}");
    use std::io::Write;
    let _ = std::io::stdout().flush();

    // One structured JSON warning line, only when the daemon is nested or could not tell. Printed
    // after the banner so the startup-failure paths keep their JSON-error-first contract.
    if let Some(warning) = job_membership.diagnostic_line() {
        eprintln!("{warning}");
    }

    // Boot fingerprint on stderr, after the banner: every startup failure above prints one JSON
    // error line first, so this line may not exist on those paths. It reports the SQLite the
    // dynamic loader actually resolved and the timing the probe loop is really using.
    let engine = win_ffi::sqlite::engine_info()
        .map(|info| format!("{} ({})", info.libversion, info.module_path))
        .unwrap_or_else(|error| format!("unavailable: {error}"));
    eprintln!(
        "dsh-win-jobd: sqlite={} probe_ms={} lease_ms={} startup_grace_ms={} probe_memory={} event_retention_max={} state_dir={} pipe={pipe_name}",
        engine,
        timing.probe_interval_ms,
        timing.lease_ms,
        timing.startup_grace_ms,
        timing.sample_memory,
        serve.event_retention_max,
        serve.state_dir.display()
    );

    SHUTDOWN.set(Arc::clone(&shutdown)).ok();
    // Only the graceful handler is installed here. `stop::install_ctrl_handler` swallows
    // CTRL_C/CTRL_BREAK and returns TRUE, and Windows runs handlers last-in first-out: installing it
    // after this one would run *before* `console_ctrl_handler`, mark the event handled and leave the
    // flag unset, so Ctrl-C would neither shut the sidecar down nor reach the default action. The
    // swallowing handler belongs to the helper broker child (`run_helper_broker`), which must
    // outlive a stray console event; the sidecar converts that event into a clean shutdown instead.
    install_ctrl_handler();
    while !shutdown.load(Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(100));
    }
    session.begin_shutdown();
    shutdown.store(true, Ordering::SeqCst);
    let _ = server_thread.join();
    session.shutdown();
    ExitCode::Ok
}

/// One JSON error line, the shape harnesses parse on every startup failure.
fn json_error(code: &str, message: &str) -> String {
    serde_json::json!({ "error": code, "message": message }).to_string()
}

fn startup_failure(code: ExitCode, error: &str, message: &str) -> ExitCode {
    eprintln!("{}", json_error(error, message));
    code
}

/// Console control handler that turns Ctrl-C / Ctrl-Break into the clean shutdown below.
///
/// `TRUE` marks the two keyboard events handled so the default action cannot kill the sidecar mid
/// transaction, and the wait loop then calls `begin_shutdown`. Every other event returns `FALSE` so
/// console close, logoff and shutdown keep their default action instead of being swallowed.
unsafe extern "system" fn console_ctrl_handler(event: u32) -> sys::BOOL {
    if event != sys::CTRL_C_EVENT && event != sys::CTRL_BREAK_EVENT {
        return sys::FALSE;
    }
    if let Some(flag) = SHUTDOWN.get() {
        flag.store(true, Ordering::SeqCst);
    }
    sys::TRUE
}

fn install_ctrl_handler() {
    unsafe {
        sys::kernel32::SetConsoleCtrlHandler(Some(console_ctrl_handler), sys::TRUE);
    }
}
