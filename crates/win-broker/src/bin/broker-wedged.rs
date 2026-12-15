//! Test fixture: a broker helper that accepts the control pipe and then stops serving.
//!
//! Usage: `broker-wedged --control <pipe-name>` (or `--control=<pipe-name>`).
//!
//! Environment:
//! - `DSH_BROKER_WEDGE`:
//!   - `never` (default) reads request lines and never answers (the reply side is wedged);
//!   - `never-reads` accepts the control pipe and never reads a byte (the helper is parked before
//!     its worker loop, so a write can block as well);
//!   - `after-ping` answers the first `{"op":"ping"}` line and then stops reading and answering.
//!   Any other value exits 2, so a typo cannot turn a wedge test into a fast failure.
//! - `DSH_BROKER_WEDGE_PID_FILE`: when set, the fixture writes its own pid there after the client
//!   connected. Tests use it to prove the helper existed, and to check that the timeout stopped it.
//!
//! The fixture never spawns a child and never creates a Job: it exists only to accept the control
//! pipe, optionally answer the first ping, and then be stopped by the reply-budget path under test.

use std::io::{Read, Write};
use std::time::Duration;

use win_ffi::pipe::{self, ConnectOutcome, IoStatus, NamedPipeOptions};
use win_ffi::sys::OwnedHandle;

/// Environment variable selecting the wedge mode.
const MODE_ENV: &str = "DSH_BROKER_WEDGE";
/// Environment variable naming the file that receives this process id.
const PID_FILE_ENV: &str = "DSH_BROKER_WEDGE_PID_FILE";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// Read every request line and never write a reply.
    Never,
    /// Accept the control pipe and never read from it at all.
    NeverReads,
    /// Answer the first `ping` line, then never read or answer again.
    AfterPing,
}

fn main() {
    let mode = mode_from_env();
    let Some(name) = control_pipe_argument() else {
        eprintln!("usage: broker-wedged --control <pipe-name>");
        std::process::exit(2);
    };
    // Same lifetime rule as the real helper: an owner that disappears takes this process with it.
    win_broker::broker::arm_parent_watchdog();
    let options = NamedPipeOptions {
        first_instance: true,
        overlapped: false,
        ..NamedPipeOptions::default()
    };
    let pipe = match pipe::create_named_pipe(&name, &options, None) {
        Ok(pipe) => pipe,
        Err(error) => {
            eprintln!("broker-wedged: create {name}: {error}");
            std::process::exit(2);
        }
    };
    match pipe::connect_named_pipe(pipe.handle(), None) {
        Ok(ConnectOutcome::Connected) | Ok(ConnectOutcome::AlreadyConnected) => {}
        Ok(ConnectOutcome::Pending) | Err(_) => std::process::exit(2),
    }
    write_pid_file();
    let mut stream = ControlStream(pipe);
    match mode {
        // A loop that drains requests but never writes a reply: the client's read side is the one
        // that hits the budget.
        Mode::Never => {
            read_and_ignore(&mut stream);
            return;
        }
        // Parked before the loop even reads: the client's write itself blocks until its deadline.
        Mode::NeverReads => {}
        Mode::AfterPing => answer_first_ping(&mut stream),
    }
    // Wedged from here on: neither reading nor answering, so only the client's reply budget can end
    // this process. Sleeping in a loop keeps the threads (including the parent watchdog) parked.
    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}

/// Drain request lines forever without writing anything.
fn read_and_ignore(stream: &mut ControlStream) {
    let mut buffer = [0u8; 512];
    loop {
        match stream.read(&mut buffer) {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

/// Read the first complete line; answer it only when it is a ping, and only in `after-ping` mode.
fn answer_first_ping(stream: &mut ControlStream) {
    let mut pending: Vec<u8> = Vec::new();
    let mut buffer = [0u8; 512];
    loop {
        let read = match stream.read(&mut buffer) {
            Ok(0) | Err(_) => return,
            Ok(read) => read,
        };
        pending.extend_from_slice(&buffer[..read]);
        let Some(position) = pending.iter().position(|byte| *byte == b'\n') else {
            continue;
        };
        let line = String::from_utf8_lossy(&pending[..position]).into_owned();
        let is_ping = serde_json::from_str::<serde_json::Value>(line.trim())
            .ok()
            .and_then(|value| value.get("op").and_then(|op| op.as_str()).map(str::to_string))
            .is_some_and(|op| op == "ping");
        if is_ping {
            let reply = serde_json::json!({
                "ok": true,
                "pid": std::process::id(),
                "last_error": 0,
            });
            let line = format!("{reply}\n");
            if stream.write_all(line.as_bytes()).is_err() {
                return;
            }
        }
        return;
    }
}

/// Read the mode from the environment; an unknown value is a configuration error, not a wedge.
fn mode_from_env() -> Mode {
    match std::env::var(MODE_ENV).as_deref() {
        Err(_) | Ok("never") => Mode::Never,
        Ok("never-reads") => Mode::NeverReads,
        Ok("after-ping") => Mode::AfterPing,
        Ok(other) => {
            eprintln!(
                "broker-wedged: unknown {MODE_ENV}={other}; expected never, never-reads or after-ping"
            );
            std::process::exit(2);
        }
    }
}

/// Publish this process id for the test, so it can check the helper really existed and is gone.
fn write_pid_file() {
    let Ok(path) = std::env::var(PID_FILE_ENV) else {
        return;
    };
    if path.is_empty() {
        return;
    }
    let _ = std::fs::write(path, std::process::id().to_string());
}

/// `--control <pipe>` or `--control=<pipe>` from this process' own command line.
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

/// Blocking byte stream over the control pipe handle.
struct ControlStream(OwnedHandle);

impl Read for ControlStream {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        match pipe::read(self.0.handle(), buffer, None) {
            Ok(IoStatus::Complete(read)) => Ok(read),
            Ok(IoStatus::Eof) => Ok(0),
            Ok(IoStatus::Pending) | Ok(IoStatus::Aborted) => Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "control pipe read did not complete",
            )),
            Err(error) => Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                error.to_string(),
            )),
        }
    }
}

impl Write for ControlStream {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        match pipe::write(self.0.handle(), buffer, None) {
            Ok(IoStatus::Complete(written)) => Ok(written),
            Ok(IoStatus::Eof) => Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "control pipe closed",
            )),
            Ok(other) => Err(std::io::Error::other(format!("control pipe write: {other:?}"))),
            Err(error) => Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                error.to_string(),
            )),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
