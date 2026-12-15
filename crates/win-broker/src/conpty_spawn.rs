//! ConPTY mode: a pseudo console, the child born into its Job, and the host-side pipe ends.
//!
//! Contract R4 shapes every decision here:
//!
//! - no `CREATE_NEW_PROCESS_GROUP` (a console control event would collide with the pseudo console);
//! - interrupt instead of a control event, by writing the `0x03` byte to the console input pipe;
//! - the parent closes its copies of the console input *read* side and console output *write* side
//!   immediately after `CreatePseudoConsole`, which is what lets the host see EOF;
//! - `ClosePseudoConsole` runs on a dedicated thread, because it blocks until every attached
//!   client detaches and would otherwise stall the sidecar event loop.

use std::thread::JoinHandle;

use jobd_proto::JobMode;
use win_ffi::conpty::{ConsoleSize, PseudoConsole};
use win_ffi::pipe::{self, create_pipe, IoStatus};
use win_ffi::process::{identity_from_handle, spawn_with_attributes, ProcessIdentity, SpawnOptions};
use win_ffi::process::StdHandles;
use win_ffi::sys::{self, Handle, OwnedHandle};

use crate::error::BrokerError;
use crate::spawn::{cwd_string, environment_block, SpawnRequest};

/// The byte a ConPTY client receives for an interrupt: `Ctrl+C` typed into the console.
pub const CONPTY_INTERRUPT_BYTE: u8 = 0x03;

/// `CREATE_*` flags for a ConPTY child.
///
/// Unicode environment because the environment block is UTF-16, and `EXTENDED_STARTUPINFO_PRESENT`
/// because the call always carries an attribute list (`JOB_LIST`, `PSEUDOCONSOLE`). Deliberately
/// absent: `CREATE_NEW_PROCESS_GROUP` (R4) and `CREATE_NO_WINDOW` (the pseudo console *is* the
/// console).
pub const fn conpty_creation_flags() -> u32 {
    sys::CREATE_UNICODE_ENVIRONMENT | sys::EXTENDED_STARTUPINFO_PRESENT
}

/// A ConPTY child plus the handles the host side owns.
pub struct SpawnedConpty {
    /// Root pid.
    pub pid: u32,
    /// Identity triple, read before the process can exit.
    pub identity: ProcessIdentity,
    /// The Job the child joined atomically.
    pub job: win_ffi::job::JobObject,
    /// Handle to the child, so the exit code stays readable after a fast exit.
    pub process: OwnedHandle,
    /// The pseudo console; hand it to [`close_conpty_on_thread`] at teardown.
    pub console: PseudoConsole,
    /// Host write end: bytes written here become console input.
    pub input: OwnedHandle,
    /// Host read end: console output comes out here.
    pub output: OwnedHandle,
}

impl core::fmt::Debug for SpawnedConpty {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("SpawnedConpty")
            .field("pid", &self.pid)
            .field("identity", &self.identity)
            .field("console", &self.console)
            .finish()
    }
}

/// Create a pseudo console and spawn one child attached to it, atomically inside `req.job`.
///
/// `req.mode` must be [`JobMode::Conpty`]; pipe-mode jobs go through
/// [`crate::spawn::spawn_atomic`].
pub fn spawn_conpty(req: SpawnRequest, size: ConsoleSize) -> Result<SpawnedConpty, BrokerError> {
    if req.mode != JobMode::Conpty {
        return Err(BrokerError::InvalidRequest(
            "spawn_conpty requires mode = conpty".to_string(),
        ));
    }
    if req.command.trim().is_empty() {
        return Err(BrokerError::InvalidRequest("command is empty".to_string()));
    }
    let cwd = cwd_string(&req.cwd)?;
    // Same fence as the pipe path: the launch must not straddle a terminate.
    let _fence = crate::fence::LAUNCH_GATE.spawn_scope();
    let environment = environment_block(&req.env)?;

    // Two pipes: console input (we write, the console reads) and console output (the console
    // writes, we read). Both are non-inheritable; the pseudo console owns its ends.
    let (console_input, host_input) = create_pipe(0, false)?;
    let (host_output, console_output) = create_pipe(0, false)?;
    let console = PseudoConsole::create(console_input.handle(), console_output.handle(), size, 0)?;
    // R4: the parent side drops its copies the moment the console exists. `CreatePseudoConsole`
    // duplicated both handles internally, so nothing is lost and the host sees EOF on the way out.
    drop(console_input);
    drop(console_output);

    let options = SpawnOptions {
        application_name: None,
        command_line: req.command.clone(),
        current_directory: Some(cwd),
        creation_flags: conpty_creation_flags(),
        inherit_handles: false,
        // `STARTF_USESTDHANDLES` with three null handles is what makes the console host install
        // the pseudo console as the child standard handles. Leaving the flag out makes the child
        // run with dead handles on this host (measured on 10.0.26300.10251: exit 0, no output,
        // while `echo x > CONOUT$` still renders), and inheritance stays off so nothing else
        // leaks into the child.
        std_handles: Some(StdHandles {
            input: Handle::NULL,
            output: Handle::NULL,
            error: Handle::NULL,
        }),
        environment: Some(environment),
        job_list: vec![req.job.handle()],
        parent_process: None,
        handle_list: Vec::new(),
        pseudo_console: Some(console.handle()),
    };

    let child = spawn_with_attributes(&options)?;
    let pid = child.pid;
    let identity = identity_from_handle(child.process_handle(), pid)?;
    let process = child.take_process();

    Ok(SpawnedConpty {
        pid,
        identity,
        job: req.job,
        process,
        console,
        input: host_input,
        output: host_output,
    })
}

/// Close a pseudo console on its own thread.
///
/// `ClosePseudoConsole` blocks until the last attached client detaches, so it must never run on the
/// sidecar event loop (contract R4). The returned join handle lets a test wait for the close.
///
/// Panics only when the OS refuses to create a thread at all; there is no useful fallback, because
/// closing the console inline is exactly the stall this function exists to avoid.
pub fn close_conpty_on_thread(console: PseudoConsole) -> JoinHandle<()> {
    std::thread::Builder::new()
        .name("broker-conpty-close".to_string())
        .spawn(move || drop(console))
        .expect("spawn the conpty close thread")
}

/// Send an interrupt to a ConPTY child by writing `0x03` to the console input pipe (contract R4).
///
/// No console control event is generated: the child is not in a new process group, so a control
/// event would be aimed at the sidecar console and reach the wrong tree entirely.
pub fn interrupt_conpty(input: &OwnedHandle) -> Result<(), BrokerError> {
    if !input.is_valid() {
        return Err(BrokerError::InvalidRequest(
            "cannot interrupt a closed console input".to_string(),
        ));
    }
    match pipe::write(input.handle(), &[CONPTY_INTERRUPT_BYTE], None)? {
        IoStatus::Complete(1) => Ok(()),
        IoStatus::Complete(written) => Err(BrokerError::InvalidRequest(format!(
            "console interrupt wrote {written} byte(s) instead of 1"
        ))),
        IoStatus::Eof => Err(BrokerError::InvalidRequest(
            "console input pipe is closed".to_string(),
        )),
        IoStatus::Pending | IoStatus::Aborted => Err(BrokerError::Unsupported(
            "console input pipe reported a pending write".to_string(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conpty_flags_omit_the_process_group_and_the_hidden_console() {
        let flags = conpty_creation_flags();
        assert_eq!(flags & sys::CREATE_NEW_PROCESS_GROUP, 0, "contract R4");
        assert_eq!(flags & sys::CREATE_NO_WINDOW, 0, "the pseudo console is the console");
        assert_eq!(
            flags & sys::CREATE_UNICODE_ENVIRONMENT,
            sys::CREATE_UNICODE_ENVIRONMENT
        );
        assert_eq!(
            flags & sys::EXTENDED_STARTUPINFO_PRESENT,
            sys::EXTENDED_STARTUPINFO_PRESENT
        );
    }

    #[test]
    fn pipe_mode_requests_are_refused() {
        let request = SpawnRequest {
            command: "cmd.exe /c exit 0".to_string(),
            cwd: std::env::temp_dir(),
            env: Vec::new(),
            job: win_ffi::job::JobObject::anonymous().expect("job"),
            mode: JobMode::Pipe,
        };
        let error = spawn_conpty(request, ConsoleSize::new(80, 25)).expect_err("pipe mode");
        assert!(error.is_invalid_request(), "{error}");
    }

    #[test]
    fn a_closed_console_input_cannot_be_interrupted() {
        let (reader, writer) = create_pipe(0, false).expect("pipe");
        drop(writer);
        interrupt_conpty(&reader).expect_err("closed input");
    }
}
