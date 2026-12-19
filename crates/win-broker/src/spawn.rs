//! Atomic process creation into a managed Job object.
//!
//! The child joins the Job *inside* `CreateProcessW` through `PROC_THREAD_ATTRIBUTE_JOB_LIST`;
//! the two-step `CREATE_SUSPENDED` + `AssignProcessToJobObject` sequence is refused because a
//! suspended child that runs before the assignment escapes containment.
//!
//! Measured facts this module depends on (recorded in `win-ffi/PROBES.md`, probe P2):
//!
//! - the Job handle in `JOB_LIST` is resolved in *this* process, not in the `PARENT_PROCESS`;
//! - attribute values must outlive `CreateProcessW` (`win_ffi::process::AttributeList` boxes them);
//! - a `PARENT_PROCESS` handle needs `PROCESS_CREATE_PROCESS`;
//! - a `PARENT_PROCESS` that already lives in a Job drags the child into that Job too.

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;

use jobd_proto::JobMode;
use win_ffi::job::{JobLimits, JobObject};
use win_ffi::pipe::create_pipe;
use win_ffi::process::{
    identity_from_handle, open_process, set_handle_information, spawn_with_attributes,
    EnvironmentBlock, ProcessIdentity, SpawnOptions, StdHandles,
};
use win_ffi::sys::{self, OwnedHandle};

use crate::error::BrokerError;

/// Measured consequence of `CREATE_NO_WINDOW`, kept next to the flags a caller would have to add.
///
/// [`default_creation_flags`] does **not** set `CREATE_NO_WINDOW`: pipe mode shares the sidecar
/// console, because a private console swallows `CTRL_BREAK_EVENT` (see that function). The note
/// therefore applies only if a caller opts in through [`spawn_with_flags`], for example
/// `CREATE_NO_WINDOW | DETACHED_PROCESS`. With the flag enabled, measured on Windows 11 26300
/// (see `win-ffi/PROBES.md`): the console host (`conhost.exe`) is itself a member of the Job.
/// Therefore
///
/// - `JobObjectBasicAccountingInformation.ActiveProcesses` counts it, and
/// - `ActiveProcesses` reaches zero a variable delay after the root process exits.
///
/// The disposer polls for zero instead of treating the root exit as the tree exit, so the default
/// flag set never depends on this note.
pub const CONHOST_IN_JOB_NOTE: &str = "if CREATE_NO_WINDOW is enabled, conhost.exe joins the Job: ActiveProcesses counts it and reaches zero after a variable delay, so poll for zero (the default pipe flags do not set that flag)";

/// One spawn request: the command, where it runs, and the Job it must be born into.
///
/// Not Clone on purpose: the request owns the JobObject, and a second copy of the handle would
/// outlive the single job owner.
pub struct SpawnRequest {
    /// Command line handed to `CreateProcessW`; the caller owns the quoting.
    pub command: String,
    /// Working directory; must exist (a missing directory surfaces as `ERROR_DIRECTORY`).
    pub cwd: PathBuf,
    /// Environment entries layered over the sidecar environment.
    pub env: Vec<(String, String)>,
    /// The Job the child must join at creation time.
    pub job: JobObject,
    /// Pipe mode (hidden console + pipes) or ConPTY mode.
    pub mode: JobMode,
}

impl fmt::Debug for SpawnRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SpawnRequest")
            .field("command", &self.command)
            .field("cwd", &self.cwd)
            .field("env_len", &self.env.len())
            .field("job", &self.job.handle())
            .field("mode", &self.mode)
            .finish()
    }
}

/// A child that is already a member of its Job, plus the parent ends of its pipes.
pub struct SpawnedProcess {
    /// Root pid.
    pub pid: u32,
    /// Identity triple `(pid, process_seq(92), creation_time)` (contract R6).
    pub identity: ProcessIdentity,
    /// The Job the child joined atomically; ownership moves to the caller.
    pub job: JobObject,
    /// Handle to the child, so the exit code stays readable after a fast exit.
    pub process: OwnedHandle,
    /// Parent read end of the child's stdout pipe.
    pub stdout: OwnedHandle,
    /// Parent read end of the child's stderr pipe.
    pub stderr: OwnedHandle,
}

impl fmt::Debug for SpawnedProcess {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SpawnedProcess")
            .field("pid", &self.pid)
            .field("identity", &self.identity)
            .field("job", &self.job.handle())
            .finish()
    }
}

impl SpawnedProcess {
    /// Re-open the root process and test Job membership.
    ///
    /// Fails once the process is gone; an atomic spawn must return `true` here while the child is
    /// still alive, which is the property the three-step spawn cannot guarantee.
    pub fn is_in_job(&self) -> Result<bool, BrokerError> {
        let process = open_process(sys::PROCESS_QUERY_LIMITED_INFORMATION, self.pid)?;
        Ok(self.job.is_in_job(process.handle())?)
    }
}

/// Create a Job object configured the only way the contract allows for a managed job.
///
/// `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`: the tree dies with the last Job handle, so a sidecar crash
/// cannot orphan processes.
pub fn managed_job() -> Result<JobObject, BrokerError> {
    let job = JobObject::anonymous()?;
    job.apply_limits(&JobLimits::kill_on_close())?;
    Ok(job)
}

/// Default `CREATE_*` flags for one execution mode.
///
/// Pipe mode needs a console for `CTRL_BREAK_EVENT` delivery, so it asks for a hidden one; ConPTY
/// supplies the console itself and must therefore *omit* `CREATE_NEW_PROCESS_GROUP` (contract R4),
/// because a console control event aimed at a process group would collide with the pseudo console.
pub fn default_creation_flags(mode: JobMode) -> u32 {
    match mode {
        // No `CREATE_NO_WINDOW`: that flag gives every job its own hidden console, and a
        // console control event raised by this process then never reaches the child (measured:
        // the raise call returns TRUE while the child handler never fires). Sharing the sidecar
        // console keeps the polite stop path real; stdio is redirected to pipes, so nothing
        // leaks onto that console.
        JobMode::Pipe => sys::CREATE_NEW_PROCESS_GROUP | sys::CREATE_UNICODE_ENVIRONMENT,
        JobMode::Conpty => sys::CREATE_UNICODE_ENVIRONMENT,
    }
}

/// Spawn one child into `req.job` atomically, with the flags the mode defaults to.
///
/// Returns only after the child is already a Job member: there is no window in which it runs
/// uncontained. `stdout`/`stderr` are the parent read ends; the child standard input is a pipe whose write
/// end this function closes immediately, so a child that reads stdin sees EOF instead of hanging.
/// Pipe mode therefore has no interactive input at all: `write_stdin` is served only for ConPTY
/// jobs (see [`crate::conpty_spawn::spawn_conpty`]).
pub fn spawn_atomic(req: SpawnRequest) -> Result<SpawnedProcess, BrokerError> {
    spawn_with_flags(req, 0)
}

/// Same as [`spawn_atomic`] with extra `CREATE_*` flags (`DETACHED_PROCESS`, ...).
///
/// `CREATE_SUSPENDED` is rejected: it would reintroduce the non-atomic assignment this module
/// exists to remove.
pub fn spawn_with_flags(req: SpawnRequest, extra_flags: u32) -> Result<SpawnedProcess, BrokerError> {
    if req.command.trim().is_empty() {
        return Err(BrokerError::InvalidRequest("command is empty".to_string()));
    }
    if req.mode == JobMode::Conpty {
        // A ConPTY child without a pseudo console would be a console-less pipe child; refusing is
        // better than silently degrading the mode.
        return Err(BrokerError::InvalidRequest(
            "ConPTY jobs must be created through spawn_conpty".to_string(),
        ));
    }
    if extra_flags & sys::CREATE_SUSPENDED != 0 {
        return Err(BrokerError::InvalidRequest(
            "CREATE_SUSPENDED is forbidden: the child must join the Job inside CreateProcessW"
                .to_string(),
        ));
    }
    let cwd = cwd_string(&req.cwd)?;
    // The gate stays held across `CreateProcessW` (which carries `JOB_LIST`): a terminate that
    // started in the middle would produce a child outside every bookkeeping structure.
    let _fence = crate::fence::LAUNCH_GATE.spawn_scope();
    let environment = environment_block(&req.env)?;
    let flags = default_creation_flags(req.mode) | extra_flags | sys::EXTENDED_STARTUPINFO_PRESENT;

    // Parent ends stay non-inheritable; only the three child ends are opened up, and only for the
    // duration of `CreateProcessW` (contract R5: sidecar handles are never inheritable).
    let (stdout_read, stdout_write) = create_pipe(0, false)?;
    let (stderr_read, stderr_write) = create_pipe(0, false)?;
    let (stdin_read, stdin_write) = create_pipe(0, false)?;
    let stdin_inherit = Inheritable::new(&stdin_read)?;
    let stdout_inherit = Inheritable::new(&stdout_write)?;
    let stderr_inherit = Inheritable::new(&stderr_write)?;

    let options = SpawnOptions {
        application_name: None,
        command_line: req.command.clone(),
        current_directory: Some(cwd),
        creation_flags: flags,
        inherit_handles: true,
        std_handles: Some(StdHandles {
            input: stdin_read.handle(),
            output: stdout_write.handle(),
            error: stderr_write.handle(),
        }),
        environment: Some(environment),
        // Atomic membership: the Job handout is resolved here, by the process that calls
        // `CreateProcessW`, so the child never exists outside the Job.
        job_list: vec![req.job.handle()],
        parent_process: None,
        handle_list: vec![stdin_read.handle(), stdout_write.handle(), stderr_write.handle()],
        pseudo_console: None,
    };

    let child = spawn_with_attributes(&options)?;
    // The child owns its ends now. Closing ours is what makes the read ends report EOF once the
    // child exits; clearing the inherit bit keeps the handles non-inheritable for anything later.
    drop(stdin_inherit);
    drop(stdout_inherit);
    drop(stderr_inherit);
    drop(stdin_write);
    drop(stdout_write);
    drop(stderr_write);

    let pid = child.pid;
    let identity = identity_from_handle(child.process_handle(), pid)?;
    let process = child.take_process();

    Ok(SpawnedProcess {
        pid,
        identity,
        job: req.job,
        process,
        stdout: stdout_read,
        stderr: stderr_read,
    })
}

/// Environment block for a child: the sidecar environment with `env` layered over it.
pub(crate) fn environment_block(env: &[(String, String)]) -> Result<EnvironmentBlock, BrokerError> {
    let mut overlay: BTreeMap<String, String> = BTreeMap::new();
    for (name, value) in env {
        if name.is_empty() {
            return Err(BrokerError::InvalidRequest(
                "environment variable name is empty".to_string(),
            ));
        }
        overlay.insert(name.clone(), value.clone());
    }
    Ok(EnvironmentBlock::from_overlay(&overlay)?)
}

/// Working directory as the UTF-16 source `CreateProcessW` needs.
pub(crate) fn cwd_string(cwd: &std::path::Path) -> Result<String, BrokerError> {
    match cwd.to_str() {
        Some(text) if !text.is_empty() => Ok(text.to_string()),
        _ => Err(BrokerError::InvalidRequest(
            "cwd must be a non-empty UTF-8 path".to_string(),
        )),
    }
}

/// Marks one handle inheritable for the lifetime of the guard, then clears the bit again.
struct Inheritable<'a> {
    handle: &'a OwnedHandle,
}

impl<'a> Inheritable<'a> {
    fn new(handle: &'a OwnedHandle) -> Result<Self, BrokerError> {
        set_handle_information(
            handle.handle(),
            sys::HANDLE_FLAG_INHERIT,
            sys::HANDLE_FLAG_INHERIT,
        )?;
        Ok(Self { handle })
    }
}

impl Drop for Inheritable<'_> {
    fn drop(&mut self) {
        // Best effort: the handle is about to be closed anyway.
        let _ = set_handle_information(self.handle.handle(), sys::HANDLE_FLAG_INHERIT, 0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pipe_mode_flags_share_the_parent_console_and_request_a_process_group() {
        let flags = default_creation_flags(JobMode::Pipe);
        // A private console would swallow every console control event raised for the job.
        assert_eq!(flags & sys::CREATE_NO_WINDOW, 0);
        assert_eq!(
            flags & sys::CREATE_NEW_PROCESS_GROUP,
            sys::CREATE_NEW_PROCESS_GROUP
        );
        assert_eq!(
            flags & sys::CREATE_UNICODE_ENVIRONMENT,
            sys::CREATE_UNICODE_ENVIRONMENT
        );
    }

    #[test]
    fn conpty_flags_never_create_a_process_group() {
        // Contract R4: a console control event aimed at a group would collide with the pseudo
        // console, so ConPTY mode must not set the group flag and must not hide a console.
        let flags = default_creation_flags(JobMode::Conpty);
        assert_eq!(flags & sys::CREATE_NEW_PROCESS_GROUP, 0);
        assert_eq!(flags & sys::CREATE_NO_WINDOW, 0);
    }

    #[test]
    fn empty_command_is_rejected_before_any_handle_exists() {
        let request = SpawnRequest {
            command: "   ".to_string(),
            cwd: std::env::temp_dir(),
            env: Vec::new(),
            job: JobObject::anonymous().expect("job"),
            mode: JobMode::Pipe,
        };
        let error = spawn_atomic(request).expect_err("empty command");
        assert!(error.is_invalid_request(), "{error}");
    }

    #[test]
    fn environment_overlay_rejects_empty_names() {
        let env = vec![(String::new(), "1".to_string())];
        assert!(environment_block(&env).is_err());
        let good = vec![("WIN_BROKER_TEST".to_string(), "1".to_string())];
        assert!(environment_block(&good).is_ok());
    }

    #[test]
    fn cwd_must_be_usable_text() {
        assert!(cwd_string(std::path::Path::new("")).is_err());
        assert_eq!(cwd_string(std::path::Path::new("C:/temp")).expect("cwd"), "C:/temp");
    }

    #[test]
    fn conhost_note_states_the_measured_consequence_and_its_opt_in_status() {
        assert!(CONHOST_IN_JOB_NOTE.contains("ActiveProcesses"));
        assert!(CONHOST_IN_JOB_NOTE.contains("poll for zero"));
        // L1: the note must not read as if the default pipe flags set `CREATE_NO_WINDOW`.
        assert!(CONHOST_IN_JOB_NOTE.contains("if CREATE_NO_WINDOW is enabled"));
        assert!(CONHOST_IN_JOB_NOTE.contains("do not set that flag"));
        assert_eq!(
            default_creation_flags(JobMode::Pipe) & sys::CREATE_NO_WINDOW,
            0,
            "the note describes an opt-in flag, so the default must not set it"
        );
    }
}
