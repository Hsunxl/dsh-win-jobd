//! The `--broker-worker` child: one line of JSON per request, one line of JSON per reply.
//!
//! Contract R5 puts the handoff here because a sidecar that already lives in a Job cannot create a
//! child that is *not* in some Job: only a Job-free helper can. The loop is therefore:
//!
//! 1. duplicate the three stdio handles given by the request (inheritable, same access),
//! 2. `CreateProcessW` with `EXTENDED_STARTUPINFO_PRESENT`, `PARENT_PROCESS` = this broker and
//!    `HANDLE_LIST` = exactly those three duplicates,
//! 3. close the duplicates immediately (`DUPLICATE_CLOSE_SOURCE`), still under the spawn mutex.
//!
//! All of it runs under one process-wide mutex: inherited handle *values* are process-global, so two
//! concurrent spawns could hand a child the other spawn's stdout.
//!
//! The broker is deliberately job-free and never keeps a Job handle of its own. The only job handle
//! that can reach `JOB_LIST` is the one a request names, and a request that names a pseudo handle is
//! refused instead of being passed through. If the broker itself lived in a Job, every child it
//! created would additionally join that Job (measured, `win-ffi/PROBES.md` P2 case c); use
//! [`broker_is_job_free`] to check before serving.
//!
//! Two transports carry the same line protocol: the inherited stdin/stdout pair documented for
//! `--broker-worker`, and a control pipe the client names (`--control <name>`). The sidecar uses the
//! pipe, so the protocol never shares the helper's stdout with anything else and no handle has to be
//! inherited at spawn time; `serve_control_pipe` is the server half and `BrokerClient` the client
//! half. Control *lines* (`{"op":"ping"}`, `{"op":"shutdown"}`) let the client health-check the loop
//! and end it without adding a second protocol.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use win_ffi::job::is_in_job;
use win_ffi::pipe::{connect_named_pipe, create_named_pipe, ConnectOutcome, IoStatus, NamedPipeOptions};
use win_ffi::process::{
    open_process, spawn as spawn_process, spawn_with_attributes, ChildProcess, EnvironmentBlock,
    ProcessIdentity, SpawnOptions, StdHandles,
};
use win_ffi::sys::{self, Handle, OwnedHandle, WaitOutcome};

use crate::error::BrokerError;
use crate::spawn::{cwd_string, environment_block};

/// SDDL of the helper's control pipe: owner and LocalSystem get full access.
///
/// Deliberately the same string the server's main pipe uses (`dsh_win_jobd::PIPE_SDDL`), so the
/// helper's control channel is no more open than the transport it exists to serve; leaving the
/// descriptor unset gave the pipe the creator's default DACL, which is not the same thing.
const CONTROL_PIPE_SDDL: &str = "D:P(A;;GA;;;OW)(A;;GA;;;SY)";

/// `PROCESS_CREATE_PROCESS` (0x0080): the access `PARENT_PROCESS` requires and `win-ffi` does not
/// re-export. Measured in `win-ffi/PROBES.md` P2: a query-only handle makes `CreateProcessW` fail
/// with `ERROR_ACCESS_DENIED`.
const PROCESS_CREATE_PROCESS: u32 = 0x0080;

/// One spawn request as it arrives on the wire (flattened: every field is top level).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct BrokerRequest {
    /// Command line, exactly as `CreateProcessW` should receive it.
    pub command: String,
    /// Working directory; `None` inherits the broker directory.
    #[serde(default)]
    pub cwd: Option<String>,
    /// Environment entries layered over the broker environment.
    #[serde(default)]
    pub env: Option<BTreeMap<String, String>>,
    /// Job handle, valid **in the broker handle table** (`0` = no Job).
    #[serde(default)]
    pub job_handle: i64,
    /// `[stdin, stdout, stderr]` handle values in the broker handle table.
    #[serde(default = "closed_stdio")]
    pub stdio: [i64; 3],
    /// `CREATE_*` flags; `EXTENDED_STARTUPINFO_PRESENT` is added by the broker.
    #[serde(default)]
    pub flags: u32,
}

/// Default when the request omits `stdio`: three closed handles, which the broker refuses.
fn closed_stdio() -> [i64; 3] {
    [-1, -1, -1]
}

/// One reply line.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct BrokerReply {
    /// True when `pid` names a live process created by this request.
    pub ok: bool,
    /// New root pid (`0` on failure).
    pub pid: u32,
    /// Raw Win32 code (`0` on success). Protocol errors use `ERROR_INVALID_PARAMETER` (87).
    pub last_error: u32,
    /// Human readable failure reason.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// `NtQueryInformationProcess(92)` value read from the returned process handle, closing the
    /// pid-recycling window between the spawn and the registry write (contract R6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_seq: Option<u64>,
    /// `GetProcessTimes` creation time in 100ns units, read from the same handle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creation_time_100ns: Option<u64>,
    /// Handle to the new process, duplicated into the **caller's** handle table.
    ///
    /// The helper drops its own process handle once the reply is written, so a child that exits
    /// before the caller opens it by pid destroys the process object and its exit code becomes
    /// unobtainable (`docs/FINDING_EXIT_CODE_OBSERVABILITY.md`). Handing the handle back closes that
    /// window; the value belongs to the caller and is never released through the helper.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_handle: Option<u64>,
}

impl BrokerReply {
    /// Reply for a request that failed before any process existed.
    pub fn failure(error: &BrokerError) -> Self {
        Self {
            ok: false,
            pid: 0,
            last_error: error.win32_code().unwrap_or(sys::ERROR_INVALID_PARAMETER),
            error: Some(error.to_string()),
            ..Self::default()
        }
    }

    /// Reply for a line that was not a valid request.
    pub fn protocol_failure(error: &serde_json::Error) -> Self {
        Self {
            ok: false,
            pid: 0,
            last_error: sys::ERROR_INVALID_PARAMETER,
            error: Some(format!("invalid request line: {error}")),
            ..Self::default()
        }
    }
    /// Reply to a control operation: the loop is serving.
    pub fn alive() -> Self {
        Self {
            ok: true,
            pid: sys::current_process_id(),
            last_error: 0,
            error: None,
            ..Self::default()
        }
    }
}

/// A request that already passed validation and handle filtering.
#[derive(Debug, Clone)]
pub struct BrokerSpawnPlan {
    /// Command line.
    pub command: String,
    /// Working directory, already checked as text.
    pub cwd: Option<String>,
    /// Environment overlay.
    pub env: Vec<(String, String)>,
    /// Creation flags, with `EXTENDED_STARTUPINFO_PRESENT` forced on.
    pub flags: u32,
    /// `JOB_LIST` entries (zero or one).
    pub job_list: Vec<Handle>,
    /// Exactly three live stdio handles.
    pub stdio: [Handle; 3],
}

/// Drop every handle that must never reach `HANDLE_LIST`.
///
/// Contract R5: `0`, `INVALID_HANDLE_VALUE`/every pseudo handle (all negative values, including
/// `GetCurrentProcess()` = -1, `GetCurrentThread()` = -2 and the standard handle space -10..-12), and
/// repeats are removed. Order is preserved so the survivor keeps its stream position.
pub fn filter_stdio(raw: &[i64; 3]) -> Vec<Handle> {
    let mut kept: Vec<Handle> = Vec::with_capacity(3);
    for value in raw {
        // A negative value is a pseudo handle or INVALID_HANDLE_VALUE; zero is the null handle.
        if *value <= 0 {
            continue;
        }
        let handle = Handle::new(*value as isize);
        if kept.contains(&handle) {
            continue;
        }
        kept.push(handle);
    }
    kept
}

/// `JOB_LIST` entries for a request: none for `0`, an error for a pseudo handle.
///
/// The broker never invents a Job: a child gets exactly the Job its request names, so the broker
/// cannot nest its own membership into somebody else's tree.
pub fn job_list_for(job_handle: i64) -> Result<Vec<Handle>, BrokerError> {
    if job_handle == 0 {
        return Ok(Vec::new());
    }
    if job_handle < 0 {
        return Err(BrokerError::InvalidRequest(format!(
            "job_handle {job_handle} is a pseudo handle, not a Job object"
        )));
    }
    Ok(vec![Handle::new(job_handle as isize)])
}

/// Validate one request and turn it into a spawn plan.
///
/// Pure apart from the error strings: no handle is duplicated and no process is created, which is
/// what makes the wire protocol testable without spawning anything.
pub fn plan_request(request: &BrokerRequest) -> Result<BrokerSpawnPlan, BrokerError> {
    if request.command.trim().is_empty() {
        return Err(BrokerError::InvalidRequest("command is empty".to_string()));
    }
    if request.flags & sys::CREATE_SUSPENDED != 0 {
        return Err(BrokerError::InvalidRequest(
            "CREATE_SUSPENDED is forbidden: the child must join the Job inside CreateProcessW"
                .to_string(),
        ));
    }
    let cwd = match &request.cwd {
        Some(text) => Some(cwd_string(std::path::Path::new(text))?),
        None => None,
    };
    let env = match &request.env {
        Some(map) => map
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect(),
        None => Vec::new(),
    };
    let survivors = filter_stdio(&request.stdio);
    if survivors.len() != 3 {
        return Err(BrokerError::InvalidRequest(format!(
            "stdio must carry three distinct live handles, kept {}",
            survivors.len()
        )));
    }
    // The wire carries plain integers, so a stale or forged value would reach `HANDLE_LIST` and only
    // fail later inside `CreateProcessW` with an unrelated error. Every non-sentinel value must name
    // an open handle of this process.
    for (index, value) in request.stdio.iter().enumerate() {
        if *value <= 0 {
            continue;
        }
        if !sys::handle_is_open(Handle::new(*value as isize)) {
            return Err(BrokerError::InvalidRequest(format!(
                "stdio[{index}] = {value} is not an open handle of the broker"
            )));
        }
    }
    if request.job_handle != 0 && !sys::handle_is_open(Handle::new(request.job_handle as isize)) {
        return Err(BrokerError::InvalidRequest(format!(
            "job_handle {} is not an open handle of the broker",
            request.job_handle
        )));
    }
    Ok(BrokerSpawnPlan {
        command: request.command.clone(),
        cwd,
        env,
        flags: request.flags | sys::EXTENDED_STARTUPINFO_PRESENT,
        job_list: job_list_for(request.job_handle)?,
        stdio: [survivors[0], survivors[1], survivors[2]],
    })
}

/// True when this process is in no Job at all.
///
/// A broker that lives in a Job drags every child it creates into that Job, so the sidecar should
/// refuse to start a broker that is not job-free (or accept the nesting on purpose).
pub fn broker_is_job_free() -> Result<bool, BrokerError> {
    let me = open_process(sys::PROCESS_QUERY_LIMITED_INFORMATION, sys::current_process_id())?;
    Ok(!is_in_job(Handle::NULL, me.handle())?)
}

/// Serve the broker protocol until `requests` reaches EOF.
///
/// Each reply is one JSON line, flushed before the next request is read, so the caller can use a
/// request/reply pipe pair as a synchronous handoff.
pub fn run_broker_worker(
    requests: impl BufRead + Send,
    replies: impl Write + Send,
) -> Result<(), BrokerError> {
    run_worker_with(requests, replies, spawn_via_broker)
}

/// Control operations carried on the same line protocol as spawn requests.
///
/// A line without an `op` field is a spawn request, which keeps the frozen wave-1 wire shape
/// exactly as it was. `op` exists so the client can prove the loop is serving and can ask the
/// helper to stop, without inventing a second transport or a second reply shape.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlOp {
    /// Answer with a live reply; proves the loop is serving.
    Ping,
    /// Answer, then stop serving (the helper then exits on its own).
    Shutdown,
}

/// Parse one control line; `None` means "this line is a spawn request".
fn control_op(line: &str) -> Option<Result<ControlOp, String>> {
    let value: serde_json::Value = serde_json::from_str(line).ok()?;
    let op = value.get("op")?;
    let Some(name) = op.as_str() else {
        return Some(Err("op must be a string".to_string()));
    };
    match name {
        "ping" => Some(Ok(ControlOp::Ping)),
        "shutdown" => Some(Ok(ControlOp::Shutdown)),
        other => Some(Err(format!("unknown op: {other}"))),
    }
}

/// Same loop with an injectable spawner, so the protocol can be tested without creating a process.
pub fn run_worker_with<R, W, F>(
    requests: R,
    mut replies: W,
    spawn: F,
) -> Result<(), BrokerError>
where
    R: BufRead + Send,
    W: Write + Send,
    F: Fn(&BrokerRequest) -> BrokerReply,
{
    for line in requests.lines() {
        let line = line?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        match control_op(trimmed) {
            Some(Ok(ControlOp::Ping)) => write_reply(&mut replies, &BrokerReply::alive())?,
            Some(Ok(ControlOp::Shutdown)) => {
                write_reply(&mut replies, &BrokerReply::alive())?;
                break;
            }
            Some(Err(detail)) => {
                let reply = BrokerReply {
                    ok: false,
                    pid: 0,
                    last_error: sys::ERROR_INVALID_PARAMETER,
                    error: Some(format!("invalid control operation: {detail}")),
                    ..BrokerReply::default()
                };
                write_reply(&mut replies, &reply)?;
            }
            None => {
                let reply = match serde_json::from_str::<BrokerRequest>(trimmed) {
                    Ok(request) => spawn(&request),
                    Err(error) => BrokerReply::protocol_failure(&error),
                };
                write_reply(&mut replies, &reply)?;
            }
        }
    }
    Ok(())
}

/// Write exactly one reply line and flush it, so a request/reply pipe pair is synchronous.
fn write_reply<W: Write>(replies: &mut W, reply: &BrokerReply) -> Result<(), BrokerError> {
    serde_json::to_writer(&mut *replies, reply)?;
    replies.write_all(b"\n")?;
    replies.flush()?;
    Ok(())
}

/// The real spawner behind the worker loop.
fn spawn_via_broker(request: &BrokerRequest) -> BrokerReply {
    match plan_request(request).and_then(|plan| spawn_plan(&plan)) {
        Ok(reply) => reply,
        Err(error) => BrokerReply::failure(&error),
    }
}

/// The `CreateProcessW` options the helper builds for one plan.
///
/// Extracted from [`spawn_plan`] so the values that actually reach `CreateProcessW` — the
/// `PARENT_PROCESS` attribute, the `JOB_LIST`, the inherited duplicate list and the creation flags —
/// can be asserted without spawning a child (contract R5 is about those values, not about the
/// comment that describes them).
fn spawn_options_for(
    plan: &BrokerSpawnPlan,
    duplicates: &[DuplicatedHandle],
    parent: Handle,
    environment: EnvironmentBlock,
) -> SpawnOptions {
    SpawnOptions {
        application_name: None,
        command_line: plan.command.clone(),
        current_directory: plan.cwd.clone(),
        creation_flags: plan.flags,
        inherit_handles: true,
        std_handles: Some(StdHandles {
            input: duplicates[0].handle(),
            output: duplicates[1].handle(),
            error: duplicates[2].handle(),
        }),
        environment: Some(environment),
        job_list: plan.job_list.clone(),
        parent_process: Some(parent),
        handle_list: duplicates.iter().map(DuplicatedHandle::handle).collect(),
        pseudo_console: None,
    }
}

/// Duplicate, create, close: the whole R5 sequence under one mutex.
fn spawn_plan(plan: &BrokerSpawnPlan) -> Result<BrokerReply, BrokerError> {
    let environment: EnvironmentBlock = environment_block(&plan.env)?;
    // `PARENT_PROCESS` needs PROCESS_CREATE_PROCESS on this very process; the pseudo handle from
    // `GetCurrentProcess()` is not a documented substitute for an attribute value.
    let parent = open_process(PROCESS_CREATE_PROCESS, sys::current_process_id())?;

    let guard = spawn_lock();
    let mut duplicates: Vec<DuplicatedHandle> = Vec::with_capacity(3);
    for handle in plan.stdio {
        duplicates.push(DuplicatedHandle::new(handle)?);
    }
    let options = spawn_options_for(plan, &duplicates, parent.handle(), environment);
    let created = spawn_with_attributes(&options).map(|child| {
        let pid = child.pid;
        let identity: Option<ProcessIdentity> = child.identity().ok();
        // Hand the caller a handle to *its* child before this one closes: the process object has to
        // outlive the reply, or a child that exits first takes its exit code with it.
        let process_handle = hand_process_to_owner(child.process_handle());
        (pid, identity, process_handle)
    });
    // Immediate `DUPLICATE_CLOSE_SOURCE`, and always *before* the mutex is released so the next
    // spawn cannot see these values.
    drop(duplicates);
    drop(parent);
    drop(guard);

    let (pid, identity, process_handle) = created?;
    Ok(BrokerReply {
        ok: true,
        pid,
        last_error: 0,
        error: None,
        process_seq: identity.map(|value| value.process_seq),
        creation_time_100ns: identity.map(|value| value.creation_time_100ns),
        process_handle,
    })
}

/// Duplicate a process handle into the calling owner's handle table.
///
/// Best effort by design: a helper whose owner cannot be resolved still spawns, and the caller then
/// falls back to opening the pid, which is what every build before the handoff did.
fn hand_process_to_owner(process: Handle) -> Option<u64> {
    let owner_pid = win_ffi::ntdll::parent_pid(sys::current_process()).ok()?;
    if owner_pid == 0 {
        return None;
    }
    let owner = open_process(sys::PROCESS_DUP_HANDLE, owner_pid).ok()?;
    let handed =
        win_ffi::process::duplicate_handle_into(process, owner.handle(), false, sys::DUPLICATE_SAME_ACCESS)
            .ok()?;
    Some(handed.raw() as u64)
}

/// One process-wide lock around duplicate + create + close.
static SPAWN_LOCK: Mutex<()> = Mutex::new(());

/// Acquire the spawn mutex, ignoring poisoning: a poisoned lock still serializes.
fn spawn_lock() -> MutexGuard<'static, ()> {
    SPAWN_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// An inheritable duplicate of a stdio handle, closed with `DUPLICATE_CLOSE_SOURCE` on drop.
#[derive(Debug)]
struct DuplicatedHandle {
    handle: Handle,
}

impl DuplicatedHandle {
    fn new(source: Handle) -> Result<Self, BrokerError> {
        let mut target = Handle::NULL;
        let ok = unsafe {
            sys::kernel32::DuplicateHandle(
                sys::current_process(),
                source,
                sys::current_process(),
                &mut target,
                0,
                sys::TRUE,
                sys::DUPLICATE_SAME_ACCESS,
            )
        };
        if ok == sys::FALSE {
            return Err(BrokerError::Win32(win_ffi::Win32Error::last_error()));
        }
        Ok(Self { handle: target })
    }

    fn handle(&self) -> Handle {
        self.handle
    }
}

impl Drop for DuplicatedHandle {
    fn drop(&mut self) {
        if !self.handle.is_valid() {
            return;
        }
        // `DUPLICATE_CLOSE_SOURCE` is the documented close path for a handle that may belong to
        // another process table; here it also keeps the close in one auditable place. The call
        // always produces a throwaway target handle, which is closed immediately.
        let mut discarded = Handle::NULL;
        let closed = unsafe {
            sys::kernel32::DuplicateHandle(
                sys::current_process(),
                self.handle,
                sys::current_process(),
                &mut discarded,
                0,
                sys::FALSE,
                sys::DUPLICATE_CLOSE_SOURCE,
            )
        };
        if closed != sys::FALSE {
            unsafe {
                sys::kernel32::CloseHandle(discarded);
            }
        } else {
            unsafe {
                sys::kernel32::CloseHandle(self.handle);
            }
        }
    }
}

// ------------------------------------------------ control channel (client) ----

/// Prefix of the control pipe name; the client picks the name, the helper creates the instance.
const CONTROL_PIPE_PREFIX: &str = "\\\\.\\pipe\\dsh-broker-";

/// Makes control pipe names unique inside one process (several clients may live in one test run).
static CONTROL_PIPE_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// How long the client waits for the helper to publish its control pipe.
const CONNECT_TIMEOUT_MS: u64 = 10_000;

/// Poll interval while waiting for the control pipe.
const CONNECT_POLL: Duration = Duration::from_millis(5);

/// Grace period handed to a helper that was asked to shut down before it is stopped outright.
const SHUTDOWN_GRACE_MS: u32 = 2_000;

/// One duplex byte stream over a control pipe handle.
///
/// Both halves refer to the same handle: the protocol reads one request line and writes one reply
/// line on a single thread, so a shared handle is exactly what it needs. The `Arc` keeps the handle
/// alive until the last half is dropped.
#[derive(Clone)]
struct PipeHalf {
    handle: Arc<OwnedHandle>,
}

impl PipeHalf {
    fn new(handle: OwnedHandle) -> Self {
        Self {
            handle: Arc::new(handle),
        }
    }

    /// Raw handle, for the peek that keeps a read bounded.
    fn handle(&self) -> Handle {
        self.handle.handle()
    }
}

impl Read for PipeHalf {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        match win_ffi::pipe::read(self.handle.handle(), buffer, None) {
            Ok(IoStatus::Complete(0)) | Ok(IoStatus::Eof) => Ok(0),
            Ok(IoStatus::Complete(read)) => Ok(read),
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

impl Write for PipeHalf {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        match win_ffi::pipe::write(self.handle.handle(), buffer, None) {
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

/// Serve the protocol on a control pipe the client named (helper side).
///
/// The helper creates the instance and accepts, the client connects; the helper channel is
/// therefore a handle it created itself, so nothing has to be inherited at spawn time. Before the
/// blocking accept, a watchdog is armed on the parent process object: a helper whose owner
/// disappears - before or after the connect - must never linger. That is the same guarantee as
/// kill-on-close *without* putting the helper into a Job: a helper inside a Job drags every child it
/// creates into that Job, which is exactly what the broker exists to avoid.
pub fn serve_control_pipe(name: &str) -> Result<(), BrokerError> {
    arm_parent_watchdog();
    let options = NamedPipeOptions {
        first_instance: true,
        overlapped: false,
        ..NamedPipeOptions::default()
    };
    let security = win_ffi::pipe::SecurityDescriptor::from_sddl(CONTROL_PIPE_SDDL).map_err(
        |error| BrokerError::InvalidRequest(format!("control pipe SDDL: {error}")),
    )?;
    let attributes = security.attributes(false);
    let pipe = create_named_pipe(name, &options, Some(&attributes))?;
    match connect_named_pipe(pipe.handle(), None)? {
        ConnectOutcome::Connected | ConnectOutcome::AlreadyConnected => {}
        ConnectOutcome::Pending => {
            return Err(BrokerError::Win32(win_ffi::Win32Error::from_code(
                sys::ERROR_PIPE_NOT_CONNECTED,
            )))
        }
    }
    let stream = PipeHalf::new(pipe);
    let requests = BufReader::new(stream.clone());
    run_broker_worker(requests, stream)
}

/// Exit this process once the parent process object is signaled.
///
/// Best effort by design: when the parent cannot be resolved the helper keeps serving, and the
/// normal shutdown path (the `shutdown` op, then the control pipe closing under it) still ends it.
pub fn arm_parent_watchdog() {
    let Ok(parent_pid) = win_ffi::ntdll::parent_pid(sys::current_process()) else {
        return;
    };
    if parent_pid == 0 {
        return;
    }
    let Ok(parent) = open_process(sys::SYNCHRONIZE, parent_pid) else {
        return;
    };
    let armed = std::thread::Builder::new()
        .name("dsh-broker-parent-watch".to_string())
        .spawn(move || {
            let _ = sys::wait_for_single(parent.handle(), sys::INFINITE);
            // The owner is gone; nothing this helper could still do is useful.
            std::process::exit(0);
        });
    // An unarmed watchdog is not fatal: the pipe closes with the owner and ends the loop.
    drop(armed);
}

/// Where the control pipe name goes when the helper child is started.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlChannel {
    /// One extra argument pair: the flag followed by the pipe name.
    CliArgument(&'static str),
    /// One environment entry, for a worker whose command line belongs to another harness.
    Environment(&'static str),
}

/// What to start as the helper child.
#[derive(Clone, Debug)]
pub struct BrokerWorkerSpec {
    /// Executable to start.
    pub program: std::path::PathBuf,
    /// Fixed arguments, placed before the control argument.
    pub args: Vec<String>,
    /// Extra environment entries for the child.
    pub env: Vec<(String, String)>,
    /// How the pipe name reaches the child.
    pub control: ControlChannel,
}

/// One pipe-mode spawn issued through the client.
///
/// Every handle in here lives in *this* process; the client duplicates them into the helper. The
/// caller keeps ownership: `spawn_pipe` releases its duplicates as soon as the helper has answered.
pub struct PipeSpawn<'a> {
    /// Command line exactly as `CreateProcessW` must receive it.
    pub command: &'a str,
    /// Working directory; must already exist.
    pub cwd: &'a Path,
    /// Environment entries layered over the helper environment.
    pub env: &'a [(String, String)],
    /// Job handle in this process; the child is born into it through `JOB_LIST`.
    pub job: Handle,
    /// The three child-end stdio handles in this process.
    pub stdio: [Handle; 3],
    /// `CREATE_*` flags; `EXTENDED_STARTUPINFO_PRESENT` is added by the helper.
    pub flags: u32,
}

/// A handle duplicated into the helper, released remotely when the guard is dropped.
///
/// `DuplicateHandle(DUPLICATE_CLOSE_SOURCE)` closes a handle that lives in the helper table, which is
/// the only way this process can drop a duplicate it created there. Every error path goes through
/// this guard, so a failed request cannot leave a handle behind in the helper.
struct HandedOff {
    target_process: Handle,
    handle: Handle,
}

impl Drop for HandedOff {
    fn drop(&mut self) {
        // Already-closed is success: what matters is that the handle is gone afterwards.
        let _ = win_ffi::process::close_remote_handle(self.target_process, self.handle);
    }
}

/// How long one control round trip may take before the helper is treated as wedged.
///
/// A healthy helper only duplicates handles and calls `CreateProcessW`, so its answer is
/// sub-millisecond; five seconds leaves room for a loaded machine without letting a dead helper hold
/// a spawn forever.
const REPLY_BUDGET_MS: u32 = 5_000;

/// Error text shared by every phase of a missed reply budget: callers and docs name one bound.
fn reply_timeout() -> BrokerError {
    BrokerError::InvalidRequest("the helper did not answer within the reply budget".to_string())
}

/// Read one newline-terminated line, giving up once `budget` elapses.
///
/// The control channel is a synchronous byte pipe: a plain read blocks until the peer writes, so the
/// loop peeks first. Bytes that arrive without a newline keep the loop going without spending the
/// budget, because progress is visible; only a silent peer times out.
fn read_line_within(handle: Handle, budget: Duration) -> Result<String, BrokerError> {
    let deadline = Instant::now() + budget;
    let mut line: Vec<u8> = Vec::new();
    loop {
        let available = win_ffi::pipe::available(handle)?;
        if available > 0 {
            let mut chunk = vec![0u8; available as usize];
            match win_ffi::pipe::read(handle, &mut chunk, None)? {
                IoStatus::Complete(0) | IoStatus::Eof => {
                    return Err(BrokerError::InvalidRequest(
                        "the helper closed the control pipe".to_string(),
                    ));
                }
                IoStatus::Complete(read) => line.extend_from_slice(&chunk[..read]),
                IoStatus::Pending | IoStatus::Aborted => continue,
            }
            if let Some(position) = line.iter().position(|byte| *byte == b'\n') {
                line.truncate(position);
                return Ok(String::from_utf8_lossy(&line).into_owned());
            }
            continue;
        }
        if Instant::now() >= deadline {
            return Err(reply_timeout());
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// Blocking write of one complete line on a synchronous pipe handle.
///
/// Runs on its own thread from [`BrokerClient::write_line_within`]; a partial write loops until the
/// payload is out or the peer closes the pipe.
fn write_whole_line(handle: Handle, payload: &[u8]) -> Result<(), BrokerError> {
    let mut written = 0usize;
    while written < payload.len() {
        match win_ffi::pipe::write(handle, &payload[written..], None)? {
            IoStatus::Complete(count) if count > 0 => written += count,
            IoStatus::Complete(_) | IoStatus::Eof => {
                return Err(BrokerError::Io(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "the helper closed the control pipe",
                )));
            }
            IoStatus::Pending | IoStatus::Aborted => {
                return Err(BrokerError::Io(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "the control pipe write did not complete",
                )));
            }
        }
    }
    Ok(())
}

/// One pipe spawn: the helper's reply plus the handle it handed to this process.
#[derive(Debug)]
pub struct PipeSpawned {
    /// The helper's reply line.
    pub reply: BrokerReply,
    /// Query handle to the new child, owned by this process, when the helper could hand it over.
    ///
    /// Holding it is what keeps the exit code readable for a child that exits before this process
    /// would otherwise have opened the pid.
    pub process: Option<OwnedHandle>,
}

/// The helper broker child, owned by one client.
///
/// One instance per client and one request/reply pair at a time (`&mut self`), so the handle handoff
/// sequence - duplicate, create, close - can never interleave with another request from this side.
pub struct BrokerClient {
    /// Helper child process; a `Drop` that cannot reach it is stopped outright.
    child: ChildProcess,
    /// Reply side of the control pipe. Unbuffered on purpose: a byte-level peek is the only way to
    /// bound a read, and a buffer would hide arriving bytes from that peek.
    replies: PipeHalf,
    /// Request side of the same duplex handle.
    stream: PipeHalf,
}

impl BrokerClient {
    /// Start one helper child and wait until it answers a `ping`.
    ///
    /// The child is started without any inherited handle (`bInheritHandles = FALSE`) and without a
    /// Job: the terminal is the control pipe it creates itself, so an owner that dies closes the
    /// channel and a watchdog thread ends the helper.
    pub fn start(spec: BrokerWorkerSpec) -> Result<Self, BrokerError> {
        let name = control_pipe_name();
        let mut args = spec.args.clone();
        let mut env = spec.env.clone();
        match spec.control {
            ControlChannel::CliArgument(flag) => {
                args.push(flag.to_string());
                args.push(name.clone());
            }
            ControlChannel::Environment(variable) => env.push((variable.to_string(), name.clone())),
        }
        let mut options = SpawnOptions::new(command_line_for(&spec.program, &args));
        options.application_name = Some(spec.program.to_string_lossy().into_owned());
        if !env.is_empty() {
            let overlay: BTreeMap<String, String> = env.into_iter().collect();
            options.environment = Some(EnvironmentBlock::from_overlay(&overlay)?);
        }
        let child = spawn_process(&options)?;
        let connected = connect_before_deadline(&name, &child)?;
        let stream = PipeHalf::new(connected);
        let mut client = Self {
            child,
            replies: stream.clone(),
            stream,
        };
        // A helper that cannot answer is not usable; `Drop` stops it on the way out.
        client.ping()?;
        Ok(client)
    }

    /// Process id of the helper child.
    pub fn pid(&self) -> u32 {
        self.child.pid
    }

    /// Process handle of the helper child; the `DuplicateHandle` target for handoffs.
    pub fn process_handle(&self) -> Handle {
        self.child.process_handle()
    }

    /// True while the helper child is running.
    pub fn is_alive(&mut self) -> bool {
        matches!(self.child.wait(0), Ok(WaitOutcome::Timeout))
    }

    /// Round-trip health check: the worker loop must answer a control line.
    pub fn ping(&mut self) -> Result<(), BrokerError> {
        let reply = self.request_line("{\"op\":\"ping\"}")?;
        if reply.ok {
            return Ok(());
        }
        Err(BrokerError::InvalidRequest(
            reply
                .error
                .unwrap_or_else(|| "the helper refused a ping".to_string()),
        ))
    }

    /// Spawn one pipe-mode child inside `spec.job` through the helper (contract R5).
    ///
    /// Sequence: duplicate the job and the three child-end handles into the helper table (inheritable
    /// for the stdio, because `HANDLE_LIST` only admits handles a child may inherit), ask for the
    /// spawn, then drop the duplicates. The drop cannot happen earlier: the helper duplicates them
    /// itself while `CreateProcessW` runs, and this process must stop holding the child write ends of
    /// the stdout/stderr pipes right after, or the reader ends would never see end-of-file.
    pub fn spawn_pipe(&mut self, spec: PipeSpawn<'_>) -> Result<PipeSpawned, BrokerError> {
        if !self.is_alive() {
            return Err(BrokerError::InvalidRequest(
                "the helper broker is not running".to_string(),
            ));
        }
        let target_process = self.process_handle();
        let mut handed: Vec<HandedOff> = Vec::with_capacity(4);
        // A Job handle is not inheritable: `JOB_LIST` resolves it by value in the helper table.
        let job_handle = hand_over(target_process, spec.job, false, &mut handed)?;
        let mut stdio = [0i64; 3];
        for (index, source) in spec.stdio.iter().enumerate() {
            stdio[index] = hand_over(target_process, *source, true, &mut handed)?;
        }
        let request = BrokerRequest {
            command: spec.command.to_string(),
            cwd: Some(cwd_string(spec.cwd)?),
            env: if spec.env.is_empty() {
                None
            } else {
                Some(spec.env.iter().cloned().collect::<BTreeMap<_, _>>())
            },
            job_handle,
            stdio,
            flags: spec.flags,
        };
        let line = serde_json::to_string(&request)?;
        let reply = self.request_line(&line);
        // Success or failure, the helper is done with the handoff: release the duplicates now.
        drop(handed);
        let reply = reply?;
        // The helper created this value inside *this* process, so it is adopted as is; releasing it
        // through the helper would be a use-after-close.
        let process = reply
            .process_handle
            .filter(|value| *value != 0)
            .map(|value| OwnedHandle::adopt(Handle::new(value as isize)));
        Ok(PipeSpawned { reply, process })
    }

    /// Send one line and read exactly one reply line, bounded by [`REPLY_BUDGET_MS`].
    ///
    /// The budget covers the whole round trip: a helper that accepted the control pipe and then
    /// stopped reading blocks the write just as a silent peer blocks the read, so both phases share
    /// one deadline.
    fn request_line(&mut self, line: &str) -> Result<BrokerReply, BrokerError> {
        let budget = Duration::from_millis(u64::from(REPLY_BUDGET_MS));
        let deadline = Instant::now() + budget;
        let answer = match self.write_line_within(line, deadline) {
            Ok(()) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                read_line_within(self.replies.handle(), remaining)
            }
            Err(error) => Err(error),
        };
        match answer {
            Ok(reply) => Ok(serde_json::from_str(reply.trim())?),
            Err(error) => {
                // A helper that missed the deadline is wedged, not slow: stop it now so the owner
                // starts a fresh one instead of queueing behind a corpse.
                let _ = win_ffi::process::terminate_process(self.child.process_handle(), 1);
                Err(error)
            }
        }
    }

    /// Write one request line, giving up at `deadline`.
    ///
    /// The control pipe is a synchronous zero-buffer byte pipe: `WriteFile` blocks until the helper
    /// reads, so a helper that accepted the pipe and then stopped reading would hold the caller
    /// forever. The write runs on a short-lived thread against its own non-inheritable duplicate of
    /// the handle, and the caller waits only until the shared deadline. On expiry the writer is
    /// detached with its own handle and the caller stops the helper, closing the pipe and releasing
    /// the thread. The duplicate means a straggling writer can never touch a handle this client has
    /// already closed.
    fn write_line_within(&self, line: &str, deadline: Instant) -> Result<(), BrokerError> {
        let duplicate = win_ffi::process::duplicate_handle(
            self.stream.handle(),
            0,
            sys::DUPLICATE_SAME_ACCESS,
        )?;
        let mut payload = Vec::with_capacity(line.len() + 1);
        payload.extend_from_slice(line.as_bytes());
        payload.push(b'\n');
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let writer = std::thread::Builder::new()
            .name("dsh-broker-write".to_string())
            .spawn(move || {
                let result = write_whole_line(duplicate.handle(), &payload);
                drop(duplicate);
                let _ = done_tx.send(result);
            })?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        match done_rx.recv_timeout(remaining) {
            Ok(result) => {
                let _ = writer.join();
                result
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                // Drop the join handle: the thread owns its duplicate and exits once the caller
                // stops the helper and the pipe breaks.
                Err(reply_timeout())
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                let _ = writer.join();
                Err(BrokerError::Io(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "the control pipe writer exited without reporting",
                )))
            }
        }
    }
}

impl Drop for BrokerClient {
    fn drop(&mut self) {
        // Explicit shutdown first, then a bounded wait, then a hard stop: a helper that cannot be
        // reached must not outlive its owner.
        let _ = self.request_line("{\"op\":\"shutdown\"}");
        let still_running = matches!(self.child.wait(SHUTDOWN_GRACE_MS), Ok(WaitOutcome::Timeout));
        if still_running {
            let _ = win_ffi::process::terminate_process(self.child.process_handle(), 1);
            let _ = self.child.wait(SHUTDOWN_GRACE_MS);
        }
    }
}

/// Duplicate one handle into the helper table and record it for remote release.
fn hand_over(
    target_process: Handle,
    source: Handle,
    inherit: bool,
    handed: &mut Vec<HandedOff>,
) -> Result<i64, BrokerError> {
    let duplicate = win_ffi::process::duplicate_handle_into(
        source,
        target_process,
        inherit,
        sys::DUPLICATE_SAME_ACCESS,
    )?;
    handed.push(HandedOff {
        target_process,
        handle: duplicate,
    });
    Ok(duplicate.raw() as i64)
}

/// A fresh control pipe name for one client.
fn control_pipe_name() -> String {
    let id = CONTROL_PIPE_COUNTER.fetch_add(1, Ordering::SeqCst);
    format!("{CONTROL_PIPE_PREFIX}{}-{id}", sys::current_process_id())
}

/// Command line for a helper child: the program path quoted, then the fixed arguments.
///
/// The arguments are the sidecar's own identifiers and test-harness flags, none of which can contain
/// whitespace or quotes, so no argument-level quoting is applied.
fn command_line_for(program: &Path, args: &[String]) -> String {
    let mut line = String::with_capacity(program.as_os_str().len() + args.len() * 16 + 4);
    line.push('"');
    line.push_str(&program.to_string_lossy());
    line.push('"');
    for argument in args {
        line.push(' ');
        line.push_str(argument);
    }
    line
}

/// Connect to the helper control pipe, bounded by a deadline and by the child's liveness.
fn connect_before_deadline(name: &str, child: &ChildProcess) -> Result<OwnedHandle, BrokerError> {
    let deadline = Instant::now() + Duration::from_millis(CONNECT_TIMEOUT_MS);
    loop {
        match win_ffi::pipe::connect_to_named_pipe(name, false) {
            Ok(handle) => return Ok(handle),
            Err(error)
                if error.code == sys::ERROR_FILE_NOT_FOUND || error.code == sys::ERROR_PIPE_BUSY =>
            {
                // The helper may have died before creating the instance: report that, do not wait
                // out the whole deadline for a pipe that will never appear.
                if matches!(child.wait(0), Ok(WaitOutcome::Signaled(_))) {
                    let code = win_ffi::process::exit_code(child.process_handle())
                        .map(|value| value.to_string())
                        .unwrap_or_else(|_| "unknown".to_string());
                    return Err(BrokerError::InvalidRequest(format!(
                        "the helper broker exited before its control pipe existed (exit code {code})"
                    )));
                }
                if Instant::now() >= deadline {
                    return Err(BrokerError::InvalidRequest(format!(
                        "the helper broker did not publish {name} in time"
                    )));
                }
                std::thread::sleep(CONNECT_POLL);
            }
            Err(error) => return Err(BrokerError::Win32(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(command: &str) -> BrokerRequest {
        BrokerRequest {
            command: command.to_string(),
            cwd: None,
            env: None,
            job_handle: 0,
            stdio: [1, 2, 3],
            flags: 0,
        }
    }

    #[test]
    fn dead_and_duplicate_handles_are_filtered_out() {
        assert_eq!(filter_stdio(&[0, 5, 5]), vec![Handle::new(5)]);
        assert!(filter_stdio(&[-1, -2, -10]).is_empty());
        assert_eq!(
            filter_stdio(&[9, 8, 7]),
            vec![Handle::new(9), Handle::new(8), Handle::new(7)]
        );
    }

    #[test]
    fn a_plan_needs_three_distinct_live_handles() {
        let mut bad = request("cmd.exe /c exit 0");
        bad.stdio = [0, 0, 0];
        assert!(plan_request(&bad).is_err());

        let mut closer = request("cmd.exe /c exit 0");
        closer.stdio = [4, 5, 4];
        assert!(plan_request(&closer).is_err());

        // A value that is not an open handle of this process is refused before it can reach
        // `HANDLE_LIST`, instead of failing later inside `CreateProcessW` with an unrelated error.
        let mut forged = request("cmd.exe /c exit 0");
        forged.stdio = [1, 2, 3];
        assert!(plan_request(&forged).is_err());

        let (read_a, write_a) = win_ffi::pipe::create_pipe(0, false).expect("pipe a");
        let (read_b, _write_b) = win_ffi::pipe::create_pipe(0, false).expect("pipe b");
        let mut live = request("cmd.exe /c exit 0");
        live.stdio = [read_a.raw() as i64, write_a.raw() as i64, read_b.raw() as i64];
        let good = plan_request(&live).expect("plan");
        assert_eq!(good.stdio.len(), 3);
        assert_eq!(
            good.flags & sys::EXTENDED_STARTUPINFO_PRESENT,
            sys::EXTENDED_STARTUPINFO_PRESENT
        );
    }

    #[test]
    fn suspended_requests_are_refused_by_the_plan() {
        let mut suspended = request("cmd.exe /c exit 0");
        suspended.flags = sys::CREATE_SUSPENDED;
        let error = plan_request(&suspended).expect_err("suspended");
        assert!(error.is_invalid_request(), "{error}");
    }

    /// R5: the child is created with `PARENT_PROCESS` set to this process and `JOB_LIST` carrying
    /// the requested Job — asserted on the options that go to `CreateProcessW`.
    ///
    /// A source scan cannot tell that apart from a comment, which is how the `CREATE_NO_WINDOW`
    /// claim survived review: prose satisfied the grep while the flag was absent.
    #[test]
    fn the_spawn_options_carry_parent_process_and_job_list() {
        let (read_a, write_a) = win_ffi::pipe::create_pipe(0, false).expect("pipe a");
        let (read_b, _write_b) = win_ffi::pipe::create_pipe(0, false).expect("pipe b");
        let mut live = request("cmd.exe /c exit 0");
        live.stdio = [read_a.raw() as i64, write_a.raw() as i64, read_b.raw() as i64];
        // A real Job, so `JOB_LIST` has something to carry.
        let job = crate::spawn::managed_job().expect("managed job");
        live.job_handle = job.handle().raw() as i64;
        let plan = plan_request(&live).expect("plan");
        let duplicates: Vec<DuplicatedHandle> = plan
            .stdio
            .iter()
            .map(|handle| DuplicatedHandle::new(*handle))
            .collect::<Result<_, _>>()
            .expect("duplicates");
        let parent = open_process(PROCESS_CREATE_PROCESS, sys::current_process_id()).expect("self");
        let environment = environment_block(&plan.env).expect("env");

        let options = spawn_options_for(&plan, &duplicates, parent.handle(), environment);
        assert_eq!(
            options.parent_process.map(|handle| handle.raw()),
            Some(parent.handle().raw()),
            "R5: PARENT_PROCESS must name this process, not a pseudo handle"
        );
        assert_eq!(
            options.job_list.len(),
            1,
            "R5: the child is born into the requested Job, so it is never uncontained"
        );
        assert_eq!(
            options.job_list[0].raw(),
            job.handle().raw(),
            "and it is the exact handle the request named"
        );
        assert!(options.inherit_handles, "the duplicated stdio ends must be inheritable");
        assert_eq!(options.handle_list.len(), 3, "exactly the three child ends");
        assert_eq!(
            options.creation_flags & sys::EXTENDED_STARTUPINFO_PRESENT,
            sys::EXTENDED_STARTUPINFO_PRESENT
        );
        assert_eq!(
            options.creation_flags & sys::CREATE_SUSPENDED,
            0,
            "the child must never start suspended"
        );
    }

    /// R5: the duplicate is closed through `DUPLICATE_CLOSE_SOURCE`, so no value survives the request.
    #[test]
    fn a_duplicated_handle_is_closed_by_the_close_source_path() {
        let (read_a, _write_a) = win_ffi::pipe::create_pipe(0, false).expect("pipe");
        let duplicate = DuplicatedHandle::new(read_a.handle()).expect("duplicate");
        let raw = duplicate.handle();
        assert!(sys::handle_is_open(raw), "the duplicate is live before the drop");
        drop(duplicate);
        assert!(
            !sys::handle_is_open(raw),
            "DUPLICATE_CLOSE_SOURCE must leave no handle behind"
        );
        // The source is untouched: the close source refers to the cancel target of the drop.
        assert!(
            sys::handle_is_open(Handle::new(read_a.raw())),
            "the caller's handle is not closed"
        );
    }

    #[test]
    fn job_handles_are_passed_through_or_refused_never_invented() {
        assert!(job_list_for(0).expect("no job").is_empty());
        assert!(job_list_for(-1).is_err(), "a pseudo handle is not a Job");
        assert_eq!(
            job_list_for(1234).expect("job"),
            vec![Handle::new(1234)]
        );
    }

    #[test]
    fn the_worker_loop_answers_every_line_and_survives_garbage() {
        let input = "{\"command\":\"cmd.exe /c exit 0\",\"stdio\":[4,5,6]}\nnot json\n\n";
        let mut replies: Vec<u8> = Vec::new();
        run_worker_with(std::io::Cursor::new(input), &mut replies, |_request| BrokerReply {
            ok: true,
            pid: 4242,
            last_error: 0,
            ..BrokerReply::default()
        })
        .expect("worker loop");
        let text = String::from_utf8(replies).expect("utf8");
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 2, "one reply per non-empty line: {text}");
        assert!(lines[0].contains("\"pid\":4242"));
        assert!(lines[1].contains("\"ok\":false"));
        assert!(lines[1].contains("\"last_error\":87"));
    }

    #[test]
    fn a_silent_peer_times_out_and_a_late_line_still_arrives() {
        let (read_end, write_end) = win_ffi::pipe::create_pipe(4096, false).expect("pipe");
        // The write end stays open on purpose: the reader must see silence, not EOF.
        let started = Instant::now();
        let error = read_line_within(read_end.handle(), Duration::from_millis(120))
            .expect_err("a silent peer must time out");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "the deadline must bound the read, took {:?}",
            started.elapsed()
        );
        assert!(error.to_string().contains("did not answer"), "{error}");
        win_ffi::pipe::write(write_end.handle(), b"{\"ok\":true}\n", None).expect("write reply");
        let line = read_line_within(read_end.handle(), Duration::from_secs(2)).expect("reply line");
        assert_eq!(line, "{\"ok\":true}");
    }
}
