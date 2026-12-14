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

use std::collections::BTreeMap;
use std::io::{BufRead, Write};
use std::sync::{Mutex, MutexGuard};

use serde::{Deserialize, Serialize};
use win_ffi::job::is_in_job;
use win_ffi::process::{
    open_process, spawn_with_attributes, EnvironmentBlock, ProcessIdentity, SpawnOptions, StdHandles,
};
use win_ffi::sys::{self, Handle};

use crate::error::BrokerError;
use crate::spawn::{cwd_string, environment_block};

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
        let reply = match serde_json::from_str::<BrokerRequest>(trimmed) {
            Ok(request) => spawn(&request),
            Err(error) => BrokerReply::protocol_failure(&error),
        };
        serde_json::to_writer(&mut replies, &reply)?;
        replies.write_all(b"\n")?;
        replies.flush()?;
    }
    Ok(())
}

/// The real spawner behind the worker loop.
fn spawn_via_broker(request: &BrokerRequest) -> BrokerReply {
    match plan_request(request).and_then(|plan| spawn_plan(&plan)) {
        Ok(reply) => reply,
        Err(error) => BrokerReply::failure(&error),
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
    let options = SpawnOptions {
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
        parent_process: Some(parent.handle()),
        handle_list: duplicates.iter().map(DuplicatedHandle::handle).collect(),
        pseudo_console: None,
    };

    let created = spawn_with_attributes(&options).map(|child| {
        let pid = child.pid;
        let identity: Option<ProcessIdentity> = child.identity().ok();
        (pid, identity)
    });
    // Immediate `DUPLICATE_CLOSE_SOURCE`, and always *before* the mutex is released so the next
    // spawn cannot see these values.
    drop(duplicates);
    drop(parent);
    drop(guard);

    let (pid, identity) = created?;
    Ok(BrokerReply {
        ok: true,
        pid,
        last_error: 0,
        error: None,
        process_seq: identity.map(|value| value.process_seq),
        creation_time_100ns: identity.map(|value| value.creation_time_100ns),
    })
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

        let good = plan_request(&request("cmd.exe /c exit 0")).expect("plan");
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
}
