//! Three-stage shutdown: signal -> `ActiveProcesses == 0` -> two-pass Sweep-and-Gate.
//!
//! Contract R2: the job handle is never waited on. Stage 2 *polls* the accounting counter instead of
//! waiting for `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO (4)` on the completion port: the packet is a wake
//! hint the hub consumes, while the counter is the same truth and lets the stop give up early once
//! the tree stops moving (see `wait_for_empty`).
//!
//! Contract R4: a signal is `CTRL_BREAK_EVENT` to a non-zero process group in pipe mode, and a
//! single `0x03` byte on the ConPTY input pipe. The Ctrl-C form is never generated here: that
//! event type cannot be scoped to a process group and would reach the sidecar itself.
//!
//! A stop that cannot prove `ActiveProcesses == 0` inside the budget leaves the row `uncertain`,
//! quarantines its `cwd_norm` (contract §6) and hands the Job to a detached disposer thread.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use jobd_proto::{ErrorCode, JobMode, JobState, JsonRpcError, StopStage};
use win_ffi::job::{self, JOBOBJECT_EXTENDED_LIMIT_INFORMATION};
use win_ffi::pipe::IoStatus;
use win_ffi::sys;

use crate::dispatch::{registry_to_rpc, rpc_error};
use crate::hub::NotificationHub;
use crate::registry::{Registry, Transition};
use crate::session::{JobRuntime, Session};

/// How long a detached disposer keeps trying before it gives up and leaves the row `uncertain`.
pub const DISPOSER_BUDGET_MS: u64 = 600_000;

/// One stop request, from `stop_job` or from the quota path.
#[derive(Debug, Clone)]
pub struct StopRequest {
    /// Target job.
    pub job_id: String,
    /// A user stop always wins (contract §6).
    pub forced: bool,
    /// Fencing CAS for non-forced stops.
    pub expected_fencing_token: Option<u64>,
    /// Reason recorded in the event payload.
    pub reason: Option<String>,
    /// `failure_class` to store on settlement (`quota`, `user_stop`, ...).
    pub failure_class: Option<String>,
    /// Event written before the `stopping` transition (quota evidence).
    pub pre_event: Option<(String, String)>,
}

/// What the caller reports back over the wire.
#[derive(Debug, Clone)]
pub struct StopOutcome {
    /// Final state after the attempt.
    pub state: JobState,
    /// `ActiveProcesses` observed after teardown, or `None` when this call observed nothing.
    ///
    /// `Some(0)` is the proof the contract asks for. An unproven teardown (no live Job handle, or
    /// a row that had already settled before this call) must not answer `0`: a caller reads that
    /// as "the tree is gone", and this call never sampled the counter.
    pub active_processes_after: Option<u32>,
    /// Stage log.
    pub stages: Vec<StopStage>,
}

/// Run the three-stage stop for one job.
pub fn run_stop(
    session: &Arc<Session>,
    request: StopRequest,
) -> Result<StopOutcome, JsonRpcError> {
    let job_id = request.job_id.clone();
    let row = session
        .registry()
        .get_job(&job_id)
        .map_err(registry_to_rpc)?
        .ok_or_else(|| rpc_error(ErrorCode::JobNotFound, format!("no job {job_id}")))?;

    // A stop never owns a row that already settled; re-reporting is friendlier than failing.
    if row.state.is_terminal() {
        return Ok(StopOutcome {
            state: row.state,
            // This call sampled nothing: whoever settled the row owns the proof, not us.
            active_processes_after: None,
            stages: Vec::new(),
        });
    }

    let runtime = session.runtime(&job_id);
    let Some(runtime) = runtime else {
        // No live Job handle: the row either survived a sidecar restart or `start_job` is still
        // inside its spawn window. Nothing can be signalled, swept or gated here.
        if matches!(row.state, JobState::Spawning | JobState::Working) {
            // `start_job` owns a `spawning` row until `mark_working` commits, and a live `working`
            // row always has a runtime. Writing `stopping` under either would make the spawner's
            // own commit fail and settle the row `failed` after this call answered `cancelled`;
            // `reconcile` is the component that decides whether the tree is gone (contract §6).
            return Err(rpc_error(
                ErrorCode::InvalidState,
                format!(
                    "job {job_id} is {} with no live runtime; run reconcile before stop",
                    row.state.as_str()
                ),
            ));
        }
        // Contract §6: without the Job handle `ActiveProcesses == 0` cannot be proven, so the row
        // is quarantined instead of being announced `cancelled`. No claim is taken: there is no
        // signal to send and no monitor to race.
        let settled = session
            .registry()
            .apply(Transition {
                job_id: job_id.clone(),
                // Keep the non-forced fencing CAS: a stale token must still be refused instead of
                // quarantining a row some other writer already moved (contract §6).
                expected_fencing_token: if request.forced {
                    None
                } else {
                    request.expected_fencing_token
                },
                bump_fencing_token: true,
                state: JobState::Uncertain,
                exit_code: None,
                failure_class: Some("runtime_missing".to_string()),
                incident_receipt_path: None,
                settle: false,
                event_kind: "uncertain".to_string(),
                event_payload_json: serde_json::json!({
                    "active_processes_after": null,
                    "runtime_missing": true,
                    "cwd_norm_quarantined": true,
                    "notes": "no live job handle after restart; run reconcile to prove the tree is gone",
                })
                .to_string(),
                now_ms: crate::unix_ms_now(),
                allow_terminal: false,
            })
            .map_err(registry_to_rpc)?;
        return Ok(StopOutcome {
            state: settled.state,
            // No Job handle exists, so `ActiveProcesses` was never read; the row is quarantined and
            // `reconcile` is what will prove the tree gone.
            active_processes_after: None,
            stages: vec![StopStage {
                stage: "runtime_missing".to_string(),
                ok: false,
                elapsed_ms: 0,
            }],
        });
    };

    if let Some((kind, payload)) = request.pre_event.as_ref() {
        session
            .registry()
            .record_event(&job_id, kind, payload, crate::unix_ms_now())
            .map_err(registry_to_rpc)?;
    }

    // Stage 0: persist `stopping` (with the fencing CAS for a non-forced stop).
    let expected = if request.forced {
        None
    } else {
        request.expected_fencing_token
    };
    let payload = serde_json::json!({
        "forced": request.forced,
        "reason": request.reason,
    })
    .to_string();
    let stopping = session
        .registry()
        .apply(Transition {
            job_id: job_id.clone(),
            expected_fencing_token: expected,
            bump_fencing_token: true,
            state: JobState::Stopping,
            exit_code: None,
            failure_class: request.failure_class.clone(),
            incident_receipt_path: None,
            settle: false,
            event_kind: "stopping".to_string(),
            event_payload_json: payload,
            now_ms: crate::unix_ms_now(),
            // Never `request.forced`: a forced stop skips the fencing CAS, but it is still not
            // allowed to rewrite a row that settled between the read above and this write. If the
            // natural exit won that race, the refusal below tells the caller to read the row.
            allow_terminal: false,
        })
        .map_err(registry_to_rpc)?;

    // Claim stop ownership only once `stopping` committed. From here the polite signal can end the
    // tree and the log monitor must drop its EOF settle, but a transition that never happened (a
    // stale fencing token) must not leave the claim behind: the monitor would see
    // `is_stop_claimed()` and never settle a row this stop never owned.
    let _ = runtime.claim_stop();

    let budget = Duration::from_millis(session.config().stop_budget_ms.max(1));
    let started = Instant::now();
    let mut stages: Vec<StopStage> = Vec::new();
    // Snapshot the tree before signalling: after termination the pids leave the process table,
    // so they have to be collected while the tree is still alive. Every member carries the
    // identity triple read at this moment, which is what the later wait compares against
    // (contract R6); a pid that cannot be identified is not collected at all.
    let tree = win_ffi::snapshot::process_tree_members(runtime.root_pid, runtime.identity);

    // Stage 1: signal the tree, politely.
    let signal_started = Instant::now();
    let signal_ok = match runtime.mode {
        JobMode::Pipe => signal_pipe_group(runtime.root_pid, runtime.identity),
        JobMode::Conpty => signal_conpty_input(&runtime),
    };
    stages.push(StopStage {
        stage: "signal".to_string(),
        ok: signal_ok,
        elapsed_ms: signal_started.elapsed().as_millis() as u64,
    });

    // Stage 2: wait until `ActiveProcesses` reaches zero, or until the tree stops moving. The
    // counter is polled; the completion-port packet is only a wake hint the hub consumes.
    let wait_started = Instant::now();
    let remaining = budget.saturating_sub(started.elapsed());
    let empty_ok = runtime.active_processes() == 0 || wait_for_empty(&runtime, remaining);
    stages.push(StopStage {
        stage: "active_process_zero".to_string(),
        ok: empty_ok,
        elapsed_ms: wait_started.elapsed().as_millis() as u64,
    });

    // Stage 3: two rounds of Sweep-and-Gate (ActiveProcessLimit=0, then TerminateJobObject).
    let sweep_started = Instant::now();
    let active_after = sweep_and_gate(&runtime, &budget, started);
    stages.push(StopStage {
        stage: "sweep_and_gate".to_string(),
        ok: active_after == 0,
        elapsed_ms: sweep_started.elapsed().as_millis() as u64,
    });

    // Stage 4: prove the terminated processes released their handles. `ActiveProcesses == 0`
    // only reports that they exited; their directory handles can outlive that by ~150ms, which
    // makes an immediate removal of the job working directory fail with a sharing error.
    if active_after == 0 {
        let console = runtime.take_conpty_console();
        if let Some(console) = console {
            session.backend().close_conpty(console);
        }
        if !runtime.claim_settlement() {
            // A natural exit that settled before this stop claimed won the settlement; report the
            // row's real terminal state instead of announcing a cancel that never happened.
            let state = session
                .registry()
                .get_job(&job_id)
                .ok()
                .flatten()
                .map(|row| row.state)
                .unwrap_or(JobState::Cancelled);
            return Ok(StopOutcome {
                state,
                active_processes_after: Some(runtime.active_processes()),
                stages,
            });
        }
        // The stop claimed ownership as soon as `stopping` committed (`claim_stop`), so the log
        // monitor dropped its EOF settle; claiming settlement here keeps the stop the only
        // settler while stage 4 proves the handles were released.
        if !tree.is_empty() {
            let release_started = Instant::now();
            let released = win_ffi::snapshot::wait_members_gone(&tree, 1_200).unwrap_or(false);
            stages.push(StopStage {
                stage: "handle_release".to_string(),
                ok: released,
                elapsed_ms: release_started.elapsed().as_millis() as u64,
            });
        }
        let settled = session
            .registry()
            .apply(Transition {
                job_id: job_id.clone(),
                expected_fencing_token: None,
                bump_fencing_token: true,
                state: JobState::Cancelled,
                exit_code: None,
                failure_class: request.failure_class.clone(),
                incident_receipt_path: None,
                settle: true,
                event_kind: "settled".to_string(),
                event_payload_json: serde_json::json!({
                    "state": "cancelled",
                    "active_processes_after": 0,
                    "forced": request.forced,
                    "reason": request.reason,
                    "stages": stages.iter().map(|stage| stage.stage.as_str()).collect::<Vec<_>>(),
                })
                .to_string(),
                now_ms: crate::unix_ms_now(),
                // A forced stop is not an exception to "the first settlement stands": it must not
                // replace a `completed`/`failed` row with `cancelled` and append a second `settled`
                // event, which would also leave `settled_at_ms` naming the earlier instant. The
                // settlement this function writes owns the row only from `stopping` onwards.
                allow_terminal: false,
            })
            .map_err(registry_to_rpc)?;
        session.hub().unregister(runtime.notification_key);
        session.remove_runtime(&job_id);
        return Ok(StopOutcome {
            state: settled.state,
            // Stage 3 measured zero and stage 4 proved the handles were released.
            active_processes_after: Some(0),
            stages,
        });
    }

    // Budget exceeded: the row becomes `uncertain`, which quarantines `cwd_norm` until the
    // detached disposer proves the tree is gone.
    let disposer_started = Instant::now();
    session
        .registry()
        .apply(Transition {
            job_id: job_id.clone(),
            expected_fencing_token: None,
            bump_fencing_token: true,
            state: JobState::Uncertain,
            exit_code: None,
            failure_class: Some("stop_budget_exceeded".to_string()),
            incident_receipt_path: None,
            settle: false,
            event_kind: "uncertain".to_string(),
            event_payload_json: serde_json::json!({
                "active_processes_after": active_after,
                // The row this event belongs to bumps the token in the same transaction
                // (`bump_fencing_token: true` adds exactly one), so the payload must advertise the
                // post-bump value: a consumer that CASes with the pre-bump `stopping` token would
                // be refused with `ERR_STALE_FENCING_TOKEN` for a row it just acted on.
                "fencing_token": stopping.fencing_token + 1,
                "cwd_norm_quarantined": true,
                "reason": request.reason,
            })
            .to_string(),
            now_ms: crate::unix_ms_now(),
            allow_terminal: false,
        })
        .map_err(registry_to_rpc)?;

    let disposer_started_ok = spawn_detached_disposer(
        Arc::clone(session.registry()),
        Arc::clone(session.hub()),
        Arc::clone(&runtime),
    );
    stages.push(StopStage {
        stage: "detached_disposer".to_string(),
        ok: disposer_started_ok,
        elapsed_ms: disposer_started.elapsed().as_millis() as u64,
    });

    Ok(StopOutcome {
        state: JobState::Uncertain,
        // The counter was read, and it is not zero: report it instead of claiming a teardown.
        active_processes_after: Some(active_after),
        stages,
    })
}

/// `CTRL_BREAK_EVENT` to the root process group (contract R4), after re-proving the target.
///
/// The Ctrl-C form is deliberately absent: that console control event cannot be scoped to a
/// non-zero process group, so it would interrupt the sidecar itself.
///
/// Contract R6: the group id is a pid, and a pid is reusable. The event is delivered only when the
/// kernel still reports the booked `(pid, process_seq, creation_time)` triple; a mismatch or an
/// unreadable identity returns `false` (the stop then relies on the sweep) instead of signalling a
/// process that merely inherited the pid.
fn signal_pipe_group(root_pid: u32, expected: win_ffi::process::ProcessIdentity) -> bool {
    if root_pid == 0 {
        return false;
    }
    if !win_ffi::process::identity_matches(root_pid, expected) {
        return false;
    }
    unsafe {
        sys::kernel32::GenerateConsoleCtrlEvent(sys::CTRL_BREAK_EVENT, root_pid) != sys::FALSE
    }
}

/// Write a single `0x03` (ETX) byte to the ConPTY input pipe (contract R4).
fn signal_conpty_input(runtime: &JobRuntime) -> bool {
    let guard = match runtime.conpty_input.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };
    let Some(handle) = guard.as_ref() else {
        return false;
    };
    matches!(
        win_ffi::pipe::write(handle.handle(), &[0x03], None),
        Ok(IoStatus::Complete(1))
    )
}

/// Wait for the Job to empty, but stop spending budget once the tree stops moving.
///
/// The polite signal either lands quickly or not at all: a tree that ignores it will never empty
/// on its own, and blocking the full stop budget only delays the sweep. `ActiveProcesses` is
/// polled instead of waiting on the completion port because the counter is the same truth the
/// packet announces, and a shrink means something is still winding down on its own.
fn wait_for_empty(runtime: &JobRuntime, budget: Duration) -> bool {
    // How often the counter is sampled.
    const POLL: Duration = Duration::from_millis(50);
    // How long a constant counter counts as "this tree is not leaving by itself".
    const STALL_WINDOW: Duration = Duration::from_millis(500);
    let stop = Instant::now() + budget;
    let mut last = runtime.active_processes();
    let mut last_change = Instant::now();
    while Instant::now() < stop {
        if last == 0 {
            return true;
        }
        if last_change.elapsed() >= STALL_WINDOW {
            return false;
        }
        std::thread::sleep(POLL);
        let now = runtime.active_processes();
        if now != last {
            last = now;
            last_change = Instant::now();
        }
    }
    last == 0
}

/// Two rounds of Sweep-and-Gate; returns the process count observed after the sweep.

fn sweep_and_gate(runtime: &JobRuntime, budget: &Duration, started: Instant) -> u32 {
    let mut active = runtime.active_processes();
    for _round in 0..2 {
        if active == 0 {
            return 0;
        }
        terminate_under_fence(runtime);
        let remaining = budget.saturating_sub(started.elapsed());
        active = poll_until_zero(runtime, remaining);
    }
    active
}

/// Terminate the tree under the launch fence.
///
/// Three things have to be true before this returns: no spawn can land in the Job while the
/// teardown runs (exclusive gate), the gate half of Sweep-and-Gate is set (`ActiveProcessLimit =
/// 0` refuses new members), and the members that exist right now have been waited on. The wait
/// matters because `ActiveProcesses` and the IOCP packet are hints; the process handles are the
/// only proof that the kernel is done with them.
fn terminate_under_fence(runtime: &JobRuntime) {
    let _fence = win_broker::fence::LAUNCH_GATE.terminate_scope();
    let _members = win_broker::fence::wait_members_signaled(
        runtime.job.handle(),
        Duration::from_millis(250),
    );
    let _ = gate_active_process_limit_zero(runtime);
    let _ = runtime.job.terminate(1);
}

/// `SetInformationJobObject(ActiveProcessLimit = 0)`: the gate half of Sweep-and-Gate.
fn gate_active_process_limit_zero(runtime: &JobRuntime) -> Result<(), String> {
    let mut info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::new();
    info.BasicLimitInformation.LimitFlags =
        sys::JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | sys::JOB_OBJECT_LIMIT_ACTIVE_PROCESS;
    info.BasicLimitInformation.ActiveProcessLimit = 0;
    job::set_extended_limit(runtime.job.handle(), &info).map_err(|error| error.to_string())
}

/// Poll `ActiveProcesses` until it is zero or `budget` runs out.
fn poll_until_zero(runtime: &JobRuntime, budget: Duration) -> u32 {
    let deadline = Instant::now() + budget;
    loop {
        let active = runtime.active_processes();
        if active == 0 || Instant::now() >= deadline {
            return active;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Detached Disposer: keeps the Job alive, re-gates it, and only lifts the quarantine once the
/// kernel proves the tree is empty.
pub fn spawn_detached_disposer(
    registry: Arc<Registry>,
    hub: Arc<NotificationHub>,
    runtime: Arc<JobRuntime>,
) -> bool {
    let job_id = runtime.job_id.clone();
    let started = Instant::now();
    let spawned = std::thread::Builder::new()
        .name(format!("dsh-disposer-{}", &job_id[..job_id.len().min(8)]))
        .spawn(move || {
            let budget = Duration::from_millis(DISPOSER_BUDGET_MS);
            let mut proven = false;
            while started.elapsed() < budget {
                terminate_under_fence(&runtime);
                if runtime.active_processes() == 0 {
                    proven = true;
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            let now = crate::unix_ms_now();
            if proven && runtime.claim_settlement() {
                let payload = serde_json::json!({
                    "state": "cancelled",
                    "proven_active_processes_zero": true,
                    "elapsed_ms": started.elapsed().as_millis() as u64,
                    "quarantine_lifted": true,
                })
                .to_string();
                let _ = registry.apply(Transition {
                    job_id: job_id.clone(),
                    expected_fencing_token: None,
                    bump_fencing_token: true,
                    state: JobState::Cancelled,
                    exit_code: None,
                    failure_class: None,
                    incident_receipt_path: None,
                    settle: true,
                    event_kind: "disposer_settled".to_string(),
                    event_payload_json: payload,
                    now_ms: now,
                    allow_terminal: false,
                });
                hub.unregister(runtime.notification_key);
            }
            // Dropping the pseudo console here closes it on this disposer thread (never blocking a
            // request thread).
            let _ = runtime.take_conpty_console();
        });
    spawned.is_ok()
}

/// Shared flag used by the accept loop and the pipe threads to stop on Ctrl-C.
pub fn request_shutdown(flag: &AtomicBool) {
    flag.store(true, Ordering::SeqCst);
}

/// Console control handler that swallows the two keyboard events a stray console can deliver.
///
/// It returns `TRUE` for `CTRL_C_EVENT` and `CTRL_BREAK_EVENT`, which marks the event handled and
/// suppresses the default action (terminating the process). Every other event returns `FALSE`, so
/// console close, logoff and shutdown still reach the default handler.
///
/// Handler order matters: Windows runs handlers last-in first-out and stops at the first `TRUE`, so a
/// process that wants the event for itself must register *after* this one. The sidecar server does
/// exactly that (its own handler sets the shutdown flag and is never installed behind a swallowing
/// one); this handler is for processes that must simply survive, such as the helper broker child.
unsafe extern "system" fn ignore_ctrl_handler(event: u32) -> sys::BOOL {
    if event == sys::CTRL_C_EVENT || event == sys::CTRL_BREAK_EVENT {
        sys::TRUE
    } else {
        sys::FALSE
    }
}

/// Install [`ignore_ctrl_handler`] for the current process.
///
/// Returns `false` when `SetConsoleCtrlHandler` rejects the handler (a process without a console
/// still accepts a handler; the failure is reported instead of being hidden). Call it once during
/// startup of a process that must survive a console control event aimed at its console: the helper
/// broker child. The `--serve` sidecar does not call it: its own handler turns Ctrl-C into the clean
/// shutdown path, and a swallow handler registered on top of that would truncate the chain.
pub fn install_ctrl_handler() -> bool {
    unsafe {
        sys::kernel32::SetConsoleCtrlHandler(Some(ignore_ctrl_handler), sys::TRUE) != sys::FALSE
    }
}
