//! Job lifecycle: `start_job`, `query_health`, `reconcile`, and the per-job log monitor.
//!
//! Ordering of `start_job` is contractual: the `spawning` row (with `done_condition`) is written
//! *before* the spawn, the identity triple is patched in afterwards, and only then does the row
//! become `working`. A spawn that fails leaves a settled `failed` row with `failure_class=spawn`,
//! so a crash never loses the job.

use std::path::PathBuf;
use std::sync::mpsc::{channel, Receiver};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use jobd_proto::{
    ErrorCode, HealthSample, JobMode, JobState, JsonRpcError, QueryHealthParams, QueryHealthResult,
    ReconcileResult, ReconcileVerdict, ReconciledJob, StartJobParams, StartJobResult,
};
use win_ffi::job::{JobLimits, JobObject};

use crate::backend::{LogSignal, SpawnSpec};
use crate::dispatch::{registry_to_rpc, rpc_error};
use crate::paths::normalize_cwd;
use crate::registry::{normalize_progress_contract, NewJob, Transition};
use crate::session::{JobRuntime, Session};
use crate::stop::{run_stop, StopRequest};
use crate::{unix_ms_now, uuid};

/// Write the pre-spawn row, spawn the tree, patch the identity in and start the log monitor.
pub fn start_job(
    session: &Arc<Session>,
    params: StartJobParams,
) -> Result<StartJobResult, JsonRpcError> {
    let command = params.command.trim().to_string();
    if command.is_empty() {
        return Err(rpc_error(ErrorCode::InvalidState, "command must not be empty"));
    }
    if params.cwd.trim().is_empty() {
        return Err(rpc_error(ErrorCode::InvalidState, "cwd must not be empty"));
    }
    let cwd_path = PathBuf::from(&params.cwd);
    if !cwd_path.is_dir() {
        return Err(rpc_error(
            ErrorCode::InvalidState,
            format!("cwd does not exist or is not a directory: {}", params.cwd),
        ));
    }
    if params.log_path.trim().is_empty() {
        return Err(rpc_error(ErrorCode::InvalidState, "log_path must not be empty"));
    }
    crate::checkin::validate_start_job_timers(
        params.startup_grace_ms,
        params.check_every_ms,
        params.expected_max_ms,
    )
    .map_err(|detail| rpc_error(ErrorCode::InvalidRequest, detail))?;
    let cwd_norm = normalize_cwd(&params.cwd);
    if let Some(conflicting) = session.quarantine_conflict(&cwd_norm).map_err(registry_to_rpc)? {
        return Err(rpc_error(
            ErrorCode::CwdQuarantined,
            format!("cwd {cwd_norm} overlaps quarantined {conflicting}"),
        ));
    }

    let log_path = PathBuf::from(&params.log_path);
    if let Some(parent) = log_path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|error| {
                rpc_error(ErrorCode::SpawnFailed, format!("create log dir: {error}"))
            })?;
        }
    }

    let job_id = uuid::new_uuid_v4().map_err(|error| {
        rpc_error(ErrorCode::SpawnFailed, format!("job id: {error}"))
    })?;
    let now = unix_ms_now();
    let cap = params.output_bytes_cap.unwrap_or(jobd_proto::DEFAULT_OUTPUT_BYTES_CAP).max(1);
    let lease_ms = params.lease_ms.unwrap_or(session.timing().lease_ms).max(1);
    let lease_expires_at_ms = now.saturating_add(lease_ms as i64);
    // Wave 4: the resolved grace and the armed timers are persisted on the row before any spawn
    // happens, so a daemon restart keeps them. `0` and `None` both mean "not armed".
    let startup_grace_ms = params
        .startup_grace_ms
        .unwrap_or_else(|| session.timing().startup_grace_ms);
    let check_every_ms = params.check_every_ms.filter(|value| *value > 0);
    let expected_max_ms = params.expected_max_ms.filter(|value| *value > 0);
    let next_check_due_ms = check_every_ms.map(|ms| now.saturating_add(ms as i64));
    let deadline_at_ms = expected_max_ms.map(|ms| now.saturating_add(ms as i64));
    let progress_contract = normalize_progress_contract(params.progress_contract.clone());
    let env: Vec<(String, String)> = params
        .env
        .clone()
        .map(|map| map.into_iter().collect())
        .unwrap_or_default();

    // Contract §5: the row exists (with `done_condition`) before any process does.
    session
        .registry()
        .insert_job(NewJob {
            job_id: job_id.clone(),
            session_id: params.session_id.clone(),
            workspace_id: params.workspace_id.clone(),
            command: command.clone(),
            cwd: params.cwd.clone(),
            cwd_norm,
            done_condition: params.done_condition.clone(),
            mode: params.mode,
            log_path: params.log_path.clone(),
            output_bytes_cap: cap,
            lease_expires_at_ms,
            created_at_ms: now,
            startup_grace_ms,
            check_every_ms,
            expected_max_ms,
            next_check_due_ms,
            deadline_at_ms,
            progress_contract,
        })
        .map_err(registry_to_rpc)?;

    let job = match JobObject::anonymous() {
        Ok(job) => job,
        Err(error) => {
            let detail = format!("CreateJobObjectW: {error}");
            settle_failed(session, &job_id, "spawn", &detail, None);
            return Err(rpc_error(ErrorCode::SpawnFailed, detail));
        }
    };
    if let Err(error) = job.apply_limits(&JobLimits::kill_on_close()) {
        let detail = format!("SetInformationJobObject: {error}");
        settle_failed(session, &job_id, "spawn", &detail, None);
        return Err(rpc_error(ErrorCode::SpawnFailed, detail));
    }
    let key = session.next_notification_key();
    session.hub().register(key);
    if let Err(detail) = session.hub().associate(&job, key) {
        session.hub().unregister(key);
        settle_failed(session, &job_id, "spawn", &detail, None);
        return Err(rpc_error(ErrorCode::SpawnFailed, detail));
    }

    let spec = SpawnSpec {
        command,
        cwd: cwd_path,
        env,
        mode: params.mode,
    };
    let mut child = match session.backend().spawn(spec, job) {
        Ok(child) => child,
        Err(detail) => {
            session.hub().unregister(key);
            settle_failed(session, &job_id, "spawn", &detail, None);
            return Err(rpc_error(ErrorCode::SpawnFailed, detail));
        }
    };

    let (signals_tx, signals_rx) = channel::<LogSignal>();
    let guard = match session
        .backend()
        .start_log(&mut child, &log_path, cap, signals_tx.clone())
    {
        Ok(guard) => guard,
        Err(detail) => {
            {
                let _fence = win_broker::fence::LAUNCH_GATE.terminate_scope();
                let _ = child.job.terminate(1);
            }
            session.hub().unregister(key);
            settle_failed(session, &job_id, "spawn", &detail, None);
            return Err(rpc_error(ErrorCode::SpawnFailed, detail));
        }
    };

    let identity = child.identity;
    let root_pid = child.pid;
    let runtime = Arc::new(JobRuntime::new(
        job_id.clone(),
        params.mode,
        child.job,
        root_pid,
        identity,
        key,
        log_path,
        cap,
        signals_tx,
    ));
    if let Ok(mut slot) = runtime.log_guard.lock() {
        *slot = Some(guard);
    }
    if let Some(input) = child.conpty_input.take() {
        runtime.set_conpty_input(input);
    }
    if let Some(console) = child.conpty_console.take() {
        runtime.set_conpty_console(console);
    }
    // Prefer the handle the broker handed back: it was duplicated before the helper released its
    // own, so a child that already exited still reports its code. Opening the pid is only a
    // fallback for ConPTY and for helpers that predate the handoff.
    match child.process.take() {
        Some(process) => runtime.set_process_handle(process),
        None => {
            // Test-only knob: the exit-code race needs the caller to be slower than the child.
            // Nothing sets it in production; G9 sets it so that a regression back to "open the pid
            // after the fact" fails deterministically instead of flaking on a fast machine.
            if let Some(delay_ms) = test_open_delay_ms() {
                std::thread::sleep(std::time::Duration::from_millis(delay_ms));
            }
            if let Ok(process) = win_ffi::process::open_process(
                win_ffi::sys::PROCESS_QUERY_LIMITED_INFORMATION,
                root_pid,
            ) {
                runtime.set_process_handle(process);
            }
        }
    }
    session.insert_runtime(Arc::clone(&runtime));

    let working = match session.registry().mark_working(
        &job_id,
        (identity.pid, identity.process_seq, identity.creation_time_100ns),
        unix_ms_now(),
    ) {
        Ok(row) => row,
        Err(error) => {
            {
                let _fence = win_broker::fence::LAUNCH_GATE.terminate_scope();
                let _ = runtime.job.terminate(1);
            }
            session.hub().unregister(key);
            session.remove_runtime(&job_id);
            settle_failed(session, &job_id, "spawn", &error.to_string(), None);
            return Err(registry_to_rpc(error));
        }
    };

    spawn_log_monitor(Arc::downgrade(session), Arc::clone(&runtime), signals_rx);

    Ok(StartJobResult {
        job_id,
        state: working.state,
        root_pid,
        process_seq: identity.process_seq,
        creation_time_100ns: identity.creation_time_100ns,
        fencing_token: working.fencing_token,
        lease_expires_at_ms: working.lease_expires_at_ms,
        next_check_due_ms: working.next_check_due_ms,
        deadline_at_ms: working.deadline_at_ms,
    })
}

/// Sample the six health signals and persist the sample as `health_json`.
pub fn query_health(
    session: &Arc<Session>,
    params: QueryHealthParams,
) -> Result<QueryHealthResult, JsonRpcError> {
    let row = session
        .registry()
        .get_job(&params.job_id)
        .map_err(registry_to_rpc)?
        .ok_or_else(|| rpc_error(ErrorCode::JobNotFound, format!("no job {}", params.job_id)))?;
    let now = unix_ms_now();
    let mut health = match session.runtime(&params.job_id) {
        Some(runtime) => session.backend().sample(&runtime.job, runtime.root_pid, now),
        None => HealthSample {
            state: row.state,
            active_processes: 0,
            cpu_time_100ns: 0,
            io: jobd_proto::IoCounters::default(),
            root_handle_count: None,
            listening_ports: Vec::new(),
            wct_cycle: None,
            echo_input_disabled: None,
            drain3_novelty: None,
            sampled_at_ms: now,
        },
    };
    health.state = row.state;
    // `health_json` belongs to the probe loop (contract §3): merge the fresh sample into the stored
    // record instead of overwriting it, so the probe-only keys (`silent_windows`, the deltas, the
    // livelock flag) survive a manual `query_health`.
    let mut record = row
        .health_json
        .as_deref()
        .and_then(|text| serde_json::from_str::<serde_json::Value>(text).ok())
        .and_then(|value| match value {
            serde_json::Value::Object(map) => Some(map),
            _ => None,
        })
        .unwrap_or_default();
    if let serde_json::Value::Object(sampled) = serde_json::to_value(&health)
        .map_err(|error| rpc_error(ErrorCode::DbError, format!("serialize health: {error}")))?
    {
        for (key, value) in sampled {
            // A manual sample cannot produce every optional signal (`drain3_novelty` is the probe's
            // own score), so a null never erases what the probe already recorded.
            if value.is_null() && record.contains_key(&key) {
                continue;
            }
            record.insert(key, value);
        }
    }
    // Wave 4: the timer state is always reported in force, with nulls when a timer is unarmed.
    record.insert(
        "checkin".to_string(),
        serde_json::json!({
            "check_every_ms": row.check_every_ms,
            "expected_max_ms": row.expected_max_ms,
            "next_check_due_ms": row.next_check_due_ms,
            "deadline_at_ms": row.deadline_at_ms,
        }),
    );
    // Optional probes are added to the answer only, never to the stored periodic record, so a
    // plain `query_health` never returns stale on-demand results from an earlier call.
    let mut answer = record.clone();
    if let Some(probes) = params.probes.as_ref() {
        if probes.memory {
            let process_ids = session
                .runtime(&row.job_id)
                .map(|runtime| runtime.job.process_ids().unwrap_or_default())
                .unwrap_or_default();
            answer.insert(
                "memory".to_string(),
                win_probes::optional::memory_probe(&process_ids, now),
            );
        }
        if !probes.files.is_empty() {
            answer.insert(
                "files".to_string(),
                win_probes::optional::files_probe(&probes.files, now),
            );
        }
    }
    let merged = serde_json::Value::Object(record);
    let response = serde_json::Value::Object(answer);
    let json = serde_json::to_string(&merged)
        .map_err(|error| rpc_error(ErrorCode::DbError, format!("serialize health: {error}")))?;
    // A settled row keeps the sample it settled with: writing a later one would rewrite evidence
    // (the guard in `record_health` refuses it, so skip the write instead of surfacing an error for
    // a read-only question).
    if !row.state.is_terminal() {
        session
            .registry()
            .record_health(&params.job_id, &json, now)
            .map_err(registry_to_rpc)?;
    }
    // Answer with the merged record: the probe verdicts (`drain3_livelock`, `silent_windows`)
    // belong to the contract health record, and a caller must not need the state dir to read
    // them (contract §3).
    Ok(QueryHealthResult {
        job_id: params.job_id,
        health: response,
        // Read after the merge: a manual sample never bumps the token, but the row may have moved
        // on since it was loaded, and the freshest value is what a caller CASes with next.
        fencing_token: session
            .registry()
            .get_job(&row.job_id)
            .map_err(registry_to_rpc)?
            .map(|current| current.fencing_token)
            .or(Some(row.fencing_token)),
    })
}

/// Decide `alive` / `gone` for every unsettled row by comparing `process_seq`.
pub fn reconcile(session: &Arc<Session>) -> Result<ReconcileResult, JsonRpcError> {
    let rows = session
        .registry()
        .unsettled_jobs()
        .map_err(registry_to_rpc)?;
    let mut reconciled = Vec::with_capacity(rows.len());
    for row in rows {
        let Some((pid, process_seq, creation_time)) = row.identity() else {
            reconciled.push(ReconciledJob {
                job_id: row.job_id,
                verdict: ReconcileVerdict::Unknown,
                process_seq_matched: false,
            });
            continue;
        };
        let live = win_ffi::process::process_identity(pid).ok();
        let matched = live
            .as_ref()
            .map(|identity| {
                identity.process_seq == process_seq && identity.creation_time_100ns == creation_time
            })
            .unwrap_or(false);
        if matched {
            reconciled.push(ReconciledJob {
                job_id: row.job_id,
                verdict: ReconcileVerdict::Alive,
                process_seq_matched: true,
            });
        } else {
            settle_gone(session, &row, matched);
            reconciled.push(ReconciledJob {
                job_id: row.job_id,
                verdict: ReconcileVerdict::Gone,
                process_seq_matched: matched,
            });
        }
    }
    let quarantined_cwd = session
        .registry()
        .quarantined_cwd()
        .map_err(registry_to_rpc)?;
    Ok(ReconcileResult {
        reconciled,
        quarantined_cwd,
    })
}

/// Settle a row whose kernel identity no longer matches anything alive.
fn settle_gone(session: &Arc<Session>, row: &crate::registry::JobRow, seq_mismatch: bool) {
    let (state, failure_class) = match row.state {
        JobState::Stopping | JobState::Uncertain => (JobState::Cancelled, "reconcile_gone"),
        JobState::Spawning => (JobState::Failed, "reconcile_never_started"),
        _ => (JobState::Failed, "reconcile_gone"),
    };
    let payload = serde_json::json!({
        "verdict": "gone",
        "previous_state": row.state.as_str(),
        "process_seq_mismatch": seq_mismatch,
        "root_pid": row.root_pid,
        "process_seq": row.process_seq,
        "state": state.as_str(),
        "exit_code": Option::<i32>::None,
        "failure_class": failure_class,
    })
    .to_string();
    // `reconcile` is the one settlement that may rewrite an already terminal row: it is the
    // recovery path that proves the identity triple is gone after a restart.
    let _ = session.registry().apply(Transition {
        job_id: row.job_id.clone(),
        expected_fencing_token: None,
        bump_fencing_token: true,
        state,
        exit_code: None,
        failure_class: Some(failure_class.to_string()),
        incident_receipt_path: None,
        settle: true,
        event_kind: "reconciled".to_string(),
        event_payload_json: payload,
        now_ms: unix_ms_now(),
        allow_terminal: true,
    });
    if let Some(runtime) = session.remove_runtime(&row.job_id) {
        session.hub().unregister(runtime.notification_key);
    }
}

/// Test-only delay before the pid fallback opens the root process.
///
/// Reads `DSH_JOBD_TEST_OPEN_DELAY_MS`, which only the exit-code gate sets. A build that hands the
/// process handle back never reaches this code.
fn test_open_delay_ms() -> Option<u64> {
    std::env::var("DSH_JOBD_TEST_OPEN_DELAY_MS")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
}

/// Settle the pre-spawn row after a failed spawn or a failed state transition.
fn settle_failed(
    session: &Arc<Session>,
    job_id: &str,
    failure_class: &str,
    detail: &str,
    exit_code: Option<i32>,
) {
    let payload = serde_json::json!({
        "state": "failed",
        "failure_class": failure_class,
        "detail": detail,
    })
    .to_string();
    let _ = session.registry().apply(Transition {
        job_id: job_id.to_string(),
        expected_fencing_token: None,
        bump_fencing_token: false,
        state: JobState::Failed,
        exit_code,
        failure_class: Some(failure_class.to_string()),
        incident_receipt_path: None,
        settle: true,
        event_kind: "settled".to_string(),
        event_payload_json: payload,
        now_ms: unix_ms_now(),
        allow_terminal: false,
    });
}

/// Start the log monitor thread for one job.
pub fn spawn_log_monitor(
    session: Weak<Session>,
    runtime: Arc<JobRuntime>,
    signals: Receiver<LogSignal>,
) {
    let job_id = runtime.job_id.clone();
    let thread_name = format!("dsh-log-monitor-{}", &job_id[..job_id.len().min(8)]);
    let _ = std::thread::Builder::new().name(thread_name).spawn(move || {
        monitor_loop(session, runtime, signals);
    });
}

fn monitor_loop(session: Weak<Session>, runtime: Arc<JobRuntime>, signals: Receiver<LogSignal>) {
    let job_id = runtime.job_id.clone();
    let mut last_flush = Instant::now();
    while let Ok(signal) = signals.recv() {
        let Some(session) = session.upgrade() else {
            return;
        };
        let now = unix_ms_now();
        match signal {
            LogSignal::Bytes(total) => {
                // Contract §2.3: every chunk is a wake for `monitor_job`. Signal before the
                // throttled registry flush so a waiter never waits for the 200 ms sample.
                session.wake().signal();
                if last_flush.elapsed() >= Duration::from_millis(200) {
                    let _ = session.registry().record_output(&job_id, total, false, now);
                    last_flush = Instant::now();
                }
            }
            LogSignal::Quota { cap, written } => {
                session.wake().signal();
                let observed = std::fs::metadata(&runtime.log_path)
                    .map(|metadata| metadata.len())
                    .unwrap_or(0)
                    .max(written);
                let _ = session.registry().record_output(&job_id, observed, false, now);
                let payload = serde_json::json!({
                    "failure_class": "quota",
                    "cap": cap,
                    "written": observed,
                    "output_quota_exceeded": true,
                })
                .to_string();
                let _ = run_stop(
                    &session,
                    StopRequest {
                        job_id: job_id.clone(),
                        forced: true,
                        expected_fencing_token: None,
                        reason: Some("quota".to_string()),
                        failure_class: Some("quota".to_string()),
                        pre_event: Some(("quota_exceeded".to_string(), payload)),
                    },
                );
                return;
            }
            LogSignal::Ended { exit_code } => {
                session.wake().signal();
                if let Ok(metadata) = std::fs::metadata(&runtime.log_path) {
                    let _ = session
                        .registry()
                        .record_output(&job_id, metadata.len(), false, now);
                }
                // `win-broker` cannot know the exit code from the reader thread; it is read from
                // the query-only process handle, with a short grace period for the race where the
                // pipe closes a few milliseconds before the process object is signalled.
                let resolved = exit_code.or_else(|| wait_for_exit_code(&runtime));
                settle_from_exit(&session, &runtime, resolved);
                return;
            }
        }
    }
}

/// Poll the root exit code for up to 1.5 s after the stream reaches EOF.
fn wait_for_exit_code(runtime: &JobRuntime) -> Option<i32> {
    let deadline = Instant::now() + Duration::from_millis(1_500);
    loop {
        if let Some(code) = runtime.exit_code() {
            return Some(code);
        }
        if Instant::now() >= deadline {
            return None;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

/// Settle a job whose reader reached end of file.
fn settle_from_exit(session: &Arc<Session>, runtime: &Arc<JobRuntime>, exit_code: Option<i32>) {
    // A stop owns the row from the moment it signals: the EOF the stop's own signal causes must
    // not rewrite `cancelled` into `failed(exit_code: ...)`.
    if runtime.is_stop_claimed() {
        return;
    }
    if !runtime.claim_settlement() {
        return;
    }
    let (state, failure_class) = match exit_code {
        Some(0) => (JobState::Completed, None),
        Some(code) => (JobState::Failed, Some(format!("exit_code:{code}"))),
        None => (JobState::Failed, Some("exit_code_unknown".to_string())),
    };
    let payload = serde_json::json!({
        "state": state.as_str(),
        "exit_code": exit_code,
        "failure_class": failure_class,
    })
    .to_string();
    let _ = session.registry().apply(Transition {
        job_id: runtime.job_id.clone(),
        expected_fencing_token: None,
        bump_fencing_token: false,
        state,
        exit_code,
        failure_class,
        incident_receipt_path: None,
        settle: true,
        event_kind: "settled".to_string(),
        event_payload_json: payload,
        now_ms: unix_ms_now(),
        allow_terminal: false,
    });
    session.hub().unregister(runtime.notification_key);
    session.remove_runtime(&runtime.job_id);
}

/// `JobMode` helper used by tests that build a request without a live spawn.
pub fn mode_name(mode: JobMode) -> &'static str {
    match mode {
        JobMode::Pipe => "pipe",
        JobMode::Conpty => "conpty",
    }
}


#[cfg(test)]
/// Process-wide guard for tests that own a real process tree.
///
/// `GenerateConsoleCtrlEvent` is delivered through the *console*, not only to the target process
/// group, so two tests that signal a real tree at the same time can interrupt each other's threads
/// (or the other test's child). Serialising those tests keeps the default parallel harness green
/// without weakening any assertion.
static REAL_TREE_GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
fn real_tree_guard() -> std::sync::MutexGuard<'static, ()> {
    match REAL_TREE_GUARD.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend_win::WindowsBackend;
    use crate::registry::tests_support::temp_dir;
    use crate::session::{SessionConfig, TimingConfig};
    use jobd_proto::JobState;
    use std::time::{Duration, Instant};

    /// Probe cadence pinned far above the test duration: these tests exercise the lease watchdog
    /// and the stop ladder, so the probe loop must not renew leases behind their back.
    const SLOW_PROBE: TimingConfig = TimingConfig {
        probe_interval_ms: 600_000,
        lease_ms: 15_000,
        // Grace is not the subject of these legacy lifecycle tests; disable it so a short-lease
        // expiry is observable within the test budget (wave 4 grace has its own tests).
        startup_grace_ms: 0,
        sample_memory: false,
    };

    fn real_session(tag: &str) -> (PathBuf, Arc<Session>) {
        let dir = temp_dir(tag);
        let cfg = SessionConfig {
            state_dir: dir.clone(),
            pipe_name: "\\\\.\\pipe\\dsh-jobd-test-lifecycle".to_string(),
            token_hex: "5a".repeat(32),
            pid: std::process::id(),
            user_hash: "deadbeef".to_string(),
            stop_budget_ms: 8_000,
        };
        let session = Session::start(cfg, Arc::new(WindowsBackend), SLOW_PROBE).expect("session");
        (dir, session)
    }

    fn params(cwd: &std::path::Path, log: &std::path::Path, command: &str) -> StartJobParams {
        StartJobParams {
            session_id: "session-under-test".to_string(),
            workspace_id: None,
            command: command.to_string(),
            cwd: cwd.to_string_lossy().to_string(),
            done_condition: "log contains DONE".to_string(),
            mode: JobMode::Pipe,
            log_path: log.to_string_lossy().to_string(),
            output_bytes_cap: Some(1 << 20),
            lease_ms: Some(30_000),
            env: None,
            startup_grace_ms: None,
            check_every_ms: None,
            expected_max_ms: None,
            progress_contract: None,
        }
    }

    fn wait_for_state(
        session: &Arc<Session>,
        job_id: &str,
        wanted: &[JobState],
        budget: Duration,
    ) -> crate::registry::JobRow {
        let deadline = Instant::now() + budget;
        loop {
            let row = session
                .registry()
                .get_job(job_id)
                .expect("select")
                .expect("row");
            if wanted.contains(&row.state) || Instant::now() >= deadline {
                return row;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }


    #[test]
    fn monitor_job_wakes_on_a_line_a_real_child_prints_later() {
        let _tree = real_tree_guard();
        let (dir, session) = real_session("monitor-real");
        let log = dir.join("monitor.log");
        let started = start_job(
            &session,
            params(
                &dir,
                &log,
                "cmd /c ping -n 2 127.0.0.1 >nul & echo READY-777",
            ),
        )
        .expect("start_job");

        let call = Instant::now();
        let result = crate::watchdog::handle_monitor_job(
            &session,
            jobd_proto::MonitorJobParams {
                job_id: started.job_id.clone(),
                from_offset: None,
                regex_pattern: Some("READY-777".to_string()),
                wake_states: None,
                timeout_ms: 15_000,
            },
        )
        .expect("monitor_job");
        let elapsed = call.elapsed();
        println!("real child printed the monitored line after {elapsed:?}");
        assert!(result.matched, "{result:?}");
        assert_eq!(result.matched_line.as_deref(), Some("READY-777"));
        assert!(
            elapsed >= Duration::from_millis(400),
            "the line cannot exist before the child printed it: {elapsed:?}"
        );

        let _ = run_stop(
            &session,
            StopRequest {
                job_id: started.job_id,
                forced: true,
                expected_fencing_token: None,
                reason: Some("test_cleanup".to_string()),
                failure_class: Some("stop:test_cleanup".to_string()),
                pre_event: None,
            },
        );
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn start_job_records_the_pre_spawn_row_and_moves_to_working() {
        let _tree = real_tree_guard();
        let (dir, session) = real_session("lc-start");
        let log = dir.join("job.log");
        let result = start_job(
            &session,
            params(&dir, &log, "cmd /c echo DONE"),
        )
        .expect("start_job");
        assert!(result.root_pid > 0);
        assert!(result.process_seq > 0);
        assert_eq!(result.fencing_token, 1);

        let row = session
            .registry()
            .get_job(&result.job_id)
            .expect("select")
            .expect("row");
        assert_eq!(row.done_condition, "log contains DONE");
        assert_eq!(row.root_pid, Some(result.root_pid));
        assert_eq!(row.process_seq, Some(result.process_seq));
        assert_eq!(row.creation_time_100ns, Some(result.creation_time_100ns));

        let settled = wait_for_state(
            &session,
            &result.job_id,
            &[JobState::Completed, JobState::Failed, JobState::Cancelled],
            Duration::from_secs(20),
        );
        assert_eq!(settled.state, JobState::Completed, "state: {:?}", settled.state);
        assert_eq!(settled.exit_code, Some(0));
        assert_eq!(settled.failure_class, None);

        let log_text = std::fs::read_to_string(&log).unwrap_or_default();
        assert!(log_text.contains("DONE"), "log: {log_text:?}");
        assert!(settled.output_bytes_written > 0);

        let events = session.registry().events_since(0, 100).expect("events");
        let kinds: Vec<&str> = events.iter().map(|event| event.kind.as_str()).collect();
        assert!(kinds.contains(&"registered"));
        assert!(kinds.contains(&"working"));
        assert!(kinds.contains(&"settled"));
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn start_job_rejects_a_missing_cwd_and_a_quarantined_prefix() {
        let (dir, session) = real_session("lc-reject");
        let missing = dir.join("does-not-exist");
        let error = start_job(&session, params(&missing, &dir.join("a.log"), "cmd /c exit 0"))
            .expect_err("missing cwd must be rejected");
        assert_eq!(error.code, -32004);

        // Quarantine the current directory, then ask for a child of it.
        let now = crate::unix_ms_now();
        let cwd_norm = crate::paths::normalize_cwd(&dir.to_string_lossy());
        session
            .registry()
            .insert_job(crate::registry::NewJob {
                job_id: "job-quarantine".to_string(),
                session_id: "other".to_string(),
                workspace_id: None,
                command: "cmd /c exit 0".to_string(),
                cwd: dir.to_string_lossy().to_string(),
                cwd_norm: cwd_norm.clone(),
                done_condition: String::new(),
                mode: JobMode::Pipe,
                log_path: dir.join("q.log").to_string_lossy().to_string(),
                output_bytes_cap: 1 << 20,
                lease_expires_at_ms: now + 60_000,
                created_at_ms: now,
                startup_grace_ms: 0,
                check_every_ms: None,
                expected_max_ms: None,
                next_check_due_ms: None,
                deadline_at_ms: None,
                progress_contract: None,
            })
            .expect("insert");
        session
            .registry()
            .apply(Transition {
                job_id: "job-quarantine".to_string(),
                expected_fencing_token: None,
                bump_fencing_token: false,
                state: JobState::Uncertain,
                exit_code: None,
                failure_class: Some("stop_budget_exceeded".to_string()),
                incident_receipt_path: None,
                settle: false,
                event_kind: "uncertain".to_string(),
                event_payload_json: "{}".to_string(),
                now_ms: now + 1,
                allow_terminal: false,
            })
            .expect("uncertain");

        let child = dir.join("child");
        std::fs::create_dir_all(&child).expect("create child dir");
        let error = start_job(&session, params(&child, &dir.join("b.log"), "cmd /c exit 0"))
            .expect_err("quarantined prefix must be rejected");
        assert_eq!(error.code, -32010);
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn stop_job_signals_the_group_and_proves_active_processes_zero() {
        let _tree = real_tree_guard();
        let (dir, session) = real_session("lc-stop");
        let log = dir.join("ping.log");
        let started = start_job(
            &session,
            params(&dir, &log, "cmd /c ping -n 30 127.0.0.1 >nul"),
        )
        .expect("start_job");
        let working = wait_for_state(
            &session,
            &started.job_id,
            &[JobState::Working],
            Duration::from_secs(10),
        );
        assert_eq!(working.state, JobState::Working);

        let outcome = run_stop(
            &session,
            StopRequest {
                job_id: started.job_id.clone(),
                forced: true,
                expected_fencing_token: None,
                reason: Some("test_stop".to_string()),
                failure_class: Some("stop:test_stop".to_string()),
                pre_event: None,
            },
        )
        .expect("stop_job");
        assert_eq!(outcome.state, JobState::Cancelled);
        assert_eq!(outcome.active_processes_after, Some(0));
        assert!(outcome.stages.iter().any(|stage| stage.stage == "sweep_and_gate"));
        assert!(!session.runtimes().iter().any(|runtime| runtime.job_id == started.job_id));

        let row = session
            .registry()
            .get_job(&started.job_id)
            .expect("select")
            .expect("row");
        assert_eq!(row.state, JobState::Cancelled);
        assert!(row.settled_at_ms.is_some());
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// H2 regression: a stop that finds no live Job handle must not announce a proven teardown.
    ///
    /// A `spawning` row is the `start_job` spawn window, where writing `stopping` would make the
    /// spawner's own `mark_working` fail and settle the row `failed` after this call answered
    /// `cancelled`; it is refused instead. Any other unsettled row without a handle is a restart
    /// survivor, which lands `uncertain` (quarantined) rather than `cancelled` (contract §6).
    #[test]
    fn stop_without_a_runtime_refuses_the_spawn_window_and_quarantines_a_restart_survivor() {
        let (dir, session) = real_session("lc-stop-no-runtime");
        let now = crate::unix_ms_now();
        let cwd = dir.to_string_lossy().to_string();
        session
            .registry()
            .insert_job(crate::registry::NewJob {
                job_id: "job-spawn".to_string(),
                session_id: "s1".to_string(),
                workspace_id: None,
                command: "cmd /c exit 0".to_string(),
                cwd: cwd.clone(),
                cwd_norm: crate::paths::normalize_cwd(&cwd),
                done_condition: String::new(),
                mode: JobMode::Pipe,
                log_path: dir.join("spawn.log").to_string_lossy().to_string(),
                output_bytes_cap: 1 << 20,
                lease_expires_at_ms: now + 60_000,
                created_at_ms: now,
                startup_grace_ms: 0,
                check_every_ms: None,
                expected_max_ms: None,
                next_check_due_ms: None,
                deadline_at_ms: None,
                progress_contract: None,
            })
            .expect("insert");

        let error = run_stop(
            &session,
            StopRequest {
                job_id: "job-spawn".to_string(),
                forced: true,
                expected_fencing_token: None,
                reason: Some("test_stop".to_string()),
                failure_class: None,
                pre_event: None,
            },
        )
        .expect_err("a spawning row has no runtime to signal");
        assert_eq!(error.code, -32004, "the caller is told to reconcile first: {error:?}");
        let untouched = session
            .registry()
            .get_job("job-spawn")
            .expect("select")
            .expect("row");
        assert_eq!(untouched.state, JobState::Spawning);
        assert_eq!(untouched.fencing_token, 1);
        assert!(untouched.settled_at_ms.is_none());
        let kinds: Vec<String> = session
            .registry()
            .events_since(0, 100)
            .expect("events")
            .into_iter()
            .map(|event| event.kind)
            .collect();
        assert_eq!(
            kinds,
            vec!["registered".to_string()],
            "a refused stop must write nothing"
        );

        // A restart survivor (`stopping` with no handle) is quarantined, never announced cleared.
        session
            .registry()
            .apply(Transition {
                job_id: "job-spawn".to_string(),
                expected_fencing_token: None,
                bump_fencing_token: true,
                state: JobState::Stopping,
                exit_code: None,
                failure_class: None,
                incident_receipt_path: None,
                settle: false,
                event_kind: "stopping".to_string(),
                event_payload_json: "{}".to_string(),
                now_ms: now + 1,
                allow_terminal: false,
            })
            .expect("stopping");
        let outcome = run_stop(
            &session,
            StopRequest {
                job_id: "job-spawn".to_string(),
                forced: false,
                expected_fencing_token: Some(2),
                reason: Some("test_stop".to_string()),
                failure_class: Some("stop:test_stop".to_string()),
                pre_event: None,
            },
        )
        .expect("quarantining stop");
        assert_eq!(
            outcome.state,
            JobState::Uncertain,
            "without the Job handle there is no proof the tree is empty"
        );
        assert_eq!(
            outcome.active_processes_after, None,
            "B3: an unproven teardown must not answer zero"
        );
        assert!(
            outcome
                .stages
                .iter()
                .any(|stage| stage.stage == "runtime_missing" && !stage.ok),
            "the response must report that no proof was collected: {:?}",
            outcome.stages
        );
        let quarantined = session
            .registry()
            .get_job("job-spawn")
            .expect("select")
            .expect("row");
        assert_eq!(quarantined.state, JobState::Uncertain);
        assert_eq!(quarantined.failure_class.as_deref(), Some("runtime_missing"));
        assert!(quarantined.settled_at_ms.is_none());
        assert!(
            session
                .registry()
                .quarantined_cwd()
                .expect("quarantine list")
                .contains(&crate::paths::normalize_cwd(&cwd)),
            "an unproven stop must keep the cwd quarantined"
        );
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn quota_flood_settles_the_job_with_failure_class_quota() {
        let _tree = real_tree_guard();
        let (dir, session) = real_session("lc-quota");
        let log = dir.join("flood.log");
        let mut request = params(
            &dir,
            &log,
            "cmd /c for /L %i in (1,1,20000) do @echo xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx",
        );
        request.output_bytes_cap = Some(64 * 1024);
        let started = start_job(&session, request).expect("start_job");
        let settled = wait_for_state(
            &session,
            &started.job_id,
            &[JobState::Cancelled, JobState::Failed],
            Duration::from_secs(45),
        );
        assert!(
            matches!(settled.state, JobState::Cancelled | JobState::Failed),
            "state: {:?}",
            settled.state
        );
        assert_eq!(settled.failure_class.as_deref(), Some("quota"), "row: {settled:?}");
        let events = session.registry().events_since(0, 100).expect("events");
        assert!(
            events.iter().any(|event| event.kind == "quota_exceeded"),
            "events: {:?}",
            events.iter().map(|event| event.kind.clone()).collect::<Vec<_>>()
        );
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// N2: an expired lease becomes `suspected_stall` evidence, never a kill, and a renewal that
    /// lands afterwards pulls the row back to `working` under the unchanged CAS semantics.
    #[test]
    fn lease_expiry_marks_suspected_stall_and_a_renewal_restores_working() {
        let _tree = real_tree_guard();
        let (dir, session) = real_session("lc-lease");
        let log = dir.join("lease.log");
        let mut request = params(&dir, &log, "cmd /c ping -n 20 127.0.0.1 >nul");
        request.lease_ms = Some(40);
        let started = start_job(&session, request).expect("start_job");

        let stalled = wait_for_state(
            &session,
            &started.job_id,
            &[JobState::SuspectedStall],
            Duration::from_secs(2),
        );
        assert_eq!(stalled.state, JobState::SuspectedStall, "row: {stalled:?}");
        assert_eq!(stalled.lease_expires_at_ms, started.lease_expires_at_ms);
        let runtime = session.runtime(&started.job_id).expect("runtime");
        assert!(
            runtime.active_processes() > 0,
            "the lease must not kill the tree (R7/R8)"
        );

        let events = session.registry().events_since(0, 100).expect("events");
        let expired = events
            .iter()
            .find(|event| event.kind == "lease_expired")
            .expect("lease_expired event");
        assert_eq!(expired.job_id, started.job_id);
        assert!(
            expired.payload_json.contains("lease_expires_at_ms"),
            "payload: {}",
            expired.payload_json
        );

        let (token, deadline) = session
            .registry()
            .renew_lease(
                &started.job_id,
                stalled.fencing_token,
                30_000,
                crate::unix_ms_now(),
            )
            .expect("renew_lease");
        assert!(deadline > crate::unix_ms_now());
        let restored = wait_for_state(
            &session,
            &started.job_id,
            &[JobState::Working],
            Duration::from_secs(2),
        );
        assert_eq!(restored.state, JobState::Working, "row: {restored:?}");
        assert_eq!(restored.fencing_token, token);
        assert_eq!(restored.lease_expires_at_ms, deadline);

        let _ = run_stop(
            &session,
            StopRequest {
                job_id: started.job_id.clone(),
                forced: true,
                expected_fencing_token: None,
                reason: Some("test_cleanup".to_string()),
                failure_class: Some("stop:test_cleanup".to_string()),
                pre_event: None,
            },
        );
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod reconcile_tests {
    use super::*;
    use crate::backend_win::WindowsBackend;
    use crate::registry::tests_support::temp_dir;
    use crate::session::{SessionConfig, TimingConfig};
    use jobd_proto::JobMode;

    fn real_session(tag: &str) -> (PathBuf, Arc<Session>) {
        let dir = temp_dir(tag);
        let cfg = SessionConfig {
            state_dir: dir.clone(),
            pipe_name: "\\\\.\\pipe\\dsh-jobd-test-reconcile".to_string(),
            token_hex: "6b".repeat(32),
            pid: std::process::id(),
            user_hash: "deadbeef".to_string(),
            stop_budget_ms: 8_000,
        };
        let timing = TimingConfig {
            probe_interval_ms: 600_000,
            lease_ms: 15_000,
            startup_grace_ms: 0,
            sample_memory: false,
        };
        let session = Session::start(cfg, Arc::new(WindowsBackend), timing).expect("session");
        (dir, session)
    }

    fn insert_row(
        session: &Arc<Session>,
        dir: &std::path::Path,
        job_id: &str,
        identity: (u32, u64, u64),
    ) {
        let now = crate::unix_ms_now();
        session
            .registry()
            .insert_job(NewJob {
                job_id: job_id.to_string(),
                session_id: "s1".to_string(),
                workspace_id: None,
                command: "cmd /c ping -n 30 127.0.0.1 >nul".to_string(),
                cwd: dir.to_string_lossy().to_string(),
                cwd_norm: crate::paths::normalize_cwd(&dir.to_string_lossy()),
                done_condition: String::new(),
                mode: JobMode::Pipe,
                log_path: dir.join(format!("{job_id}.log")).to_string_lossy().to_string(),
                output_bytes_cap: 1 << 20,
                lease_expires_at_ms: now + 60_000,
                created_at_ms: now,
                startup_grace_ms: 0,
                check_every_ms: None,
                expected_max_ms: None,
                next_check_due_ms: None,
                deadline_at_ms: None,
                progress_contract: None,
            })
            .expect("insert");
        session
            .registry()
            .mark_working(job_id, identity, now + 1)
            .expect("working");
    }
    #[test]
    fn reconcile_settles_a_gone_pid_and_keeps_a_live_identity() {
        let _tree = real_tree_guard();
        let (dir, session) = real_session("reconcile");
        let log = dir.join("live.log");
        let started = start_job(
            &session,
            StartJobParams {
                session_id: "s1".to_string(),
                workspace_id: None,
                command: "cmd /c ping -n 30 127.0.0.1 >nul".to_string(),
                cwd: dir.to_string_lossy().to_string(),
                done_condition: String::new(),
                mode: JobMode::Pipe,
                log_path: log.to_string_lossy().to_string(),
                output_bytes_cap: Some(1 << 20),
                lease_ms: Some(60_000),
                env: None,
                startup_grace_ms: None,
                check_every_ms: None,
                expected_max_ms: None,
                progress_contract: None,
            },
        )
        .expect("start_job");

        // A row whose pid does not exist: reconcile must settle it as gone.
        insert_row(&session, &dir, "job-ghost", (0xFFFF_FFE0, 7, 133_000_000_000));

        let result = reconcile(&session).expect("reconcile");
        let live = result
            .reconciled
            .iter()
            .find(|entry| entry.job_id == started.job_id)
            .expect("live job reported");
        assert_eq!(live.verdict, ReconcileVerdict::Alive);
        assert!(live.process_seq_matched);

        let ghost = result
            .reconciled
            .iter()
            .find(|entry| entry.job_id == "job-ghost")
            .expect("ghost job reported");
        assert_eq!(ghost.verdict, ReconcileVerdict::Gone);

        let ghost_row = session
            .registry()
            .get_job("job-ghost")
            .expect("select")
            .expect("row");
        assert_eq!(ghost_row.state, JobState::Failed);
        assert!(ghost_row.settled_at_ms.is_some());
        assert_eq!(ghost_row.failure_class.as_deref(), Some("reconcile_gone"));
        assert_eq!(ghost_row.fencing_token, 2);

        // Stop the live job so the test leaves no process behind.
        let _ = run_stop(
            &session,
            StopRequest {
                job_id: started.job_id,
                forced: true,
                expected_fencing_token: None,
                reason: Some("test_cleanup".to_string()),
                failure_class: Some("stop:test_cleanup".to_string()),
                pre_event: None,
            },
        );
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Wave 5 §1.4: the `reconciled` payload keeps its old keys and adds the settled state,
    /// `exit_code` (always null on this path) and `failure_class`; the row state matches.
    #[test]
    fn reconciled_event_payload_carries_state_exit_code_and_failure_class() {
        let _tree = real_tree_guard();
        let (dir, session) = real_session("reconcile-payload");
        let now = crate::unix_ms_now();
        let stale_transition = |job_id: &str, state: JobState, failure_class: Option<&str>| Transition {
            job_id: job_id.to_string(),
            expected_fencing_token: None,
            bump_fencing_token: false,
            state,
            exit_code: None,
            failure_class: failure_class.map(str::to_string),
            incident_receipt_path: None,
            settle: false,
            event_kind: "test_prepare".to_string(),
            event_payload_json: "{}".to_string(),
            now_ms: now + 1,
            allow_terminal: false,
        };

        insert_row(&session, &dir, "job-working-gone", (0xFFFF_FFE0, 11, 133_000_000_000));
        insert_row(&session, &dir, "job-stopping-gone", (0xFFFF_FFE1, 12, 133_000_000_000));
        session
            .registry()
            .apply(stale_transition("job-stopping-gone", JobState::Stopping, None))
            .expect("stopping");
        insert_row(&session, &dir, "job-uncertain-gone", (0xFFFF_FFE2, 13, 133_000_000_000));
        session
            .registry()
            .apply(stale_transition(
                "job-uncertain-gone",
                JobState::Uncertain,
                Some("stop_budget_exceeded"),
            ))
            .expect("uncertain");
        insert_row(&session, &dir, "job-spawning-gone", (0xFFFF_FFE3, 14, 133_000_000_000));
        session
            .registry()
            .apply(stale_transition("job-spawning-gone", JobState::Spawning, None))
            .expect("spawning");

        let result = reconcile(&session).expect("reconcile");
        let events = session.registry().events_since(0, 100).expect("events");
        let expectations = [
            ("job-working-gone", "failed", "reconcile_gone", JobState::Failed),
            ("job-stopping-gone", "cancelled", "reconcile_gone", JobState::Cancelled),
            ("job-uncertain-gone", "cancelled", "reconcile_gone", JobState::Cancelled),
            ("job-spawning-gone", "failed", "reconcile_never_started", JobState::Failed),
        ];
        for (job_id, state, failure_class, row_state) in expectations {
            let entry = result
                .reconciled
                .iter()
                .find(|entry| entry.job_id == job_id)
                .unwrap_or_else(|| panic!("no reconcile entry for {job_id}"));
            assert_eq!(entry.verdict, ReconcileVerdict::Gone, "{job_id}");

            let event = events
                .iter()
                .find(|event| event.kind == "reconciled" && event.job_id == job_id)
                .unwrap_or_else(|| panic!("no reconciled event for {job_id}"));
            let payload: serde_json::Value =
                serde_json::from_str(&event.payload_json).expect("payload json");
            // Existing keys are kept.
            assert_eq!(payload["verdict"], serde_json::json!("gone"), "{job_id}: {payload}");
            assert!(payload.get("previous_state").is_some(), "{job_id}: {payload}");
            assert!(payload.get("process_seq_mismatch").is_some(), "{job_id}: {payload}");
            assert!(payload.get("root_pid").is_some(), "{job_id}: {payload}");
            assert!(payload.get("process_seq").is_some(), "{job_id}: {payload}");
            // Wave-5 additive keys.
            assert_eq!(payload["state"], serde_json::json!(state), "{job_id}: {payload}");
            assert!(payload["exit_code"].is_null(), "{job_id}: {payload}");
            assert_eq!(
                payload["failure_class"],
                serde_json::json!(failure_class),
                "{job_id}: {payload}"
            );

            let row = session
                .registry()
                .get_job(job_id)
                .expect("select")
                .expect("row");
            assert_eq!(row.state, row_state, "{job_id}");
            assert_eq!(row.state.as_str(), state, "{job_id}");
            assert_eq!(row.failure_class.as_deref(), Some(failure_class), "{job_id}");
            assert_eq!(row.exit_code, None, "{job_id}");
            assert!(row.settled_at_ms.is_some(), "{job_id}");
        }
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
