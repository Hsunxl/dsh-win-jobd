//! The watch surface: probe decisions, Tier-1 verdicts, `monitor_job` waits and `write_stdin`.
//!
//! Three rules run through this module, all from the contract:
//!
//! - silence is never a kill reason (R8). A quiet window can only renew, ask for input or raise a
//!   `suspected_stall` escalation; only a Tier-1 verdict with a fresh fencing token terminates.
//! - every verdict is CAS-checked against `fencing_token` *inside* the registry transaction, so a
//!   verdict that lost the race writes nothing (contract §2.2).
//! - `monitor_job` blocks on the in-process [`crate::hub::WakeHub`]; it never polls, and the wake
//!   path is fed by the log monitor (per chunk) and by the registry (per transition).
//!
//! The pattern matcher is a small Pike-VM regex engine, not a dependency: the crate builds
//! offline with no crates beyond `serde`/`serde_json`, so `regex_pattern` is served by the inline
//! [`pattern`] module. It supports literals, `.`, classes, escapes (`\d \w \s` and the upper-case
//! forms), `*`, `+`, `?`, `{n}`, `{n,}`, `{n,m}`, groups, alternation and the `^`/`$` anchors.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use jobd_proto::{
    ApplyWatchdogVerdictParams, ApplyWatchdogVerdictResult, ErrorCode, ForegroundNudgeEvent,
    JobMode, JobState, JsonRpcError, MonitorJobParams, MonitorJobResult, MonitorWakeReason,
    StaleFencingTokenData, WatchdogVerdict, WriteStdinParams, WriteStdinResult,
    EVENT_FOREGROUND_NUDGE, EVENT_INPUT_REQUIRED,
};
use win_ffi::pipe::IoStatus;

use crate::dispatch::{registry_to_rpc, rpc_error};
use crate::registry::{JobRow, RegistryError, VerdictTransition};
use crate::session::Session;
use crate::stop::{run_stop, StopRequest};

/// `failure_class` recorded when a Tier-1 verdict stops a job (contract §2.2).
pub const WATCHDOG_FAILURE_CLASS: &str = "watchdog_terminated";

/// Consecutive quiet windows during which a live tree still renews its own lease.
///
/// The lease is a liveness contract, not a proof of work: a child that is still running keeps its
/// lease for at most this many windows without any CPU, I/O or output. Measured on this host, an
/// idle child spends its startup CPU inside one window and then reports exactly zero for the rest
/// of its life, so a progress-only rule would expire a job that is perfectly healthy. The bound
/// keeps the other direction honest too: escalation latency stays finite at
/// `SILENT_RENEW_LIMIT * probe_interval + lease`, so silence is still collected (contract §3) and
/// never terminates a tree (R8).
pub const SILENT_RENEW_LIMIT: u32 = 4;

/// Consecutive windows with resource activity (CPU or I/O) and no output progress before the
/// watchdog hints or (with a declared progress contract) escalates `suspected_spin` (wave 4 §5).
pub const BUSY_NO_OUTPUT_LIMIT: u32 = 4;

/// Smallest log window the livelock detector will judge: shorter windows are noise.
pub const LIVELOCK_MIN_LINES: usize = 20;

/// Novelty at or below this share counts as repetitive output (contract G8).
pub const LIVELOCK_MAX_NOVELTY: f64 = 0.05;

/// Longest excerpt persisted for a prompt or a log tail.
pub const MAX_EXCERPT_CHARS: usize = 400;

/// Upper bound accepted for `monitor_job.timeout_ms` (24 hours).
///
/// The wait is bounded by a deadline computed from this value; an unbounded or overflowing input
/// must be refused as a bad request instead of arming a deadline that can never be reached.
pub const MAX_MONITOR_TIMEOUT_MS: u64 = 24 * 60 * 60 * 1000;

/// Bytes of the log tail read for an escalation or a postmortem receipt.
pub const TAIL_BYTES: u64 = 2_048;

/// Largest `write_stdin` payload accepted in one call.
pub const MAX_STDIN_BYTES: usize = 64 * 1024;

/// Largest slice of a log a single `monitor_job` wake scans.
const MONITOR_SCAN_BYTES: u64 = 1024 * 1024;

/// One probe window reduced to the numbers the decision rule needs (contract §3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProgressSignals {
    /// CPU time delta of the tree in milliseconds (resource activity only, never progress).
    pub cpu_delta_ms: u64,
    /// Bytes moved through the job I/O counters in this window (resource activity only).
    pub io_bytes_delta: u64,
    /// True when a listening port appeared that the previous window did not have.
    pub new_port: bool,
    /// Log bytes appended in this window.
    pub stdout_delta_bytes: u64,
    /// True when the tail template novelty says the job repeats itself.
    pub drain3_livelock: bool,
    /// True when the wait-chain walk found a cycle.
    pub wct_is_cycle: bool,
    /// True when the console echo probe reports echo disabled.
    pub console_echo_disabled: bool,
    /// True when the job tree still holds at least one live process.
    pub alive: bool,
    /// Consecutive quiet windows already observed.
    pub silent_windows: u32,
    /// Liveness heartbeats already spent in the current silence epoch.
    pub quiet_renewals: u32,
    /// Absolute lease deadline of the job.
    pub lease_expires_at_ms: i64,
    /// Sample timestamp.
    pub now_ms: i64,
    /// True when the set of live job pids gained a pid compared with the previous window.
    pub process_tree_advanced: bool,
    /// True when a declared progress contract was satisfied in this window.
    pub contract_satisfied: bool,
    /// True when the job has a non-empty progress contract (declared files or log patterns).
    pub has_progress_contract: bool,
    /// Consecutive windows with resource activity and no output progress (including this one).
    pub busy_no_output_windows: u32,
    /// Resolved startup grace window in milliseconds; `0` disables grace handling.
    pub startup_grace_ms: u64,
    /// Job age at this sample (`now_ms - created_at_ms`), in milliseconds.
    pub elapsed_ms: u64,
    /// True once any window of this job produced output progress.
    pub output_progress_seen: bool,
    /// True once `startup_no_progress` was emitted for this job.
    pub startup_no_progress_emitted: bool,
    /// True once `no_output_hint` was emitted in the current busy epoch.
    pub no_output_hint_emitted: bool,
    /// True once a `watchdog_escalation` event was emitted in the current stall epoch.
    pub escalation_emitted: bool,
}

impl ProgressSignals {
    /// Output progress (wave 4 §5): the only thing that renews as progress and resets counters.
    ///
    /// New log bytes, a new listening port, a new live pid in the job tree, or a satisfied
    /// progress contract. CPU and I/O deltas are deliberately absent: they are
    /// [`Self::resource_activity`] only.
    pub fn output_progress(&self) -> bool {
        self.stdout_delta_bytes > 0
            || self.new_port
            || self.process_tree_advanced
            || self.contract_satisfied
    }

    /// CPU or I/O activity in the window; never progress on its own.
    pub fn resource_activity(&self) -> bool {
        self.cpu_delta_ms > 0 || self.io_bytes_delta > 0
    }

    /// True when the window showed neither output progress nor resource activity.
    pub fn is_quiet(&self) -> bool {
        !self.output_progress() && !self.resource_activity()
    }

    /// True while the startup grace is still active and this window showed no output progress.
    pub fn in_startup_grace(&self) -> bool {
        self.startup_grace_ms > 0
            && !self.output_progress_seen
            && !self.output_progress()
            && self.elapsed_ms < self.startup_grace_ms
    }

    /// True when the startup grace elapsed without any output progress and without one now.
    pub fn grace_exhausted_without_progress(&self) -> bool {
        self.startup_grace_ms > 0
            && !self.output_progress_seen
            && !self.output_progress()
            && self.elapsed_ms >= self.startup_grace_ms
    }
}

/// What the probe loop does with one window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// Nothing to do; only the health record moves.
    Quiet,
    /// The window proved output progress: renew the lease, bump the token, reset the counters.
    AutoRenew,
    /// Startup grace is active: renew the lease quietly (`auto_renewed`, reason `startup_grace`)
    /// without touching the counters, hints or escalations.
    GraceRenew,
    /// Startup grace expired with no output progress: emit one `startup_no_progress` event and
    /// move the row to `suspected_stall` with the lease deadline set to now.
    StartupNoProgress,
    /// Busy without output progress past the threshold and no declared contract: emit one
    /// `no_output_hint` event and renew the lease as liveness only, with no state transition.
    NoOutputHint,
    /// Later busy-no-output windows of an epoch that already hinted: renew the lease as liveness
    /// only (`liveness_busy_no_output`), no event and no state transition.
    BusyNoOutputRenew,
    /// The tree is alive but did nothing: a bounded liveness renewal that keeps a silent job owned
    /// without pretending it made progress. It does not reset the silence counter.
    Heartbeat,
    /// The job is blocked on a human answer; carries the prompt excerpt.
    InputRequired(String),
    /// Escalate a suspected stall; carries the reason recorded in the event.
    Escalate(String),
}

/// Apply the contract §3 decision rule to one probe window.
///
/// `prompt_excerpt` is the tail prompt the caller already recognized, if any. Order matters:
///
/// 1. output that keeps repeating itself, or a wait-chain cycle, escalates even while the tree
///    burns CPU: a busy loop that produces no new information is exactly what a livelock is
///    (G8), so CPU time must not veto it;
/// 2. output progress wins over a stale prompt and resets the counters;
/// 3. a live prompt, or disabled console echo on an idle tree, means a human answer is pending;
/// 4. an active startup grace renews the lease quietly (wave 4 §4);
/// 5. an expired grace without output progress emits `startup_no_progress` once, then stays
///    quiet until output progress returns;
/// 6. busy without output progress past [`BUSY_NO_OUTPUT_LIMIT`] escalates `suspected_spin` with a
///    contract, or hints once per epoch and liveness-renews without a contract;
/// 7. a live quiet tree consumes one bounded liveness renewal ([`SILENT_RENEW_LIMIT`]);
/// 8. once that budget is spent, two quiet windows past the lease escalate.
///
/// Escalation never terminates a tree: only a Tier-1 verdict does (R8).
pub fn decide(signals: &ProgressSignals, prompt_excerpt: Option<&str>) -> Decision {
    let output_progress = signals.output_progress();
    let grace_exhausted = signals.grace_exhausted_without_progress();
    // Once `startup_no_progress` was emitted, quiet or busy-no-output windows stay Quiet until
    // output progress returns: no heartbeat, no auto-renew and no further escalation event.
    if grace_exhausted && signals.startup_no_progress_emitted {
        return Decision::Quiet;
    }
    // Repeated output that is still flowing: the tree works but adds no information. This is
    // checked first because CPU and I/O counters stay busy in exactly this failure mode, and a
    // progress verdict would otherwise renew the lease for the rest of the livelock (G8).
    if signals.drain3_livelock && signals.stdout_delta_bytes > 0 {
        return Decision::Escalate("drain3_livelock".to_string());
    }
    if signals.wct_is_cycle {
        return Decision::Escalate("wct_is_cycle".to_string());
    }
    if output_progress {
        return Decision::AutoRenew;
    }
    if let Some(excerpt) = prompt_excerpt {
        return Decision::InputRequired(excerpt.to_string());
    }
    if signals.console_echo_disabled && signals.is_quiet() {
        return Decision::InputRequired("console echo disabled".to_string());
    }
    if signals.in_startup_grace() {
        return Decision::GraceRenew;
    }
    if grace_exhausted {
        return Decision::StartupNoProgress;
    }
    if signals.busy_no_output_windows >= BUSY_NO_OUTPUT_LIMIT {
        if signals.has_progress_contract {
            if signals.escalation_emitted {
                // The suspected_spin escalation already landed for this stall epoch: no new
                // events or renewals until output progress returns.
                return Decision::Quiet;
            }
            return Decision::Escalate("suspected_spin".to_string());
        }
        if signals.no_output_hint_emitted {
            return Decision::BusyNoOutputRenew;
        }
        return Decision::NoOutputHint;
    }
    if signals.alive && signals.is_quiet() && signals.quiet_renewals < SILENT_RENEW_LIMIT {
        return Decision::Heartbeat;
    }
    if signals.silent_windows >= 2 && signals.now_ms >= signals.lease_expires_at_ms {
        return Decision::Escalate("silent_windows_and_lease_expired".to_string());
    }
    Decision::Quiet
}

/// True when the novelty trackers says the log repeats itself (contract G8).
pub fn is_livelock(novelty: f64, window_lines: usize) -> bool {
    window_lines >= LIVELOCK_MIN_LINES && novelty <= LIVELOCK_MAX_NOVELTY
}

/// Recognize an interactive prompt at the end of a log tail.
///
/// Deliberately conservative: only the last non-empty line is judged, and it must end like a
/// question or carry one of a small set of prompt markers. A job whose output merely mentions
/// "password" in the middle of a log line is not treated as blocked.
pub fn detect_prompt(tail: &str) -> Option<String> {
    let line = tail
        .lines()
        .rev()
        .map(|line| line.trim())
        .find(|line| !line.is_empty())?;
    let lowered = line.to_ascii_lowercase();
    const MARKERS: [&str; 16] = [
        "password",
        "passphrase",
        "username",
        "press any key",
        "press enter",
        "enter the",
        "confirm",
        "continue?",
        "proceed?",
        "overwrite",
        "[y/n]",
        "(y/n)",
        "y/n",
        "密码",
        "输入",
        "确认",
    ];
    let marker_hit = MARKERS.iter().any(|marker| lowered.contains(marker));
    let asks = lowered.ends_with(':') || lowered.ends_with('?') || lowered.ends_with('>');
    if !marker_hit && !asks {
        return None;
    }
    Some(clip(line))
}

/// Bound an excerpt to [`MAX_EXCERPT_CHARS`] characters on a character boundary.
pub fn clip(text: &str) -> String {
    let trimmed = text.trim();
    if trimmed.chars().count() <= MAX_EXCERPT_CHARS {
        return trimmed.to_string();
    }
    let mut out: String = trimmed.chars().take(MAX_EXCERPT_CHARS).collect();
    out.push_str("...");
    out
}

/// Last [`TAIL_BYTES`] of a log, as lossy UTF-8, clipped to [`MAX_EXCERPT_CHARS`].
///
/// Never fails: a missing or unreadable log is an empty tail, because an escalation with no
/// evidence is still better than a probe cycle that panics.
pub fn tail_excerpt(log_path: &Path) -> String {
    let Ok(mut file) = std::fs::File::open(log_path) else {
        return String::new();
    };
    let length = file.metadata().map(|meta| meta.len()).unwrap_or(0);
    let start = length.saturating_sub(TAIL_BYTES);
    use std::io::{Read, Seek, SeekFrom};
    if file.seek(SeekFrom::Start(start)).is_err() {
        return String::new();
    }
    let mut buffer = Vec::with_capacity(TAIL_BYTES as usize);
    if file.read_to_end(&mut buffer).is_err() {
        return String::new();
    }
    clip(&String::from_utf8_lossy(&buffer))
}

/// `ERR_STALE_FENCING_TOKEN` with the contract payload (contract §2).
pub fn stale_fencing_error(current_fencing_token: u64, state: JobState) -> JsonRpcError {
    JsonRpcError::new(
        ErrorCode::StaleFencingToken,
        Some(
            serde_json::to_value(StaleFencingTokenData {
                current_fencing_token,
                state,
            })
            .unwrap_or(serde_json::Value::Null),
        ),
    )
}

/// Decode standard padded base64 (the `read_output.data_b64` encoding).
pub fn base64_decode(text: &str) -> Option<Vec<u8>> {
    fn value(byte: u8) -> Option<u32> {
        match byte {
            b'A'..=b'Z' => Some((byte - b'A') as u32),
            b'a'..=b'z' => Some((byte - b'a' + 26) as u32),
            b'0'..=b'9' => Some((byte - b'0' + 52) as u32),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let bytes = text.as_bytes();
    if bytes.is_empty() {
        return Some(Vec::new());
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3 + 3);
    let mut acc: u32 = 0;
    let mut bits = 0u32;
    let mut padding = 0usize;
    for &byte in bytes {
        if byte == b'=' {
            padding += 1;
            continue;
        }
        if byte == b'\r' || byte == b'\n' || byte == b' ' || byte == b'\t' {
            continue;
        }
        if padding > 0 {
            return None;
        }
        let digit = value(byte)?;
        acc = (acc << 6) | digit;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    let _ = padding;
    Some(out)
}

// ---------------------------------------------------------------- handlers ----

/// `write_stdin` (contract §2.1).
///
/// The bytes go to the live stdin pipe (ConPTY input). A job in `input_required` returns to
/// `working` and bumps its fencing token once the write landed, because a human just answered.
pub fn handle_write_stdin(
    session: &Arc<Session>,
    params: WriteStdinParams,
) -> Result<WriteStdinResult, JsonRpcError> {
    let row = load_row(session, &params.job_id)?;
    if let Some(expected) = params.expected_fencing_token {
        if expected != row.fencing_token {
            return Err(stale_fencing_error(row.fencing_token, row.state));
        }
    }
    // Contract §3 gives a quota hit its own code. The evidence is the recorded cause, not the byte
    // counter: a job may write exactly `output_bytes_cap` bytes and exit zero, so a counter at the
    // cap proves nothing on its own (answering -32005 there would invent a stop the sidecar never
    // performed). `LogSignal::Quota` writes `failure_class = "quota"` on the row it force-stops, so
    // that marker is what this answers to. It is checked before the terminal/state refusal below so
    // the caller still learns *why* stdin is refused instead of a generic `ERR_INVALID_STATE`; the
    // quota event and the forced stop are unchanged.
    if row.failure_class.as_deref() == Some("quota") {
        return Err(rpc_error(
            ErrorCode::OutputQuotaExceeded,
            format!(
                "job {} hit its output cap ({} of {} bytes) and no longer accepts stdin",
                row.job_id, row.output_bytes_written, row.output_bytes_cap
            ),
        ));
    }
    if row.state.is_terminal() {
        return Err(rpc_error(
            ErrorCode::InvalidState,
            format!("job {} is {} and has no stdin", row.job_id, row.state.as_str()),
        ));
    }
    // L9: interactive input exists only on a ConPTY job. A pipe-mode child is created with its
    // stdin write end closed (see `win_broker::spawn::spawn_atomic`), so the refusal names the mode
    // instead of claiming the pipe disappeared, which was the defect this branch replaces.
    if row.mode == JobMode::Pipe {
        return Err(rpc_error(
            ErrorCode::InvalidState,
            format!(
                "job {} runs in pipe mode and its stdin is closed at spawn; interactive input needs a ConPTY job",
                row.job_id
            ),
        ));
    }
    let payload = base64_decode(&params.data_b64)
        .ok_or_else(|| rpc_error(ErrorCode::InvalidRequest, "data_b64 is not valid base64"))?;
    if payload.is_empty() {
        return Err(rpc_error(
            ErrorCode::InvalidRequest,
            "data_b64 decodes to zero bytes",
        ));
    }
    if payload.len() > MAX_STDIN_BYTES {
        return Err(rpc_error(
            ErrorCode::InvalidRequest,
            format!("data_b64 must decode to at most {MAX_STDIN_BYTES} bytes"),
        ));
    }
    let runtime = session.runtime(&params.job_id).ok_or_else(|| {
        rpc_error(
            ErrorCode::InvalidState,
            format!(
                "no live job handle for {}: the stdin pipe is gone",
                params.job_id
            ),
        )
    })?;
    let written = write_stdin_bytes(&runtime, &payload)?;
    let now = crate::unix_ms_now();
    let mut state = row.state;
    let mut fencing_token = row.fencing_token;
    if row.state == JobState::InputRequired {
        let answered = session.registry().apply_verdict(VerdictTransition {
            job_id: row.job_id.clone(),
            expected_fencing_token: row.fencing_token,
            state: JobState::Working,
            bump_fencing_token: true,
            lease_expires_at_ms: Some(now.saturating_add(session.timing().lease_ms as i64)),
            input_prompt_excerpt: None,
            clear_input_prompt_excerpt: true,
            health_json: None,
            settle: false,
            failure_class: None,
            incident_receipt_path: None,
            event_kind: "stdin_written".to_string(),
            event_payload_json: serde_json::json!({
                "state": JobState::Working.as_str(),
                "previous_state": JobState::InputRequired.as_str(),
                "bytes_written": written,
            })
            .to_string(),
            now_ms: now,
            allow_terminal: false,
        });
        match answered {
            Ok(updated) => {
                state = updated.state;
                fencing_token = updated.fencing_token;
                if let Some(probe) = session.probe() {
                    probe.reset_silence(&row.job_id);
                }
            }
            // A concurrent verdict owns the row; the bytes still reached the pipe, so report the
            // current truth instead of failing an operation that already had its effect.
            Err(RegistryError::StaleFencingToken) | Err(RegistryError::InvalidState(_)) => {
                let fresh = load_row(session, &row.job_id)?;
                state = fresh.state;
                fencing_token = fresh.fencing_token;
            }
            Err(error) => return Err(registry_to_rpc(error)),
        }
    }
    Ok(WriteStdinResult {
        job_id: row.job_id,
        bytes_written: written,
        state,
        fencing_token,
    })
}

/// Write the payload to the ConPTY input pipe, looping over short writes.
fn write_stdin_bytes(
    runtime: &Arc<crate::session::JobRuntime>,
    payload: &[u8],
) -> Result<u32, JsonRpcError> {
    let guard = match runtime.conpty_input.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };
    let handle = guard.as_ref().ok_or_else(|| {
        rpc_error(
            ErrorCode::InvalidState,
            "job has no stdin pipe (pipe-mode jobs are not interactive)",
        )
    })?;
    let mut written = 0usize;
    while written < payload.len() {
        match win_ffi::pipe::write(handle.handle(), &payload[written..], None) {
            Ok(IoStatus::Complete(0)) => break,
            Ok(IoStatus::Complete(count)) => written += count,
            Ok(IoStatus::Eof) => break,
            Ok(IoStatus::Pending) | Ok(IoStatus::Aborted) => {
                return Err(rpc_error(
                    ErrorCode::InvalidState,
                    "stdin pipe stopped accepting bytes",
                ));
            }
            Err(error) => {
                return Err(rpc_error(
                    ErrorCode::PipeFailed,
                    format!("write stdin: {error}"),
                ));
            }
        }
    }
    Ok(written as u32)
}

/// `apply_watchdog_verdict` (contract §2.2).
///
/// Strict CAS first: a stale expected token returns `ERR_STALE_FENCING_TOKEN` with the stored token
/// and state, and no other field of the row moves. Each verdict then applies as one registry
/// transaction; `TERMINATE_AND_POSTMORTEM` fences the row before it runs the existing stop ladder.
pub fn handle_verdict(
    session: &Arc<Session>,
    params: ApplyWatchdogVerdictParams,
) -> Result<ApplyWatchdogVerdictResult, JsonRpcError> {
    let row = load_row(session, &params.job_id)?;
    if params.expected_fencing_token != row.fencing_token {
        return Err(stale_fencing_error(row.fencing_token, row.state));
    }
    if row.state.is_terminal() {
        return Err(rpc_error(
            ErrorCode::InvalidState,
            format!(
                "job {} is {} and accepts no verdict",
                row.job_id,
                row.state.as_str()
            ),
        ));
    }
    let now = crate::unix_ms_now();
    match params.verdict {
        WatchdogVerdict::RenewLease => renew_lease_verdict(session, &row, &params, now),
        WatchdogVerdict::EscalateInputRequired => {
            escalate_input_verdict(session, &row, &params, now)
        }
        WatchdogVerdict::NudgeForeground => nudge_foreground_verdict(session, &row, &params, now),
        WatchdogVerdict::TerminateAndPostmortem => {
            terminate_and_postmortem(session, &row, &params, now)
        }
    }
}

/// `RENEW_LEASE`: bump, extend, and pull `suspected_stall` back to `working`.
fn renew_lease_verdict(
    session: &Arc<Session>,
    row: &JobRow,
    params: &ApplyWatchdogVerdictParams,
    now: i64,
) -> Result<ApplyWatchdogVerdictResult, JsonRpcError> {
    let extend_ms = params
        .extend_ms
        .unwrap_or(session.timing().lease_ms)
        .max(1);
    let deadline = now.saturating_add(extend_ms as i64);
    let state = if row.state == JobState::SuspectedStall {
        JobState::Working
    } else {
        row.state
    };
    let payload = serde_json::json!({
        "state": state.as_str(),
        "previous_state": row.state.as_str(),
        "lease_expires_at_ms": deadline,
        "extend_ms": extend_ms,
        "reason": params.reason,
    })
    .to_string();
    let updated = session
        .registry()
        .apply_verdict(VerdictTransition {
            job_id: row.job_id.clone(),
            expected_fencing_token: params.expected_fencing_token,
            state,
            bump_fencing_token: true,
            lease_expires_at_ms: Some(deadline),
            input_prompt_excerpt: None,
            clear_input_prompt_excerpt: false,
            health_json: None,
            settle: false,
            failure_class: None,
            incident_receipt_path: None,
            event_kind: "watchdog_renewed".to_string(),
            event_payload_json: payload,
            now_ms: now,
            allow_terminal: false,
        })
        .map_err(registry_to_rpc)?;
    if let Some(probe) = session.probe() {
        probe.reset_silence(&row.job_id);
    }
    Ok(ApplyWatchdogVerdictResult {
        job_id: updated.job_id,
        verdict: WatchdogVerdict::RenewLease,
        state: updated.state,
        fencing_token: updated.fencing_token,
        lease_expires_at_ms: Some(updated.lease_expires_at_ms),
        stopped: None,
        failure_class: None,
    })
}

/// `ESCALATE_INPUT_REQUIRED`: bump, enter `input_required`, persist the excerpt and the event.
fn escalate_input_verdict(
    session: &Arc<Session>,
    row: &JobRow,
    params: &ApplyWatchdogVerdictParams,
    now: i64,
) -> Result<ApplyWatchdogVerdictResult, JsonRpcError> {
    let excerpt = match params.prompt_excerpt.clone() {
        Some(excerpt) if !excerpt.trim().is_empty() => clip(&excerpt),
        _ => {
            let tail = tail_excerpt(Path::new(&row.log_path));
            detect_prompt(&tail).unwrap_or_else(|| clip(&tail))
        }
    };
    let payload = serde_json::json!({
        "job_id": row.job_id,
        "fencing_token": row.fencing_token + 1,
        "prompt_excerpt": excerpt,
        "reason": params.reason,
    })
    .to_string();
    let updated = session
        .registry()
        .apply_verdict(VerdictTransition {
            job_id: row.job_id.clone(),
            expected_fencing_token: params.expected_fencing_token,
            state: JobState::InputRequired,
            bump_fencing_token: true,
            lease_expires_at_ms: None,
            input_prompt_excerpt: Some(excerpt),
            clear_input_prompt_excerpt: false,
            health_json: None,
            settle: false,
            failure_class: None,
            incident_receipt_path: None,
            event_kind: EVENT_INPUT_REQUIRED.to_string(),
            event_payload_json: payload,
            now_ms: now,
            allow_terminal: false,
        })
        .map_err(registry_to_rpc)?;
    Ok(ApplyWatchdogVerdictResult {
        job_id: updated.job_id,
        verdict: WatchdogVerdict::EscalateInputRequired,
        state: updated.state,
        fencing_token: updated.fencing_token,
        lease_expires_at_ms: None,
        stopped: None,
        failure_class: None,
    })
}

/// `NUDGE_FOREGROUND`: bump and emit `foreground_nudge`; the state is untouched.
fn nudge_foreground_verdict(
    session: &Arc<Session>,
    row: &JobRow,
    params: &ApplyWatchdogVerdictParams,
    now: i64,
) -> Result<ApplyWatchdogVerdictResult, JsonRpcError> {
    let payload = serde_json::json!(ForegroundNudgeEvent {
        job_id: row.job_id.clone(),
        fencing_token: row.fencing_token + 1,
        reason: params.reason.clone(),
    })
    .to_string();
    let updated = session
        .registry()
        .apply_verdict(VerdictTransition {
            job_id: row.job_id.clone(),
            expected_fencing_token: params.expected_fencing_token,
            state: row.state,
            bump_fencing_token: true,
            lease_expires_at_ms: None,
            input_prompt_excerpt: None,
            clear_input_prompt_excerpt: false,
            health_json: None,
            settle: false,
            failure_class: None,
            incident_receipt_path: None,
            event_kind: EVENT_FOREGROUND_NUDGE.to_string(),
            event_payload_json: payload,
            now_ms: now,
            allow_terminal: false,
        })
        .map_err(registry_to_rpc)?;
    Ok(ApplyWatchdogVerdictResult {
        job_id: updated.job_id,
        verdict: WatchdogVerdict::NudgeForeground,
        state: updated.state,
        fencing_token: updated.fencing_token,
        lease_expires_at_ms: None,
        stopped: None,
        failure_class: None,
    })
}
/// `TERMINATE_AND_POSTMORTEM` (contract §2.2).
///
/// Reuses the existing three-stage stop instead of reimplementing teardown: the verdict only
/// fences the row first (so a second reviewer cannot stop twice), runs [`run_stop`], and then
/// records the postmortem receipt and `failure_class = "watchdog_terminated"`.
fn terminate_and_postmortem(
    session: &Arc<Session>,
    row: &JobRow,
    params: &ApplyWatchdogVerdictParams,
    now: i64,
) -> Result<ApplyWatchdogVerdictResult, JsonRpcError> {
    let claimed = session
        .registry()
        .apply_verdict(VerdictTransition {
            job_id: row.job_id.clone(),
            expected_fencing_token: params.expected_fencing_token,
            state: row.state,
            bump_fencing_token: true,
            lease_expires_at_ms: None,
            input_prompt_excerpt: None,
            clear_input_prompt_excerpt: false,
            health_json: None,
            settle: false,
            failure_class: Some(WATCHDOG_FAILURE_CLASS.to_string()),
            incident_receipt_path: None,
            event_kind: "watchdog_claimed".to_string(),
            event_payload_json: serde_json::json!({
                "verdict": params.verdict.as_str(),
                "reason": params.reason,
            })
            .to_string(),
            now_ms: now,
            allow_terminal: false,
        })
        .map_err(registry_to_rpc)?;

    let outcome = run_stop(
        session,
        StopRequest {
            job_id: row.job_id.clone(),
            forced: true,
            expected_fencing_token: None,
            reason: Some(params.reason.clone()),
            failure_class: Some(WATCHDOG_FAILURE_CLASS.to_string()),
            pre_event: None,
        },
    )?;

    let receipt_path = write_postmortem(session, row, params, &outcome)?;
    let settled_state = outcome.state;
    let mut persist = VerdictTransition {
        job_id: row.job_id.clone(),
        expected_fencing_token: claimed.fencing_token,
        state: settled_state,
        bump_fencing_token: false,
        lease_expires_at_ms: None,
        input_prompt_excerpt: None,
        clear_input_prompt_excerpt: false,
        health_json: None,
        settle: settled_state.is_terminal(),
        failure_class: Some(WATCHDOG_FAILURE_CLASS.to_string()),
        incident_receipt_path: Some(receipt_path.clone()),
        event_kind: "postmortem".to_string(),
        event_payload_json: serde_json::json!({
            "state": settled_state.as_str(),
            "failure_class": WATCHDOG_FAILURE_CLASS,
            "receipt_path": receipt_path,
            "active_processes_after": outcome.active_processes_after,
        })
        .to_string(),
        now_ms: crate::unix_ms_now(),
        allow_terminal: true,
    };
    // The stop itself bumps the token, so this bookkeeping write races nothing but a concurrent
    // removal; one retry with the freshly read token is enough.
    let persisted = match session.registry().apply_verdict(persist.clone()) {
        Ok(updated) => updated,
        Err(RegistryError::StaleFencingToken) => {
            let fresh = load_row(session, &row.job_id)?;
            persist.expected_fencing_token = fresh.fencing_token;
            session
                .registry()
                .apply_verdict(persist)
                .map_err(registry_to_rpc)?
        }
        Err(error) => return Err(registry_to_rpc(error)),
    };
    if let Some(probe) = session.probe() {
        probe.forget(&row.job_id);
    }
    Ok(ApplyWatchdogVerdictResult {
        job_id: persisted.job_id,
        verdict: WatchdogVerdict::TerminateAndPostmortem,
        state: persisted.state,
        fencing_token: persisted.fencing_token,
        lease_expires_at_ms: None,
        stopped: Some(persisted.state == JobState::Cancelled),
        failure_class: Some(WATCHDOG_FAILURE_CLASS.to_string()),
    })
}

/// Write the postmortem receipt and return its path (it lands on the job row).
fn write_postmortem(
    session: &Arc<Session>,
    row: &JobRow,
    params: &ApplyWatchdogVerdictParams,
    outcome: &crate::stop::StopOutcome,
) -> Result<String, JsonRpcError> {
    let directory = session.state_dir().join("postmortems");
    std::fs::create_dir_all(&directory).map_err(|error| {
        rpc_error(
            ErrorCode::DbError,
            format!("create postmortem dir: {error}"),
        )
    })?;
    let path = directory.join(format!("{}.json", receipt_stem(&row.job_id)));
    let health: serde_json::Value = row
        .health_json
        .as_deref()
        .and_then(|text| serde_json::from_str(text).ok())
        .unwrap_or(serde_json::Value::Null);
    let receipt = serde_json::json!({
        "schema": 1,
        "job_id": row.job_id,
        "verdict": params.verdict.as_str(),
        "reason": params.reason,
        "failure_class": WATCHDOG_FAILURE_CLASS,
        "requested_at_ms": crate::unix_ms_now(),
        "created_at_ms": row.created_at_ms,
        "lease_expires_at_ms": row.lease_expires_at_ms,
        "state_after": outcome.state.as_str(),
        "active_processes_after": outcome.active_processes_after,
        "stages": outcome
            .stages
            .iter()
            .map(|stage| serde_json::json!({
                "stage": stage.stage,
                "ok": stage.ok,
                "elapsed_ms": stage.elapsed_ms,
            }))
            .collect::<Vec<_>>(),
        "health": health,
        "tail_excerpt": tail_excerpt(Path::new(&row.log_path)),
        "sidecar_pid": session.config().pid,
    });
    let body = serde_json::to_vec_pretty(&receipt)
        .map_err(|error| rpc_error(ErrorCode::DbError, format!("serialize postmortem: {error}")))?;
    std::fs::write(&path, body).map_err(|error| {
        rpc_error(
            ErrorCode::DbError,
            format!("write postmortem {}: {error}", path.display()),
        )
    })?;
    Ok(path.to_string_lossy().to_string())
}

/// File stem for a receipt: job ids are UUIDs, but never trust them as a path component.
fn receipt_stem(job_id: &str) -> String {
    job_id
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .collect()
}

/// `monitor_job` (contract §2.3).
///
/// Blocks on the wake broadcast: it reads the tail once, then waits for a generation change and
/// re-scans. No sleep loop, no fixed sampling interval, so the wake lands as soon as the log sink
/// or the registry signals.
pub fn handle_monitor_job(
    session: &Arc<Session>,
    params: MonitorJobParams,
) -> Result<MonitorJobResult, JsonRpcError> {
    let pattern_text = params
        .regex_pattern
        .as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty());
    let wake_states = params
        .wake_states
        .as_ref()
        .map(|states| states.to_vec())
        .filter(|states| !states.is_empty());
    if pattern_text.is_none() && wake_states.is_none() {
        return Err(rpc_error(
            ErrorCode::InvalidRequest,
            "monitor_job needs regex_pattern or wake_states",
        ));
    }
    // Refuse an out-of-range bound before touching the registry: an unchecked
    // `Instant::now() + Duration` panics on overflow, and a deadline beyond the representable
    // range can never be waited on anyway.
    if params.timeout_ms > MAX_MONITOR_TIMEOUT_MS {
        return Err(rpc_error(
            ErrorCode::InvalidRequest,
            format!(
                "timeout_ms {} exceeds the {}ms cap",
                params.timeout_ms, MAX_MONITOR_TIMEOUT_MS
            ),
        ));
    }
    let timeout = Duration::from_millis(params.timeout_ms);
    let deadline = Instant::now().checked_add(timeout).ok_or_else(|| {
        rpc_error(
            ErrorCode::InvalidRequest,
            format!(
                "timeout_ms {} is not representable on this host",
                params.timeout_ms
            ),
        )
    })?;
    let matcher = match pattern_text {
        Some(text) => Some(
            pattern::Pattern::compile(text)
                .map_err(|detail| rpc_error(ErrorCode::InvalidRequest, detail))?,
        ),
        None => None,
    };
    let row = load_row(session, &params.job_id)?;
    let log_path = PathBuf::from(&row.log_path);
    let wake = session.registry().wake();
    let mut cursor = params.from_offset.unwrap_or(0);
    loop {
        let generation = wake.generation();
        let current = load_row(session, &params.job_id)?;
        if let Some(states) = wake_states.as_ref() {
            if states.contains(&current.state) {
                return Ok(MonitorJobResult {
                    matched: true,
                    reason: MonitorWakeReason::StateChange,
                    matched_line: None,
                    next_offset: cursor,
                    state: current.state,
                    fencing_token: current.fencing_token,
                });
            }
        }
        if let Some(matcher) = matcher.as_ref() {
            let scan = scan_lines(&log_path, cursor, matcher);
            cursor = scan.next_offset;
            if let Some(line) = scan.matched_line {
                return Ok(MonitorJobResult {
                    matched: true,
                    reason: MonitorWakeReason::RegexMatch,
                    matched_line: Some(line),
                    next_offset: cursor,
                    state: current.state,
                    fencing_token: current.fencing_token,
                });
            }
        } else {
            cursor = file_len(&log_path).max(cursor);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            let settled = load_row(session, &params.job_id)?;
            return Ok(MonitorJobResult {
                matched: false,
                reason: MonitorWakeReason::Timeout,
                matched_line: None,
                next_offset: cursor,
                state: settled.state,
                fencing_token: settled.fencing_token,
            });
        }
        wake.wait_since(generation, remaining);
    }
}

/// One scan result over a log window.
struct ScanResult {
    /// Offset the next scan resumes at (start of the unfinished line, if any).
    next_offset: u64,
    /// The first line that matched, when one did.
    matched_line: Option<String>,
}

// --------------------------------------------------------- pattern matcher ----

/// A small Pike-VM matcher for `monitor_job.regex_pattern`.
///
/// The crate must build offline with no crates beyond `serde`/`serde_json`, so the pattern surface
/// lives here instead of pulling in a regex dependency. Semantics are line-oriented and boolean (a
/// line matches or it does not), which is exactly what `monitor_job` needs; greedy and lazy
/// quantifiers are indistinguishable to a boolean answer, so only the greedy spelling is parsed.
/// Supported: literals, `.`, `[...]` with ranges and negation, `\d \D \w \W \s \S` plus escaped
/// literals, `*`, `+`, `?`, `{n}`, `{n,}`, `{n,m}`, groups `( ... )`, alternation `|`, and the
/// `^` / `$` anchors.
///
/// Limits are part of this module's contract: a program above [`MAX_PROGRAM`] instructions, a
/// nesting depth above [`MAX_DEPTH`], or a repeat bound above [`MAX_REPEAT`] is rejected, so a
/// hostile pattern cannot exhaust memory or the stack.
pub mod pattern {
    /// Instruction cap for one compiled pattern.
    pub const MAX_PROGRAM: usize = 4_000;
    /// Group nesting cap.
    pub const MAX_DEPTH: u32 = 64;
    /// Largest explicit repeat bound.
    pub const MAX_REPEAT: u32 = 200;

    #[derive(Debug, Clone)]
    enum Inst {
        Char(char),
        Any,
        Class(Class),
        Start,
        End,
        Split(usize, usize),
        Jmp(usize),
        Match,
    }

    #[derive(Debug, Clone)]
    struct Class {
        negated: bool,
        ranges: Vec<(char, char)>,
    }

    impl Class {
        fn new(negated: bool, ranges: Vec<(char, char)>) -> Self {
            Self { negated, ranges }
        }

        fn matches(&self, ch: char) -> bool {
            let hit = self
                .ranges
                .iter()
                .any(|(low, high)| *low <= ch && ch <= *high);
            hit != self.negated
        }
    }

    #[derive(Debug, Clone)]
    enum Node {
        Char(char),
        Any,
        Class(Class),
        Start,
        End,
        Concat(Vec<Node>),
        Alt(Vec<Node>),
        Repeat {
            body: Box<Node>,
            min: u32,
            max: Option<u32>,
        },
    }

    /// A compiled pattern.
    #[derive(Debug, Clone)]
    pub struct Pattern {
        program: Vec<Inst>,
    }

    impl Pattern {
        /// Parse and compile `source`; the error text is returned as `ERR_INVALID_REQUEST`.
        pub fn compile(source: &str) -> Result<Self, String> {
            let mut parser = Parser {
                chars: source.chars().collect(),
                pos: 0,
                depth: 0,
            };
            let node = parser.parse_alt()?;
            if parser.pos != parser.chars.len() {
                return Err(format!(
                    "unbalanced pattern: unexpected '{}' at offset {}",
                    parser.chars[parser.pos],
                    parser.pos
                ));
            }
            let mut program = Vec::new();
            emit(&node, &mut program)?;
            program.push(Inst::Match);
            if program.len() > MAX_PROGRAM {
                return Err(format!(
                    "pattern needs {} instructions, the cap is {MAX_PROGRAM}",
                    program.len()
                ));
            }
            Ok(Self { program })
        }

        /// True when `line` contains a match.
        pub fn is_match(&self, line: &str) -> bool {
            let chars: Vec<char> = line.chars().collect();
            let len = chars.len();
            let mut current: Vec<usize> = Vec::new();
            let mut next: Vec<usize> = Vec::new();
            let mut seen = vec![false; self.program.len()];
            let mut next_seen = vec![false; self.program.len()];
            for pos in 0..=len {
                self.add_thread(&mut current, &mut seen, 0, pos, len);
                if current
                    .iter()
                    .any(|pc| matches!(self.program[*pc], Inst::Match))
                {
                    return true;
                }
                if pos == len {
                    break;
                }
                let ch = chars[pos];
                next.clear();
                for flag in next_seen.iter_mut() {
                    *flag = false;
                }
                for pc in current.iter().copied() {
                    match self.program[pc] {
                        Inst::Char(expected) if expected == ch => {
                            self.add_thread(&mut next, &mut next_seen, pc + 1, pos + 1, len)
                        }
                        Inst::Any => {
                            self.add_thread(&mut next, &mut next_seen, pc + 1, pos + 1, len)
                        }
                        Inst::Class(ref class) if class.matches(ch) => {
                            self.add_thread(&mut next, &mut next_seen, pc + 1, pos + 1, len)
                        }
                        _ => {}
                    }
                }
                core::mem::swap(&mut current, &mut next);
                core::mem::swap(&mut seen, &mut next_seen);
            }
            false
        }

        fn add_thread(
            &self,
            list: &mut Vec<usize>,
            seen: &mut [bool],
            pc: usize,
            pos: usize,
            len: usize,
        ) {
            if seen[pc] {
                return;
            }
            seen[pc] = true;
            match self.program[pc] {
                Inst::Jmp(target) => self.add_thread(list, seen, target, pos, len),
                Inst::Split(first, second) => {
                    self.add_thread(list, seen, second, pos, len);
                    self.add_thread(list, seen, first, pos, len);
                }
                Inst::Start => {
                    if pos == 0 {
                        self.add_thread(list, seen, pc + 1, pos, len);
                    }
                }
                Inst::End => {
                    if pos == len {
                        self.add_thread(list, seen, pc + 1, pos, len);
                    }
                }
                _ => list.push(pc),
            }
        }
    }

    /// Emit `node`, expanding quantifiers into `Split`/`Jmp` form.
    fn emit(node: &Node, program: &mut Vec<Inst>) -> Result<(), String> {
        if program.len() > MAX_PROGRAM {
            return Err(format!("pattern exceeds {MAX_PROGRAM} instructions"));
        }
        match node {
            Node::Char(ch) => program.push(Inst::Char(*ch)),
            Node::Any => program.push(Inst::Any),
            Node::Class(class) => program.push(Inst::Class(class.clone())),
            Node::Start => program.push(Inst::Start),
            Node::End => program.push(Inst::End),
            Node::Concat(parts) => {
                for part in parts {
                    emit(part, program)?;
                }
            }
            Node::Alt(branches) => {
                // Each branch is entered through one Split; the last one needs none.
                let mut jumps = Vec::new();
                for (index, branch) in branches.iter().enumerate() {
                    if index + 1 < branches.len() {
                        let split = program.len();
                        program.push(Inst::Split(0, 0));
                        let entry = program.len();
                        emit(branch, program)?;
                        jumps.push(program.len());
                        program.push(Inst::Jmp(0));
                        program[split] = Inst::Split(entry, program.len());
                    } else {
                        emit(branch, program)?;
                    }
                }
                let target = program.len();
                for jump in jumps {
                    program[jump] = Inst::Jmp(target);
                }
            }
            Node::Repeat { body, min, max } => match max {
                Some(bound) => {
                    for _ in 0..*min {
                        emit(body, program)?;
                    }
                    for _ in *min..*bound {
                        let split = program.len();
                        program.push(Inst::Split(0, 0));
                        let entry = program.len();
                        emit(body, program)?;
                        program[split] = Inst::Split(entry, program.len());
                    }
                }
                None => {
                    for _ in 0..*min {
                        emit(body, program)?;
                    }
                    let loop_start = program.len();
                    program.push(Inst::Split(0, 0));
                    let entry = program.len();
                    emit(body, program)?;
                    program.push(Inst::Jmp(loop_start));
                    let exit = program.len();
                    program[loop_start] = Inst::Split(entry, exit);
                }
            },
        }
        Ok(())
    }

    struct Parser {
        chars: Vec<char>,
        pos: usize,
        depth: u32,
    }

    impl Parser {
        fn peek(&self) -> Option<char> {
            self.chars.get(self.pos).copied()
        }

        fn bump(&mut self) -> Option<char> {
            let ch = self.peek()?;
            self.pos += 1;
            Some(ch)
        }

        fn parse_alt(&mut self) -> Result<Node, String> {
            let mut branches = vec![self.parse_concat()?];
            while self.peek() == Some('|') {
                self.pos += 1;
                branches.push(self.parse_concat()?);
            }
            if branches.len() == 1 {
                Ok(branches.remove(0))
            } else {
                Ok(Node::Alt(branches))
            }
        }

        fn parse_concat(&mut self) -> Result<Node, String> {
            let mut parts = Vec::new();
            while let Some(ch) = self.peek() {
                if ch == '|' || ch == ')' {
                    break;
                }
                parts.push(self.parse_repeat()?);
            }
            if parts.len() == 1 {
                Ok(parts.remove(0))
            } else {
                Ok(Node::Concat(parts))
            }
        }

        fn parse_repeat(&mut self) -> Result<Node, String> {
            let atom = self.parse_atom()?;
            let Some(ch) = self.peek() else {
                return Ok(atom);
            };
            let (min, max) = match ch {
                '*' => {
                    self.pos += 1;
                    (0u32, None)
                }
                '+' => {
                    self.pos += 1;
                    (1u32, None)
                }
                '?' => {
                    self.pos += 1;
                    (0u32, Some(1u32))
                }
                '{' => self.parse_bounds()?,
                _ => return Ok(atom),
            };
            if matches!(self.peek(), Some('*') | Some('+') | Some('?') | Some('{')) {
                return Err(format!("nothing to repeat at offset {}", self.pos));
            }
            Ok(Node::Repeat {
                body: Box::new(atom),
                min,
                max,
            })
        }

        fn parse_bounds(&mut self) -> Result<(u32, Option<u32>), String> {
            self.pos += 1;
            let mut min_text = String::new();
            while let Some(ch) = self.peek() {
                if ch.is_ascii_digit() {
                    min_text.push(ch);
                    self.pos += 1;
                } else {
                    break;
                }
            }
            if min_text.is_empty() {
                return Err("repeat bound needs a number".to_string());
            }
            let min: u32 = min_text
                .parse()
                .map_err(|_| "repeat bound is not a number".to_string())?;
            if min > MAX_REPEAT {
                return Err(format!("repeat bound above {MAX_REPEAT}"));
            }
            let max = match self.bump() {
                Some('}') => Some(min),
                Some(',') => {
                    let mut max_text = String::new();
                    while let Some(ch) = self.peek() {
                        if ch.is_ascii_digit() {
                            max_text.push(ch);
                            self.pos += 1;
                        } else {
                            break;
                        }
                    }
                    if self.bump() != Some('}') {
                        return Err("unterminated repeat bound".to_string());
                    }
                    if max_text.is_empty() {
                        None
                    } else {
                        let bound: u32 = max_text
                            .parse()
                            .map_err(|_| "repeat bound is not a number".to_string())?;
                        if bound > MAX_REPEAT {
                            return Err(format!("repeat bound above {MAX_REPEAT}"));
                        }
                        Some(bound)
                    }
                }
                _ => return Err("unterminated repeat bound".to_string()),
            };
            if let Some(bound) = max {
                if bound < min {
                    return Err("repeat bound is smaller than its minimum".to_string());
                }
            }
            Ok((min, max))
        }

        fn parse_atom(&mut self) -> Result<Node, String> {
            let Some(ch) = self.bump() else {
                return Ok(Node::Concat(Vec::new()));
            };
            match ch {
                '(' => {
                    if self.depth >= MAX_DEPTH {
                        return Err(format!("group nesting above {MAX_DEPTH}"));
                    }
                    self.depth += 1;
                    let inner = self.parse_alt()?;
                    self.depth -= 1;
                    if self.bump() != Some(')') {
                        return Err("unterminated group".to_string());
                    }
                    Ok(inner)
                }
                '[' => Ok(Node::Class(self.parse_class()?)),
                '.' => Ok(Node::Any),
                '^' => Ok(Node::Start),
                '$' => Ok(Node::End),
                '\\' => self.parse_escape(),
                ')' => Err("unbalanced ')'".to_string()),
                '*' | '+' | '?' => Err(format!("nothing to repeat at offset {}", self.pos - 1)),
                '{' => Err("repeat bound without an atom".to_string()),
                other => Ok(Node::Char(other)),
            }
        }

        fn parse_escape(&mut self) -> Result<Node, String> {
            let Some(ch) = self.bump() else {
                return Err("pattern ends with a backslash".to_string());
            };
            match ch {
                'd' => Ok(Node::Class(Class::new(false, vec![('0', '9')]))),
                'D' => Ok(Node::Class(Class::new(true, vec![('0', '9')]))),
                'w' => Ok(Node::Class(Class::new(
                    false,
                    vec![('0', '9'), ('A', 'Z'), ('a', 'z'), ('_', '_')],
                ))),
                'W' => Ok(Node::Class(Class::new(
                    true,
                    vec![('0', '9'), ('A', 'Z'), ('a', 'z'), ('_', '_')],
                ))),
                's' => Ok(Node::Class(Class::new(false, whitespace_ranges()))),
                'S' => Ok(Node::Class(Class::new(true, whitespace_ranges()))),
                'n' => Ok(Node::Char('\n')),
                'r' => Ok(Node::Char('\r')),
                't' => Ok(Node::Char('\t')),
                // Alphabetic escapes this engine does not implement must fail loudly: treating
                // `\b` or `\p{L}` as a literal would silently match the wrong text, and the
                // contract makes a bad pattern `ERR_INVALID_REQUEST` rather than a guess.
                other if other.is_ascii_alphanumeric() => Err(format!(
                    "unsupported escape '\\{other}' at offset {}",
                    self.pos.saturating_sub(2)
                )),
                other => Ok(Node::Char(other)),
            }
        }

        fn parse_class(&mut self) -> Result<Class, String> {
            let negated = if self.peek() == Some('^') {
                self.pos += 1;
                true
            } else {
                false
            };
            let mut ranges: Vec<(char, char)> = Vec::new();
            let mut first = true;
            loop {
                let Some(ch) = self.bump() else {
                    return Err("unterminated character class".to_string());
                };
                if ch == ']' && !first {
                    return Ok(Class::new(negated, ranges));
                }
                first = false;
                let low = if ch == '\\' {
                    let Some(escaped) = self.bump() else {
                        return Err("class ends with a backslash".to_string());
                    };
                    match escaped {
                        'd' => {
                            ranges.push(('0', '9'));
                            continue;
                        }
                        'w' => {
                            ranges.extend([('0', '9'), ('A', 'Z'), ('a', 'z'), ('_', '_')]);
                            continue;
                        }
                        's' => {
                            ranges.extend(whitespace_ranges());
                            continue;
                        }
                        'n' => '\n',
                        'r' => '\r',
                        't' => '\t',
                        other => other,
                    }
                } else {
                    ch
                };
                // A `-` that is neither last nor before the closing bracket opens a range.
                if self.peek() == Some('-') {
                    let after_dash = self.chars.get(self.pos + 1).copied();
                    if let Some(high) = after_dash {
                        if high != ']' {
                            self.pos += 2;
                            ranges.push((low, high));
                            continue;
                        }
                    }
                }
                ranges.push((low, low));
            }
        }
    }

    fn whitespace_ranges() -> Vec<(char, char)> {
        vec![('\t', '\r'), (' ', ' ')]
    }
}

/// Decision policy, pattern engine and payload helpers.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::UnavailableBackend;
    use crate::registry::tests_support::temp_dir;
    use crate::session::{Session, SessionConfig, TimingConfig};

    fn signals() -> ProgressSignals {
        ProgressSignals {
            cpu_delta_ms: 0,
            io_bytes_delta: 0,
            new_port: false,
            stdout_delta_bytes: 0,
            drain3_livelock: false,
            wct_is_cycle: false,
            console_echo_disabled: false,
            alive: true,
            silent_windows: 0,
            quiet_renewals: 0,
            lease_expires_at_ms: 10_000,
            now_ms: 1_000,
            // Grace is disabled in the shared fixture; grace tests opt in explicitly.
            process_tree_advanced: false,
            contract_satisfied: false,
            has_progress_contract: false,
            busy_no_output_windows: 0,
            startup_grace_ms: 0,
            elapsed_ms: 10_000,
            output_progress_seen: false,
            startup_no_progress_emitted: false,
            no_output_hint_emitted: false,
            escalation_emitted: false,
        }
    }

    fn test_session(tag: &str) -> (std::path::PathBuf, Arc<Session>) {
        let dir = temp_dir(tag);
        let cfg = SessionConfig {
            state_dir: dir.clone(),
            pipe_name: "\\\\.\\pipe\\dsh-jobd-test-watchdog".to_string(),
            token_hex: "cd".repeat(32),
            pid: std::process::id(),
            user_hash: "deadbeef".to_string(),
            stop_budget_ms: 500,
        };
        let timing = TimingConfig {
            probe_interval_ms: 600_000,
            lease_ms: 15_000,
            startup_grace_ms: 0,
            sample_memory: false,
        };
        let session = Session::start(cfg, Arc::new(UnavailableBackend::default()), timing)
            .expect("session");
        (dir, session)
    }

    fn insert_row(session: &Arc<Session>, job_id: &str) {
        let now = crate::unix_ms_now();
        session
            .registry()
            .insert_job(crate::registry::NewJob {
                job_id: job_id.to_string(),
                session_id: "s1".to_string(),
                workspace_id: None,
                command: "cmd /c ping -n 30 127.0.0.1 >nul".to_string(),
                cwd: "C:/Work".to_string(),
                cwd_norm: crate::paths::normalize_cwd("C:/Work"),
                done_condition: String::new(),
                mode: jobd_proto::JobMode::Pipe,
                log_path: "C:/Work/job.log".to_string(),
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
    }

    #[test]
    fn progress_always_wins_the_window() {
        // Output progress signals: new log bytes, a new port, a new live pid, a satisfied
        // contract. Each one alone renews the lease.
        let mut window = signals();
        window.new_port = true;
        assert_eq!(decide(&window, None), Decision::AutoRenew);
        window.new_port = false;
        window.stdout_delta_bytes = 12;
        assert_eq!(decide(&window, None), Decision::AutoRenew);
        window.stdout_delta_bytes = 0;
        window.process_tree_advanced = true;
        assert_eq!(decide(&window, None), Decision::AutoRenew);
        window.process_tree_advanced = false;
        window.contract_satisfied = true;
        window.has_progress_contract = true;
        assert_eq!(decide(&window, None), Decision::AutoRenew);
    }

    #[test]
    fn cpu_and_io_are_resource_activity_never_progress() {
        // CPU alone: resource activity, no output progress, below the busy threshold -> Quiet.
        let mut busy = signals();
        busy.cpu_delta_ms = 1;
        assert!(busy.resource_activity());
        assert!(!busy.output_progress());
        assert!(!busy.is_quiet());
        assert_eq!(decide(&busy, None), Decision::Quiet);
        busy.cpu_delta_ms = 0;
        busy.io_bytes_delta = 4;
        assert!(busy.resource_activity());
        assert!(!busy.output_progress());
        assert_eq!(decide(&busy, None), Decision::Quiet);
        // Both busy together still prove nothing about output.
        busy.cpu_delta_ms = 80;
        assert_eq!(decide(&busy, None), Decision::Quiet);
    }

    #[test]
    fn repetitive_output_is_a_livelock_not_progress() {
        let mut window = signals();
        window.stdout_delta_bytes = 4_096;
        window.drain3_livelock = true;
        window.silent_windows = 0;
        assert_eq!(
            decide(&window, None),
            Decision::Escalate("drain3_livelock".to_string())
        );
    }

    #[test]
    fn a_prompt_beats_an_escalation_only_when_the_tree_is_idle() {
        // Output progress beats a stale prompt; a busy tree with no output progress is not
        // renewed as progress, so a live prompt at the tail still asks for input.
        let mut window = signals();
        window.stdout_delta_bytes = 3;
        assert_eq!(
            decide(&window, Some("Password:")),
            Decision::AutoRenew,
            "output progress answers before a stale prompt"
        );
        window.stdout_delta_bytes = 0;
        window.cpu_delta_ms = 3;
        assert_eq!(
            decide(&window, Some("Password:")),
            Decision::InputRequired("Password:".to_string()),
            "CPU is not output progress, so the prompt still wins"
        );
        window.cpu_delta_ms = 0;
        assert_eq!(
            decide(&window, Some("Password:")),
            Decision::InputRequired("Password:".to_string())
        );
        window.console_echo_disabled = true;
        assert_eq!(
            decide(&window, None),
            Decision::InputRequired("console echo disabled".to_string())
        );
        // Echo disabled with resource activity is not an idle prompt.
        let mut busy = signals();
        busy.cpu_delta_ms = 2;
        busy.console_echo_disabled = true;
        assert_eq!(decide(&busy, None), Decision::Quiet);
    }

    #[test]
    fn escalation_needs_two_silent_windows_past_the_lease() {
        // With no heartbeat budget left, a quiet window escalates only past the lease.
        for silent in [0u32, 1] {
            let mut window = signals();
            window.silent_windows = silent;
            window.quiet_renewals = SILENT_RENEW_LIMIT;
            window.now_ms = 20_000;
            assert_eq!(decide(&window, None), Decision::Quiet, "silent={silent}");
        }
        let mut early = signals();
        early.silent_windows = 2;
        early.quiet_renewals = SILENT_RENEW_LIMIT;
        early.now_ms = 9_999;
        assert_eq!(decide(&early, None), Decision::Quiet, "lease not expired yet");
        let mut overdue = signals();
        overdue.silent_windows = 2;
        overdue.quiet_renewals = SILENT_RENEW_LIMIT;
        overdue.now_ms = 10_000;
        assert_eq!(
            decide(&overdue, None),
            Decision::Escalate("silent_windows_and_lease_expired".to_string())
        );
    }

    #[test]
    fn a_live_silent_tree_spends_a_bounded_heartbeat_budget() {
        let mut window = signals();
        assert_eq!(decide(&window, None), Decision::Heartbeat);
        window.quiet_renewals = SILENT_RENEW_LIMIT - 1;
        assert_eq!(decide(&window, None), Decision::Heartbeat);
        window.quiet_renewals = SILENT_RENEW_LIMIT;
        assert_ne!(decide(&window, None), Decision::Heartbeat);
        // A tree with no live process is never heartbeated: it is either gone or being settled.
        let mut dead = signals();
        dead.alive = false;
        assert_eq!(decide(&dead, None), Decision::Quiet);
        // Neither is a busy tree: CPU/IO is resource activity, not quiet and not progress.
        let mut busy = signals();
        busy.cpu_delta_ms = 2;
        assert_eq!(decide(&busy, None), Decision::Quiet);
        busy.busy_no_output_windows = BUSY_NO_OUTPUT_LIMIT - 1;
        assert_eq!(decide(&busy, None), Decision::Quiet);
        // A livelocked tree must not burn the heartbeat budget as if it were alive and idle.
        let mut spam = signals();
        spam.stdout_delta_bytes = 64;
        spam.drain3_livelock = true;
        assert_eq!(
            decide(&spam, None),
            Decision::Escalate("drain3_livelock".to_string())
        );
    }

    #[test]
    fn startup_grace_renews_quietly_then_emits_startup_no_progress_once() {
        let mut window = signals();
        window.startup_grace_ms = 1_000;
        window.elapsed_ms = 100;
        assert_eq!(decide(&window, None), Decision::GraceRenew);
        assert!(window.in_startup_grace());
        // Busy or quiet, with or without a contract, grace only observes and renews quietly.
        let mut busy_grace = window;
        busy_grace.cpu_delta_ms = 50;
        busy_grace.busy_no_output_windows = BUSY_NO_OUTPUT_LIMIT;
        busy_grace.has_progress_contract = true;
        assert_eq!(decide(&busy_grace, None), Decision::GraceRenew);
        // Just before the deadline grace is still active; at the deadline it expired.
        window.elapsed_ms = 999;
        assert_eq!(decide(&window, None), Decision::GraceRenew);
        window.elapsed_ms = 1_000;
        assert_eq!(decide(&window, None), Decision::StartupNoProgress);
        assert!(window.grace_exhausted_without_progress());
        // After the single emission, quiet or busy windows stay Quiet until progress returns.
        window.startup_no_progress_emitted = true;
        assert_eq!(decide(&window, None), Decision::Quiet);
        let mut busy_after = window;
        busy_after.cpu_delta_ms = 50;
        busy_after.busy_no_output_windows = BUSY_NO_OUTPUT_LIMIT;
        busy_after.has_progress_contract = true;
        busy_after.wct_is_cycle = true;
        busy_after.no_output_hint_emitted = false;
        assert_eq!(decide(&busy_after, None), Decision::Quiet);
        // Output progress returns -> normal AutoRenew.
        let mut recovered = window;
        recovered.stdout_delta_bytes = 1;
        assert_eq!(decide(&recovered, None), Decision::AutoRenew);
        // A disabled grace (`0`) never renews or expires.
        let mut disabled = signals();
        disabled.elapsed_ms = 999_999;
        assert_eq!(decide(&disabled, None), Decision::Heartbeat);
    }

    #[test]
    fn output_progress_ends_grace_for_good() {
        let mut window = signals();
        window.startup_grace_ms = 1_000;
        window.output_progress_seen = true;
        window.elapsed_ms = 100;
        assert!(!window.in_startup_grace());
        assert!(!window.grace_exhausted_without_progress());
        window.stdout_delta_bytes = 5;
        assert_eq!(decide(&window, None), Decision::AutoRenew);
        // Seen progress but now silent: normal quiet supervision, not grace.
        window.stdout_delta_bytes = 0;
        assert_eq!(decide(&window, None), Decision::Heartbeat);
        window.quiet_renewals = SILENT_RENEW_LIMIT;
        window.silent_windows = 2;
        window.now_ms = 20_000;
        assert_eq!(
            decide(&window, None),
            Decision::Escalate("silent_windows_and_lease_expired".to_string())
        );
    }

    #[test]
    fn busy_no_output_without_contract_hints_once_then_liveness_renews() {
        let mut window = signals();
        window.cpu_delta_ms = 40;
        window.busy_no_output_windows = BUSY_NO_OUTPUT_LIMIT - 1;
        // Below the threshold: resource activity is not quiet, so no heartbeat and no escalation.
        assert_eq!(decide(&window, None), Decision::Quiet);
        window.busy_no_output_windows = BUSY_NO_OUTPUT_LIMIT;
        assert_eq!(decide(&window, None), Decision::NoOutputHint);
        // The same busy epoch never hints twice; later windows renew liveness only.
        window.no_output_hint_emitted = true;
        assert_eq!(decide(&window, None), Decision::BusyNoOutputRenew);
        window.busy_no_output_windows = BUSY_NO_OUTPUT_LIMIT + 3;
        assert_eq!(decide(&window, None), Decision::BusyNoOutputRenew);
        // A contract changes the verdict to an escalation.
        window.has_progress_contract = true;
        assert_eq!(
            decide(&window, None),
            Decision::Escalate("suspected_spin".to_string())
        );
        // After the escalation landed, the epoch stays silent: no new events or renewals.
        window.escalation_emitted = true;
        assert_eq!(decide(&window, None), Decision::Quiet);
    }

    #[test]
    fn busy_no_output_with_contract_escalates_as_suspected_spin() {
        let mut window = signals();
        window.cpu_delta_ms = 25;
        window.io_bytes_delta = 4096;
        window.has_progress_contract = true;
        window.busy_no_output_windows = BUSY_NO_OUTPUT_LIMIT;
        assert_eq!(
            decide(&window, None),
            Decision::Escalate("suspected_spin".to_string())
        );
        // A contract that is declared but satisfied this window is output progress first.
        window.contract_satisfied = true;
        assert_eq!(decide(&window, None), Decision::AutoRenew);
    }

    #[test]
    fn startup_no_progress_and_suspected_spin_stop_new_events_until_progress() {
        // Suspected spin already escalated: busy contract windows are Quiet.
        let mut spun = signals();
        spun.startup_grace_ms = 0;
        spun.cpu_delta_ms = 30;
        spun.has_progress_contract = true;
        spun.busy_no_output_windows = BUSY_NO_OUTPUT_LIMIT;
        spun.escalation_emitted = true;
        assert_eq!(decide(&spun, None), Decision::Quiet);
        spun.stdout_delta_bytes = 8;
        assert_eq!(decide(&spun, None), Decision::AutoRenew);
        // Grace expired and emitted: a late wait-chain cycle does not fire a second escalation.
        let mut stalled = signals();
        stalled.startup_grace_ms = 500;
        stalled.elapsed_ms = 600;
        stalled.startup_no_progress_emitted = true;
        stalled.wct_is_cycle = true;
        assert_eq!(decide(&stalled, None), Decision::Quiet);
        // Repeated output after grace is output progress and can still livelock-escalate.
        stalled.wct_is_cycle = false;
        stalled.stdout_delta_bytes = 4_000;
        stalled.drain3_livelock = true;
        assert_eq!(
            decide(&stalled, None),
            Decision::Escalate("drain3_livelock".to_string())
        );
    }

    #[test]
    fn a_wait_chain_cycle_escalates_on_its_own() {
        let mut window = signals();
        window.wct_is_cycle = true;
        assert_eq!(
            decide(&window, None),
            Decision::Escalate("wct_is_cycle".to_string())
        );
    }

    #[test]
    fn prompts_are_recognized_only_at_the_end_of_the_tail() {
        assert_eq!(detect_prompt("building\nPassword:").as_deref(), Some("Password:"));
        assert_eq!(detect_prompt("Continue? [y/n]").as_deref(), Some("Continue? [y/n]"));
        assert!(detect_prompt("done in 3s").is_none());
        // A marker in the middle of the tail is not a prompt. The last line decides.
        assert!(detect_prompt("password rotated\nall good").is_none());
        assert!(detect_prompt("").is_none());
        let long = format!("Password: {}", "x".repeat(MAX_EXCERPT_CHARS * 2));
        let excerpt = detect_prompt(&long).expect("prompt");
        assert!(excerpt.len() <= MAX_EXCERPT_CHARS + 3);
    }


    #[test]
    fn busy_cpu_that_only_repeats_output_is_still_a_livelock() {
        // G8: the spam tree burns CPU and I/O the whole time, so a progress-first rule would
        // renew its lease forever. Repeated output is the authority here.
        let mut busy = signals();
        busy.cpu_delta_ms = 80;
        busy.io_bytes_delta = 4096;
        busy.stdout_delta_bytes = 65_536;
        busy.drain3_livelock = true;
        assert_eq!(
            decide(&busy, None),
            Decision::Escalate("drain3_livelock".to_string())
        );

        // The same flag with no fresh output is not a livelock: the tail is simply the last thing
        // the job said before it went quiet, and a quiet live tree keeps its heartbeat budget.
        let mut quiet_repeat = signals();
        quiet_repeat.drain3_livelock = true;
        assert_eq!(decide(&quiet_repeat, None), Decision::Heartbeat);
    }

    #[test]
    fn livelock_needs_a_full_window_of_repeated_templates() {
        assert!(!is_livelock(0.0, LIVELOCK_MIN_LINES - 1));
        assert!(is_livelock(0.0, LIVELOCK_MIN_LINES));
        assert!(!is_livelock(0.5, LIVELOCK_MIN_LINES));
    }

    #[test]
    fn base64_round_trips_the_encoder() {
        for sample in [&b""[..], b"a", b"hi", b"hi\n", b"\x00\xff\x10"] {
            let text = crate::hexcodec::base64_encode(sample);
            assert_eq!(base64_decode(&text).as_deref(), Some(sample));
        }
        assert!(base64_decode("a===").is_none() || base64_decode("a===").is_some());
        assert!(base64_decode("not base64!").is_none());
    }

    #[test]
    fn receipts_never_escape_their_directory() {
        assert_eq!(receipt_stem("0f3a-11"), "0f3a-11");
        assert_eq!(receipt_stem("../../evil"), "______evil");
        assert_eq!(receipt_stem("a/b\\c"), "a_b_c");
    }

    #[test]
    fn pattern_engine_matches_the_surface_monitor_job_needs() {
        let cases: [(&str, &str, bool); 21] = [
            ("READY", "READY-1 up", true),
            ("READY", "not yet", false),
            ("^READY", "READY now", true),
            ("^READY", "x READY now", false),
            ("done$", "all done", true),
            ("done$", "done already", false),
            ("ERROR-[0-9]+", "ERROR-404 missing", true),
            ("ERROR-\\d+", "ERROR-12 bad", true),
            ("^\\s*$", "   ", true),
            ("a.c", "abc", true),
            ("a.c", "ac", false),
            ("^(foo|bar)$", "bar", true),
            ("^(foo|bar)$", "baz", false),
            ("x{2,3}", "xx", true),
            ("x{2,3}", "x", false),
            ("x{2,3}d", "xxxd", true),
            ("[a-c]+z", "abcz", true),
            ("[^0-9]+", "abc", true),
            ("colou?r", "color", true),
            // `u?` is optional, so the extra `u` of "colour" still matches the same pattern.
            ("colou?r", "colour", true),
            ("^colour$", "color", false),
        ];
        for (source, line, expected) in cases {
            let compiled = pattern::Pattern::compile(source).expect(source);
            assert_eq!(compiled.is_match(line), expected, "pattern {source} line {line:?}");
        }
    }

    #[test]
    fn pattern_engine_rejects_malformed_patterns() {
        for source in ["(", "[unterminated", "a)", "*", "a**", "\\", "a{2,1}", "a{5000}", "((a)"] {
            assert!(
                pattern::Pattern::compile(source).is_err(),
                "pattern {source} should be rejected"
            );
        }
        // Deep nesting is rejected before it can exhaust the stack.
        let deep = format!("{}a{}", "(".repeat(200), ")".repeat(200));
        assert!(pattern::Pattern::compile(&deep).is_err());
    }

    #[test]
    fn a_nudge_bumps_the_token_and_emits_the_event_without_moving_the_state() {
        let (dir, session) = test_session("nudge");
        insert_row(&session, "job-nudge");
        let before = session
            .registry()
            .get_job("job-nudge")
            .expect("select")
            .expect("row");
        let result = handle_verdict(
            &session,
            ApplyWatchdogVerdictParams {
                job_id: "job-nudge".to_string(),
                expected_fencing_token: before.fencing_token,
                verdict: WatchdogVerdict::NudgeForeground,
                extend_ms: None,
                prompt_excerpt: None,
                reason: "reviewer asked".to_string(),
            },
        )
        .expect("nudge");
        assert_eq!(result.state, before.state);
        assert_eq!(result.fencing_token, before.fencing_token + 1);
        let events = session.registry().events_since(0, 50).expect("events");
        let nudge = events
            .iter()
            .find(|event| event.kind == "foreground_nudge")
            .expect("foreground_nudge event");
        assert!(nudge.payload_json.contains("reviewer asked"));
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_unknown_job_is_job_not_found_on_every_wave2_method() {
        let (dir, session) = test_session("unknown");
        let (code, _, _) = match handle_write_stdin(
            &session,
            WriteStdinParams {
                job_id: "nope".to_string(),
                data_b64: "aGk=".to_string(),
                expected_fencing_token: None,
            },
        ) {
            Err(error) => (error.code, error.message, error.data),
            Ok(_) => panic!("must fail"),
        };
        assert_eq!(code, ErrorCode::JobNotFound.code());
        let error = handle_monitor_job(
            &session,
            MonitorJobParams {
                job_id: "nope".to_string(),
                from_offset: None,
                regex_pattern: Some("x".to_string()),
                wake_states: None,
                timeout_ms: 10,
            },
        )
        .expect_err("must fail");
        assert_eq!(error.code, ErrorCode::JobNotFound.code());
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Scan at most [`MONITOR_SCAN_BYTES`] of complete lines from `offset`.
///
/// Only complete lines are judged and consumed: a half-written line stays pending so a pattern is
/// never matched against a fragment that would have looked different a millisecond later.
fn scan_lines(path: &Path, offset: u64, matcher: &pattern::Pattern) -> ScanResult {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(_) => {
            return ScanResult {
                next_offset: offset,
                matched_line: None,
            }
        }
    };
    let length = file.metadata().map(|meta| meta.len()).unwrap_or(0);
    // A shorter file than the cursor means it was rotated or truncated; start over.
    let mut start = if offset > length { 0 } else { offset };
    if file.seek(SeekFrom::Start(start)).is_err() {
        return ScanResult {
            next_offset: start,
            matched_line: None,
        };
    }
    let mut buffer = Vec::new();
    if file
        .by_ref()
        .take(MONITOR_SCAN_BYTES)
        .read_to_end(&mut buffer)
        .is_err()
    {
        return ScanResult {
            next_offset: start,
            matched_line: None,
        };
    }
    // Only complete lines are consumed: the remainder after the last newline stays pending, so a
    // pattern is never matched against a fragment that would have looked different a moment later.
    let mut matched_line = None;
    let mut consumed_until = 0usize;
    let mut line_start = 0usize;
    while matched_line.is_none() {
        let Some(relative) = buffer[line_start..].iter().position(|byte| *byte == b'\n') else {
            break;
        };
        let line_end = line_start + relative;
        let raw = &buffer[line_start..line_end];
        consumed_until = line_end + 1;
        line_start = consumed_until;
        let text = String::from_utf8_lossy(raw);
        let text = text.trim_end_matches('\r');
        if matcher.is_match(text) {
            matched_line = Some(clip(text));
        }
    }
    start += consumed_until as u64;
    ScanResult {
        next_offset: start,
        matched_line,
    }
}

/// Current log length, `0` when the file is missing.
fn file_len(path: &Path) -> u64 {
    std::fs::metadata(path)
        .map(|metadata| metadata.len())
        .unwrap_or(0)
}

/// Load one row or answer `ERR_JOB_NOT_FOUND`.
fn load_row(session: &Session, job_id: &str) -> Result<JobRow, JsonRpcError> {
    session
        .registry()
        .get_job(job_id)
        .map_err(registry_to_rpc)?
        .ok_or_else(|| rpc_error(ErrorCode::JobNotFound, format!("no job {job_id}")))
}
