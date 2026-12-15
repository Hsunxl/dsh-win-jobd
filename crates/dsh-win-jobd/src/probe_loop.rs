//! Probe loop (contract §3): one dedicated thread, one window per live job per interval.
//!
//! Each window samples the tree through [`crate::backend::Backend::sample`] (class-8 CPU and I/O
//! deltas, handle count, listening ports, console echo), folds new log bytes into the template
//! novelty tracker, persists `health_json`, and applies exactly one of four decisions:
//!
//! - auto-renew: any CPU, I/O, new port or non-repetitive output proves progress, so the lease is
//!   extended and the fencing token bumped (a `suspected_stall` row returns to `working`);
//! - input required: echo disabled, or an interactive prompt at the end of a silent window;
//! - escalate: two silent windows past the lease, a Drain3 livelock, or a wait-chain cycle. The
//!   escalation only marks `suspected_stall` and emits an event: silence never kills (R8). The
//!   wait-chain walk is a bounded, serialized Toolhelp -> WCT pass over the job tree's live
//!   threads and only runs for a job that already lost a window (see [`wct_for_window`]).
//! - quiet: nothing but the health record moves.
//!
//! The thread holds a `Weak<Session>` so an abandoned session is never kept alive by its own probe
//! loop, and it parks on a condvar instead of sleeping so shutdown is immediate even with a long
//! `--probe-interval-ms`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread::JoinHandle;
use std::time::Duration;

use jobd_proto::{
    InputRequiredEvent, JobState, WatchdogEscalationEvent, EVENT_INPUT_REQUIRED,
    EVENT_WATCHDOG_ESCALATION,
};
use win_ffi::job::JobObject;
use win_probes::NoveltyTracker;

use crate::registry::{RegistryError, VerdictTransition};
use crate::session::Session;
use crate::watchdog::{self, Decision, ProgressSignals};
use crate::unix_ms_now;

/// New log bytes folded into the novelty window per probe cycle.
const NOVELTY_WINDOW_BYTES: u64 = 64 * 1024;

/// Per-job probe memory: the previous window, the silence counter and the novelty tracker.
#[derive(Debug)]
struct JobProbe {
    /// Class-8 CPU time at the previous sample, in 100ns units.
    prev_cpu_time_100ns: u64,
    /// Bytes read at the previous sample.
    prev_read_bytes: u64,
    /// Bytes written at the previous sample.
    prev_write_bytes: u64,
    /// Log length at the previous sample.
    prev_stdout_bytes: u64,
    /// Listening ports at the previous sample.
    ports: Vec<u16>,
    /// Consecutive windows with no CPU, no I/O and no output.
    silent_windows: u32,
    /// Sliding-window template novelty over the log tail.
    novelty: NoveltyTracker,
    /// Log offset already folded into `novelty`.
    novelty_offset: u64,
    /// Liveness heartbeats spent in the current silence epoch.
    quiet_renewals: u32,
    /// True once a `watchdog_escalation` event was written for the current stall.
    escalation_emitted: bool,
}

impl JobProbe {
    fn new() -> Self {
        Self {
            prev_cpu_time_100ns: 0,
            prev_read_bytes: 0,
            prev_write_bytes: 0,
            prev_stdout_bytes: 0,
            ports: Vec::new(),
            silent_windows: 0,
            novelty: win_probes::novelty_tracker(),
            novelty_offset: 0,
            quiet_renewals: 0,
            escalation_emitted: false,
        }
    }
}

/// State shared between the probe thread and its callers.
struct ProbeShared {
    probes: Mutex<HashMap<String, JobProbe>>,
    stopping: AtomicBool,
    park: Mutex<bool>,
    parker: Condvar,
    interval_ms: u64,
    lease_ms: u64,
}

/// The probe thread of one session.
pub struct ProbeLoop {
    shared: Arc<ProbeShared>,
    join: Mutex<Option<JoinHandle<()>>>,
}

impl ProbeLoop {
    /// Start the probe thread for `session`, using the session timing configuration.
    pub fn start(session: &Arc<Session>) -> Arc<Self> {
        let timing = session.timing();
        let shared = Arc::new(ProbeShared {
            probes: Mutex::new(HashMap::new()),
            stopping: AtomicBool::new(false),
            park: Mutex::new(false),
            parker: Condvar::new(),
            interval_ms: timing.probe_interval_ms,
            lease_ms: timing.lease_ms,
        });
        let loop_shared = Arc::clone(&shared);
        let weak = Arc::downgrade(session);
        let spawned = std::thread::Builder::new()
            .name("dsh-probe-loop".to_string())
            .spawn(move || probe_loop(weak, loop_shared));
        let join = match spawned {
            Ok(handle) => Some(handle),
            Err(error) => {
                eprintln!("dsh-win-jobd: probe loop did not start: {error}");
                None
            }
        };
        Arc::new(Self {
            shared,
            join: Mutex::new(join),
        })
    }

    /// Window length this loop uses, in milliseconds.
    pub fn interval_ms(&self) -> u64 {
        self.shared.interval_ms
    }

    /// Consecutive quiet windows observed for a job, when the loop tracks it.
    pub fn silent_windows(&self, job_id: &str) -> Option<u32> {
        self.shared
            .probes
            .lock()
            .ok()
            .and_then(|probes| probes.get(job_id).map(|probe| probe.silent_windows))
    }

    /// Reset the silence counter (progress was proven outside the probe loop).
    pub fn reset_silence(&self, job_id: &str) {
        if let Ok(mut probes) = self.shared.probes.lock() {
            if let Some(probe) = probes.get_mut(job_id) {
                probe.silent_windows = 0;
            }
        }
    }

    /// Drop the probe memory of a job that settled.
    pub fn forget(&self, job_id: &str) {
        if let Ok(mut probes) = self.shared.probes.lock() {
            probes.remove(job_id);
        }
    }

    /// Stop the thread and wait for the cycle it is in.
    pub fn stop(&self) {
        self.shared.stopping.store(true, Ordering::SeqCst);
        if let Ok(mut parked) = self.shared.park.lock() {
            *parked = true;
        }
        self.shared.parker.notify_all();
        let handle = match self.join.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }
}

impl Drop for ProbeLoop {
    fn drop(&mut self) {
        self.shared.stopping.store(true, Ordering::SeqCst);
        self.shared.parker.notify_all();
        let handle = match self.join.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }
}

fn probe_loop(session: Weak<Session>, shared: Arc<ProbeShared>) {
    while !shared.stopping.load(Ordering::SeqCst) {
        let Some(session) = session.upgrade() else {
            return;
        };
        if session.is_shutting_down() {
            return;
        }
        probe_cycle(&session, &shared);
        drop(session);
        if park(&shared) {
            return;
        }
    }
}

/// Park until the next window; returns true when the loop must stop.
///
/// The `park` flag is also the stop handshake: `stop` raises it under the same mutex it notifies, so a
/// stop that lands between the check and the wait is never lost and the join never waits a whole
/// interval out.
fn park(shared: &Arc<ProbeShared>) -> bool {
    use std::time::Instant;
    let mut parked = match shared.park.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };
    if *parked {
        *parked = false;
        return true;
    }
    let deadline = Instant::now() + Duration::from_millis(shared.interval_ms.max(1));
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        let (guard, _) = match shared.parker.wait_timeout(parked, remaining) {
            Ok(pair) => pair,
            Err(poisoned) => poisoned.into_inner(),
        };
        parked = guard;
        if *parked {
            *parked = false;
            break;
        }
    }
    shared.stopping.load(Ordering::SeqCst)
}

/// One pass over every live job.
fn probe_cycle(session: &Arc<Session>, shared: &Arc<ProbeShared>) {
    let runtimes = session.runtimes();
    let mut seen: Vec<String> = Vec::with_capacity(runtimes.len());
    for runtime in runtimes {
        let job_id = runtime.job_id.clone();
        seen.push(job_id.clone());
        let row = match session.registry().get_job(&job_id) {
            Ok(Some(row)) => row,
            Ok(None) => continue,
            Err(error) => {
                eprintln!("dsh-win-jobd: probe loop cannot read {job_id}: {error}");
                continue;
            }
        };
        if row.state.is_terminal() || matches!(row.state, JobState::Stopping | JobState::Uncertain)
        {
            forget(shared, &job_id);
            continue;
        }
        sample_job(session, shared, &runtime, &row);
    }
    if let Ok(mut probes) = shared.probes.lock() {
        probes.retain(|job_id, _| seen.iter().any(|seen| seen == job_id));
    }
}

fn forget(shared: &Arc<ProbeShared>, job_id: &str) {
    if let Ok(mut probes) = shared.probes.lock() {
        probes.remove(job_id);
    }
}

/// `wct_note` for a window taken before the job has lost a silent window.
const WCT_SKIPPED_NOTE: &str =
    "wct: skipped (the job had not lost a window before this one); the wait-chain walk only runs after a lost window";

/// Wait-chain result for one probe window: `(cycle, wct_note)`.
///
/// Contract §3: the wait-chain walk only runs for a job that already lost a window (`silent` is
/// the quiet-window count carried into this window). [`win_probes::wct_tree_walk`] bounds the
/// thread count, serializes the WCT batch behind the process-wide gate and states why it did not
/// walk; `None` here means "not walked" or "walked without an answer", never a cycle.
fn wct_for_window(job: &JobObject, root_pid: u32, silent: u32) -> (Option<bool>, String) {
    if silent >= 1 {
        let walk = win_probes::wct_tree_walk(job, root_pid);
        (walk.cycle, walk.note)
    } else {
        (None, WCT_SKIPPED_NOTE.to_string())
    }
}

/// Sample one job, persist the health record and apply the window decision.
fn sample_job(
    session: &Arc<Session>,
    shared: &Arc<ProbeShared>,
    runtime: &Arc<crate::session::JobRuntime>,
    row: &crate::registry::JobRow,
) {
    let job_id = runtime.job_id.clone();
    let now = unix_ms_now();
    let log_path = std::path::PathBuf::from(&row.log_path);
    let mut sample = session
        .backend()
        .sample(&runtime.job, runtime.root_pid, now);
    let stdout_bytes = std::fs::metadata(&log_path)
        .map(|metadata| metadata.len())
        .unwrap_or(0);

    // Phase 1: deltas against the previous window, then release the lock before touching the
    // registry, so a request thread answering a prompt is never blocked behind a probe write.
    let (
        cpu_delta_ms,
        read_delta,
        write_delta,
        stdout_delta,
        new_port,
        livelock,
        novelty,
        silent,
        quiet_renewals,
        escalation_emitted,
    ) = {
        let mut probes = match shared.probes.lock() {
            Ok(probes) => probes,
            Err(poisoned) => poisoned.into_inner(),
        };
        let probe = probes.entry(job_id.clone()).or_insert_with(JobProbe::new);
        // Counters start at zero for a fresh job (the tree did not exist before the first window),
        // so the very first window already reports the work the child did while it was starting.
        let cpu_delta_ms = sample
            .cpu_time_100ns
            .saturating_sub(probe.prev_cpu_time_100ns)
            / 10_000;
        let read_delta = sample.io.read_bytes.saturating_sub(probe.prev_read_bytes);
        let write_delta = sample.io.write_bytes.saturating_sub(probe.prev_write_bytes);
        let stdout_delta = stdout_bytes.saturating_sub(probe.prev_stdout_bytes);
        let new_port = sample
            .listening_ports
            .iter()
            .any(|port| !probe.ports.contains(port));
        // Novelty: fold the new tail in, bounded per window.
        if stdout_bytes < probe.novelty_offset {
            probe.novelty.clear();
            probe.novelty_offset = 0;
        }
        if let Some((text, read)) = read_log_slice(&log_path, probe.novelty_offset, NOVELTY_WINDOW_BYTES)
        {
            probe.novelty.push_text(&text);
            probe.novelty_offset = probe.novelty_offset.saturating_add(read);
        }
        let novelty = probe.novelty.novelty();
        let livelock = watchdog::is_livelock(novelty, probe.novelty.window_lines());
        probe.prev_cpu_time_100ns = sample.cpu_time_100ns;
        probe.prev_read_bytes = sample.io.read_bytes;
        probe.prev_write_bytes = sample.io.write_bytes;
        probe.prev_stdout_bytes = stdout_bytes;
        probe.ports = sample.listening_ports.clone();
        (
            cpu_delta_ms,
            read_delta,
            write_delta,
            stdout_delta,
            new_port,
            livelock,
            novelty,
            probe.silent_windows,
            probe.quiet_renewals,
            probe.escalation_emitted,
        )
    };

    let io_delta = read_delta.saturating_add(write_delta);
    // Contract §3: the wait-chain walk only runs for a job that already lost a window (`silent` is
    // the count carried into this one). The walk is a bounded, serialized Toolhelp -> WCT pass over
    // the job tree's live threads; its verdict lands in `HealthSample.wct_cycle` and its
    // explanation in the health record's `wct_note`. `wct_is_cycle` stays gated by `silent >= 1`,
    // so a backend-supplied cycle cannot escalate earlier either.
    let (wct_cycle, wct_note) = wct_for_window(&runtime.job, runtime.root_pid, silent);
    sample.wct_cycle = wct_cycle;
    let wct_is_cycle = silent >= 1 && sample.wct_cycle.unwrap_or(false);
    let mut signals = ProgressSignals {
        cpu_delta_ms,
        io_bytes_delta: io_delta,
        new_port,
        stdout_delta_bytes: stdout_delta,
        drain3_livelock: livelock,
        wct_is_cycle,
        console_echo_disabled: sample.echo_input_disabled.unwrap_or(false),
        silent_windows: silent,
        alive: sample.active_processes > 0,
        quiet_renewals,
        lease_expires_at_ms: row.lease_expires_at_ms,
        now_ms: now,
    };
    if signals.made_progress() {
        signals.silent_windows = 0;
    } else if signals.is_quiet() {
        signals.silent_windows = silent.saturating_add(1);
    }
    let tail = watchdog::tail_excerpt(&log_path);
    let prompt = watchdog::detect_prompt(&tail);
    let health = serde_json::json!({
        "sampled_at_ms": now,
        "cpu_delta_ms": signals.cpu_delta_ms,
        "io_read_bytes_delta": read_delta,
        "io_write_bytes_delta": write_delta,
        "handle_count": sample.root_handle_count,
        "listening_ports": sample.listening_ports,
        "stdout_delta_bytes": signals.stdout_delta_bytes,
        "console_echo_disabled": signals.console_echo_disabled,
        "drain3_livelock": signals.drain3_livelock,
        "wct_is_cycle": signals.wct_is_cycle,
        "silent_windows": signals.silent_windows,
        "active_processes": sample.active_processes,
        "drain3_novelty": novelty,
        "log_bytes": stdout_bytes,
        "wct_note": wct_note,
    });
    let decision = watchdog::decide(&signals, prompt.as_deref());
    // An explicit `input_required` row is only cleared by progress or by an answer, never by a
    // liveness heartbeat: the heartbeat keeps a silent job owned, it does not overrule a verdict.
    let decision = if decision == Decision::Heartbeat && row.state == JobState::InputRequired {
        Decision::Quiet
    } else {
        decision
    };
    match &decision {
        Decision::AutoRenew => set_counters(shared, &job_id, 0, 0, false),
        Decision::Heartbeat => {
            set_counters(shared, &job_id, signals.silent_windows, quiet_renewals + 1, false)
        }
        Decision::Escalate(_) => set_counters(
            shared,
            &job_id,
            signals.silent_windows,
            quiet_renewals,
            escalation_emitted,
        ),
        // A row that is not in `suspected_stall` has no stall to account for, so the marker of the
        // previous epoch is dropped; a row that is still stalled keeps whatever it already has.
        Decision::Quiet | Decision::InputRequired(_) => set_counters(
            shared,
            &job_id,
            signals.silent_windows,
            quiet_renewals,
            row.state == JobState::SuspectedStall && escalation_emitted,
        ),
    }

    match decision {
        Decision::Quiet => {
            let json = health.to_string();
            if let Err(error) = session.registry().record_health(&job_id, &json, now) {
                eprintln!("dsh-win-jobd: probe health write failed for {job_id}: {error}");
            }
        }
        Decision::AutoRenew => {
            let deadline = now.saturating_add(shared.lease_ms as i64);
            let state = if row.state == JobState::Spawning {
                row.state
            } else {
                JobState::Working
            };
            let payload = serde_json::json!({
                "state": state.as_str(),
                "previous_state": row.state.as_str(),
                "lease_expires_at_ms": deadline,
                "cpu_delta_ms": signals.cpu_delta_ms,
                "io_bytes_delta": io_delta,
                "stdout_delta_bytes": signals.stdout_delta_bytes,
                "new_port": new_port,
                "silent_windows_reset": true,
            })
            .to_string();
            apply(
                session,
                VerdictTransition {
                    job_id: job_id.clone(),
                    expected_fencing_token: row.fencing_token,
                    state,
                    bump_fencing_token: true,
                    lease_expires_at_ms: Some(deadline),
                    input_prompt_excerpt: None,
                    clear_input_prompt_excerpt: true,
                    health_json: Some(health.to_string()),
                    settle: false,
                    failure_class: None,
                    incident_receipt_path: None,
                    event_kind: "auto_renewed".to_string(),
                    event_payload_json: payload,
                    now_ms: now,
                    allow_terminal: false,
                },
            );
        }
        Decision::Heartbeat => {
            // A live tree that produced nothing keeps its lease for a bounded number of windows.
            // The silence counter is deliberately not reset: this is liveness, not progress, and
            // the escalation clock has to keep running (contract §3).
            let deadline = now.saturating_add(shared.lease_ms as i64);
            let state = if row.state == JobState::Spawning {
                row.state
            } else {
                JobState::Working
            };
            let payload = serde_json::json!({
                "state": state.as_str(),
                "previous_state": row.state.as_str(),
                "lease_expires_at_ms": deadline,
                "reason": "liveness_heartbeat",
                "silent_windows": signals.silent_windows,
                "quiet_renewals": quiet_renewals + 1,
                "limit": watchdog::SILENT_RENEW_LIMIT,
            })
            .to_string();
            apply(
                session,
                VerdictTransition {
                    job_id: job_id.clone(),
                    expected_fencing_token: row.fencing_token,
                    state,
                    bump_fencing_token: true,
                    lease_expires_at_ms: Some(deadline),
                    input_prompt_excerpt: None,
                    clear_input_prompt_excerpt: true,
                    health_json: Some(health.to_string()),
                    settle: false,
                    failure_class: None,
                    incident_receipt_path: None,
                    event_kind: "auto_renewed".to_string(),
                    event_payload_json: payload,
                    now_ms: now,
                    allow_terminal: false,
                },
            );
        }
        Decision::InputRequired(excerpt) => {
            if row.state == JobState::InputRequired {
                let json = health.to_string();
                let _ = session.registry().record_health(&job_id, &json, now);
                return;
            }
            let payload = serde_json::json!(InputRequiredEvent {
                job_id: job_id.clone(),
                fencing_token: row.fencing_token,
                prompt_excerpt: excerpt.clone(),
                reason: if signals.console_echo_disabled {
                    "console echo disabled".to_string()
                } else {
                    "interactive prompt while the tree is idle".to_string()
                },
            })
            .to_string();
            apply(
                session,
                VerdictTransition {
                    job_id: job_id.clone(),
                    expected_fencing_token: row.fencing_token,
                    state: JobState::InputRequired,
                    bump_fencing_token: false,
                    lease_expires_at_ms: None,
                    input_prompt_excerpt: Some(excerpt),
                    clear_input_prompt_excerpt: false,
                    health_json: Some(health.to_string()),
                    settle: false,
                    failure_class: None,
                    incident_receipt_path: None,
                    event_kind: EVENT_INPUT_REQUIRED.to_string(),
                    event_payload_json: payload,
                    now_ms: now,
                    allow_terminal: false,
                },
            );
        }
        Decision::Escalate(reason) => {
            if row.state == JobState::SuspectedStall {
                // The lease watchdog (or an earlier probe window) already performed the state
                // transition. Contract §2.4 still owes exactly one evidence event for that
                // transition, so it is written here when this stall has none yet.
                if !escalation_emitted {
                    let payload = serde_json::json!(WatchdogEscalationEvent {
                        job_id: job_id.clone(),
                        fencing_token: row.fencing_token,
                        reason: reason.clone(),
                        health: health.clone(),
                        tail_excerpt: watchdog::tail_excerpt(&log_path),
                    })
                    .to_string();
                    if let Err(error) = session.registry().record_event(
                        &job_id,
                        EVENT_WATCHDOG_ESCALATION,
                        &payload,
                        now,
                    ) {
                        eprintln!("dsh-win-jobd: escalation event failed for {job_id}: {error}");
                    } else {
                        set_counters(shared, &job_id, signals.silent_windows, quiet_renewals, true);
                    }
                }
                let _ = session.registry().record_health(&job_id, &health.to_string(), now);
                return;
            }
            let payload = serde_json::json!(WatchdogEscalationEvent {
                job_id: job_id.clone(),
                fencing_token: row.fencing_token,
                reason,
                health: health.clone(),
                tail_excerpt: tail,
            })
            .to_string();
            let landed = apply(
                session,
                VerdictTransition {
                    job_id: job_id.clone(),
                    expected_fencing_token: row.fencing_token,
                    state: JobState::SuspectedStall,
                    bump_fencing_token: false,
                    lease_expires_at_ms: None,
                    input_prompt_excerpt: None,
                    clear_input_prompt_excerpt: false,
                    health_json: Some(health.to_string()),
                    settle: false,
                    failure_class: None,
                    incident_receipt_path: None,
                    event_kind: EVENT_WATCHDOG_ESCALATION.to_string(),
                    event_payload_json: payload,
                    now_ms: now,
                    allow_terminal: false,
                },
            );
            if landed {
                set_counters(shared, &job_id, signals.silent_windows, quiet_renewals, true);
            }
        }
    }
}

/// Apply one probe decision; a stale token means a verdict or a stop owns the row now.
///
/// Returns true when the transition landed, so callers can mark exactly-once work (the escalation
/// event) only after the registry really took it.
fn apply(session: &Arc<Session>, transition: VerdictTransition) -> bool {
    match session.registry().apply_verdict(transition) {
        Ok(_) => true,
        Err(RegistryError::StaleFencingToken) | Err(RegistryError::InvalidState(_)) => false,
        Err(error) => {
            eprintln!("dsh-win-jobd: probe transition failed: {error}");
            false
        }
    }
}

/// Write back the probe counters of one window.
///
/// `silent_windows` is the contract's quiet-window counter, `quiet_renewals` the bounded liveness
/// budget of the current silence epoch, and `escalation_emitted` the exactly-once marker for the
/// `watchdog_escalation` event of the current stall.
fn set_counters(
    shared: &Arc<ProbeShared>,
    job_id: &str,
    silent_windows: u32,
    quiet_renewals: u32,
    escalation_emitted: bool,
) {
    if let Ok(mut probes) = shared.probes.lock() {
        if let Some(probe) = probes.get_mut(job_id) {
            probe.silent_windows = silent_windows;
            probe.quiet_renewals = quiet_renewals;
            probe.escalation_emitted = escalation_emitted;
        }
    }
}

/// Read up to `limit` bytes at `offset`; returns the lossy text and the byte count consumed.
fn read_log_slice(path: &std::path::Path, offset: u64, limit: u64) -> Option<(String, u64)> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path).ok()?;
    let length = file.metadata().ok()?.len();
    if offset >= length {
        return None;
    }
    file.seek(SeekFrom::Start(offset)).ok()?;
    let mut buffer = Vec::new();
    file.take(limit).read_to_end(&mut buffer).ok()?;
    let read = buffer.len() as u64;
    Some((String::from_utf8_lossy(&buffer).to_string(), read))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};
    use win_ffi::job::JobLimits;
    use win_ffi::process::{self, SpawnOptions};
    use win_ffi::sys;

    #[test]
    fn wct_walk_is_skipped_before_a_window_is_lost() {
        let job = JobObject::anonymous().expect("job");
        let (cycle, note) = wct_for_window(&job, 0, 0);
        assert_eq!(cycle, None);
        assert_eq!(note, WCT_SKIPPED_NOTE);
        assert!(note.starts_with("wct:"), "{note}");
        assert!(note.contains("skipped"), "{note}");
        assert!(!note.contains("no thread id"), "{note}");
    }

    #[test]
    fn an_empty_job_walks_to_no_threads_after_a_lost_window() {
        let job = JobObject::anonymous().expect("job");
        let (cycle, note) = wct_for_window(&job, 0, 1);
        assert_eq!(cycle, None);
        assert!(note.starts_with("wct:"), "{note}");
        assert!(note.contains("no live processes"), "{note}");
        assert!(!note.contains("no thread id"), "{note}");
    }

    #[test]
    fn a_lost_window_walks_a_live_child_and_reports_no_cycle() {
        let job = JobObject::anonymous().expect("job");
        job.apply_limits(&JobLimits::kill_on_close()).expect("limits");
        let mut options = SpawnOptions::new("cmd /c ping -n 8 127.0.0.1 >nul");
        options.creation_flags = sys::CREATE_NO_WINDOW | sys::CREATE_SUSPENDED;
        let child = process::spawn(&options).expect("spawn ping shell");
        job.assign(child.process_handle()).expect("assign");
        child.resume().expect("resume");

        let (cycle, note) = wct_for_window(&job, child.pid, 0);
        assert_eq!(cycle, None, "silent=0 must not walk: {note}");
        assert!(note.contains("skipped"), "{note}");

        let deadline = Instant::now() + Duration::from_secs(3);
        let mut outcome = wct_for_window(&job, child.pid, 1);
        while outcome.0.is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
            outcome = wct_for_window(&job, child.pid, 1);
        }
        let (cycle, note) = outcome;
        assert_eq!(cycle, Some(false), "note: {note}");
        assert!(note.starts_with("wct: walked"), "note: {note}");
        assert!(note.contains("no cycle"), "note: {note}");
        assert!(note.contains("thread(s)"), "note: {note}");
        assert!(!note.contains("no thread id"), "note: {note}");
        eprintln!("measured: {note}");

        // Dropping the child handles then the job runs KILL_ON_JOB_CLOSE over the tree.
        drop(child);
        drop(job);
    }
}
