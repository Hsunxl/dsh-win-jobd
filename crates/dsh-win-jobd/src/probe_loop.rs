//! Probe loop (contract §3 + wave 4 §§4-7): one dedicated thread, one window per live job per
//! interval.
//!
//! Each window samples the tree through [`crate::backend::Backend::sample`] (CPU and I/O
//! deltas, handle count, listening ports, console echo), folds new log bytes into the template
//! novelty tracker, checks the job's optional progress contract, persists `health_json`, and
//! applies exactly one decision from [`watchdog::decide`]:
//!
//! - output progress only (new log bytes, a new listening port, a new live pid in the job tree,
//!   or a satisfied progress contract) renews the lease, bumps the token and resets counters;
//!   CPU and I/O are resource activity only;
//! - startup grace renews the lease quietly (`auto_renewed`, reason `startup_grace`) and then,
//!   on the first window past the deadline without output progress, emits exactly one
//!   `startup_no_progress` and stops renewing until progress returns;
//! - busy-no-output past [`watchdog::BUSY_NO_OUTPUT_LIMIT`] escalates `suspected_spin` with a
//!   progress contract, or emits one `no_output_hint` per busy epoch and liveness-renews
//!   (`auto_renewed`, reason `liveness_busy_no_output`) without a contract;
//! - input required: echo disabled, or an interactive prompt at the end of a silent window;
//! - escalate: two silent windows past the lease, a Drain3 livelock, a wait-chain cycle or a
//!   suspected spin. Escalation only marks `suspected_stall` and emits an event: silence never
//!   kills (R8);
//! - quiet heartbeat: a bounded liveness renewal for a silent live tree;
//! - quiet: nothing but the health record moves.
//!
//! The wait-chain walk runs on a background worker: only output-quiet jobs are walked, each walk
//! rotates through the next bounded batch of live threads from a per-job cursor via
//! [`crate::backend::Backend::walk_wct`], and a completed result lands in the health record and
//! (while the job is still output-quiet) the `wct_is_cycle` escalation path without blocking the
//! probe window.
//!
//! The thread holds a `Weak<Session>` so an abandoned session is never kept alive by its own probe
//! loop, and it parks on a condvar instead of sleeping so shutdown is immediate even with a long
//! `--probe-interval-ms`.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread::JoinHandle;
use std::time::Duration;

use jobd_proto::{
    InputRequiredEvent, JobState, NoOutputHintEvent, StartupNoProgressEvent,
    WatchdogEscalationEvent, EVENT_INPUT_REQUIRED, EVENT_NO_OUTPUT_HINT, EVENT_STARTUP_NO_PROGRESS,
    EVENT_WATCHDOG_ESCALATION,
};
use win_probes::{FileStamp, NoveltyTracker};

use crate::backend::{Backend, WctWalk};
use crate::registry::{JobRow, RegistryError, VerdictTransition};
use crate::session::{JobRuntime, Session};
use crate::unix_ms_now;
use crate::watchdog::{self, Decision, ProgressSignals};

/// New log bytes folded into the novelty window per probe cycle.
const NOVELTY_WINDOW_BYTES: u64 = 64 * 1024;

/// Largest slice of newly appended log bytes matched against declared `log_patterns` per window.
const CONTRACT_MATCH_WINDOW_BYTES: u64 = 1024 * 1024;

/// `wct_note` while no wait-chain walk has completed for a job yet.
const WCT_SKIPPED_NOTE: &str =
    "wct: skipped (no output-quiet window yet); the wait-chain walk only runs after an output-quiet window";

/// Per-job probe memory: previous window, counters, contract snapshots and latest WCT result.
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
    /// Consecutive windows with no output progress and no resource activity.
    silent_windows: u32,
    /// Consecutive windows with resource activity and no output progress.
    busy_no_output_windows: u32,
    /// Sliding-window template novelty over the log tail.
    novelty: NoveltyTracker,
    /// Log offset already folded into `novelty`.
    novelty_offset: u64,
    /// Liveness heartbeats spent in the current silence epoch.
    quiet_renewals: u32,
    /// True once a `watchdog_escalation` event was written for the current stall epoch.
    escalation_emitted: bool,
    /// True once any window of this job produced output progress.
    output_progress_seen: bool,
    /// True once `startup_no_progress` was emitted for this job.
    startup_no_progress_emitted: bool,
    /// True once `no_output_hint` was emitted in the current busy epoch.
    no_output_hint_emitted: bool,
    /// Live job pids of the previous non-empty snapshot (`None` = baseline not taken yet).
    prev_pids: Option<Vec<u32>>,
    /// Previous `(exists, len, mtime)` snapshot of each declared contract file.
    contract_files: HashMap<String, FileStamp>,
    /// Latest completed wait-chain note (persisted as health `wct_note`).
    wct_note: String,
    /// Threads scanned by the latest completed walk.
    wct_scanned_threads: usize,
    /// Live threads seen by the latest completed walk.
    wct_total_threads: usize,
    /// Per-job rotation cursor for the next walk.
    wct_cursor: usize,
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
            busy_no_output_windows: 0,
            novelty: win_probes::novelty_tracker(),
            novelty_offset: 0,
            quiet_renewals: 0,
            escalation_emitted: false,
            output_progress_seen: false,
            startup_no_progress_emitted: false,
            no_output_hint_emitted: false,
            prev_pids: None,
            contract_files: HashMap::new(),
            wct_note: WCT_SKIPPED_NOTE.to_string(),
            wct_scanned_threads: 0,
            wct_total_threads: 0,
            wct_cursor: 0,
        }
    }
}

/// One completed wait-chain walk handed back by the background worker.
#[derive(Debug, Clone, PartialEq, Eq)]
struct WctCompletion {
    cycle: Option<bool>,
    scanned: usize,
    total: usize,
    cursor: usize,
    #[allow(dead_code)]
    batch: usize,
    note: String,
}

/// One walk request queued for the background worker.
struct WctRequest {
    job_id: String,
    runtime: Arc<JobRuntime>,
    cursor: usize,
}

/// Wait-chain worker state: at most one walk in flight per job and one landed result per job.
#[derive(Default)]
struct WctState {
    in_flight: HashSet<String>,
    completed: HashMap<String, WctCompletion>,
}

/// State shared between the probe thread, its WCT worker and its callers.
struct ProbeShared {
    probes: Mutex<HashMap<String, JobProbe>>,
    stopping: AtomicBool,
    park: Mutex<bool>,
    parker: Condvar,
    interval_ms: u64,
    lease_ms: u64,
    /// The backend seam every walk goes through (production: `WindowsBackend`).
    backend: Arc<dyn Backend>,
    wct: Mutex<WctState>,
    wct_tx: Mutex<Option<Sender<WctRequest>>>,
    wct_join: Mutex<Option<JoinHandle<()>>>,
}

/// The probe thread of one session.
pub struct ProbeLoop {
    shared: Arc<ProbeShared>,
    join: Mutex<Option<JoinHandle<()>>>,
}

impl ProbeLoop {
    /// Start the probe thread and its background wait-chain worker for `session`.
    pub fn start(session: &Arc<Session>) -> Arc<Self> {
        let timing = session.timing();
        let shared = Arc::new(ProbeShared {
            probes: Mutex::new(HashMap::new()),
            stopping: AtomicBool::new(false),
            park: Mutex::new(false),
            parker: Condvar::new(),
            interval_ms: timing.probe_interval_ms,
            lease_ms: timing.lease_ms,
            backend: Arc::clone(session.backend()),
            wct: Mutex::new(WctState::default()),
            wct_tx: Mutex::new(None),
            wct_join: Mutex::new(None),
        });
        let (tx, rx) = mpsc::channel::<WctRequest>();
        let worker_shared = Arc::clone(&shared);
        let worker = std::thread::Builder::new()
            .name("dsh-wct-worker".to_string())
            .spawn(move || wct_worker_loop(rx, worker_shared));
        match worker {
            Ok(handle) => {
                if let Ok(mut slot) = shared.wct_tx.lock() {
                    *slot = Some(tx);
                }
                if let Ok(mut slot) = shared.wct_join.lock() {
                    *slot = Some(handle);
                }
            }
            Err(error) => {
                eprintln!("dsh-win-jobd: WCT worker did not start: {error}");
            }
        }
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

    /// Consecutive busy-no-output windows observed for a job, when the loop tracks it.
    pub fn busy_no_output_windows(&self, job_id: &str) -> Option<u32> {
        self.shared.probes.lock().ok().and_then(|probes| {
            probes
                .get(job_id)
                .map(|probe| probe.busy_no_output_windows)
        })
    }

    /// True once the job produced output progress in any window.
    pub fn output_progress_seen(&self, job_id: &str) -> Option<bool> {
        self.shared.probes.lock().ok().and_then(|probes| {
            probes.get(job_id).map(|probe| probe.output_progress_seen)
        })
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
        if let Ok(mut wct) = self.shared.wct.lock() {
            wct.completed.remove(job_id);
        }
    }

    /// Stop the probe thread, then the wait-chain worker, and wait for the work in flight.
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
        stop_wct_worker(&self.shared);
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
        stop_wct_worker(&self.shared);
    }
}

/// Close the walk request channel and join the background worker (bounded by one WCT batch).
fn stop_wct_worker(shared: &Arc<ProbeShared>) {
    if let Ok(mut tx) = shared.wct_tx.lock() {
        tx.take();
    }
    let handle = match shared.wct_join.lock() {
        Ok(mut guard) => guard.take(),
        Err(poisoned) => poisoned.into_inner().take(),
    };
    if let Some(handle) = handle {
        let _ = handle.join();
    }
}

/// Background wait-chain worker: never blocks the probe window on `GetThreadWaitChain`.
fn wct_worker_loop(rx: Receiver<WctRequest>, shared: Arc<ProbeShared>) {
    while let Ok(request) = rx.recv() {
        let walk = shared.backend.walk_wct(
            &request.runtime.job,
            request.runtime.root_pid,
            request.cursor,
        );
        let completion = wct_completion(walk);
        if let Ok(mut state) = shared.wct.lock() {
            state.in_flight.remove(&request.job_id);
            state.completed.insert(request.job_id, completion);
        }
    }
}

/// Reduce one backend walk result to the fields the probe window consumes.
fn wct_completion(walk: WctWalk) -> WctCompletion {
    WctCompletion {
        cycle: walk.cycle,
        scanned: walk.threads_walked,
        total: walk.threads_seen,
        cursor: walk.cursor,
        batch: walk.batch,
        note: walk.note,
    }
}

/// Queue one walk for `runtime` unless a walk for the same job is already in flight.
fn request_wct_walk(shared: &Arc<ProbeShared>, runtime: &Arc<JobRuntime>, cursor: usize) {
    let Some(tx) = shared.wct_tx.lock().ok().and_then(|guard| guard.clone()) else {
        return;
    };
    let job_id = runtime.job_id.clone();
    let request = match shared.wct.lock() {
        Ok(mut state) => {
            if state.in_flight.contains(&job_id) {
                return;
            }
            state.in_flight.insert(job_id.clone());
            WctRequest {
                job_id: job_id.clone(),
                runtime: Arc::clone(runtime),
                cursor,
            }
        }
        Err(_) => return,
    };
    if tx.send(request).is_err() {
        if let Ok(mut state) = shared.wct.lock() {
            state.in_flight.remove(&job_id);
            state.completed.remove(&job_id);
        }
    }
}

/// Take the completed walk result of one job, if any landed since the previous window.
fn take_wct_completion(shared: &Arc<ProbeShared>, job_id: &str) -> Option<WctCompletion> {
    shared
        .wct
        .lock()
        .ok()
        .and_then(|mut state| state.completed.remove(job_id))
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
    if let Ok(mut wct) = shared.wct.lock() {
        wct.completed
            .retain(|job_id, _| seen.iter().any(|seen| seen == job_id));
    }
}

fn forget(shared: &Arc<ProbeShared>, job_id: &str) {
    if let Ok(mut probes) = shared.probes.lock() {
        probes.remove(job_id);
    }
    if let Ok(mut wct) = shared.wct.lock() {
        wct.completed.remove(job_id);
    }
}

/// One window reduced to the values the decision and health record need.
struct Window {
    cpu_delta_ms: u64,
    read_delta: u64,
    write_delta: u64,
    stdout_bytes: u64,
    stdout_delta: u64,
    new_port: bool,
    livelock: bool,
    novelty: f64,
    process_tree_advanced: bool,
    contract_satisfied: bool,
    output_progress: bool,
    resource_activity: bool,
    grace_active: bool,
    grace_expires_at_ms: i64,
    elapsed_ms: u64,
    silent_windows: u32,
    busy_no_output_windows: u32,
    quiet_renewals: u32,
    escalation_emitted: bool,
    output_progress_seen: bool,
    startup_no_progress_emitted: bool,
    no_output_hint_emitted: bool,
    wct_cycle: bool,
    wct_note: String,
    wct_scanned_threads: usize,
    wct_total_threads: usize,
    wct_cursor: usize,
    live_pids: Vec<u32>,
}

/// Sample one job, persist the health record and apply the window decision.
fn sample_job(
    session: &Arc<Session>,
    shared: &Arc<ProbeShared>,
    runtime: &Arc<JobRuntime>,
    row: &JobRow,
) {
    let job_id = runtime.job_id.clone();
    let now = unix_ms_now();
    let log_path = Path::new(&row.log_path);
    let timing = session.timing();
    let sample = session
        .backend()
        .sample(&runtime.job, runtime.root_pid, now);
    let stdout_bytes = std::fs::metadata(log_path)
        .map(|metadata| metadata.len())
        .unwrap_or(0);
    let completion = take_wct_completion(shared, &job_id);
    let contract = row.progress_contract.clone();
    let has_progress_contract = contract
        .as_ref()
        .map(|contract| !contract.files.is_empty() || !contract.log_patterns.is_empty())
        .unwrap_or(false);

    // Phase 1: deltas against the previous window, then release the lock before touching the
    // registry, so a request thread answering a prompt is never blocked behind a probe write.
    let window = {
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
        if let Some((text, read)) = read_log_slice(log_path, probe.novelty_offset, NOVELTY_WINDOW_BYTES)
        {
            probe.novelty.push_text(&text);
            probe.novelty_offset = probe.novelty_offset.saturating_add(read);
        }
        let novelty = probe.novelty.novelty();
        let livelock = watchdog::is_livelock(novelty, probe.novelty.window_lines());

        // Process tree advanced: the live job pid set gained a pid compared with the previous
        // window. The first non-empty snapshot is the baseline, so the root pid that was just
        // spawned never ends the startup grace by itself.
        let mut live_pids = runtime.job.process_ids().unwrap_or_default();
        live_pids.sort_unstable();
        live_pids.dedup();
        let process_tree_advanced = match &probe.prev_pids {
            Some(previous) => live_pids.iter().any(|pid| !previous.contains(pid)),
            None => false,
        };
        if probe.prev_pids.is_some() || !live_pids.is_empty() {
            probe.prev_pids = Some(live_pids.clone());
        }

        // Progress contract: only declared files are stat-ed and only declared literals are matched
        // against bytes appended in this window. The first observation of a file is a baseline,
        // never progress by itself.
        let mut contract_satisfied = false;
        if let Some(contract) = contract.as_ref() {
            for path in &contract.files {
                let stamp = win_probes::read_file_stamp(path);
                if let Some(previous) = probe.contract_files.get(path) {
                    if *previous != stamp {
                        contract_satisfied = true;
                    }
                }
                probe.contract_files.insert(path.clone(), stamp);
            }
            probe
                .contract_files
                .retain(|path, _| contract.files.iter().any(|declared| declared == path));
            if !contract.log_patterns.is_empty() && stdout_delta > 0 {
                let start = if stdout_bytes >= probe.prev_stdout_bytes {
                    probe.prev_stdout_bytes
                } else {
                    0
                };
                let available = stdout_bytes.saturating_sub(start);
                let limit = available.min(CONTRACT_MATCH_WINDOW_BYTES);
                if let Some(bytes) = read_log_bytes(log_path, start, limit) {
                    if contract.log_patterns.iter().any(|pattern| {
                        !pattern.is_empty() && bytes_contain(&bytes, pattern.as_bytes())
                    }) {
                        contract_satisfied = true;
                    }
                }
            }
        } else {
            probe.contract_files.clear();
        }

        let output_progress = stdout_delta > 0
            || new_port
            || process_tree_advanced
            || contract_satisfied;
        let resource_activity = cpu_delta_ms > 0 || read_delta.saturating_add(write_delta) > 0;
        let elapsed_ms = now.saturating_sub(row.created_at_ms).max(0) as u64;
        let grace_expires_at_ms = row
            .created_at_ms
            .saturating_add(row.startup_grace_ms.min(i64::MAX as u64) as i64);
        let grace_active = row.startup_grace_ms > 0
            && !probe.output_progress_seen
            && !output_progress
            && elapsed_ms < row.startup_grace_ms;

        // Counters: reset together on output progress; while the grace is active they do not
        // advance (observe only); otherwise only the matching counter advances.
        let (silent_windows, busy_no_output_windows) = if output_progress {
            (0, 0)
        } else if grace_active {
            (probe.silent_windows, probe.busy_no_output_windows)
        } else if resource_activity {
            (
                probe.silent_windows,
                probe.busy_no_output_windows.saturating_add(1),
            )
        } else {
            (probe.silent_windows.saturating_add(1), probe.busy_no_output_windows)
        };

        // Latest completed walk: it lands in the health record of this window; its cycle only
        // escalates when this window has no output progress (the job is still output-quiet).
        if let Some(completion) = &completion {
            probe.wct_note = completion.note.clone();
            probe.wct_scanned_threads = completion.scanned;
            probe.wct_total_threads = completion.total;
            probe.wct_cursor = completion.cursor;
        }
        let wct_cycle = completion
            .as_ref()
            .map(|done| done.cycle == Some(true) && !output_progress)
            .unwrap_or(false);

        probe.prev_cpu_time_100ns = sample.cpu_time_100ns;
        probe.prev_read_bytes = sample.io.read_bytes;
        probe.prev_write_bytes = sample.io.write_bytes;
        probe.prev_stdout_bytes = stdout_bytes;
        probe.ports = sample.listening_ports.clone();

        Window {
            cpu_delta_ms,
            read_delta,
            write_delta,
            stdout_bytes,
            stdout_delta,
            new_port,
            livelock,
            novelty,
            process_tree_advanced,
            contract_satisfied,
            output_progress,
            resource_activity,
            grace_active,
            grace_expires_at_ms,
            elapsed_ms,
            silent_windows,
            busy_no_output_windows,
            quiet_renewals: probe.quiet_renewals,
            escalation_emitted: probe.escalation_emitted,
            output_progress_seen: probe.output_progress_seen,
            startup_no_progress_emitted: probe.startup_no_progress_emitted,
            no_output_hint_emitted: probe.no_output_hint_emitted,
            wct_cycle,
            wct_note: probe.wct_note.clone(),
            wct_scanned_threads: probe.wct_scanned_threads,
            wct_total_threads: probe.wct_total_threads,
            wct_cursor: probe.wct_cursor,
            live_pids,
        }
    };

    let io_delta = window.read_delta.saturating_add(window.write_delta);
    let signals = ProgressSignals {
        cpu_delta_ms: window.cpu_delta_ms,
        io_bytes_delta: io_delta,
        new_port: window.new_port,
        stdout_delta_bytes: window.stdout_delta,
        drain3_livelock: window.livelock,
        wct_is_cycle: window.wct_cycle,
        console_echo_disabled: sample.echo_input_disabled.unwrap_or(false),
        alive: sample.active_processes > 0,
        silent_windows: window.silent_windows,
        quiet_renewals: window.quiet_renewals,
        lease_expires_at_ms: row.lease_expires_at_ms,
        now_ms: now,
        process_tree_advanced: window.process_tree_advanced,
        contract_satisfied: window.contract_satisfied,
        has_progress_contract,
        busy_no_output_windows: window.busy_no_output_windows,
        startup_grace_ms: row.startup_grace_ms,
        elapsed_ms: window.elapsed_ms,
        output_progress_seen: window.output_progress_seen,
        startup_no_progress_emitted: window.startup_no_progress_emitted,
        no_output_hint_emitted: window.no_output_hint_emitted,
        escalation_emitted: window.escalation_emitted,
    };
    let tail = watchdog::tail_excerpt(log_path);
    let prompt = watchdog::detect_prompt(&tail);
    let mut health = serde_json::json!({
        "sampled_at_ms": now,
        "cpu_delta_ms": signals.cpu_delta_ms,
        "io_read_bytes_delta": window.read_delta,
        "io_write_bytes_delta": window.write_delta,
        "handle_count": sample.root_handle_count,
        "listening_ports": sample.listening_ports,
        "stdout_delta_bytes": signals.stdout_delta_bytes,
        "console_echo_disabled": signals.console_echo_disabled,
        "drain3_livelock": signals.drain3_livelock,
        "wct_is_cycle": signals.wct_is_cycle,
        "silent_windows": signals.silent_windows,
        "active_processes": sample.active_processes,
        "drain3_novelty": window.novelty,
        "log_bytes": window.stdout_bytes,
        "wct_note": window.wct_note,
        "wct_scanned_threads": window.wct_scanned_threads,
        "wct_total_threads": window.wct_total_threads,
        "wct_cursor": window.wct_cursor,
        "output_progress": window.output_progress,
        "resource_activity": window.resource_activity,
        "busy_no_output_windows": signals.busy_no_output_windows,
        "grace_active": window.grace_active,
        "grace_expires_at_ms": window.grace_expires_at_ms,
        "has_progress_contract": has_progress_contract,
        "contract_satisfied": window.contract_satisfied,
        "process_tree_advanced": window.process_tree_advanced,
        "new_port": window.new_port,
    });
    if timing.sample_memory {
        health["memory"] = win_probes::optional::memory_probe(&window.live_pids, now);
    }
    let decision = watchdog::decide(&signals, prompt.as_deref());
    // An explicit `input_required` row is only cleared by progress or by an answer, never by a
    // liveness heartbeat or a quiet grace renewal: they keep a silent job owned, they do not
    // overrule a verdict.
    let decision = if row.state == JobState::InputRequired
        && matches!(decision, Decision::Heartbeat | Decision::GraceRenew)
    {
        Decision::Quiet
    // A `suspected_stall` row this probe escalated (a `watchdog_escalation` landed for the stall
    // epoch) is only cleared by real output progress (`AutoRenew`) or an explicit
    // `renew_lease`/verdict, never by a liveness renewal: a heartbeat, grace renewal or
    // no-output hint/renewal must not overrule the stall verdict, transition the row back to
    // `working`, extend its lease or reset `escalation_emitted` (the Quiet branch preserves that
    // flag for a stalled row, and an actual renew_lease still sets a future deadline and restores
    // by design). A `suspected_stall` row that only expired its lease and never escalated keeps
    // its liveness renewals: busy-no-output hint/renew keep a busy job owned and the lease
    // watchdog restores it once the renewed deadline is in the future (gate G11 busy profile).
    } else if row.state == JobState::SuspectedStall
        && window.escalation_emitted
        && matches!(
            decision,
            Decision::Heartbeat
                | Decision::GraceRenew
                | Decision::NoOutputHint
                | Decision::BusyNoOutputRenew
        )
    {
        Decision::Quiet
    } else {
        decision
    };
    match decision {
        Decision::Quiet => {
            store_counters(
                shared,
                &job_id,
                &window,
                window.quiet_renewals,
                row.state == JobState::SuspectedStall && window.escalation_emitted,
                window.startup_no_progress_emitted,
                window.no_output_hint_emitted,
            );
            let json = health.to_string();
            if let Err(error) = session.registry().record_health(&job_id, &json, now) {
                eprintln!("dsh-win-jobd: probe health write failed for {job_id}: {error}");
            }
        }
        Decision::AutoRenew => {
            store_counters(shared, &job_id, &window, 0, false, false, false);
            if let Ok(mut probes) = shared.probes.lock() {
                if let Some(probe) = probes.get_mut(&job_id) {
                    probe.output_progress_seen = true;
                }
            }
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
                "new_port": window.new_port,
                "process_tree_advanced": window.process_tree_advanced,
                "contract_satisfied": window.contract_satisfied,
                "silent_windows_reset": true,
                "busy_no_output_windows_reset": true,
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
        Decision::GraceRenew => {
            store_counters(
                shared,
                &job_id,
                &window,
                window.quiet_renewals,
                row.state == JobState::SuspectedStall && window.escalation_emitted,
                window.startup_no_progress_emitted,
                window.no_output_hint_emitted,
            );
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
                "reason": "startup_grace",
                "startup_grace_ms": row.startup_grace_ms,
                "elapsed_ms": window.elapsed_ms,
                "silent_windows": window.silent_windows,
                "busy_no_output_windows": window.busy_no_output_windows,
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
        Decision::StartupNoProgress => {
            let payload = serde_json::json!(StartupNoProgressEvent {
                job_id: job_id.clone(),
                fencing_token: row.fencing_token,
                startup_grace_ms: row.startup_grace_ms,
                elapsed_ms: window.elapsed_ms,
                health: health.clone(),
                tail_excerpt: tail.clone(),
            })
            .to_string();
            let landed = apply(
                session,
                VerdictTransition {
                    job_id: job_id.clone(),
                    expected_fencing_token: row.fencing_token,
                    state: JobState::SuspectedStall,
                    bump_fencing_token: false,
                    // Deadline set to now so the lease watchdog does not restore the row to
                    // working while the job stays silent.
                    lease_expires_at_ms: Some(now),
                    input_prompt_excerpt: None,
                    clear_input_prompt_excerpt: false,
                    health_json: Some(health.to_string()),
                    settle: false,
                    failure_class: None,
                    incident_receipt_path: None,
                    event_kind: EVENT_STARTUP_NO_PROGRESS.to_string(),
                    event_payload_json: payload,
                    now_ms: now,
                    allow_terminal: false,
                },
            )
            .is_some();
            store_counters(
                shared,
                &job_id,
                &window,
                window.quiet_renewals,
                row.state == JobState::SuspectedStall && window.escalation_emitted,
                window.startup_no_progress_emitted || landed,
                window.no_output_hint_emitted,
            );
        }
        Decision::NoOutputHint | Decision::BusyNoOutputRenew => {
            let emit_hint = decision == Decision::NoOutputHint;
            let deadline = now.saturating_add(shared.lease_ms as i64);
            let payload = serde_json::json!({
                "state": row.state.as_str(),
                "previous_state": row.state.as_str(),
                "lease_expires_at_ms": deadline,
                "reason": "liveness_busy_no_output",
                "busy_no_output_windows": window.busy_no_output_windows,
                "threshold": watchdog::BUSY_NO_OUTPUT_LIMIT,
                "has_progress_contract": false,
                "state_changed": false,
            })
            .to_string();
            let renewed = apply(
                session,
                VerdictTransition {
                    job_id: job_id.clone(),
                    expected_fencing_token: row.fencing_token,
                    // No state transition: a busy job without a contract keeps its row state.
                    state: row.state,
                    bump_fencing_token: true,
                    lease_expires_at_ms: Some(deadline),
                    input_prompt_excerpt: None,
                    clear_input_prompt_excerpt: false,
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
            let hint_emitted = emit_hint && renewed.is_some();
            if let (true, Some(updated)) = (emit_hint, renewed.as_ref()) {
                let hint_payload = serde_json::json!(NoOutputHintEvent {
                    job_id: job_id.clone(),
                    fencing_token: updated.fencing_token,
                    busy_no_output_windows: window.busy_no_output_windows,
                    threshold: watchdog::BUSY_NO_OUTPUT_LIMIT,
                    health: health.clone(),
                    tail_excerpt: tail.clone(),
                })
                .to_string();
                if let Err(error) = session.registry().record_event(
                    &job_id,
                    EVENT_NO_OUTPUT_HINT,
                    &hint_payload,
                    now,
                ) {
                    eprintln!("dsh-win-jobd: no_output_hint event failed for {job_id}: {error}");
                }
            }
            store_counters(
                shared,
                &job_id,
                &window,
                window.quiet_renewals,
                row.state == JobState::SuspectedStall && window.escalation_emitted,
                window.startup_no_progress_emitted,
                window.no_output_hint_emitted || hint_emitted,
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
                "silent_windows": window.silent_windows,
                "quiet_renewals": window.quiet_renewals + 1,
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
            store_counters(
                shared,
                &job_id,
                &window,
                window.quiet_renewals + 1,
                false,
                window.startup_no_progress_emitted,
                window.no_output_hint_emitted,
            );
        }
        Decision::InputRequired(excerpt) => {
            store_counters(
                shared,
                &job_id,
                &window,
                window.quiet_renewals,
                row.state == JobState::SuspectedStall && window.escalation_emitted,
                window.startup_no_progress_emitted,
                window.no_output_hint_emitted,
            );
            if row.state == JobState::InputRequired {
                let json = health.to_string();
                let _ = session.registry().record_health(&job_id, &json, now);
            } else {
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
        }
        Decision::Escalate(reason) => {
            if row.state == JobState::SuspectedStall && window.escalation_emitted {
                store_counters(
                    shared,
                    &job_id,
                    &window,
                    window.quiet_renewals,
                    true,
                    window.startup_no_progress_emitted,
                    window.no_output_hint_emitted,
                );
                let _ = session.registry().record_health(&job_id, &health.to_string(), now);
            } else if row.state == JobState::SuspectedStall && reason != "suspected_spin" {
                // The lease watchdog (or an earlier probe window) already performed the state
                // transition. Contract §2.4 still owes exactly one evidence event for that
                // transition, so it is written here when this stall has none yet.
                let payload = serde_json::json!(WatchdogEscalationEvent {
                    job_id: job_id.clone(),
                    fencing_token: row.fencing_token,
                    reason: reason.clone(),
                    health: health.clone(),
                    tail_excerpt: tail.clone(),
                })
                .to_string();
                let emitted = match session.registry().record_event(
                    &job_id,
                    EVENT_WATCHDOG_ESCALATION,
                    &payload,
                    now,
                ) {
                    Ok(()) => true,
                    Err(error) => {
                        eprintln!("dsh-win-jobd: escalation event failed for {job_id}: {error}");
                        false
                    }
                };
                store_counters(
                    shared,
                    &job_id,
                    &window,
                    window.quiet_renewals,
                    emitted || window.escalation_emitted,
                    window.startup_no_progress_emitted,
                    window.no_output_hint_emitted,
                );
                let _ = session.registry().record_health(&job_id, &health.to_string(), now);
            } else {
                let payload = serde_json::json!(WatchdogEscalationEvent {
                    job_id: job_id.clone(),
                    fencing_token: row.fencing_token,
                    reason: reason.clone(),
                    health: health.clone(),
                    tail_excerpt: tail.clone(),
                })
                .to_string();
                let landed = apply(
                    session,
                    VerdictTransition {
                        job_id: job_id.clone(),
                        expected_fencing_token: row.fencing_token,
                        state: JobState::SuspectedStall,
                        bump_fencing_token: false,
                        // Every non-lease escalation (wct_is_cycle, drain3_livelock,
                        // suspected_spin) owns the row while the job stays output-quiet: pin the
                        // deadline to now so the lease watchdog does not restore the row to
                        // working and the next completion re-escalates it. An actual renew_lease
                        // still sets a future deadline and restores the row by design.
                        lease_expires_at_ms: Some(now),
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
                )
                .is_some();
                store_counters(
                    shared,
                    &job_id,
                    &window,
                    window.quiet_renewals,
                    landed || window.escalation_emitted,
                    window.startup_no_progress_emitted,
                    window.no_output_hint_emitted,
                );
            }
        }
    }

    // Wave 4 §6: only output-quiet jobs are walked, never a job with output progress and never
    // while the startup grace is observing quietly.
    if !window.output_progress && !window.grace_active {
        request_wct_walk(shared, runtime, window.wct_cursor);
    }
}

/// Write back the probe counters and markers of one window.
#[allow(clippy::too_many_arguments)]
fn store_counters(
    shared: &Arc<ProbeShared>,
    job_id: &str,
    window: &Window,
    quiet_renewals: u32,
    escalation_emitted: bool,
    startup_no_progress_emitted: bool,
    no_output_hint_emitted: bool,
) {
    if let Ok(mut probes) = shared.probes.lock() {
        if let Some(probe) = probes.get_mut(job_id) {
            probe.silent_windows = window.silent_windows;
            probe.busy_no_output_windows = window.busy_no_output_windows;
            probe.quiet_renewals = quiet_renewals;
            probe.escalation_emitted = escalation_emitted;
            probe.startup_no_progress_emitted = startup_no_progress_emitted;
            probe.no_output_hint_emitted = no_output_hint_emitted;
        }
    }
}

/// Apply one probe decision; a stale token means a verdict or a stop owns the row now.
fn apply(session: &Arc<Session>, transition: VerdictTransition) -> Option<JobRow> {
    match session.registry().apply_verdict(transition) {
        Ok(row) => Some(row),
        Err(RegistryError::StaleFencingToken) | Err(RegistryError::InvalidState(_)) => None,
        Err(error) => {
            eprintln!("dsh-win-jobd: probe transition failed: {error}");
            None
        }
    }
}

/// True when `haystack` contains `needle` as a literal byte substring.
fn bytes_contain(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|window| window == needle)
}

/// Read up to `limit` bytes at `offset`; returns the lossy text and the byte count consumed.
fn read_log_slice(path: &Path, offset: u64, limit: u64) -> Option<(String, u64)> {
    let bytes = read_log_bytes(path, offset, limit)?;
    let read = bytes.len() as u64;
    Some((String::from_utf8_lossy(&bytes).to_string(), read))
}

/// Read up to `limit` raw bytes at `offset`; `None` when the file is missing or shorter than
/// `offset`.
fn read_log_bytes(path: &Path, offset: u64, limit: u64) -> Option<Vec<u8>> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path).ok()?;
    let length = file.metadata().ok()?.len();
    if offset >= length || limit == 0 {
        return None;
    }
    file.seek(SeekFrom::Start(offset)).ok()?;
    let mut buffer = Vec::new();
    file.take(limit).read_to_end(&mut buffer).ok()?;
    Some(buffer)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;
    use win_ffi::job::{JobLimits, JobObject};
    use win_ffi::process::{self, SpawnOptions};
    use win_ffi::sys;

    #[test]
    fn a_fresh_probe_starts_with_the_skipped_note() {
        let probe = JobProbe::new();
        assert_eq!(probe.wct_note, WCT_SKIPPED_NOTE);
        assert!(probe.wct_note.starts_with("wct:"));
        assert!(probe.wct_note.contains("skipped"));
        assert!(!probe.wct_note.contains("no thread id"), "{}", probe.wct_note);
        assert!(!probe.output_progress_seen);
        assert_eq!(probe.busy_no_output_windows, 0);
    }

    #[test]
    fn an_empty_job_walks_to_no_threads() {
        let job = JobObject::anonymous().expect("job");
        let walk = win_probes::wct_tree_walk(&job, 0, 0);
        assert_eq!(walk.cycle, None);
        assert_eq!(walk.cursor, 0);
        assert!(walk.note.starts_with("wct:"), "{}", walk.note);
        assert!(walk.note.contains("no live processes"), "{}", walk.note);
        assert!(!walk.note.contains("no thread id"), "{}", walk.note);
    }

    #[test]
    fn a_live_child_walk_reports_no_cycle_through_the_rotating_walk() {
        let job = JobObject::anonymous().expect("job");
        job.apply_limits(&JobLimits::kill_on_close()).expect("limits");
        let mut options = SpawnOptions::new("cmd /c ping -n 8 127.0.0.1 >nul");
        options.creation_flags = sys::CREATE_NO_WINDOW | sys::CREATE_SUSPENDED;
        let child = process::spawn(&options).expect("spawn ping shell");
        job.assign(child.process_handle()).expect("assign");
        child.resume().expect("resume");

        let deadline = Instant::now() + Duration::from_secs(3);
        let mut walk = win_probes::wct_tree_walk(&job, child.pid, 0);
        while walk.cycle.is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
            walk = win_probes::wct_tree_walk(&job, child.pid, 0);
        }
        let note = walk.note.clone();
        assert_eq!(walk.cycle, Some(false), "note: {note}");
        assert!(note.starts_with("wct: walked"), "note: {note}");
        assert!(note.contains("no cycle"), "note: {note}");
        assert!(note.contains("thread(s)"), "note: {note}");
        assert!(note.contains("(batch 1, cursor "), "note: {note}");
        assert_eq!(walk.batch, 1);
        eprintln!("measured: {note}");

        // Dropping the child handles then the job runs KILL_ON_JOB_CLOSE over the tree.
        drop(child);
        drop(job);
    }

    #[test]
    fn contract_literal_matching_is_a_byte_substring_search() {
        assert!(bytes_contain(b"building...\nREADY=1\ndone", b"READY=1"));
        assert!(!bytes_contain(b"building...\nready=1", b"READY=1"));
        assert!(!bytes_contain(b"anything", b""));
        assert!(bytes_contain(b"x\xc3\xa9y", "é".as_bytes()));
    }

    #[test]
    fn a_backend_walk_lands_in_the_worker_completion() {
        let walk = WctWalk {
            threads_seen: 16,
            threads_walked: 8,
            threads_failed: 1,
            cycle: Some(true),
            note: "wct: walked 8/16 thread(s) (batch 2, cursor 0), cycle found; 1 failed (last error: 5)"
                .to_string(),
            cursor: 0,
            batch: 2,
        };
        let completion = wct_completion(walk);
        assert_eq!(completion.cycle, Some(true));
        assert_eq!(completion.scanned, 8);
        assert_eq!(completion.total, 16);
        assert_eq!(completion.cursor, 0);
        assert_eq!(completion.batch, 2);
        assert!(completion.note.contains("cycle found"), "{}", completion.note);
    }
}
