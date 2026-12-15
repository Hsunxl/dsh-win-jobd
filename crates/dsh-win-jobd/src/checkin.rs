//! Check-in timers (wave 4 supervision, `docs/WAVE4_SUPERVISION.md` §2): one scheduler thread per session.
//!
//! Both timers live on the `jobs` row (`check_every_ms`/`next_check_due_ms` and
//! `expected_max_ms`/`deadline_at_ms`), so they survive a daemon restart. The thread only polls
//! the registry every [`CHECKIN_TICK_MS`] and lets [`crate::registry::Registry::sweep_checkins`]
//! append due events and update the row in one transaction. Overdue periods coalesce into one
//! `checkin_due` event carrying `missed_periods`; a deadline fires once and disarms.
//!
//! The thread holds a `Weak<Session>` and parks on a condvar, so it never keeps an abandoned
//! session alive and shutdown joins it immediately (never waiting out the tick).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread::JoinHandle;
use std::time::Duration;

use jobd_proto::SetCheckinParams;

use crate::session::Session;

/// Scheduler cadence in milliseconds (wave 4 contract §2).
pub const CHECKIN_TICK_MS: u64 = 100;

/// Largest accepted `*_ms` timer field (30 days).
pub const MAX_CHECKIN_MS: u64 = 30 * 24 * 60 * 60 * 1000;

/// Validate one tri-state timer field: `None` keeps, `Some(0)` removes, `Some(n)` arms (`n <= MAX_CHECKIN_MS`).
pub fn validate_timer_field(name: &str, value: Option<u64>) -> Result<(), String> {
    match value {
        Some(ms) if ms > MAX_CHECKIN_MS => Err(format!(
            "{name} must be 0..={MAX_CHECKIN_MS} (0 removes the timer)"
        )),
        _ => Ok(()),
    }
}

/// Validate the optional wave-4 timer fields of a `start_job` request.
pub fn validate_start_job_timers(
    startup_grace_ms: Option<u64>,
    check_every_ms: Option<u64>,
    expected_max_ms: Option<u64>,
) -> Result<(), String> {
    if let Some(ms) = startup_grace_ms {
        if ms > MAX_CHECKIN_MS {
            return Err(format!("startup_grace_ms must be 0..={MAX_CHECKIN_MS}"));
        }
    }
    validate_timer_field("check_every_ms", check_every_ms)?;
    validate_timer_field("expected_max_ms", expected_max_ms)
}

/// Full validation of one `set_checkin` request before it reaches the registry.
pub fn validate_set_checkin(params: &SetCheckinParams) -> Result<(), String> {
    validate_timer_field("check_every_ms", params.check_every_ms)?;
    validate_timer_field("expected_max_ms", params.expected_max_ms)?;
    if params.clear && (params.check_every_ms.is_some() || params.expected_max_ms.is_some()) {
        return Err(
            "clear: true requires check_every_ms and expected_max_ms to be absent".to_string(),
        );
    }
    Ok(())
}

/// The check-in scheduler thread of one session.
pub struct CheckinScheduler {
    stopping: Arc<AtomicBool>,
    park: Arc<(Mutex<bool>, Condvar)>,
    join: Mutex<Option<JoinHandle<()>>>,
}

impl CheckinScheduler {
    /// Start the scheduler for `session`; the thread holds only a `Weak` handle to it.
    pub fn start(session: &Arc<Session>) -> Self {
        let stopping = Arc::new(AtomicBool::new(false));
        let park = Arc::new((Mutex::new(false), Condvar::new()));
        let weak = Arc::downgrade(session);
        let loop_stop = Arc::clone(&stopping);
        let loop_park = Arc::clone(&park);
        let handle = match std::thread::Builder::new()
            .name("dsh-checkin-scheduler".to_string())
            .spawn(move || scheduler_loop(weak, loop_stop, loop_park))
        {
            Ok(handle) => Some(handle),
            Err(error) => {
                eprintln!("dsh-win-jobd: check-in scheduler did not start: {error}");
                None
            }
        };
        Self {
            stopping,
            park,
            join: Mutex::new(handle),
        }
    }

    /// Ask the scheduler to stop and join it; the condvar wakes it before the tick expires.
    pub fn stop(&self) {
        self.signal_stop();
        self.join_handle();
    }

    fn signal_stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
        let (lock, condvar) = &*self.park;
        let mut parked = match lock.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        *parked = true;
        condvar.notify_all();
    }

    fn join_handle(&self) {
        let handle = match self.join.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }
}

impl Drop for CheckinScheduler {
    fn drop(&mut self) {
        self.signal_stop();
        self.join_handle();
    }
}

/// Body of the scheduler thread: sweep, then park until the next tick or stop.
fn scheduler_loop(
    session: Weak<Session>,
    stopping: Arc<AtomicBool>,
    park: Arc<(Mutex<bool>, Condvar)>,
) {
    while !stopping.load(Ordering::SeqCst) {
        let Some(session) = session.upgrade() else {
            return;
        };
        let now = crate::unix_ms_now();
        if let Err(error) = session.registry().sweep_checkins(now) {
            eprintln!("dsh-win-jobd: check-in sweep failed: {error}");
        }
        drop(session);
        let (lock, condvar) = &*park;
        let mut parked = match lock.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        if *parked || stopping.load(Ordering::SeqCst) {
            return;
        }
        let (next, _) = match condvar.wait_timeout(parked, Duration::from_millis(CHECKIN_TICK_MS)) {
            Ok(pair) => pair,
            Err(poisoned) => poisoned.into_inner(),
        };
        parked = next;
        if *parked {
            return;
        }
    }
}
