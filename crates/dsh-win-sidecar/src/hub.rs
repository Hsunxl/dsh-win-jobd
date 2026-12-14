//! Notification plumbing: the job-object completion port (contract R2) and the in-process wake
//! broadcast behind `monitor_job` (contract §2.3).
//!
//! The sidecar never waits on a job handle. Each Job is bound to one completion port; the hub
//! thread dequeues `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO` packets and wakes the stop path through a
//! condvar. Keys are allocated per job so a packet can be attributed without holding a job handle.
//! [`WakeHub`] is the second, independent wake path: producers signal it, `monitor_job` waits on it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use win_ffi::iocp::CompletionPort;
use win_ffi::job::JobObject;

/// Per-job wake-up slot: set when `ACTIVE_PROCESS_ZERO` was observed.
struct WaitSlot {
    zero: Mutex<bool>,
    waker: Condvar,
}

impl WaitSlot {
    fn new() -> Self {
        Self {
            zero: Mutex::new(false),
            waker: Condvar::new(),
        }
    }

    fn signal_zero(&self) {
        if let Ok(mut flag) = self.zero.lock() {
            *flag = true;
        }
        self.waker.notify_all();
    }

    fn wait_zero(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut flag = match self.zero.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        loop {
            if *flag {
                return true;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (next, timed_out) = match self.waker.wait_timeout(flag, remaining) {
                Ok(pair) => pair,
                Err(poisoned) => poisoned.into_inner(),
            };
            flag = next;
            if timed_out.timed_out() && !*flag {
                return false;
            }
        }
    }
}

struct HubState {
    slots: Mutex<HashMap<usize, Arc<WaitSlot>>>,
    stopping: AtomicBool,
}

/// One completion port shared by every managed job.
pub struct NotificationHub {
    port: CompletionPort,
    state: Arc<HubState>,
    join: Mutex<Option<JoinHandle<()>>>,
}

impl NotificationHub {
    /// Create the port and start the packet thread.
    pub fn start() -> Result<Self, String> {
        let port = CompletionPort::new(1).map_err(|error| error.to_string())?;
        let state = Arc::new(HubState {
            slots: Mutex::new(HashMap::new()),
            stopping: AtomicBool::new(false),
        });
        let thread_state = Arc::clone(&state);
        let port_handle = port.handle();
        let join = std::thread::Builder::new()
            .name("dsh-job-notifications".to_string())
            .spawn(move || {
                while !thread_state.stopping.load(Ordering::Relaxed) {
                    match win_ffi::iocp::get_queued(port_handle, 200) {
                        Ok(Some(packet)) => {
                            let notification = packet.job_notification();
                            if notification.is_active_process_zero() {
                                let slot = thread_state
                                    .slots
                                    .lock()
                                    .ok()
                                    .and_then(|guards| guards.get(&packet.key).cloned());
                                if let Some(slot) = slot {
                                    slot.signal_zero();
                                }
                            }
                        }
                        Ok(None) => {}
                        Err(error) => {
                            // The completion port is the only thing that can observe
                            // `ACTIVE_PROCESS_ZERO`; one bad packet must not kill the thread that
                            // every stop waits on. Log, back off, keep polling until shutdown.
                            eprintln!("dsh-win-sidecar: job notification error: {error}");
                            std::thread::sleep(std::time::Duration::from_millis(10));
                        }
                    }
                }
            })
            .map_err(|error| error.to_string())?;
        Ok(Self {
            port,
            state,
            join: Mutex::new(Some(join)),
        })
    }

    /// Raw port handle, for association.
    pub fn port_handle(&self) -> win_ffi::sys::Handle {
        self.port.handle()
    }

    /// Allocate a key and its slot.
    pub fn register(&self, key: usize) {
        if let Ok(mut slots) = self.state.slots.lock() {
            slots.insert(key, Arc::new(WaitSlot::new()));
        }
    }

    /// Drop the slot for `key` (after the runtime is gone).
    pub fn unregister(&self, key: usize) {
        if let Ok(mut slots) = self.state.slots.lock() {
            slots.remove(&key);
        }
    }

    /// Bind `job` to the hub port under `key`.
    pub fn associate(&self, job: &JobObject, key: usize) -> Result<(), String> {
        job.associate_completion_port(self.port.handle(), key)
            .map_err(|error| error.to_string())
    }

    /// Wait until `ACTIVE_PROCESS_ZERO` was seen for `key` or `timeout` elapses.
    pub fn wait_active_zero(&self, key: usize, timeout: Duration) -> bool {
        let slot = self
            .state
            .slots
            .lock()
            .ok()
            .and_then(|slots| slots.get(&key).cloned());
        match slot {
            Some(slot) => slot.wait_zero(timeout),
            None => false,
        }
    }

    /// True when `ACTIVE_PROCESS_ZERO` was already observed for `key`.
    pub fn zero_observed(&self, key: usize) -> bool {
        self.state
            .slots
            .lock()
            .ok()
            .and_then(|slots| slots.get(&key).cloned())
            .map(|slot| slot.wait_zero(Duration::ZERO))
            .unwrap_or(false)
    }

    /// Stop the packet thread and join it.
    pub fn shutdown(&self) {
        self.state.stopping.store(true, Ordering::Relaxed);
        let handle = match self.join.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }
}

impl Drop for NotificationHub {
    fn drop(&mut self) {
        self.state.stopping.store(true, Ordering::Relaxed);
        let handle = match self.join.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }
}


// ------------------------------------------------ monitor wake broadcast ----

/// In-process wake broadcast behind `monitor_job` (contract §2.3).
///
/// One generation counter plus a condvar. Every producer (the log monitor on each chunk, the
/// registry on every transition) advances the generation and wakes every waiter; a consumer takes
/// the generation *before* it reads state and then waits for a change, so a wake that lands
/// between the read and the wait is never lost and nothing polls.
#[derive(Debug, Default)]
pub struct WakeHub {
    generation: Mutex<u64>,
    waker: Condvar,
}

impl WakeHub {
    /// Create an idle broadcast.
    pub fn new() -> Self {
        Self::default()
    }

    /// Current generation; monotonic, wrapped at `u64::MAX` with `wrapping_add`.
    pub fn generation(&self) -> u64 {
        match self.generation.lock() {
            Ok(guard) => *guard,
            Err(poisoned) => *poisoned.into_inner(),
        }
    }

    /// Advance the generation and wake every waiter.
    pub fn signal(&self) {
        let mut generation = match self.generation.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        *generation = generation.wrapping_add(1);
        drop(generation);
        self.waker.notify_all();
    }

    /// Block until the generation differs from `seen`, or `timeout` elapses; returns the
    /// generation observed on return.
    pub fn wait_since(&self, seen: u64, timeout: Duration) -> u64 {
        let deadline = Instant::now() + timeout;
        let mut generation = match self.generation.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        loop {
            if *generation != seen {
                return *generation;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return *generation;
            }
            let (next, _) = match self.waker.wait_timeout(generation, remaining) {
                Ok(pair) => pair,
                Err(poisoned) => poisoned.into_inner(),
            };
            generation = next;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hub_starts_and_reports_missing_slots() {
        let hub = NotificationHub::start().expect("completion port");
        hub.register(7);
        assert!(!hub.zero_observed(7));
        assert!(!hub.wait_active_zero(7, Duration::from_millis(20)));
        hub.unregister(7);
        assert!(!hub.wait_active_zero(7, Duration::from_millis(1)));
        hub.shutdown();
    }

    #[test]
    fn wait_slot_wakes_on_signal() {
        let slot = Arc::new(WaitSlot::new());
        let waker = Arc::clone(&slot);
        let handle = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            waker.signal_zero();
        });
        assert!(slot.wait_zero(Duration::from_secs(2)));
        handle.join().expect("joiner");
        assert!(slot.wait_zero(Duration::ZERO));
    }
}

/// The in-process broadcast `monitor_job` blocks on.
#[cfg(test)]
mod wake_tests {
    use super::WakeHub;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    #[test]
    fn a_signal_lands_well_under_100ms() {
        let hub = Arc::new(WakeHub::new());
        let seen = hub.generation();
        let producer = Arc::clone(&hub);
        let started = Instant::now();
        let handle = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(25));
            producer.signal();
        });
        let observed = hub.wait_since(seen, Duration::from_secs(2));
        let elapsed = started.elapsed();
        handle.join().expect("producer");
        assert!(observed > seen, "generation must advance");
        assert!(elapsed < Duration::from_millis(100), "wake took {elapsed:?}");
    }

    #[test]
    fn a_signal_that_arrived_first_is_not_lost() {
        let hub = WakeHub::new();
        let seen = hub.generation();
        hub.signal();
        let started = Instant::now();
        let observed = hub.wait_since(seen, Duration::from_secs(2));
        assert!(observed > seen);
        assert!(started.elapsed() < Duration::from_millis(50));
    }

    #[test]
    fn a_quiet_hub_times_out_with_the_same_generation() {
        let hub = WakeHub::new();
        let seen = hub.generation();
        let started = Instant::now();
        let observed = hub.wait_since(seen, Duration::from_millis(60));
        assert_eq!(observed, seen);
        assert!(started.elapsed() >= Duration::from_millis(50));
    }
}
