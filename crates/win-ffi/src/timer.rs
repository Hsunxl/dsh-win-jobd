//! Waitable timers: UTC wall-clock leases (contract R1).
//!
//! `SetWaitableTimer` takes a positive `LARGE_INTEGER` as an absolute UTC deadline in 100ns
//! units, which is exactly the `FILETIME` scale. High-resolution timers start at 0.5 ms granularity.

use crate::errors::{Win32Error, Win32Result};
use crate::sys::{self, Handle, LARGE_INTEGER, OwnedHandle};

/// `CREATE_WAITABLE_TIMER_MANUAL_RESET`.
pub const CREATE_WAITABLE_TIMER_MANUAL_RESET: u32 = 0x0000_0001;
/// `CREATE_WAITABLE_TIMER_HIGH_RESOLUTION`.
pub const CREATE_WAITABLE_TIMER_HIGH_RESOLUTION: u32 = 0x0000_0002;
/// `TIMER_ALL_ACCESS`.
pub const TIMER_ALL_ACCESS: u32 = 0x001F_0003;

/// An owned waitable timer.
#[derive(Debug)]
pub struct Timer {
    handle: OwnedHandle,
}

impl Timer {
    /// Create a timer with explicit `CREATE_WAITABLE_TIMER_*` flags.
    pub fn new(flags: u32) -> Win32Result<Self> {
        let handle = unsafe {
            sys::kernel32::CreateWaitableTimerExW(
                core::ptr::null(),
                core::ptr::null(),
                flags,
                TIMER_ALL_ACCESS,
            )
        };
        if !handle.is_valid() {
            return Err(Win32Error::last_error());
        }
        Ok(Self {
            handle: OwnedHandle::adopt(handle),
        })
    }

    /// High-resolution timer with the default auto-reset behaviour.
    pub fn high_resolution() -> Win32Result<Self> {
        Self::new(CREATE_WAITABLE_TIMER_HIGH_RESOLUTION)
    }

    /// Raw timer handle.
    pub fn handle(&self) -> Handle {
        self.handle.handle()
    }

    /// Arm the timer at an absolute UTC deadline given in 100ns ticks.
    pub fn set_absolute_ticks(&self, deadline_ticks: u64, period_ms: i32) -> Win32Result<()> {
        if deadline_ticks == 0 {
            return Err(Win32Error::from_code(sys::ERROR_INVALID_PARAMETER));
        }
        let due = LARGE_INTEGER::new(deadline_ticks as i64);
        let ok = unsafe {
            sys::kernel32::SetWaitableTimer(
                self.handle.handle(),
                &due,
                period_ms,
                core::ptr::null(),
                core::ptr::null(),
                sys::FALSE,
            )
        };
        if ok == sys::FALSE {
            return Err(Win32Error::last_error());
        }
        Ok(())
    }

    /// Arm the timer at an absolute UTC deadline given in Unix milliseconds.
    pub fn set_deadline_unix_ms(&self, unix_ms: i64, period_ms: i32) -> Win32Result<()> {
        self.set_absolute_ticks(sys::ticks_from_unix_ms(unix_ms), period_ms)
    }

    /// Arm a relative timer that fires after `delay_ms`.
    pub fn set_relative(&self, delay_ms: i64, period_ms: i32) -> Win32Result<()> {
        let due = LARGE_INTEGER::new(-(delay_ms.saturating_mul(10_000)));
        let ok = unsafe {
            sys::kernel32::SetWaitableTimer(
                self.handle.handle(),
                &due,
                period_ms,
                core::ptr::null(),
                core::ptr::null(),
                sys::FALSE,
            )
        };
        if ok == sys::FALSE {
            return Err(Win32Error::last_error());
        }
        Ok(())
    }

    /// Disarm the timer.
    pub fn cancel(&self) -> Win32Result<()> {
        let ok = unsafe { sys::kernel32::CancelWaitableTimer(self.handle.handle()) };
        if ok == sys::FALSE {
            return Err(Win32Error::last_error());
        }
        Ok(())
    }

    /// Wait for the timer to signal; returns `false` on timeout.
    pub fn wait(&self, timeout_ms: u32) -> Win32Result<bool> {
        match sys::wait_for_single(self.handle.handle(), timeout_ms)? {
            sys::WaitOutcome::Signaled(_) => Ok(true),
            sys::WaitOutcome::Timeout => Ok(false),
            sys::WaitOutcome::Abandoned(_) => Err(Win32Error::from_code(sys::ERROR_INVALID_HANDLE)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn absolute_deadline_fires() {
        let timer = Timer::high_resolution().expect("timer");
        let deadline = sys::FILETIME::now().ticks() + 250 * 10_000;
        let started = Instant::now();
        timer
            .set_absolute_ticks(deadline, 0)
            .expect("arm");
        assert!(timer.wait(5_000).expect("wait"), "timer must fire");
        let elapsed = started.elapsed();
        assert!(elapsed >= Duration::from_millis(150), "fired early: {elapsed:?}");
    }

    #[test]
    fn relative_deadline_fires_and_cancel_disarms() {
        let timer = Timer::new(0).expect("timer");
        timer.set_relative(120, 0).expect("arm");
        assert!(timer.wait(5_000).expect("wait"));

        timer.set_relative(5_000, 0).expect("rearm");
        timer.cancel().expect("cancel");
        assert!(!timer.wait(100).expect("wait after cancel"));
    }
}