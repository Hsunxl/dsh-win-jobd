//! `dsh-win-jobd`: registry, hardened named-pipe server, three-stage shutdown.
//!
//! Layout (one module per contract area of `docs/CONTRACT_V1.md`):
//!
//! - [`registry`]: SQLite persistence with a single writer thread, fencing CAS, event log;
//! - [`paths`]: `cwd_norm` normalization and the prefix-quarantine rule (contract §6);
//! - [`token`] / [`winrng`]: 32 CSPRNG bytes for the handshake token (contract §2);
//! - [`pipe_server`] / [`dispatch`]: `FILE_FLAG_OVERLAPPED` byte-mode listener and JSON-RPC 2.0;
//! - [`lifecycle`] / [`stop`]: `start_job` bookkeeping and the signal -> IOCP -> Sweep-and-Gate stop;
//! - [`probe_loop`] / [`watchdog`]: the per-window health probe with lease auto-renew, and the
//!   verdict/monitor/stdin surface built on it (contract §2.2-§2.4, §3);
//! - [`checkin`]: the wave-4 check-in scheduler thread and the timer-field validation shared by
//!   `start_job` and `set_checkin` (`docs/WAVE4_SUPERVISION.md` §1-§2);
//! - [`job_nesting`]: the startup probe for the daemon's own Job membership and the additive
//!   banner field / stderr warning it produces (`docs/JOB_NESTING.md`);
//! - [`backend`]: the only seam that touches `win-broker` and `win-probes`.
//!
//! Redline summary (audited by `docs/REVIEW_CHECKLIST.md`, spelled out in `README.md`):
//! no job-time limit flag, no wait on a job handle (the notification hub waits for the kernel's
//! active-process-zero message instead), no break-away or UI-restriction flag, console
//! interrupts raised with `CTRL_BREAK_EVENT` only (never the Ctrl-C form), and every handle this
//! crate creates is non-inheritable.

#![deny(unsafe_op_in_unsafe_fn)]

pub mod args;
pub mod backend;
pub mod backend_win;
pub mod checkin;
pub mod dispatch;
pub mod hexcodec;
pub mod hub;
pub mod job_nesting;
pub mod lifecycle;
pub mod lockfile;
pub mod paths;
pub mod pipe_server;
pub mod probe_loop;
pub mod registry;
pub mod session;
pub mod stop;
pub mod token;
pub mod uuid;
pub mod watchdog;
pub mod winrng;

pub use args::{CliCommand, CliError, ExitCode};
pub use checkin::{CheckinScheduler, CHECKIN_TICK_MS, MAX_CHECKIN_MS};
pub use registry::{JobRow, Registry, RegistryError};
pub use session::{Session, SessionConfig, TimingConfig, DEFAULT_EVENT_RETENTION_MAX};

/// Wire protocol version this binary speaks, re-exported from the frozen proto crate.
pub const PROTO_VERSION: u32 = jobd_proto::PROTO_VERSION;

/// Default total budget for the three-stage stop, in milliseconds.
pub const DEFAULT_STOP_BUDGET_MS: u64 = 5_000;

/// Clamp for `read_output.max_bytes`: the server never returns more than 1 MiB per call.
pub const MAX_READ_BYTES: u32 = 1024 * 1024;

/// Clamp for `attach_events.limit`.
pub const MAX_EVENT_PAGE: u32 = 1_000;

/// Registry file name inside the state directory.
pub const REGISTRY_FILE: &str = "registry.db";

/// Lock file name inside the state directory.
pub const LOCK_FILE: &str = "jobd.lock.json";

/// Unix milliseconds from the system clock, saturating at 0 for pre-epoch clocks.
pub fn unix_ms_now() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(delta) => delta.as_millis() as i64,
        Err(_) => 0,
    }
}

/// Owner+system-only DACL for the listener (contract §1). Remote clients cannot connect.
pub const PIPE_SDDL: &str = "D:P(A;;GA;;;OW)(A;;GA;;;SY)";

/// Environment variable that overrides the derived pipe name (tests, harnesses).
pub const PIPE_ENV_OVERRIDE: &str = "DSH_JOBD_PIPE";

/// Environment variable that selects the sidecar profile (state dir + pipe suffix).
pub const PROFILE_ENV: &str = "DSH_JOBD_PROFILE";
