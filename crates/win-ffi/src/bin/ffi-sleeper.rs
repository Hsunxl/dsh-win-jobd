//! Helper child process for spawn/job probes: sleeps, then exits.
//!
//! The parent passes the sleep duration in milliseconds as the first argument. The binary is
//! deliberately tiny so a probe can start it suspended, inspect it, and kill it. It never panics
//! on a missing console: the banner write is best effort.

use std::io::Write;

fn main() {
    let millis = std::env::args()
        .nth(1)
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(30_000);
    let _ = writeln!(
        std::io::stdout(),
        "ffi-sleeper pid={} sleep_ms={millis}",
        std::process::id()
    );
    std::thread::sleep(std::time::Duration::from_millis(millis));
}
