//! Test child for the broker spawn tests: one line on each stream, then sleep.
//!
//! Usage: `broker-sleeper <sleep_ms>` (default 500).
//!
//! The image is deliberately tiny and console-hosted: the tests use it to prove that the three
//! inherited std handles really reach the child through `HANDLE_LIST`, and that the Job reports zero
//! live processes after it exits.

use std::io::Write;
use std::time::Duration;

fn main() {
    let millis = std::env::args()
        .nth(1)
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(500);
    let pid = std::process::id();

    let mut stdout = std::io::stdout();
    let _ = writeln!(stdout, "broker-sleeper pid={pid} sleep_ms={millis}");
    let _ = stdout.flush();

    let mut stderr = std::io::stderr();
    let _ = writeln!(stderr, "broker-sleeper-stderr pid={pid}");
    let _ = stderr.flush();

    std::thread::sleep(Duration::from_millis(millis));
}
