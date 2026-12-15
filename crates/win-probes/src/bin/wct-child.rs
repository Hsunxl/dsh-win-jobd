//! Test child for the wait-chain tree walk (`crates/win-probes/tests/wct_walk.rs`).
//!
//! Modes (first argument):
//! - `sleep [ms]`: main thread sleeps (default 30000 ms); a live tree with no lock waits.
//! - `threads <n>`: spawns `n` parked helper threads and parks the main thread, so the bound test
//!   can create more threads than `MAX_WCT_THREADS`.
//! - `deadlock`: main thread and one helper deadlock on two anonymous mutexes (a real cycle).
//! - `cross <own> <other> <ready> <go>`: one side of a cross-process deadlock on named mutexes.
//!   The process acquires `own`, signals `ready`, waits for `go`, then waits on `other`.
//!
//! The binary writes nothing to stdout/stderr, so the parent test's output stays clean.

use core::ptr;
use win_ffi::sys::{self, Handle};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("threads") => run_threads(
            args.get(1)
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(1),
        ),
        Some("deadlock") => run_deadlock(),
        Some("cross") => run_cross(&args),
        _ => {
            let millis = args
                .first()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(30_000);
            std::thread::sleep(std::time::Duration::from_millis(millis));
        }
    }
}

fn wide(name: &str) -> Vec<u16> {
    name.encode_utf16().chain(std::iter::once(0)).collect()
}

fn create_mutex(name: Option<&str>, initially_owned: bool) -> Handle {
    let attributes = ptr::null::<sys::SECURITY_ATTRIBUTES>();
    let owner = if initially_owned { sys::TRUE } else { sys::FALSE };
    unsafe {
        match name {
            Some(name) => {
                let name = wide(name);
                sys::kernel32::CreateMutexW(attributes, owner, name.as_ptr())
            }
            None => sys::kernel32::CreateMutexW(attributes, owner, ptr::null::<u16>()),
        }
    }
}

fn create_event(name: &str, manual_reset: bool, initial_state: bool) -> Handle {
    let name = wide(name);
    let manual = if manual_reset { sys::TRUE } else { sys::FALSE };
    let initial = if initial_state { sys::TRUE } else { sys::FALSE };
    unsafe {
        sys::kernel32::CreateEventW(
            ptr::null::<sys::SECURITY_ATTRIBUTES>(),
            manual,
            initial,
            name.as_ptr(),
        )
    }
}

fn wait_forever(handle: Handle) {
    // Go through the FFI wait wrapper: the raw kernel primitive is owned by win-ffi's sys module.
    let _ = sys::wait_for_single(handle, sys::INFINITE);
}

fn run_threads(count: usize) {
    for _ in 0..count {
        let _ = std::thread::spawn(|| std::thread::park());
    }
    // Give the spawns time to reach the OS before the main thread parks.
    std::thread::sleep(std::time::Duration::from_millis(150));
    std::thread::park();
}

fn run_deadlock() {
    let (held_tx, held_rx) = std::sync::mpsc::channel::<Handle>();
    let (other_tx, other_rx) = std::sync::mpsc::channel::<Handle>();
    let _helper = std::thread::spawn(move || {
        let held = create_mutex(None, true);
        if held.is_invalid() {
            std::process::exit(2);
        }
        let _ = held_tx.send(held);
        let other = other_rx.recv().expect("main mutex");
        wait_forever(other);
    });
    let held_by_helper = held_rx.recv().expect("helper mutex");
    let held_by_main = create_mutex(None, true);
    if held_by_main.is_invalid() {
        std::process::exit(2);
    }
    let _ = other_tx.send(held_by_main);
    wait_forever(held_by_helper);
}

fn run_cross(args: &[String]) {
    if args.len() != 5 {
        std::process::exit(2);
    }
    let own = create_mutex(Some(args[1].as_str()), false);
    let other = create_mutex(Some(args[2].as_str()), false);
    let ready = create_event(args[3].as_str(), false, false);
    let go = create_event(args[4].as_str(), true, false);
    if own.is_invalid() || other.is_invalid() || ready.is_invalid() || go.is_invalid() {
        std::process::exit(2);
    }
    wait_forever(own);
    unsafe {
        sys::kernel32::SetEvent(ready);
    }
    wait_forever(go);
    wait_forever(other);
}
