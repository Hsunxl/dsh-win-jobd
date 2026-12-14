//! What information class 92 says about a handle to a process that has already exited.
//!
//! Identity capture is designed for "read the sequence number before the child can die", but the
//! reconcile path also meets handles whose process is already gone. This test pins the measured
//! behaviour on this build so a future Windows change shows up as a red test instead of a silently
//! different verdict.

use win_ffi::ntdll::process_sequence_number;
use win_ffi::process::{exit_code, spawn, SpawnOptions};
use win_ffi::sys;

#[test]
fn class_92_on_an_exited_process_handle() {
    let options = SpawnOptions::new(r#""C:\Windows\System32\cmd.exe" /c exit 7"#);
    let child = spawn(&options).expect("spawn the short-lived child");
    let process = child.process_handle();
    // Read it while the process is still around, then wait for it to leave.
    let before = process_sequence_number(process).expect("sequence before exit");
    let outcome = child.wait(30_000).expect("wait for the child");
    assert!(matches!(outcome, sys::WaitOutcome::Signaled(_)), "child never signalled");
    assert_eq!(exit_code(process).expect("exit code"), 7);

    // Measured on 10.0.26300.10251: the query still returns `STATUS_SUCCESS` (0x00000000) and the
    // same sequence number (0x2b8e4 = 178404) after the process object is signalled, so identity
    // capture is safe against a handle whose process already exited. Not `0xC000010A`.
    let after = process_sequence_number(process)
        .expect("class 92 must still answer for a signalled process handle");
    assert_eq!(after, before, "an exited process keeps its sequence number");
}