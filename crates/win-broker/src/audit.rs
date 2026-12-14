//! Code-review style redline audit: the review checklist, executed as a test.
//!
//! The contract calls the kernel redlines "enforced in code, audited in review". A comment cannot
//! enforce anything, so this module greps the sources of this crate (embedded with `include_str!`, so the
//! audit cannot drift from the shipped files) for the constants the contract forbids and for the ones
//! it requires.
//!
//! Every forbidden needle is assembled from fragments: this file is one of the scanned sources, so a
//! literal copy of a forbidden constant here would trip the very check it implements (the same
//! technique `scripts/privacy-audit.mjs` uses).

/// `(file name, embedded source)` for every file the audit scans.
const SOURCES: &[(&str, &str)] = &[
    ("src/lib.rs", include_str!("lib.rs")),
    ("src/error.rs", include_str!("error.rs")),
    ("src/spawn.rs", include_str!("spawn.rs")),
    ("src/conpty_spawn.rs", include_str!("conpty_spawn.rs")),
    ("src/logsink.rs", include_str!("logsink.rs")),
    ("src/broker.rs", include_str!("broker.rs")),
    ("src/audit.rs", include_str!("audit.rs")),
    ("Cargo.toml", include_str!("../Cargo.toml")),
];

/// Constants and calls the contract forbids anywhere in this crate.
fn forbidden() -> Vec<(&'static str, &'static str)> {
    vec![
        ("R3 breakaway", concat!("BREAK", "AWAY_OK")),
        ("R3 silent breakaway", concat!("SILENT_BREAK", "AWAY_OK")),
        ("R3 ui restrictions", concat!("UIRestrict", "ions")),
        (
            "R1 job time limit flag",
            concat!("JOB_OBJECT_LIMIT_", "JOB_TIME"),
        ),
        (
            "R1 job time limit message",
            concat!("JOB_OBJECT_MSG_JOB_", "TIME_LIMIT"),
        ),
        ("R1 job time field", concat!("JobTime", "Limit")),
        ("R2 wait on a job handle", concat!("WaitFor", "SingleObject")),
        ("R4 console control event", concat!("GenerateConsole", "CtrlEvent")),
        ("R4 ctrl-c event", concat!("CTRL_C_", "EVENT")),
        ("R7 direct process kill", concat!("Terminate", "Process")),
        ("R7 direct job kill", concat!("Terminate", "JobObject")),
    ]
}

/// Assert that every forbidden needle is absent from every scanned source.
#[test]
fn no_forbidden_kernel_constant_is_referenced() {
    for (path, source) in SOURCES {
        for (rule, needle) in forbidden() {
            assert!(
                !source.contains(needle),
                "{path} references the forbidden {rule}: {needle}"
            );
        }
    }
}

/// Assert the guards that make each redline true are actually present.
#[test]
fn every_redline_guard_is_present_in_the_source_it_belongs_to() {
    let spawn = source("src/spawn.rs");
    let broker = source("src/broker.rs");
    let conpty = source("src/conpty_spawn.rs");
    let logsink = source("src/logsink.rs");

    // R5: atomic membership, the rejected suspend/assign dance, kill-on-close jobs.
    for needle in [
        "job_list",
        "EXTENDED_STARTUPINFO_PRESENT",
        "kill_on_close",
        "CREATE_SUSPENDED",
        "CREATE_NEW_PROCESS_GROUP",
        "CREATE_NO_WINDOW",
    ] {
        assert!(spawn.contains(needle), "src/spawn.rs must mention {needle}");
    }

    // R5: the broker duplicates, creates with PARENT_PROCESS, and closes the duplicate source.
    for needle in [
        "DUPLICATE_CLOSE_SOURCE",
        "PARENT_PROCESS",
        "HANDLE_LIST",
        "DuplicateHandle",
    ] {
        assert!(broker.contains(needle), "src/broker.rs must mention {needle}");
    }

    // R4: ConPTY spawns through the PSEUDOCONSOLE attribute and interrupts with the 0x03 byte.
    for needle in [
        "pseudo_console",
        "CONPTY_INTERRUPT_BYTE",
        "close_conpty_on_thread",
    ] {
        assert!(
            conpty.contains(needle),
            "src/conpty_spawn.rs must mention {needle}"
        );
    }

    // Log quota: the cap is enforced and the share mode keeps the log readable while it is written.
    for needle in [
        "FILE_SHARE_READ",
        "FILE_SHARE_WRITE",
        "FILE_SHARE_DELETE",
        "cap",
    ] {
        assert!(logsink.contains(needle), "src/logsink.rs must mention {needle}");
    }
}

/// Assert the broker never joins or creates a Job of its own (no nesting, no self-assignment).
#[test]
fn the_broker_never_creates_a_job_of_its_own() {
    let broker = source("src/broker.rs");
    assert!(!broker.contains("CreateJobObject"));
    assert!(!broker.contains("AssignProcessToJobObject"));
    assert!(!broker.contains("JobObject::anonymous"));
    assert!(!source("src/logsink.rs").contains("JobObject"));
}

/// The frozen cross-crate signatures must keep compiling exactly as `docs/INTERFACES.md` states.
#[test]
fn frozen_signatures_still_match_the_documented_shapes() {
    let _spawn: fn(
        crate::spawn::SpawnRequest,
    ) -> Result<crate::spawn::SpawnedProcess, crate::error::BrokerError> = crate::spawn::spawn_atomic;
    let _start: fn(
        win_ffi::sys::OwnedHandle,
        &std::path::Path,
        u64,
        std::sync::mpsc::Sender<crate::logsink::LogEvent>,
    ) -> Result<crate::logsink::LogSink, crate::error::BrokerError> = crate::logsink::LogSink::start;

    // The struct fields the integrator constructs by name.
    let request = crate::spawn::SpawnRequest {
        command: String::new(),
        cwd: std::path::PathBuf::new(),
        env: Vec::new(),
        job: win_ffi::job::JobObject::anonymous().expect("job"),
        mode: sidecar_proto::JobMode::Pipe,
    };
    assert!(request.env.is_empty());
    let spawned: Option<crate::spawn::SpawnedProcess> = None;
    assert!(spawned.is_none());
    let events = [
        crate::logsink::LogEvent::Quota,
        crate::logsink::LogEvent::Ended { exit_code: None },
    ];
    assert_eq!(events.len(), 2);
}

/// Look up one scanned source by name.
fn source(name: &str) -> &'static str {
    SOURCES
        .iter()
        .find(|(path, _)| *path == name)
        .map(|(_, text)| *text)
        .unwrap_or_else(|| panic!("{name} is not scanned; add it to SOURCES"))
}
