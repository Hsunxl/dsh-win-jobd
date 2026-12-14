//! Code-review style redline audit: the review checklist, executed as a test.
//!
//! The contract calls the kernel redlines "enforced in code, audited in review". A comment cannot
//! enforce anything, so this module scans sources and fails `cargo test` when a redline needle
//! appears somewhere it must not.
//!
//! Two layers:
//!
//! 1. **Needles across the workspace.** Every `crates/*/src/**/*.rs` file is read at test time and
//!    comment-stripped, then searched for the constants and calls the contract forbids (R1..R8). A
//!    file may keep a needle only if it is listed in [`OWNERS`] as the place that owns the
//!    primitive, with the exact number of occurrences it may have: a second call site in an
//!    owning file fails just like a new file would. A violation is reported as `path:line: rule`.
//! 2. **Guards inside the crate.** The positive half of the contract - `JOB_LIST`,
//!    `PARENT_PROCESS`, `DUPLICATE_CLOSE_SOURCE`, the pipes-only log quota - must be *present* in
//!    the win-broker sources. Those are embedded with `include_str!`, so the assertion cannot drift
//!    from the shipped file.
//!
//! Why the workspace walk instead of a fixed `include_str!` list: a fixed list silently stops
//! covering files that are added later, which is exactly how a redline comes back. The walk is
//! rooted at this crate manifest directory, so it reads the same tree the build just compiled.
//!
//! Every forbidden needle is assembled from fragments: this file is one of the scanned sources, so a
//! literal copy of a forbidden constant here would trip the very check it implements (the same
//! technique `scripts/privacy-audit.mjs` uses).

use std::path::{Path, PathBuf};

/// `(file name, embedded source)` for the win-broker files the guard assertions read.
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

/// Constants and calls the contract forbids outside their owning file.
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
        (
            "R5 suspend and assign dance",
            concat!("AssignProcessTo", "JobObject"),
        ),
    ]
}

/// The only files allowed to contain a needle, and how often.
///
/// One entry per sanctioned use site. The counts are measured, not guessed: an extra use inside an
/// owning file fails the scan, which is what keeps an owner from growing a second call site.
const OWNERS: &[(&str, &str, usize)] = &[
    // Raw ABI declarations plus the one wait wrapper: the FFI layer is the only place that may name
    // the kernel primitive at all.
    ("crates/win-ffi/src/sys.rs", concat!("WaitFor", "SingleObject"), 2),
    ("crates/win-ffi/src/sys.rs", concat!("Terminate", "Process"), 1),
    ("crates/win-ffi/src/sys.rs", concat!("Terminate", "JobObject"), 1),
    ("crates/win-ffi/src/sys.rs", concat!("GenerateConsole", "CtrlEvent"), 1),
    ("crates/win-ffi/src/sys.rs", concat!("CTRL_C_", "EVENT"), 1),
    ("crates/win-ffi/src/sys.rs", concat!("AssignProcessTo", "JobObject"), 1),
    // The single safe wrappers per primitive (R7/R5/R6): every caller goes through these.
    ("crates/win-ffi/src/process.rs", concat!("Terminate", "Process"), 1),
    ("crates/win-ffi/src/job.rs", concat!("Terminate", "JobObject"), 1),
    ("crates/win-ffi/src/job.rs", concat!("AssignProcessTo", "JobObject"), 1),
    // The stop ladder owns the polite signal, and the console handler has to name the event it
    // swallows; nowhere else in the sidecar may a console control event exist.
    (
        "crates/dsh-win-sidecar/src/stop.rs",
        concat!("GenerateConsole", "CtrlEvent"),
        1,
    ),
    ("crates/dsh-win-sidecar/src/stop.rs", concat!("CTRL_C_", "EVENT"), 1),
];

/// Assert that every forbidden needle stays inside the file that owns it.
#[test]
fn no_forbidden_kernel_primitive_escapes_its_owner() {
    let sources = workspace_sources();
    assert!(
        sources.len() >= 40,
        "the scan found only {} sources; the workspace walk is broken",
        sources.len()
    );
    let mut violations: Vec<String> = Vec::new();
    for (path, source) in &sources {
        for (rule, needle) in forbidden() {
            let hits = hits_for(source, needle);
            let allowed = allowance_for(path, needle);
            for line in hits.iter().skip(allowed) {
                violations.push(format!("{path}:{line}: {rule} ({needle})"));
            }
        }
    }
    assert!(
        violations.is_empty(),
        "redline violations:\n{}",
        violations.join("\n")
    );
}

/// Assert the scan covers every crate and the files the redlines live in.
#[test]
fn the_scan_covers_every_workspace_crate() {
    let sources = workspace_sources();
    for needle in [
        "crates/sidecar-proto/src/types.rs",
        "crates/win-ffi/src/sys.rs",
        "crates/win-ffi/src/process.rs",
        "crates/win-ffi/src/snapshot.rs",
        "crates/win-broker/src/broker.rs",
        "crates/win-broker/src/spawn.rs",
        "crates/win-probes/src/sample.rs",
        "crates/dsh-win-sidecar/src/stop.rs",
        "crates/dsh-win-sidecar/src/backend_win.rs",
    ] {
        assert!(
            sources.iter().any(|(path, _)| path == needle),
            "{needle} is not scanned; the workspace walk missed it"
        );
    }
}

/// Assert every recorded owner entry really is a live use site (no dead allowances).
#[test]
fn every_owner_entry_matches_a_real_use_site() {
    let sources = workspace_sources();
    for (path, needle, allowed) in OWNERS {
        let source = sources
            .iter()
            .find(|(scanned, _)| scanned == path)
            .map(|(_, text)| text)
            .unwrap_or_else(|| panic!("{path} is not scanned, so its allowance is dead"));
        let hits = hits_for(source, needle).len();
        assert_eq!(
            hits, *allowed,
            "{path} should contain {allowed} occurrences of the needle, found {hits}"
        );
    }
}

/// R8 has no constant to grep: the behavioural rule is that nothing in `win-probes` may stop a
/// job, because a silent log is renewed or escalated, never terminated.
#[test]
fn the_health_probes_never_stop_a_job() {
    let sources = workspace_sources();
    let mut violations: Vec<String> = Vec::new();
    for (path, source) in &sources {
        if !path.starts_with("crates/win-probes/src/") {
            continue;
        }
        for (rule, needle) in [
            (
                "R8 the probes must not kill a quiet job",
                concat!("Terminate", "Process"),
            ),
            (
                "R8 the probes must not kill a quiet job",
                concat!("Terminate", "JobObject"),
            ),
            ("R8 the probes must not kill a quiet job", ".terminate("),
        ] {
            for line in hits_for(source, needle) {
                violations.push(format!("{path}:{line}: {rule} ({needle})"));
            }
        }
    }
    assert!(
        violations.is_empty(),
        "redline violations:\n{}",
        violations.join("\n")
    );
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
    assert!(!broker.contains(concat!("Create", "JobObject")));
    assert!(!broker.contains(concat!("AssignProcess", "ToJobObject")));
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

/// Assert the comment stripper keeps code and drops prose, so the scan cannot be fooled.
#[test]
fn the_comment_stripper_drops_prose_and_keeps_code() {
    let source = concat!(
        "let a = \"// not a comment\"; let b = NEEDLE; // trailing NEEDLE\n",
        "/// doc NEEDLE\n",
        "/* block NEEDLE\n   still NEEDLE */ let c = 1;\n",
        "let d = r#\"raw NEEDLE\"#; // NEEDLE\n",
    );
    let stripped = strip_comments(source);
    assert_eq!(
        stripped.lines().count(),
        source.lines().count(),
        "line numbers must survive the strip"
    );
    assert_eq!(
        hits_for(&stripped, "NEEDLE"),
        vec![1, 5],
        "only code occurrences survive: {stripped:?}"
    );
}

/// How a path may contain a needle.
fn allowance_for(path: &str, needle: &str) -> usize {
    OWNERS
        .iter()
        .filter(|(owner, owned, _)| *owner == path && *owned == needle)
        .map(|(_, _, count)| *count)
        .sum()
}

/// One-based line numbers of every occurrence of `needle`.
fn hits_for(source: &str, needle: &str) -> Vec<usize> {
    let mut hits = Vec::new();
    let mut offset = 0usize;
    while let Some(found) = source[offset..].find(needle) {
        let at = offset + found;
        hits.push(source[..at].bytes().filter(|byte| *byte == b'\n').count() + 1);
        offset = at + needle.len();
    }
    hits
}

/// Every `crates/*/src/**/*.rs` file of the workspace, comment-stripped, path relative to the root.
fn workspace_sources() -> Vec<(String, String)> {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root: PathBuf = manifest
        .parent()
        .expect("crates directory")
        .parent()
        .expect("workspace root")
        .to_path_buf();
    let mut files: Vec<(String, String)> = Vec::new();
    let crates = root.join("crates");
    let entries = std::fs::read_dir(&crates).expect("workspace crates directory");
    for entry in entries {
        let src = entry.expect("crate entry").path().join("src");
        if src.is_dir() {
            collect_rust_files(&src, &root, &mut files);
        }
    }
    files.sort_by(|left, right| left.0.cmp(&right.0));
    files
}

/// Recursively collect `*.rs` files under `directory`.
fn collect_rust_files(directory: &Path, root: &Path, out: &mut Vec<(String, String)>) {
    let entries = std::fs::read_dir(directory).expect("crate source directory");
    for entry in entries {
        let path = entry.expect("source entry").path();
        if path.is_dir() {
            collect_rust_files(&path, root, out);
            continue;
        }
        if path.extension().and_then(|extension| extension.to_str()) != Some("rs") {
            continue;
        }
        let relative = path
            .strip_prefix(root)
            .expect("source file inside the workspace")
            .to_string_lossy()
            .replace('\\', "/");
        let source = std::fs::read_to_string(&path).expect("readable source file");
        out.push((relative, strip_comments(&source)));
    }
}

/// Replace every comment byte with a space, keeping newlines so line numbers stay exact.
///
/// String and raw-string contents are *not* stripped: a needle inside a literal is still a needle in
/// the source, and this module assembles its own needles from fragments instead of hiding them.
fn strip_comments(source: &str) -> String {
    #[derive(Clone, Copy)]
    enum State {
        Normal,
        Line,
        Block(usize),
        Quoted,
        RawString(usize),
    }

    let bytes = source.as_bytes();
    let mut output = bytes.to_vec();
    let mut state = State::Normal;
    let mut index = 0usize;
    while index < bytes.len() {
        let byte = bytes[index];
        match state {
            State::Normal => {
                if byte == b'/' && bytes.get(index + 1) == Some(&b'/') {
                    output[index] = b' ';
                    output[index + 1] = b' ';
                    state = State::Line;
                    index += 2;
                    continue;
                }
                if byte == b'/' && bytes.get(index + 1) == Some(&b'*') {
                    output[index] = b' ';
                    output[index + 1] = b' ';
                    state = State::Block(1);
                    index += 2;
                    continue;
                }
                if byte == b'"' {
                    state = State::Quoted;
                    index += 1;
                    continue;
                }
                if byte == b'r' {
                    if let Some(hashes) = raw_string_open(bytes, index) {
                        state = State::RawString(hashes);
                        index += 2 + hashes;
                        continue;
                    }
                }
                index += 1;
            }
            State::Line => {
                if byte == b'\n' {
                    state = State::Normal;
                } else {
                    output[index] = b' ';
                }
                index += 1;
            }
            State::Block(depth) => {
                if byte == b'/' && bytes.get(index + 1) == Some(&b'*') {
                    output[index] = b' ';
                    output[index + 1] = b' ';
                    state = State::Block(depth + 1);
                    index += 2;
                    continue;
                }
                if byte == b'*' && bytes.get(index + 1) == Some(&b'/') {
                    output[index] = b' ';
                    output[index + 1] = b' ';
                    state = if depth <= 1 { State::Normal } else { State::Block(depth - 1) };
                    index += 2;
                    continue;
                }
                if byte != b'\n' {
                    output[index] = b' ';
                }
                index += 1;
            }
            State::Quoted => {
                if byte == b'\\' {
                    index += 2;
                    continue;
                }
                if byte == b'"' {
                    state = State::Normal;
                }
                index += 1;
            }
            State::RawString(hashes) => {
                if byte == b'"' && raw_string_closes(bytes, index + 1, hashes) {
                    state = State::Normal;
                    index += 1 + hashes;
                    continue;
                }
                index += 1;
            }
        }
    }
    String::from_utf8(output).expect("stripped source stays valid UTF-8")
}

/// Hash count when a raw string opens at `index` (`r"`, `r#"`, ...), else `None`.
fn raw_string_open(bytes: &[u8], index: usize) -> Option<usize> {
    let mut hashes = 0usize;
    let mut cursor = index + 1;
    while bytes.get(cursor) == Some(&b'#') {
        hashes += 1;
        cursor += 1;
    }
    if bytes.get(cursor) == Some(&b'"') {
        Some(hashes)
    } else {
        None
    }
}

/// True when a raw string with `hashes` hashes closes at `index` (`"` followed by the hashes).
fn raw_string_closes(bytes: &[u8], index: usize, hashes: usize) -> bool {
    (0..hashes).all(|offset| bytes.get(index + offset) == Some(&b'#'))
}

/// Look up one embedded source by name.
fn source(name: &str) -> &'static str {
    SOURCES
        .iter()
        .find(|(path, _)| *path == name)
        .map(|(_, text)| *text)
        .unwrap_or_else(|| panic!("{name} is not scanned; add it to SOURCES"))
}
