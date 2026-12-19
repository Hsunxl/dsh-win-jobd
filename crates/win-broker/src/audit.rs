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
//!    `PARENT_PROCESS`, the refused suspend/assign dance, the ConPTY interrupt byte and the
//!    pipes-only log quota - is exercised through the public API: the flag sets and plans the
//!    spawn actually receives, the refusal each forbidden option returns, and a log file read
//!    while the sink still holds it. A `contains` check on the source is *not* used for these,
//!    because prose alone satisfies it (the `CREATE_NO_WINDOW` claim was documented as a default
//!    flag while the code omitted it, and a text scan still passed).
//!
//! Why the workspace walk instead of a fixed `include_str!` list: a fixed list silently stops
//! covering files that are added later, which is exactly how a redline comes back. The walk is
//! rooted at this crate manifest directory, so it reads the same tree the build just compiled.
//!
//! Every forbidden needle is assembled from fragments: this file is one of the scanned sources, so a
//! literal copy of a forbidden constant here would trip the very check it implements (the same
//! technique `scripts/privacy-audit.mjs` uses).

use std::path::{Path, PathBuf};

use win_ffi::sys;

/// `(file name, embedded source)` for the win-broker files the structural checks read.
///
/// Only the *negative* checks (a redline that must be absent) read sources, and they read the
/// comment-stripped text, so a doc comment cannot satisfy or break them.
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
        "crates/dsh-win-jobd/src/stop.rs",
        concat!("GenerateConsole", "CtrlEvent"),
        1,
    ),
    ("crates/dsh-win-jobd/src/stop.rs", concat!("CTRL_C_", "EVENT"), 1),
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
        "crates/jobd-proto/src/types.rs",
        "crates/win-ffi/src/sys.rs",
        "crates/win-ffi/src/process.rs",
        "crates/win-ffi/src/snapshot.rs",
        "crates/win-broker/src/broker.rs",
        "crates/win-broker/src/spawn.rs",
        "crates/win-probes/src/sample.rs",
        "crates/dsh-win-jobd/src/stop.rs",
        "crates/dsh-win-jobd/src/backend_win.rs",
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

/// R5/R4 asserted on the flag values and refusals the spawn path really produces.
///
/// A source scan cannot tell a default flag from a comment that names it, so every claim here is
/// read off the value `default_creation_flags` returns or the error a forbidden option returns.
#[test]
fn the_spawn_guards_hold_in_the_values_actually_passed() {
    let pipe = crate::spawn::default_creation_flags(jobd_proto::JobMode::Pipe);
    assert_eq!(
        pipe & sys::CREATE_SUSPENDED,
        0,
        "R5: the child must never start suspended"
    );
    assert_eq!(
        pipe & sys::CREATE_NEW_PROCESS_GROUP,
        sys::CREATE_NEW_PROCESS_GROUP,
        "R4: a pipe job needs its own process group for CTRL_BREAK_EVENT"
    );
    assert_eq!(
        pipe & sys::CREATE_NO_WINDOW,
        0,
        "a private console would swallow the polite stop"
    );
    assert_eq!(
        pipe & sys::CREATE_UNICODE_ENVIRONMENT,
        sys::CREATE_UNICODE_ENVIRONMENT
    );

    let conpty = crate::spawn::default_creation_flags(jobd_proto::JobMode::Conpty);
    assert_eq!(
        conpty & sys::CREATE_NEW_PROCESS_GROUP,
        0,
        "R4: no process group beside a pseudo console"
    );
    assert_eq!(conpty & sys::CREATE_NO_WINDOW, 0, "the pseudo console is the console");
    assert_eq!(
        crate::conpty_spawn::conpty_creation_flags(),
        conpty,
        "both spawn paths must agree on the flag set"
    );
    assert_eq!(
        crate::conpty_spawn::CONPTY_INTERRUPT_BYTE,
        0x03,
        "R4: the polite ConPTY stop is a single 0x03 byte"
    );

    let error = crate::spawn::spawn_with_flags(pipe_spawn_request(), sys::CREATE_SUSPENDED)
        .expect_err("R5: CREATE_SUSPENDED must be refused");
    assert!(error.is_invalid_request(), "{error}");

    let mut conpty_request = pipe_spawn_request();
    conpty_request.mode = jobd_proto::JobMode::Conpty;
    let error = crate::spawn::spawn_with_flags(conpty_request, 0)
        .expect_err("R4: a ConPTY job must go through spawn_conpty");
    assert!(error.is_invalid_request(), "{error}");
}

/// A request whose only interesting property is that it never reaches `CreateProcessW` here.
fn pipe_spawn_request() -> crate::spawn::SpawnRequest {
    crate::spawn::SpawnRequest {
        command: "cmd /c exit 0".to_string(),
        cwd: std::env::temp_dir(),
        env: Vec::new(),
        job: win_ffi::job::JobObject::anonymous().expect("job"),
        mode: jobd_proto::JobMode::Pipe,
    }
}

/// R5 asserted on the Job object the spawn path creates: kill-on-close is read back from the kernel.
///
/// `managed_job` is the only way a managed child gets its Job, so querying the created object is the
/// behaviour that matters: without `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` a sidecar crash would leave
/// the tree running, and a `contains("kill_on_close")` scan would still pass on a comment.
#[test]
fn the_managed_job_is_kill_on_close() {
    let job = crate::spawn::managed_job().expect("managed job");
    let limits = job.extended_limit().expect("query limits");
    assert_ne!(
        limits.BasicLimitInformation.LimitFlags & sys::JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        0,
        "R5: the tree must die with the last Job handle"
    );
    // R1/R3: kill-on-close is the *only* limit. An exact comparison also proves absence of the
    // time, memory and breakaway flags whose constants `win-ffi` deliberately does not define.
    assert_eq!(
        limits.BasicLimitInformation.LimitFlags,
        sys::JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        "R1/R3: no time, memory or breakaway flag may ride along"
    );
    drop(job);
}

/// R5 asserted on the plans the broker builds: handle filtering, `JOB_LIST` and the forced
/// `EXTENDED_STARTUPINFO_PRESENT`.
#[test]
fn the_broker_guards_hold_in_the_plans_it_builds() {
    // Only live, distinct handles may reach `HANDLE_LIST`: null, pseudo and repeated values drop.
    assert_eq!(crate::broker::filter_stdio(&[4, 5, 6]).len(), 3);
    assert_eq!(
        crate::broker::filter_stdio(&[0, -1, 4]).len(),
        1,
        "R5: the null handle and every pseudo handle are filtered"
    );
    assert_eq!(
        crate::broker::filter_stdio(&[4, 4, 5]).len(),
        2,
        "R5: repeats are filtered"
    );

    // The broker never invents a Job; it forwards exactly the handle the request names.
    assert!(crate::broker::job_list_for(0).expect("no job").is_empty());
    assert!(
        crate::broker::job_list_for(-1).is_err(),
        "R5: a pseudo handle is not a Job object"
    );
    assert_eq!(crate::broker::job_list_for(42).expect("job").len(), 1);

    let (read_a, write_a) = win_ffi::pipe::create_pipe(0, false).expect("pipe a");
    let (read_b, _write_b) = win_ffi::pipe::create_pipe(0, false).expect("pipe b");
    let request = crate::broker::BrokerRequest {
        command: "cmd /c exit 0".to_string(),
        cwd: None,
        env: None,
        job_handle: 0,
        stdio: [read_a.raw() as i64, write_a.raw() as i64, read_b.raw() as i64],
        flags: 0,
    };
    let plan = crate::broker::plan_request(&request).expect("plan");
    assert_eq!(
        plan.flags & sys::EXTENDED_STARTUPINFO_PRESENT,
        sys::EXTENDED_STARTUPINFO_PRESENT,
        "R5: JOB_LIST needs an extended startup attribute list"
    );
    assert_eq!(plan.stdio.len(), 3);
    assert!(plan.job_list.is_empty(), "no Job was named");

    // 待确认3: the request carries integers, so a value that is not an open handle must be refused
    // here rather than inside `CreateProcessW`.
    let mut forged = request.clone();
    forged.stdio = [1, 2, 3];
    let error = crate::broker::plan_request(&forged).expect_err("forged stdio must be refused");
    assert!(error.is_invalid_request(), "{error}");

    let mut suspended = request.clone();
    suspended.flags = sys::CREATE_SUSPENDED;
    let error = crate::broker::plan_request(&suspended).expect_err("suspend must be refused");
    assert!(error.is_invalid_request(), "{error}");
}

/// The log quota's share mode asserted on the file, not on the constant that names it: a reader
/// must see the bytes while the sink still holds the write handle.
#[test]
fn the_log_file_stays_readable_while_the_sink_writes_it() {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "win-broker-audit-{}-{stamp}",
        std::process::id()
    ));
    let path = dir.join("share.log");
    let (reader, writer) = win_ffi::pipe::create_pipe(0, false).expect("pipe");
    let (tx, _rx) = std::sync::mpsc::channel();
    let sink = crate::logsink::LogSink::start(reader, &path, 1024, tx).expect("sink");
    win_ffi::pipe::write(writer.handle(), b"hello", None).expect("write");

    let mut waited = 0u32;
    while sink.total_bytes() < 5 && waited < 200 {
        std::thread::sleep(std::time::Duration::from_millis(10));
        waited += 1;
    }
    assert_eq!(sink.total_bytes(), 5, "the sink must write what the child sent");

    // Still holding the write handle: a plain reader must still be allowed in.
    let text = std::fs::read_to_string(&path).expect("R5: the log must stay readable while written");
    assert!(text.contains("hello"), "{text:?}");

    drop(writer);
    sink.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

/// Assert the broker never joins or creates a Job of its own (no nesting, no self-assignment).
///
/// The negative half is read from comment-stripped code: prose may explain the redline, code may not
/// break it.
#[test]
fn the_broker_never_creates_a_job_of_its_own() {
    let broker = strip_comments(source("src/broker.rs"));
    assert!(!broker.contains(concat!("Create", "JobObject")));
    assert!(!broker.contains(concat!("AssignProcess", "ToJobObject")));
    assert!(!broker.contains("JobObject::anonymous"));
    assert!(!strip_comments(source("src/logsink.rs")).contains("JobObject"));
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
        mode: jobd_proto::JobMode::Pipe,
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
