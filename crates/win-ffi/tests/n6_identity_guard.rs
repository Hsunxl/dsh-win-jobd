//! N6: a pid is never acted on without its identity triple.
//!
//! The stop path delivers a console control event to a process group and later waits for the booked
//! process objects. Both are pid-based, and pids are reusable, so the guard under test is
//! `identity_matches`: same pid plus same `(process_seq, creation_time)` or no action at all.

use win_ffi::process::{
    identity_matches, process_identity, spawn, ProcessIdentity, SpawnOptions,
};
use win_ffi::snapshot::{process_tree_members, wait_members_gone, TreeMember};

fn sleeper(millis: u64) -> win_ffi::process::ChildProcess {
    let command = format!("\"{}\" {millis}", env!("CARGO_BIN_EXE_ffi-sleeper"));
    spawn(&SpawnOptions::new(command)).expect("spawn ffi-sleeper")
}

#[test]
fn the_identity_triple_guards_a_live_pid() {
    let child = sleeper(20_000);
    let pid = child.pid;
    let identity = process_identity(pid).expect("identity of the live child");
    assert_eq!(identity.pid, pid);
    assert!(identity.process_seq > 0);
    assert!(identity.creation_time_100ns > 0);

    assert!(identity_matches(pid, identity), "the booked triple must match itself");

    let other_seq = ProcessIdentity {
        process_seq: identity.process_seq.wrapping_add(1),
        ..identity
    };
    assert!(!identity_matches(pid, other_seq), "a recycled pid must not match");

    let other_time = ProcessIdentity {
        creation_time_100ns: identity.creation_time_100ns.wrapping_add(1),
        ..identity
    };
    assert!(!identity_matches(pid, other_time), "a different creation time must not match");

    let other_pid = ProcessIdentity {
        pid: identity.pid.wrapping_add(1),
        ..identity
    };
    assert!(!identity_matches(pid, other_pid), "the triple must name the same pid");
    assert!(!identity_matches(0, identity), "pid 0 is never a bookable target");

    child.terminate(0).expect("terminate the child");
    let _ = child.wait(5_000);
}

#[test]
fn an_unreadable_identity_is_never_a_match() {
    // A pid far above anything the kernel hands out: no process object can answer for it, so the
    // unreadable branch is what has to decide, and the answer must be "do not act".
    let impossible = ProcessIdentity {
        pid: 0xFFFF_FFF0,
        process_seq: 1,
        creation_time_100ns: 1,
    };
    assert!(
        !identity_matches(impossible.pid, impossible),
        "a pid with no process object must never match"
    );
    assert!(
        wait_members_gone(
            &[TreeMember {
                pid: impossible.pid,
                identity: impossible,
            }],
            100,
        )
        .expect("wait"),
        "an unreadable member counts as gone"
    );

    // The same rule for a real process: once it exited and its handles are closed, the booked
    // triple stops matching, so no later signal can be aimed at it.
    let child = sleeper(1);
    let pid = child.pid;
    let identity = process_identity(pid).expect("identity while alive");
    assert!(identity_matches(pid, identity));
    let _ = child.wait(5_000);
    drop(child);
    assert!(
        wait_members_gone(&[TreeMember { pid, identity }], 5_000).expect("wait"),
        "an exited member must end up gone"
    );
    assert!(
        !identity_matches(pid, identity),
        "a released process object must not match its old triple"
    );
}

#[test]
fn the_tree_walk_only_returns_verified_members() {
    let child = sleeper(20_000);
    let pid = child.pid;
    let identity = process_identity(pid).expect("identity");

    let members = process_tree_members(pid, identity);
    assert!(
        members.iter().any(|member| member.pid == pid),
        "the booked root must be part of its own tree"
    );
    assert_eq!(members[0].identity, identity);
    assert_eq!(members[0].pid, pid);

    // A stale root triple means the pid belongs to somebody else: the walk returns nothing instead
    // of a tree the caller would signal.
    let stale = ProcessIdentity {
        process_seq: identity.process_seq.wrapping_add(1),
        ..identity
    };
    assert!(process_tree_members(pid, stale).is_empty());

    // A live member is not gone, so the wait must time out instead of claiming success.
    assert!(!wait_members_gone(&members, 30).expect("wait"));

    // The recycling rule: a pid that now carries a different triple is gone, whatever it points at.
    let recycled = TreeMember {
        pid,
        identity: ProcessIdentity {
            creation_time_100ns: identity.creation_time_100ns.wrapping_add(1),
            ..identity
        },
    };
    assert!(
        wait_members_gone(&[recycled], 50).expect("wait"),
        "a member whose triple changed counts as gone"
    );

    child.terminate(0).expect("terminate the child");
    let _ = child.wait(5_000);
}
