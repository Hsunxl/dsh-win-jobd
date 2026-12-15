//! win-probes: multi-signal, read-only health sampling for the sidecar (P1-A).
//!
//! Two independent, std-only pieces:
//! - [`sample`]: per-job sampling of Job-object accounting, root handle count, listening ports,
//!   wait-chain cycle flag and console echo state. Every dimension degrades on its own to
//!   `None`/zero with a note; a broken probe never fails the whole sample.
//! - [`novelty`]: the sliding-window log-template novelty tracker behind `drain3_novelty`.
//!
//! Contract R7/R8: this crate only samples. It never signals, suspends or terminates a process,
//! and it contains no `TerminateProcess`/`TerminateJobObject` call site, so stdout silence alone
//! can never escalate into a kill.
//!
//! Privacy: no user paths, host names or private channel names appear here.

pub mod novelty;
pub mod optional;
pub mod sample;

pub use novelty::{
    novelty_tracker, template_line, NoveltyTracker, DEFAULT_WINDOW_BYTES, DEFAULT_WINDOW_LINES,
};
pub use optional::{
    file_stamp, files_probe, memory_probe, read_file_stamp, FileStamp,
};
pub use sample::{
    echo_input_disabled, sample_tree, sample_tree_detailed, sample_tree_with_notes,
    wct_cycle_for_thread, wct_tree_walk, SampleOutcome, WctTreeWalk, MAX_LISTENING_PORTS,
    MAX_WCT_THREADS,
};
