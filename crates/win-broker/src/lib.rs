//! Atomic Job membership, the helper broker, and the log quota for the Windows sidecar.
//!
//! Three pieces, one per contract section:
//!
//! - [`spawn`]: `CreateProcessW` through `STARTUPINFOEXW` with `PROC_THREAD_ATTRIBUTE_JOB_LIST`,
//!   so a child is *born* inside its Job (contract R5). The `CREATE_SUSPENDED` +
//!   `AssignProcessToJobObject` sequence is refused on this path: a suspended child that escapes
//!   between the two calls runs uncontained.
//! - [`logsink`]: one blocking reader thread per job pipe; appends to the job log, honours
//!   `output_bytes_cap`, and reports `LogEvent::Quota` exactly once while draining to EOF.
//! - [`broker`]: the `--broker-worker` line protocol. Duplicate the three stdio handles, create the
//!   child with `PARENT_PROCESS` + `HANDLE_LIST`, then close the duplicates immediately.
//!
//! Kernel redlines are audited by a test that greps this crate's own sources (see `audit.rs`), so
//! a forbidden constant cannot come back without failing `cargo test`.
//!
//! Privacy: this crate contains no user paths, host names or private channel names.

pub mod broker;
pub mod conpty_spawn;
pub mod error;
pub mod fence;
pub mod logsink;
pub mod spawn;

#[cfg(test)]
mod audit;

pub use broker::{
    broker_is_job_free, filter_stdio, plan_request, run_broker_worker, run_worker_with,
    BrokerReply, BrokerRequest, BrokerSpawnPlan,
};
pub use conpty_spawn::{
    close_conpty_on_thread, conpty_creation_flags, interrupt_conpty, spawn_conpty, SpawnedConpty,
    CONPTY_INTERRUPT_BYTE,
};
pub use error::BrokerError;
pub use logsink::{LogEvent, LogSink, READ_CHUNK_BYTES};
pub use spawn::{
    default_creation_flags, managed_job, spawn_atomic, spawn_with_flags, SpawnRequest,
    SpawnedProcess, CONHOST_IN_JOB_NOTE,
};
