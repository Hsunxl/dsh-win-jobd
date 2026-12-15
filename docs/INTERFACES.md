# Cross-crate interfaces (wave 1, frozen for the fan-out)

crates/dsh-win-jobd compiles against exactly these signatures. Sibling crates may add more,
but changing these is a breaking change for the integrator.

## win_ffi (landed, 44 tests)

- job::{JobObject, JobLimits, CpuRateLimit, create, assign, set_info, query_info, terminate, is_in_job, active_processes, query_basic_accounting, query_basic_and_io, io_counters}
- process::{SpawnOptions, ChildProcess, AttributeList, EnvironmentBlock, ProcessIdentity, spawn, spawn_with_attributes, process_identity, identity_from_handle, duplicate_handle}
- pipe::{NamedPipeOptions, create_named_pipe, connect_named_pipe, connect_to_named_pipe, read, write, get_overlapped_result, cancel_io, create_pipe, SecurityDescriptor}
- iocp::{CompletionPort, CompletionPacket, JobNotification, get_queued, JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO}
- conpty::{PseudoConsole, create, resize, close}；wct::{WaitChainSession, thread_wait_chain}
- sqlite::{Db, Stmt, Step, open, exec, prepare, journal_mode, set_journal_mode, busy_timeout, bind_*, step, column_*}
- timer::Timer；ntdll::process_sequence_number；tcp::listening_ports_for_pid；rm::{RestartManager, holders_of_file}；token::user_sid_string

## win_broker (W1 owns)

```rust
pub struct SpawnRequest {
    pub command: String,
    pub cwd: std::path::PathBuf,
    pub env: Vec<(String, String)>,
    pub job: win_ffi::job::JobObject,
    pub mode: jobd_proto::JobMode,
}

pub struct SpawnedProcess {
    pub pid: u32,
    pub identity: win_ffi::process::ProcessIdentity,
    pub job: win_ffi::job::JobObject,
    /// Handle to the child, so the exit code survives a child that exits immediately.
    pub process: win_ffi::sys::OwnedHandle,
    pub stdout: win_ffi::sys::OwnedHandle,
    pub stderr: win_ffi::sys::OwnedHandle,
}

pub fn spawn_atomic(req: SpawnRequest) -> Result<SpawnedProcess, BrokerError>;

pub enum LogEvent { Bytes(u64), Quota, Ended { exit_code: Option<i32> } }

pub struct LogSink;
impl LogSink {
    pub fn start(
        reader: win_ffi::sys::OwnedHandle,
        log_path: &std::path::Path,
        cap: u64,
        tx: std::sync::mpsc::Sender<LogEvent>,
    ) -> Result<Self, BrokerError>;
}

pub fn run_broker_worker(
    requests: impl std::io::BufRead + Send,
    replies: impl std::io::Write + Send,
) -> Result<(), BrokerError>;

/// Spawn reply: the helper duplicates the child into the caller's handle table before dropping its
/// own, and returns that caller-side value as `BrokerReply.process_handle`.
pub struct PipeSpawned { pub reply: BrokerReply, pub process: Option<win_ffi::sys::OwnedHandle> }
```

## win_probes (W2 owns)

```rust
pub fn sample_tree(job: &win_ffi::job::JobObject, root_pid: u32, now_ms: i64) -> jobd_proto::HealthSample;
pub fn novelty_tracker() -> NoveltyTracker;
impl NoveltyTracker { pub fn push_line(&mut self, line: &str); pub fn novelty(&self) -> f64; }

/// Bounded wait-chain walk over the job's threads (at most `MAX_WCT_THREADS = 8`).
pub struct WctTreeWalk { pub threads_walked: usize, pub threads_total: usize, pub processes: usize, pub cycle: Option<bool>, pub note: String }
pub fn wct_tree_walk(job: &win_ffi::job::JobObject, root_pid: u32) -> WctTreeWalk;
```

Supporting bindings added in wave 3:

```rust
// win_ffi::snapshot
pub struct ThreadEntry32 { pub thread_id: u32, pub owner_pid: u32, /* ... */ }
pub fn threads() -> Vec<ThreadEntry32>;
pub fn thread_ids_for_processes(pids: &[u32]) -> Vec<u32>;
// win_ffi::wct
impl WaitChainSession { pub fn walk_threads(&self, thread_ids: &[u32], flags: u32) -> Vec<(u32, Win32Result<WaitChain>)>; }
```
