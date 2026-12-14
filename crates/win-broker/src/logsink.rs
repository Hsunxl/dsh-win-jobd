//! Log quota: one blocking reader thread per job stream.
//!
//! The reader loops on a synchronous `ReadFile`, appends to the job log, and enforces
//! `output_bytes_cap`. When the cap is reached the remaining bytes are counted and dropped,
//! `LogEvent::Quota` is sent **once**, and the loop keeps draining to EOF so the child never blocks
//! on a full pipe. Nothing here panics: a broken pipe, a closed handle, or a full disk all end the
//! loop with a `LogEvent::Ended` and an inspectable counter.
//!
//! The log file is opened with `FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE` so
//! `read_output` can serve the file while it is still being written, and so a rotation or a delete
//! never fails because the writer holds the handle.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::thread::JoinHandle;

use win_ffi::pipe::{self, IoStatus};
use win_ffi::sys::{self, Handle, OwnedHandle};

use crate::error::BrokerError;

/// Read size per `ReadFile` call. 64 KiB keeps the syscall/bytes ratio low on chatty jobs.
pub const READ_CHUNK_BYTES: usize = 64 * 1024;

/// Progress report emitted by a running [`LogSink`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogEvent {
    /// Cumulative bytes written to the log file after the most recent chunk.
    Bytes(u64),
    /// The byte cap was reached; sent exactly once per sink. The registry maps it to
    /// `ERR_OUTPUT_QUOTA` and `failure_class = quota`.
    Quota,
    /// The stream reached EOF (or an unrecoverable read error). `exit_code` is filled in by the
    /// settler that observed the process exit; the reader thread cannot know it.
    Ended {
        /// Process exit code, when the emitter knows it.
        exit_code: Option<i32>,
    },
}

/// Shared counters so the owner can read progress without joining the thread.
#[derive(Debug, Default)]
struct Counters {
    written: AtomicU64,
    dropped: AtomicU64,
    quota: AtomicBool,
    write_failed: AtomicBool,
}

/// A running log pump for one job stream.
#[derive(Debug)]
pub struct LogSink {
    counters: Arc<Counters>,
    thread: Option<JoinHandle<()>>,
    log_path: PathBuf,
}

impl LogSink {
    /// Open `log_path` for append and start draining `reader` into it.
    ///
    /// `reader` is the parent read end of the child stdout/stderr pipe. The sink takes ownership:
    /// the thread ends when the child closes its end, and then sends `LogEvent::Ended`.
    pub fn start(
        reader: OwnedHandle,
        log_path: &Path,
        cap: u64,
        tx: Sender<LogEvent>,
    ) -> Result<Self, BrokerError> {
        let file = open_append(log_path)?;
        let counters = Arc::new(Counters::default());
        let shared = Arc::clone(&counters);
        let thread = std::thread::Builder::new()
            .name("broker-log-sink".to_string())
            .spawn(move || pump(reader, file, cap, tx, shared))?;
        Ok(Self {
            counters,
            thread: Some(thread),
            log_path: log_path.to_path_buf(),
        })
    }

    /// Bytes actually written to the log file (never more than the cap).
    pub fn total_bytes(&self) -> u64 {
        self.counters.written.load(Ordering::Relaxed)
    }

    /// Bytes discarded because of the cap (or because the log file rejected a write).
    pub fn dropped_bytes(&self) -> u64 {
        self.counters.dropped.load(Ordering::Relaxed)
    }

    /// True once the cap was reached.
    pub fn quota_hit(&self) -> bool {
        self.counters.quota.load(Ordering::Relaxed)
    }

    /// True when the log file refused a write; the pump then keeps draining without writing.
    pub fn write_failed(&self) -> bool {
        self.counters.write_failed.load(Ordering::Relaxed)
    }

    /// Log path this sink appends to.
    pub fn log_path(&self) -> &Path {
        &self.log_path
    }

    /// Wait for the pump to reach EOF. Used by the settle path and by tests.
    pub fn wait(mut self) {
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for LogSink {
    fn drop(&mut self) {
        // Detach on drop: the pump ends by itself when the child closes its pipe. Joining here would
        // block a settle path on a live child. `wait` is the explicit join.
    }
}

/// Open (or create) the log file for append with sharing that keeps `read_output` working.
fn open_append(log_path: &Path) -> Result<OwnedHandle, BrokerError> {
    if let Some(parent) = log_path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let text = log_path
        .to_str()
        .ok_or_else(|| BrokerError::InvalidRequest("log path is not valid UTF-8".to_string()))?;
    let handle = pipe::create_file(
        text,
        sys::GENERIC_WRITE,
        sys::FILE_SHARE_READ | sys::FILE_SHARE_WRITE | sys::FILE_SHARE_DELETE,
        sys::OPEN_ALWAYS,
        sys::FILE_ATTRIBUTE_NORMAL,
        None,
    )?;
    pipe::set_file_pointer(handle.handle(), 0, sys::FILE_END)?;
    Ok(handle)
}

/// The reader loop: drain to EOF, write up to the cap, report progress without panicking.
fn pump(
    reader: OwnedHandle,
    file: OwnedHandle,
    cap: u64,
    tx: Sender<LogEvent>,
    counters: Arc<Counters>,
) {
    let mut buffer = vec![0u8; READ_CHUNK_BYTES];
    let mut written: u64 = 0;
    loop {
        match pipe::read(reader.handle(), &mut buffer, None) {
            Ok(IoStatus::Complete(0)) | Ok(IoStatus::Eof) => break,
            Ok(IoStatus::Complete(read)) => {
                let chunk = &buffer[..read];
                let room = cap.saturating_sub(written);
                let take = core::cmp::min(room, read as u64) as usize;
                if take > 0 && !counters.write_failed.load(Ordering::Relaxed) {
                    match write_all(file.handle(), &chunk[..take]) {
                        Ok(()) => {
                            written += take as u64;
                            counters.written.store(written, Ordering::Relaxed);
                            let _ = tx.send(LogEvent::Bytes(written));
                        }
                        Err(_) => counters.write_failed.store(true, Ordering::Relaxed),
                    }
                }
                let dropped_here = read - take;
                if dropped_here > 0 {
                    counters
                        .dropped
                        .fetch_add(dropped_here as u64, Ordering::Relaxed);
                    if !counters.quota.swap(true, Ordering::Relaxed) {
                        let _ = tx.send(LogEvent::Quota);
                    }
                }
            }
            // A synchronous pipe cannot report a pending read; refusing to spin is safer than
            // looping forever on a handle somebody made overlapped. A cancelled operation ends the
            // stream exactly like EOF.
            Ok(IoStatus::Pending) | Ok(IoStatus::Aborted) => break,
            // Broken pipe / closed handle is EOF for a reader, never an error to propagate.
            Err(_) => break,
        }
    }
    let _ = tx.send(LogEvent::Ended { exit_code: None });
}

/// Write every byte, mapped onto the sink error type.
fn write_all(handle: Handle, mut bytes: &[u8]) -> Result<(), BrokerError> {
    while !bytes.is_empty() {
        match pipe::write(handle, bytes, None)? {
            IoStatus::Complete(0) => {
                return Err(BrokerError::Io(std::io::Error::new(
                    ErrorKind::WriteZero,
                    "log write made no progress",
                )))
            }
            IoStatus::Complete(written) => bytes = &bytes[written..],
            IoStatus::Eof => {
                return Err(BrokerError::Io(std::io::Error::new(
                    ErrorKind::BrokenPipe,
                    "log file handle is closed",
                )))
            }
            IoStatus::Pending | IoStatus::Aborted => {
                return Err(BrokerError::Unsupported(
                    "log file reported a pending write".to_string(),
                ))
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use win_ffi::pipe::create_pipe;

    fn temp_log(name: &str) -> PathBuf {
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|value| value.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!("win-broker-{}-{stamp}", std::process::id()));
        dir.join(name)
    }

    fn produce(writer: OwnedHandle, total: usize) {
        let chunk = vec![b'x'; 4096];
        let mut left = total;
        while left > 0 {
            let take = core::cmp::min(left, chunk.len());
            match pipe::write(writer.handle(), &chunk[..take], None) {
                Ok(IoStatus::Complete(0)) | Ok(IoStatus::Eof) | Err(_) => break,
                Ok(IoStatus::Complete(written)) => left -= written,
                Ok(IoStatus::Pending) | Ok(IoStatus::Aborted) => break,
            }
        }
    }

    #[test]
    fn quota_is_reported_once_and_the_file_stops_at_the_cap() {
        let cap = 64 * 1024u64;
        let path = temp_log("quota.log");
        let (reader, writer) = create_pipe(0, false).expect("pipe");
        let (tx, rx) = std::sync::mpsc::channel();
        let sink = LogSink::start(reader, &path, cap, tx).expect("sink");
        let producer = std::thread::spawn(move || {
            produce(writer, 200 * 1024);
        });

        let mut quota_events = 0usize;
        let mut last_bytes = 0u64;
        let mut ended = false;
        for event in rx {
            match event {
                LogEvent::Quota => quota_events += 1,
                LogEvent::Bytes(total) => last_bytes = total,
                LogEvent::Ended { exit_code } => {
                    assert_eq!(exit_code, None);
                    ended = true;
                    break;
                }
            }
        }
        producer.join().expect("producer");

        assert!(ended, "the sink must always end with an Ended event");
        assert_eq!(quota_events, 1, "quota must be reported exactly once");
        assert_eq!(last_bytes, cap, "bytes reported must stop at the cap");
        assert_eq!(sink.total_bytes(), cap);
        assert_eq!(sink.dropped_bytes(), 200 * 1024 - cap);
        assert!(sink.quota_hit());
        assert!(!sink.write_failed());
        sink.wait();

        let size = std::fs::metadata(&path).expect("log metadata").len();
        assert_eq!(size, cap, "log on disk must not exceed the cap");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn under_the_cap_the_log_matches_the_stream() {
        let path = temp_log("complete.log");
        let (reader, writer) = create_pipe(0, false).expect("pipe");
        let (tx, rx) = std::sync::mpsc::channel();
        let sink = LogSink::start(reader, &path, 1024 * 1024, tx).expect("sink");
        let producer = std::thread::spawn(move || produce(writer, 100 * 1024));

        let mut quota_events = 0usize;
        for event in rx {
            match event {
                LogEvent::Quota => quota_events += 1,
                LogEvent::Ended { .. } => break,
                LogEvent::Bytes(_) => {}
            }
        }
        producer.join().expect("producer");

        assert_eq!(quota_events, 0);
        assert_eq!(sink.total_bytes(), 100 * 1024);
        assert_eq!(sink.dropped_bytes(), 0);
        sink.wait();
        assert_eq!(
            std::fs::metadata(&path).expect("log metadata").len(),
            100 * 1024
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn appending_to_an_existing_log_keeps_earlier_bytes() {
        let path = temp_log("append.log");
        std::fs::create_dir_all(path.parent().expect("parent")).expect("log dir");
        std::fs::write(&path, b"first-run").expect("seed");

        let (reader, writer) = create_pipe(0, false).expect("pipe");
        let (tx, rx) = std::sync::mpsc::channel();
        let sink = LogSink::start(reader, &path, 4096, tx).expect("sink");
        let producer = std::thread::spawn(move || produce(writer, 5));
        for event in rx {
            if matches!(event, LogEvent::Ended { .. }) {
                break;
            }
        }
        producer.join().expect("producer");
        sink.wait();

        let text = std::fs::read(&path).expect("log bytes");
        assert_eq!(&text[..9], b"first-run");
        assert_eq!(text.len(), 9 + 5);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_cap_of_zero_drops_everything_and_still_ends() {
        let path = temp_log("zero.log");
        let (reader, writer) = create_pipe(0, false).expect("pipe");
        let (tx, rx) = std::sync::mpsc::channel();
        let sink = LogSink::start(reader, &path, 0, tx).expect("sink");
        let producer = std::thread::spawn(move || produce(writer, 1024));
        let mut quota_events = 0usize;
        let mut ended = false;
        for event in rx {
            match event {
                LogEvent::Quota => quota_events += 1,
                LogEvent::Ended { .. } => {
                    ended = true;
                    break;
                }
                LogEvent::Bytes(_) => {}
            }
        }
        producer.join().expect("producer");
        assert!(ended);
        assert_eq!(quota_events, 1);
        assert_eq!(sink.total_bytes(), 0);
        sink.wait();
        assert_eq!(std::fs::metadata(&path).expect("log metadata").len(), 0);
        let _ = std::fs::remove_file(&path);
    }
}
