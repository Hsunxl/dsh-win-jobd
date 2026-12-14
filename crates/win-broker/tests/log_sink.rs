//! Log quota tests over real anonymous pipes.
//!
//! The cap is deliberately small (64 KiB) so the quota path is exercised by 200 KiB of output instead
//! of a gigabyte, and every assertion is about observable state: events on the channel, bytes on disk,
//! counters on the sink.

use std::path::PathBuf;
use std::sync::mpsc;
use std::time::{SystemTime, UNIX_EPOCH};

use win_broker::{LogEvent, LogSink};
use win_ffi::pipe::{self, create_pipe, IoStatus};
use win_ffi::sys::OwnedHandle;

fn log_path(name: &str) -> PathBuf {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_nanos())
        .unwrap_or(0);
    std::env::temp_dir()
        .join(format!("win-broker-test-{}-{stamp}", std::process::id()))
        .join(name)
}

/// Push `total` bytes into the pipe from a background thread so the sink can drain.
fn produce(writer: OwnedHandle, total: usize) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let chunk = vec![b'x'; 4096];
        let mut left = total;
        while left > 0 {
            let take = core::cmp::min(left, chunk.len());
            match pipe::write(writer.handle(), &chunk[..take], None) {
                Ok(IoStatus::Complete(0))
                | Ok(IoStatus::Eof)
                | Ok(IoStatus::Pending)
                | Ok(IoStatus::Aborted)
                | Err(_) => break,
                Ok(IoStatus::Complete(written)) => left -= written,
            }
        }
    })
}

#[test]
fn quota_fires_once_and_the_log_stops_at_the_cap() {
    let cap = 64 * 1024u64;
    let total = 200 * 1024usize;
    let path = log_path("quota.log");
    let (reader, writer) = create_pipe(0, false).expect("pipe");
    let (tx, rx) = mpsc::channel();
    let sink = LogSink::start(reader, &path, cap, tx).expect("sink");
    let producer = produce(writer, total);

    let mut quota_events = 0usize;
    let mut last_bytes = 0u64;
    let mut ended = false;
    for event in rx {
        match event {
            LogEvent::Quota => quota_events += 1,
            LogEvent::Bytes(written) => last_bytes = written,
            LogEvent::Ended { exit_code } => {
                assert_eq!(exit_code, None, "the reader thread cannot know the exit code");
                ended = true;
                break;
            }
        }
    }
    producer.join().expect("producer");

    assert!(ended, "the sink must always end with an Ended event");
    assert_eq!(quota_events, 1, "quota must be reported exactly once");
    assert_eq!(last_bytes, cap, "the byte counter must stop at the cap");
    assert_eq!(sink.total_bytes(), cap);
    assert_eq!(sink.dropped_bytes(), (total as u64) - cap);
    assert!(sink.quota_hit());
    assert!(!sink.write_failed());
    sink.wait();

    let size = std::fs::metadata(&path).expect("log metadata").len();
    assert_eq!(size, cap, "the log on disk must not exceed the cap");
    let _ = std::fs::remove_file(&path);
}

#[test]
fn under_the_cap_the_log_matches_the_stream() {
    let path = log_path("complete.log");
    let (reader, writer) = create_pipe(0, false).expect("pipe");
    let (tx, rx) = mpsc::channel();
    let sink = LogSink::start(reader, &path, 1024 * 1024, tx).expect("sink");
    let producer = produce(writer, 100 * 1024);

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
    assert!(!sink.quota_hit());
    sink.wait();
    assert_eq!(
        std::fs::metadata(&path).expect("log metadata").len(),
        100 * 1024
    );
    let _ = std::fs::remove_file(&path);
}

#[test]
fn appending_to_an_existing_log_keeps_the_earlier_bytes() {
    let path = log_path("append.log");
    std::fs::create_dir_all(path.parent().expect("parent")).expect("log directory");
    std::fs::write(&path, b"first-run").expect("seed");

    let (reader, writer) = create_pipe(0, false).expect("pipe");
    let (tx, rx) = mpsc::channel();
    let sink = LogSink::start(reader, &path, 4096, tx).expect("sink");
    let producer = produce(writer, 5);
    for event in rx {
        if matches!(event, LogEvent::Ended { .. }) {
            break;
        }
    }
    producer.join().expect("producer");
    sink.wait();

    let bytes = std::fs::read(&path).expect("log bytes");
    assert_eq!(&bytes[..9], b"first-run");
    assert_eq!(bytes.len(), 9 + 5);
    let _ = std::fs::remove_file(&path);
}

#[test]
fn a_zero_cap_drops_everything_and_still_ends() {
    let path = log_path("zero.log");
    let (reader, writer) = create_pipe(0, false).expect("pipe");
    let (tx, rx) = mpsc::channel();
    let sink = LogSink::start(reader, &path, 0, tx).expect("sink");
    let producer = produce(writer, 1024);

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
