//! Optional, on-demand probes (wave 4): process working sets and declared file stamps.
//!
//! Neither probe runs on the default periodic path: `memory_probe` is called only when
//! `query_health.probes.memory` is true or when the daemon runs with `--probe-memory`, and
//! `files_probe` only for paths requested explicitly or declared in a job's `progress_contract`.
//! Both return plain JSON values so the caller can embed them in the health record verbatim.
//! Every probe is read-only and degrades per item: a dead or inaccessible pid is skipped and a
//! missing file reports `exists: false`, never an error.

use std::time::UNIX_EPOCH;

use serde_json::{json, Value};

/// Working-set memory of the live job processes.
///
/// Shape: `{ "working_set_bytes": u64, "processes": [{ "pid": u32, "working_set_bytes": u64 }] }`.
/// `working_set_bytes` is the sum over the processes that answered; duplicate pids are counted
/// once and pids that exited or refuse access are skipped. `now_ms` is part of the fixed caller
/// signature (the health record carries its own `sampled_at_ms`); it is not echoed into the shape.
pub fn memory_probe(process_ids: &[u32], now_ms: i64) -> Value {
    let _ = now_ms;
    let mut processes: Vec<Value> = Vec::new();
    let mut total: u64 = 0;
    let mut seen: Vec<u32> = Vec::with_capacity(process_ids.len());
    for &pid in process_ids {
        if seen.contains(&pid) {
            continue;
        }
        seen.push(pid);
        if let Ok(bytes) = win_ffi::psapi::working_set_bytes(pid) {
            total = total.saturating_add(bytes);
            processes.push(json!({ "pid": pid, "working_set_bytes": bytes }));
        }
    }
    json!({
        "working_set_bytes": total,
        "processes": processes,
    })
}

/// Metadata stamps for the declared files (len + modified time).
///
/// Shape: `[{ "path": str, "exists": bool, "size_bytes": u64, "modified_at_ms": i64 | null }]`.
/// A missing or unreadable path reports `exists: false`, `size_bytes: 0`, `modified_at_ms: null`.
/// `now_ms` is part of the fixed caller signature and is not echoed into the shape.
pub fn files_probe(paths: &[String], now_ms: i64) -> Value {
    let _ = now_ms;
    let items: Vec<Value> = paths.iter().map(|path| file_stamp(path)).collect();
    Value::Array(items)
}

/// One file stamp as the JSON object shared by `files_probe`.
pub fn file_stamp(path: &str) -> Value {
    match std::fs::metadata(path) {
        Ok(metadata) => json!({
            "path": path,
            "exists": true,
            "size_bytes": metadata.len(),
            "modified_at_ms": metadata
                .modified()
                .ok()
                .map(unix_ms_from_system_time),
        }),
        Err(_) => json!({
            "path": path,
            "exists": false,
            "size_bytes": 0u64,
            "modified_at_ms": Value::Null,
        }),
    }
}

/// Unix epoch milliseconds of a `SystemTime`; pre-epoch times clamp to 0.
fn unix_ms_from_system_time(time: std::time::SystemTime) -> i64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_millis().min(i64::MAX as u128) as i64,
        Err(_) => 0,
    }
}

/// `(exists, size_bytes, modified_at_ms)` of one path, used by the progress-contract probe.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FileStamp {
    /// True when the path resolves to metadata.
    pub exists: bool,
    /// File length in bytes (`0` when missing).
    pub size_bytes: u64,
    /// Last write time in Unix milliseconds (`None` when missing or unreadable).
    pub modified_at_ms: Option<i64>,
}

/// Read the stamp of one declared path without building JSON.
pub fn read_file_stamp(path: &str) -> FileStamp {
    match std::fs::metadata(path) {
        Ok(metadata) => FileStamp {
            exists: true,
            size_bytes: metadata.len(),
            modified_at_ms: metadata
                .modified()
                .ok()
                .map(unix_ms_from_system_time),
        },
        Err(_) => FileStamp::default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "dsh-win-probes-optional-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("scratch dir");
        dir
    }

    #[test]
    fn memory_probe_reports_the_own_process_and_skips_dead_pids() {
        let own = std::process::id();
        let value = memory_probe(&[own, u32::MAX, own], 1234);
        let total = value["working_set_bytes"].as_u64().expect("total");
        assert!(total > 0, "own working set must be positive: {value}");
        let processes = value["processes"].as_array().expect("processes array");
        assert_eq!(processes.len(), 1, "duplicate and dead pids filtered: {value}");
        assert_eq!(processes[0]["pid"], json!(own));
        assert_eq!(processes[0]["working_set_bytes"].as_u64(), Some(total));
        // Exact shape: only the two documented keys.
        let keys: Vec<&String> = value.as_object().expect("object").keys().collect();
        assert_eq!(keys, vec!["processes", "working_set_bytes"]);
    }

    #[test]
    fn memory_probe_of_no_processes_is_an_empty_zero_shape() {
        let value = memory_probe(&[], 0);
        assert_eq!(value, json!({"working_set_bytes": 0, "processes": []}));
    }

    #[test]
    fn files_probe_reports_present_and_missing_paths() {
        let dir = scratch("files");
        let present = dir.join("progress.txt");
        std::fs::write(&present, b"0123456789ab").expect("write marker");
        let missing = dir.join("never-written.txt");
        let paths = vec![present.to_string_lossy().to_string(), missing.to_string_lossy().to_string()];
        let value = files_probe(&paths, 99);
        let items = value.as_array().expect("array");
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["path"], json!(paths[0]));
        assert_eq!(items[0]["exists"], json!(true));
        assert_eq!(items[0]["size_bytes"], json!(12));
        assert!(items[0]["modified_at_ms"].as_i64().unwrap_or(0) > 0, "{}", items[0]);
        assert_eq!(items[1]["path"], json!(paths[1]));
        assert_eq!(items[1]["exists"], json!(false));
        assert_eq!(items[1]["size_bytes"], json!(0));
        assert!(items[1]["modified_at_ms"].is_null(), "{}", items[1]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_file_stamp_matches_the_json_probe() {
        let dir = scratch("stamp");
        let path = dir.join("f.bin");
        std::fs::write(&path, b"abc").expect("write");
        let text = path.to_string_lossy().to_string();
        let stamp = read_file_stamp(&text);
        let value = file_stamp(&text);
        assert!(stamp.exists);
        assert_eq!(stamp.size_bytes, 3);
        assert_eq!(stamp.modified_at_ms, value["modified_at_ms"].as_i64());
        assert_eq!(read_file_stamp(&dir.join("absent").to_string_lossy()), FileStamp::default());
        let _ = std::fs::remove_dir_all(&dir);
    }
}