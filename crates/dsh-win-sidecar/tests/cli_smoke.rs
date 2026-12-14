//! CLI smoke tests for `docs/SIDECAR_CLI.md`, driven through the real binary.
//!
//! Exit codes are contractual: `0` clean shutdown, `2` bad arguments, `3` pipe already owned,
//! `4` registry open/migrate failed. The handshake test boots the server, reads the one-line JSON
//! banner from stdout, connects over the real named pipe and completes `hello` + `list_jobs`.

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{channel, Receiver};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use win_ffi::pipe::{self, IoStatus};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn unique_name(tag: &str) -> String {
    let nonce = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!(
        "dsh-sidecar-cli-{tag}-{}-{nonce}",
        std::process::id()
    )
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(unique_name(tag));
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir
}

fn binary() -> &'static str {
    env!("CARGO_BIN_EXE_dsh-win-sidecar")
}

fn exit_code(output: &std::process::Output) -> i32 {
    output.status.code().unwrap_or(-1)
}

#[test]
fn version_prints_name_version_and_proto() {
    let output = Command::new(binary())
        .arg("--version")
        .output()
        .expect("run --version");
    assert!(output.status.success(), "exit: {:?}", output.status.code());
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(text.starts_with("dsh-win-sidecar "), "stdout: {text}");
    assert!(text.trim().ends_with("proto=1"), "stdout: {text}");
}

#[test]
fn broker_worker_with_empty_stdin_exits_0() {
    let mut child = Command::new(binary())
        .arg("--broker-worker")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn --broker-worker");
    let status = child.wait().expect("wait for helper");
    assert_eq!(status.code(), Some(0));
}

#[test]
fn bad_arguments_exit_2() {
    let output = Command::new(binary())
        .arg("--serve")
        .output()
        .expect("run --serve without --state-dir");
    assert_eq!(exit_code(&output), 2);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--state-dir"), "stderr: {stderr}");

    let output = Command::new(binary())
        .arg("--nonsense")
        .output()
        .expect("run unknown flag");
    assert_eq!(exit_code(&output), 2);
}

#[test]
fn unusable_state_dir_exits_4_with_a_json_error_line() {
    let dir = temp_dir("state-file");
    let blocked = dir.join("not-a-directory");
    std::fs::write(&blocked, b"occupied").expect("write file");
    let output = Command::new(binary())
        .args([
            "--serve",
            "--state-dir",
            blocked.to_str().expect("utf8 path"),
            "--pipe",
            &unique_name("state-file"),
        ])
        .output()
        .expect("run --serve with a file as state dir");
    assert_eq!(exit_code(&output), 4);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let line = stderr.lines().next().unwrap_or_default();
    let parsed: serde_json::Value = serde_json::from_str(line).expect("json error line");
    assert!(parsed.get("error").is_some(), "stderr: {stderr}");
    assert!(parsed.get("message").is_some(), "stderr: {stderr}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Boot a sidecar and return it with its parsed banner.
struct Sidecar {
    child: Child,
    banner: serde_json::Value,
    dir: PathBuf,
}

impl Drop for Sidecar {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn read_banner(child: &mut Child) -> serde_json::Value {
    let stdout = child.stdout.take().expect("piped stdout");
    let (tx, rx): (_, Receiver<String>) = channel();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let _ = reader.read_line(&mut line);
        let _ = tx.send(line);
    });
    let line = rx
        .recv_timeout(Duration::from_secs(30))
        .expect("no banner on stdout within 30 s");
    serde_json::from_str(line.trim()).unwrap_or_else(|error| panic!("bad banner {line:?}: {error}"))
}

fn boot(tag: &str, pipe_name: &str, token_file: Option<&Path>) -> Sidecar {
    let dir = temp_dir(tag);
    let mut command = Command::new(binary());
    command
        .args(["--serve", "--state-dir", dir.to_str().expect("utf8"), "--pipe", pipe_name])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(token_file) = token_file {
        command.arg("--token-file").arg(token_file);
    }
    let mut child = command.spawn().expect("spawn sidecar");
    let banner = read_banner(&mut child);
    Sidecar {
        child,
        banner,
        dir,
    }
}

fn write_frame(handle: &mut win_ffi::sys::OwnedHandle, payload: &[u8]) {
    let frame = sidecar_proto::encode_frame(payload).expect("encode frame");
    let mut written = 0usize;
    while written < frame.len() {
        match pipe::write(handle.handle(), &frame[written..], None).expect("pipe write") {
            IoStatus::Complete(count) => written += count,
            other => panic!("unexpected write status {other:?}"),
        }
    }
}

fn read_frame(handle: &mut win_ffi::sys::OwnedHandle) -> Vec<u8> {
    let mut header = [0u8; 4];
    read_exact(handle, &mut header);
    let declared = u32::from_le_bytes(header) as usize;
    let mut payload = vec![0u8; declared];
    read_exact(handle, &mut payload);
    payload
}

fn read_exact(handle: &mut win_ffi::sys::OwnedHandle, buffer: &mut [u8]) {
    let mut filled = 0usize;
    while filled < buffer.len() {
        match pipe::read(handle.handle(), &mut buffer[filled..], None).expect("pipe read") {
            IoStatus::Complete(0) => panic!("pipe closed during frame"),
            IoStatus::Complete(count) => filled += count,
            other => panic!("unexpected read status {other:?}"),
        }
    }
}

fn connect(pipe_name: &str) -> win_ffi::sys::OwnedHandle {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        match pipe::connect_to_named_pipe(pipe_name, false) {
            Ok(handle) => return handle,
            Err(error) => {
                let _ = error;
                if std::time::Instant::now() >= deadline {
                    panic!("could not connect to {pipe_name}");
                }
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    }
}

#[test]
fn serve_banner_handshake_and_list_jobs_roundtrip() {
    let dir = temp_dir("token");
    let token_hex = "7f".repeat(32);
    let token_file = dir.join("token.txt");
    std::fs::write(&token_file, token_hex.as_bytes()).expect("write token file");
    let pipe_name = format!("\\\\.\\pipe\\{}", unique_name("roundtrip"));
    let sidecar = boot("roundtrip", &pipe_name, Some(&token_file));

    assert_eq!(sidecar.banner["pipe"], serde_json::json!(pipe_name));
    assert_eq!(sidecar.banner["token"], serde_json::json!(token_hex));
    assert_eq!(sidecar.banner["proto_version"], serde_json::json!(1));
    assert!(sidecar.banner["pid"].as_u64().unwrap_or(0) > 0);
    let lock_path = sidecar.banner["lock"].as_str().expect("lock path");
    let lock_text = std::fs::read_to_string(lock_path).expect("lock file written");
    let lock: serde_json::Value = serde_json::from_str(&lock_text).expect("lock json");
    assert_eq!(lock["token_hex"], serde_json::json!(token_hex));
    assert_eq!(lock["proto_version"], serde_json::json!(1));

    let mut client = connect(&pipe_name);
    let hello = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "hello",
        "params": { "token": token_hex, "client_name": "cli-smoke", "proto_version": 1 }
    });
    write_frame(&mut client, hello.to_string().as_bytes());
    let reply: serde_json::Value =
        serde_json::from_slice(&read_frame(&mut client)).expect("hello reply json");
    assert!(reply.get("error").is_none(), "hello error: {reply}");
    assert_eq!(reply["result"]["proto_version"], serde_json::json!(1));

    let list = serde_json::json!({ "jsonrpc": "2.0", "id": 2, "method": "list_jobs", "params": {} });
    write_frame(&mut client, list.to_string().as_bytes());
    let reply: serde_json::Value =
        serde_json::from_slice(&read_frame(&mut client)).expect("list reply json");
    assert_eq!(reply["result"]["jobs"], serde_json::json!([]));

    let start = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "start_job",
        "params": {
            "session_id": "cli-smoke",
            "command": "cmd /c echo DONE",
            "cwd": dir.to_str().expect("utf8"),
            "done_condition": "log contains DONE",
            "mode": "pipe",
            "log_path": dir.join("job.log").to_str().expect("utf8"),
            "output_bytes_cap": 1048576
        }
    });
    write_frame(&mut client, start.to_string().as_bytes());
    let reply: serde_json::Value =
        serde_json::from_slice(&read_frame(&mut client)).expect("start reply json");
    assert!(reply.get("error").is_none(), "start_job error: {reply}");
    let job_id = reply["result"]["job_id"].as_str().expect("job id").to_string();
    assert_eq!(reply["result"]["state"], serde_json::json!("working"));

    // Poll read_output until the job settles and the log holds `DONE`.
    let mut offset = 0u64;
    let mut collected = String::new();
    let mut settled = false;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let mut request_id = 10;
    while std::time::Instant::now() < deadline && !settled {
        request_id += 1;
        let read = serde_json::json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "method": "read_output",
            "params": { "job_id": job_id, "offset_bytes": offset, "max_bytes": 65536 }
        });
        write_frame(&mut client, read.to_string().as_bytes());
        let reply: serde_json::Value =
            serde_json::from_slice(&read_frame(&mut client)).expect("read reply json");
        let result = &reply["result"];
        offset = result["next_offset"].as_u64().unwrap_or(offset);
        if let Some(data) = result["data_b64"].as_str() {
            collected.push_str(&String::from_utf8_lossy(&base64_decode(data)));
        }
        settled = matches!(
            result["state"].as_str(),
            Some("completed") | Some("failed") | Some("cancelled")
        );
        if !settled {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    assert!(settled, "job never settled; log so far: {collected:?}");
    assert!(collected.contains("DONE"), "log: {collected:?}");

    drop(client);
    drop(sidecar);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Minimal base64 decoder for the smoke assertion (the server side encodes).
fn base64_decode(text: &str) -> Vec<u8> {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = Vec::new();
    let mut buffer = 0u32;
    let mut bits = 0u32;
    for byte in text.bytes() {
        if byte == b'=' {
            break;
        }
        let Some(index) = TABLE.iter().position(|candidate| *candidate == byte) else {
            continue;
        };
        buffer = (buffer << 6) | index as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buffer >> bits) as u8);
        }
    }
    out
}

#[test]
fn a_second_sidecar_on_the_same_pipe_exits_3() {
    let pipe_name = format!("\\\\.\\pipe\\{}", unique_name("owned"));
    let first = boot("owned-first", &pipe_name, None);
    let second_dir = temp_dir("owned-second");
    let output = Command::new(binary())
        .args([
            "--serve",
            "--state-dir",
            second_dir.to_str().expect("utf8"),
            "--pipe",
            &pipe_name,
        ])
        .output()
        .expect("second sidecar");
    assert_eq!(exit_code(&output), 3, "stderr: {}", String::from_utf8_lossy(&output.stderr));
    let stderr = String::from_utf8_lossy(&output.stderr);
    let line = stderr.lines().next().unwrap_or_default();
    let parsed: serde_json::Value = serde_json::from_str(line).expect("json error line");
    assert_eq!(parsed["error"], serde_json::json!("pipe_owned"));
    drop(first);
    let _ = std::fs::remove_dir_all(&second_dir);
}