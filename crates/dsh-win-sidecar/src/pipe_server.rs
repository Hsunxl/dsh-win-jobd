//! Hardened named-pipe listener (contract §1).
//!
//! `PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED`, `FILE_FLAG_FIRST_PIPE_INSTANCE` on the primary
//! instance, `PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS`, and a
//! security descriptor that grants the owner and local system only (`bInheritHandle = 0`).
//!
//! Framing is the frozen `u32` little-endian length prefix plus one UTF-8 JSON-RPC object, capped
//! at `MAX_FRAME_BYTES` (4 MiB) per frame. One thread per connection keeps `emit` ordering trivial
//! and lets 50 concurrent clients stream at once.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use win_ffi::pipe::{self, ConnectOutcome, IoStatus, NamedPipeOptions, SecurityDescriptor};
use win_ffi::sys::{self, OwnedHandle};

use crate::dispatch::{process_frame, ConnectionState};
use crate::session::Session;

/// Polling slice for overlapped waits, so a shutdown request is noticed promptly.
const WAIT_SLICE_MS: u32 = 200;

/// Why the listener stopped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServeError {
    /// Another sidecar already owns this pipe (CLI exit code 3).
    AlreadyOwned,
    /// A Win32 call failed.
    Win32(String),
    /// The SDDL, the frame or a thread could not be created.
    Setup(String),
}

impl core::fmt::Display for ServeError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            ServeError::AlreadyOwned => f.write_str("pipe already owned by another sidecar"),
            ServeError::Win32(detail) => write!(f, "win32: {detail}"),
            ServeError::Setup(detail) => write!(f, "setup: {detail}"),
        }
    }
}

impl std::error::Error for ServeError {}

/// One connected client: the overlapped handle plus its manual-reset event.
pub struct PipeStream {
    pipe: OwnedHandle,
    event: OwnedHandle,
    shutdown: Arc<AtomicBool>,
}

impl PipeStream {
    fn new(pipe: OwnedHandle, event: OwnedHandle, shutdown: Arc<AtomicBool>) -> Self {
        Self {
            pipe,
            event,
            shutdown,
        }
    }

    /// Read once; `0` means the peer closed the pipe.
    pub fn read(&mut self, buffer: &mut [u8]) -> Result<usize, ServeError> {
        if buffer.is_empty() {
            return Ok(0);
        }
        let mut overlapped = sys::OVERLAPPED::with_event(self.event.handle());
        match pipe::read(self.pipe.handle(), buffer, Some(&mut overlapped)) {
            Ok(IoStatus::Complete(count)) => Ok(count),
            Ok(IoStatus::Eof) | Ok(IoStatus::Aborted) => Ok(0),
            Ok(IoStatus::Pending) => match self.wait(&mut overlapped)? {
                IoStatus::Complete(count) => Ok(count),
                IoStatus::Eof | IoStatus::Aborted => Ok(0),
                IoStatus::Pending => Err(ServeError::Win32("read stayed pending".to_string())),
            },
            Err(error) => Err(ServeError::Win32(error.to_string())),
        }
    }

    /// Write every byte of `data`.
    pub fn write_all(&mut self, data: &[u8]) -> Result<(), ServeError> {
        let mut written = 0usize;
        while written < data.len() {
            let slice = &data[written..];
            let mut overlapped = sys::OVERLAPPED::with_event(self.event.handle());
            let chunk = match pipe::write(self.pipe.handle(), slice, Some(&mut overlapped)) {
                Ok(IoStatus::Complete(count)) => count,
                Ok(IoStatus::Pending) => match self.wait(&mut overlapped)? {
                    IoStatus::Complete(count) => count,
                    other => {
                        return Err(ServeError::Win32(format!("write ended with {other:?}")));
                    }
                },
                Ok(IoStatus::Eof) | Ok(IoStatus::Aborted) => {
                    return Err(ServeError::Win32("peer closed during write".to_string()));
                }
                Err(error) => return Err(ServeError::Win32(error.to_string())),
            };
            if chunk == 0 {
                return Err(ServeError::Win32("zero-byte pipe write".to_string()));
            }
            written += chunk;
        }
        Ok(())
    }

    /// Wait for the overlapped operation, noticing a shutdown request.
    fn wait(&mut self, overlapped: &mut sys::OVERLAPPED) -> Result<IoStatus, ServeError> {
        loop {
            if self.shutdown.load(Ordering::SeqCst) {
                let _ = pipe::cancel_io(self.pipe.handle(), Some(overlapped));
                let _ = pipe::get_overlapped_result(self.pipe.handle(), overlapped, true);
                return Ok(IoStatus::Aborted);
            }
            match sys::wait_for_single(self.event.handle(), WAIT_SLICE_MS) {
                Ok(sys::WaitOutcome::Signaled(_)) | Ok(sys::WaitOutcome::Abandoned(_)) => {
                    return pipe::get_overlapped_result(self.pipe.handle(), overlapped, false)
                        .map_err(|error| ServeError::Win32(error.to_string()));
                }
                Ok(sys::WaitOutcome::Timeout) => continue,
                Err(error) => return Err(ServeError::Win32(error.to_string())),
            }
        }
    }

    /// Read one complete frame; `Ok(None)` on end of stream.
    pub fn read_frame(&mut self) -> Result<Option<Vec<u8>>, ServeError> {
        let mut header = [0u8; 4];
        if !self.read_exact(&mut header)? {
            return Ok(None);
        }
        let declared = u32::from_le_bytes(header);
        if declared == 0 {
            return Err(ServeError::Setup("empty frame".to_string()));
        }
        if declared > sidecar_proto::MAX_FRAME_BYTES {
            return Err(ServeError::Setup(format!(
                "frame of {declared} bytes exceeds {}",
                sidecar_proto::MAX_FRAME_BYTES
            )));
        }
        let mut payload = vec![0u8; declared as usize];
        if !self.read_exact(&mut payload)? {
            return Ok(None);
        }
        Ok(Some(payload))
    }

    /// Write one framed payload.
    pub fn write_frame(&mut self, payload: &[u8]) -> Result<(), ServeError> {
        let frame = sidecar_proto::encode_frame(payload)
            .map_err(|error| ServeError::Setup(error.to_string()))?;
        self.write_all(&frame)
    }

    /// Fill `buffer` completely; `Ok(false)` when the peer closed first.
    fn read_exact(&mut self, buffer: &mut [u8]) -> Result<bool, ServeError> {
        let mut filled = 0usize;
        while filled < buffer.len() {
            match self.read(&mut buffer[filled..])? {
                0 => return Ok(false),
                count => filled += count,
            }
        }
        Ok(true)
    }

    /// Drop the client connection before closing the instance.
    pub fn disconnect(&mut self) {
        let _ = pipe::disconnect_named_pipe(self.pipe.handle());
    }
}

/// The listener: creates one instance per client, forever, until shutdown.
pub struct PipeServer {
    session: Arc<Session>,
    name: String,
    token: String,
    shutdown: Arc<AtomicBool>,
}

impl PipeServer {
    /// Build a listener for `name`; `token` is the expected handshake token.
    pub fn new(
        session: Arc<Session>,
        name: String,
        token: String,
        shutdown: Arc<AtomicBool>,
    ) -> Self {
        Self {
            session,
            name,
            token,
            shutdown,
        }
    }

    /// Accept clients until the shutdown flag is raised.
    pub fn serve(&self) -> Result<(), ServeError> {
        self.serve_with_ready(None)
    }

    /// Same as [`PipeServer::serve`], but report once the primary instance exists.
    ///
    /// `--serve` must not print its banner before the pipe is actually owned, otherwise a
    /// client can race the listener; the readiness signal makes that ordering explicit.
    pub fn serve_with_ready(
        &self,
        ready: Option<std::sync::mpsc::Sender<Result<(), ServeError>>>,
    ) -> Result<(), ServeError> {
        let security = SecurityDescriptor::from_sddl(crate::PIPE_SDDL)
            .map_err(|error| ServeError::Setup(format!("SDDL: {error}")))?;
        let token: Arc<str> = Arc::from(self.token.as_str());
        let mut first_instance = true;
        loop {
            if self.is_stopping() {
                return Ok(());
            }
            let options = NamedPipeOptions {
                first_instance: first_instance,
                ..NamedPipeOptions::default()
            };
            let attributes = security.attributes(false);
            let instance = match pipe::create_named_pipe(&self.name, &options, Some(&attributes)) {
                Ok(handle) => handle,
                Err(error) => {
                    if first_instance && error.code() == sys::ERROR_ACCESS_DENIED {
                        if let Some(sender) = ready.as_ref() {
                            let _ = sender.send(Err(ServeError::AlreadyOwned));
                        }
                        return Err(ServeError::AlreadyOwned);
                    }
                    if self.is_stopping() {
                        return Ok(());
                    }
                    return Err(ServeError::Win32(error.to_string()));
                }
            };
            if first_instance {
                if let Some(sender) = ready.as_ref() {
                    let _ = sender.send(Ok(()));
                }
            }
            first_instance = false;
            let stream = match accept_client(instance, Arc::clone(&self.shutdown))? {
                Some(stream) => stream,
                None => return Ok(()),
            };
            let session = Arc::clone(&self.session);
            let token = Arc::clone(&token);
            let shutdown = Arc::clone(&self.shutdown);
            std::thread::Builder::new()
                .name("dsh-pipe-connection".to_string())
                .spawn(move || {
                    handle_connection(stream, session, token, shutdown);
                })
                .map_err(|error| ServeError::Setup(format!("spawn connection thread: {error}")))?;
        }
    }

    fn is_stopping(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst) || self.session.is_shutting_down()
    }
}

fn create_event() -> Result<OwnedHandle, ServeError> {
    let handle = unsafe { sys::kernel32::CreateEventW(core::ptr::null(), sys::TRUE, sys::FALSE, core::ptr::null()) };
    if !handle.is_valid() {
        let code = unsafe { sys::kernel32::GetLastError() };
        return Err(ServeError::Win32(format!("CreateEventW failed with code {code}")));
    }
    Ok(OwnedHandle::adopt(handle))
}

fn accept_client(
    instance: OwnedHandle,
    shutdown: Arc<AtomicBool>,
) -> Result<Option<PipeStream>, ServeError> {
    let event = create_event()?;
    let mut overlapped = sys::OVERLAPPED::with_event(event.handle());
    match pipe::connect_named_pipe(instance.handle(), Some(&mut overlapped)) {
        Ok(ConnectOutcome::Connected) | Ok(ConnectOutcome::AlreadyConnected) => {}
        Ok(ConnectOutcome::Pending) => {
            let deadline = Instant::now() + Duration::from_secs(3600);
            loop {
                if shutdown.load(Ordering::SeqCst) || Instant::now() >= deadline {
                    let _ = pipe::cancel_io(instance.handle(), Some(&overlapped));
                    let _ = pipe::get_overlapped_result(instance.handle(), &mut overlapped, true);
                    return Ok(None);
                }
                match sys::wait_for_single(event.handle(), WAIT_SLICE_MS) {
                    Ok(sys::WaitOutcome::Signaled(_)) | Ok(sys::WaitOutcome::Abandoned(_)) => break,
                    Ok(sys::WaitOutcome::Timeout) => continue,
                    Err(error) => return Err(ServeError::Win32(error.to_string())),
                }
            }
            match pipe::get_overlapped_result(instance.handle(), &mut overlapped, false) {
                Ok(IoStatus::Complete(_)) => {}
                Ok(IoStatus::Eof) | Ok(IoStatus::Aborted) => return Ok(None),
                Ok(IoStatus::Pending) => {
                    return Err(ServeError::Win32("connect stayed pending".to_string()));
                }
                Err(error) => return Err(ServeError::Win32(error.to_string())),
            }
        }
        Err(error) => {
            // A cancelled accept also lands here during shutdown.
            if shutdown.load(Ordering::SeqCst) {
                return Ok(None);
            }
            return Err(ServeError::Win32(error.to_string()));
        }
    }
    Ok(Some(PipeStream::new(instance, event, shutdown)))
}

/// Serve one connection until the peer closes or the handshake fails hard.
fn handle_connection(
    mut stream: PipeStream,
    session: Arc<Session>,
    token: Arc<str>,
    shutdown: Arc<AtomicBool>,
) {
    let mut state = ConnectionState::default();
    loop {
        if shutdown.load(Ordering::SeqCst) {
            break;
        }
        let frame = match stream.read_frame() {
            Ok(Some(frame)) => frame,
            Ok(None) => break,
            Err(_) => break,
        };
        let (reply, close) = process_frame(&frame, &session, token.as_ref(), &mut state);
        if reply.is_empty() {
            break;
        }
        if stream.write_all(&reply).is_err() {
            break;
        }
        if close {
            break;
        }
    }
    stream.disconnect();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::UnavailableBackend;
    use crate::registry::tests_support::temp_dir;
    use crate::session::{Session, SessionConfig};

    /// Pick a pipe name that no other test run can be holding.
    fn unique_pipe_name(tag: &str) -> String {
        let nonce = crate::uuid::new_uuid_v4().expect("uuid");
        let suffix = &nonce[..8];
        format!("\\\\.\\pipe\\dsh-sidecar-test-{tag}-{suffix}")
    }

    #[test]
    fn loopback_hello_and_list_jobs_roundtrip() {
        let dir = temp_dir("pipe-loopback");
        let token_hex = "3c".repeat(32);
        let pipe_name = unique_pipe_name("loopback");
        let cfg = SessionConfig {
            state_dir: dir.clone(),
            pipe_name: pipe_name.clone(),
            token_hex: token_hex.clone(),
            pid: std::process::id(),
            user_hash: "feedface".to_string(),
            stop_budget_ms: 500,
        };
        let session = Session::new(cfg, Arc::new(UnavailableBackend::default())).expect("session");
        let shutdown = Arc::new(AtomicBool::new(false));
        let server = PipeServer::new(
            Arc::clone(&session),
            pipe_name.clone(),
            token_hex.clone(),
            Arc::clone(&shutdown),
        );
        let join = std::thread::spawn(move || server.serve());

        // Give the listener a moment to create its first instance, then connect.
        let client = connect_with_retry(&pipe_name);
        let mut client = match client {
            Ok(client) => client,
            Err(error) => {
                shutdown.store(true, Ordering::SeqCst);
                let _ = join.join();
                session.shutdown();
                let _ = std::fs::remove_dir_all(&dir);
                panic!("connect failed: {error}");
            }
        };

        let hello = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "hello",
            "params": { "token": token_hex, "client_name": "loopback", "proto_version": 1 }
        });
        write_frame(&mut client, hello.to_string().as_bytes());
        let reply = read_frame(&mut client).expect("hello reply");
        let parsed: sidecar_proto::JsonRpcResponse = serde_json::from_slice(&reply).expect("json");
        assert!(parsed.error.is_none(), "{:?}", parsed.error);

        let list = serde_json::json!({ "jsonrpc": "2.0", "id": 2, "method": "list_jobs", "params": {} });
        write_frame(&mut client, list.to_string().as_bytes());
        let reply = read_frame(&mut client).expect("list reply");
        let parsed: sidecar_proto::JsonRpcResponse = serde_json::from_slice(&reply).expect("json");
        let result = parsed.result.expect("list result");
        assert_eq!(result["jobs"].as_array().map(|jobs| jobs.len()), Some(0));

        let unknown = serde_json::json!({ "jsonrpc": "2.0", "id": 3, "method": "nope", "params": {} });
        write_frame(&mut client, unknown.to_string().as_bytes());
        let reply = read_frame(&mut client).expect("unknown reply");
        let parsed: sidecar_proto::JsonRpcResponse = serde_json::from_slice(&reply).expect("json");
        assert_eq!(parsed.error.as_ref().map(|error| error.code), Some(-32601));

        drop(client);
        shutdown.store(true, Ordering::SeqCst);
        let _ = join.join();
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn connect_with_retry(name: &str) -> Result<OwnedHandle, String> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match pipe::connect_to_named_pipe(name, false) {
                Ok(handle) => return Ok(handle),
                Err(error) if Instant::now() < deadline => {
                    let _ = error;
                    std::thread::sleep(Duration::from_millis(25));
                }
                Err(error) => return Err(error.to_string()),
            }
        }
    }

    fn write_frame(handle: &mut OwnedHandle, payload: &[u8]) {
        let frame = sidecar_proto::encode_frame(payload).expect("encode");
        let mut written = 0usize;
        while written < frame.len() {
            match pipe::write(handle.handle(), &frame[written..], None).expect("write") {
                IoStatus::Complete(count) => written += count,
                other => panic!("unexpected write status {other:?}"),
            }
        }
    }

    fn read_frame(handle: &mut OwnedHandle) -> Option<Vec<u8>> {
        let mut header = [0u8; 4];
        read_exact(handle, &mut header)?;
        let declared = u32::from_le_bytes(header) as usize;
        let mut payload = vec![0u8; declared];
        read_exact(handle, &mut payload)?;
        Some(payload)
    }

    fn read_exact(handle: &mut OwnedHandle, buffer: &mut [u8]) -> Option<()> {
        let mut filled = 0usize;
        while filled < buffer.len() {
            match pipe::read(handle.handle(), &mut buffer[filled..], None).ok()? {
                IoStatus::Complete(0) => return None,
                IoStatus::Complete(count) => filled += count,
                _ => return None,
            }
        }
        Some(())
    }
}