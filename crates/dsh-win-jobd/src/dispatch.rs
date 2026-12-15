//! JSON-RPC 2.0 dispatch: the 15 contract methods, the handshake and the error mapping.
//!
//! Contract §2/§3: nothing but `hello` is served before the handshake, the token is compared in
//! constant time, an unknown method is `-32601`, and a malformed frame is `-32700` with a `null` id.

use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde_json::{json, Value};

use jobd_proto::{
    methods, ApplyWatchdogVerdictParams, AttachEventsParams, AttachEventsResult,
    DiagnoseLockParams, DiagnoseLockResult, ErrorCode, HelloParams, HelloResult, JsonRpcError,
    JsonRpcRequest, JsonRpcResponse, ListJobsParams, ListJobsResult, LockHolder, MonitorJobParams,
    QueryHealthParams, ReadOutputParams, ReadOutputResult, ReconcileResult, RemoveJobParams,
    RemoveJobResult, RenewLeaseParams, RenewLeaseResult, StartJobParams,
    SetCheckinParams, SetCheckinResult, StopJobParams, StopJobResult, WriteStdinParams,
};

use crate::hexcodec::base64_encode;
use crate::registry::RegistryError;
use crate::session::Session;
use crate::stop::{run_stop, StopRequest};
use crate::{lifecycle, token};

/// Per-connection protocol state.
#[derive(Debug, Default)]
pub struct ConnectionState {
    /// True once `hello` succeeded on this connection.
    pub handshaken: bool,
}

/// Adapter for handlers that return a bare [`JsonRpcError`] (no forced close).
fn no_close(error: JsonRpcError) -> (JsonRpcError, bool) {
    (error, false)
}

/// Build an error whose `message` stays the symbolic contract name and whose `data.detail`
/// carries the human-readable reason.
pub fn rpc_error(code: ErrorCode, detail: impl Into<String>) -> JsonRpcError {
    JsonRpcError::new(code, Some(json!({ "detail": detail.into() })))
}

/// Map a registry failure onto its contract code.
pub fn registry_to_rpc(error: RegistryError) -> JsonRpcError {
    match error {
        RegistryError::InvalidRequest(detail) => rpc_error(ErrorCode::InvalidRequest, detail),
        RegistryError::StaleFencingToken => rpc_error(
            ErrorCode::StaleFencingToken,
            "expected_fencing_token does not match the stored token",
        ),
        RegistryError::NotFound(job_id) => {
            rpc_error(ErrorCode::JobNotFound, format!("no job {job_id}"))
        }
        RegistryError::InvalidState(detail) => rpc_error(ErrorCode::InvalidState, detail),
        RegistryError::Db(detail) => rpc_error(ErrorCode::DbError, detail),
        RegistryError::WriterGone => rpc_error(ErrorCode::DbError, "registry writer thread is gone"),
    }
}

/// Handle one already-framed request; returns the framed reply and whether to close.
pub fn process_frame(
    frame: &[u8],
    session: &Arc<Session>,
    expected_token: &str,
    state: &mut ConnectionState,
) -> (Vec<u8>, bool) {
    let request: JsonRpcRequest = match serde_json::from_slice(frame) {
        Ok(request) => request,
        Err(error) => {
            let reply = JsonRpcResponse::err(
                None,
                rpc_error(ErrorCode::ParseError, format!("malformed json: {error}")),
            );
            return (encode_response(reply), false);
        }
    };
    let id = request.id.clone();
    if request.jsonrpc != "2.0" {
        let reply = JsonRpcResponse::err(
            id,
            rpc_error(ErrorCode::InvalidRequest, "jsonrpc must be \"2.0\""),
        );
        return (encode_response(reply), false);
    }
    if !state.handshaken && request.method != methods::HELLO {
        let reply = JsonRpcResponse::err(
            id,
            rpc_error(
                ErrorCode::Unauthenticated,
                "hello must be the first request on a connection",
            ),
        );
        return (encode_response(reply), true);
    }
    match dispatch(session, expected_token, state, &request) {
        Ok(value) => (encode_response(JsonRpcResponse::ok(id, value)), false),
        Err((error, close)) => (encode_response(JsonRpcResponse::err(id, error)), close),
    }
}

fn dispatch(
    session: &Arc<Session>,
    expected_token: &str,
    state: &mut ConnectionState,
    request: &JsonRpcRequest,
) -> Result<Value, (JsonRpcError, bool)> {
    let params = request.params.clone();
    match request.method.as_str() {
        methods::HELLO => {
            let hello = handle_hello(session, expected_token, params).map_err(|error| (error, true))?;
            state.handshaken = true;
            to_value(hello)
        }
        methods::START_JOB => {
            let params: StartJobParams = parse_params(params)?;
            to_value(lifecycle::start_job(session, params).map_err(no_close)?)
        }
        methods::READ_OUTPUT => {
            let params: ReadOutputParams = parse_params(params)?;
            to_value(handle_read_output(session, params).map_err(no_close)?)
        }
        methods::QUERY_HEALTH => {
            let params: QueryHealthParams = parse_params(params)?;
            to_value(lifecycle::query_health(session, params).map_err(no_close)?)
        }
        methods::RENEW_LEASE => {
            let params: RenewLeaseParams = parse_params(params)?;
            match session.registry().renew_lease(
                    &params.job_id,
                    params.expected_fencing_token,
                    params.lease_ms,
                    crate::unix_ms_now(),
                ) {
                Ok((fencing_token, lease_expires_at_ms)) => to_value(RenewLeaseResult {
                    fencing_token,
                    lease_expires_at_ms,
                }),
                Err(RegistryError::StaleFencingToken) => {
                    Err((stale_error_from_row(session, &params.job_id)?, false))
                }
                Err(error) => Err((registry_to_rpc(error), false)),
            }
        }
        methods::SET_CHECKIN => {
            let params: SetCheckinParams = parse_params(params)?;
            to_value(handle_set_checkin(session, params).map_err(no_close)?)
        }
        methods::STOP_JOB => {
            let params: StopJobParams = parse_params(params)?;
            let request = StopRequest {
                job_id: params.job_id,
                forced: params.force_user_stop,
                expected_fencing_token: params.expected_fencing_token,
                reason: params.reason.clone(),
                failure_class: params.reason.map(|reason| format!("stop:{reason}")),
                pre_event: None,
            };
            let outcome = run_stop(session, request).map_err(no_close)?;
            to_value(StopJobResult {
                state: outcome.state,
                active_processes_after: outcome.active_processes_after,
                stages: outcome.stages,
            })
        }
        methods::LIST_JOBS => {
            let params: ListJobsParams = parse_optional_params(params)?;
            let rows = session
                .registry()
                .list_jobs(params.session_id.as_deref())
                .map_err(|error| (registry_to_rpc(error), false))?;
            to_value(ListJobsResult {
                jobs: rows.iter().map(|row| row.to_view()).collect(),
            })
        }
        methods::REMOVE_JOB => {
            let params: RemoveJobParams = parse_params(params)?;
            let removed = session
                .registry()
                .delete_job(&params.job_id, params.expected_fencing_token, crate::unix_ms_now())
                .map_err(|error| (registry_to_rpc(error), false))?;
            to_value(RemoveJobResult { removed })
        }
        methods::RECONCILE => {
            let params: jobd_proto::ReconcileParams = parse_optional_params(params)?;
            let _ = params;
            let result: ReconcileResult = lifecycle::reconcile(session).map_err(no_close)?;
            to_value(result)
        }
        methods::ATTACH_EVENTS => {
            let params: AttachEventsParams = parse_params(params)?;
            let limit = params.limit.unwrap_or(100).min(crate::MAX_EVENT_PAGE).max(1);
            let page = session
                .registry()
                .attach_events_for(params.since_seq, limit, params.session_id.as_deref())
                .map_err(|error| (registry_to_rpc(error), false))?;
            to_value(AttachEventsResult {
                events: page.events,
                earliest_seq: page.earliest_seq,
                latest_seq: page.latest_seq,
                truncated: page.truncated,
            })
        }
        methods::DIAGNOSE_LOCK => {
            let params: DiagnoseLockParams = parse_params(params)?;
            let result: DiagnoseLockResult = handle_diagnose_lock(&params).map_err(no_close)?;
            to_value(result)
        }
        methods::WRITE_STDIN => {
            let params: WriteStdinParams = parse_params(params)?;
            to_value(crate::watchdog::handle_write_stdin(session, params).map_err(no_close)?)
        }
        methods::APPLY_WATCHDOG_VERDICT => {
            let params: ApplyWatchdogVerdictParams = parse_params(params)?;
            to_value(crate::watchdog::handle_verdict(session, params).map_err(no_close)?)
        }
        methods::MONITOR_JOB => {
            let params: MonitorJobParams = parse_params(params)?;
            to_value(crate::watchdog::handle_monitor_job(session, params).map_err(no_close)?)
        }
        other => Err((
            rpc_error(ErrorCode::MethodNotFound, format!("unknown method: {other}")),
            false,
        )),
    }
}

fn handle_hello(
    session: &Arc<Session>,
    expected_token: &str,
    params: Option<Value>,
) -> Result<HelloResult, JsonRpcError> {
    let params: HelloParams = match params {
        None | Some(Value::Null) => {
            return Err(rpc_error(ErrorCode::InvalidRequest, "hello needs params"));
        }
        Some(value) => serde_json::from_value(value)
            .map_err(|error| rpc_error(ErrorCode::InvalidRequest, format!("hello params: {error}")))?,
    };
    if params.proto_version != crate::PROTO_VERSION {
        return Err(rpc_error(
            ErrorCode::UnsupportedProto,
            format!(
                "proto_version {} is not supported; this sidecar speaks {}",
                params.proto_version,
                crate::PROTO_VERSION
            ),
        ));
    }
    if !token::verify(expected_token, &params.token) {
        return Err(rpc_error(
            ErrorCode::Unauthenticated,
            format!("bad token from client {}", params.client_name),
        ));
    }
    Ok(HelloResult {
        proto_version: crate::PROTO_VERSION,
        pid: session.config().pid,
        user_hash: session.config().user_hash.clone(),
    })
}

/// `ERR_STALE_FENCING_TOKEN` carrying the row's current token and state (contract §2).
fn stale_error_from_row(
    session: &Arc<Session>,
    job_id: &str,
) -> Result<JsonRpcError, (JsonRpcError, bool)> {
    match session.registry().get_job(job_id) {
        Ok(Some(row)) => Ok(crate::watchdog::stale_fencing_error(
            row.fencing_token,
            row.state,
        )),
        Ok(None) => Err((
            rpc_error(ErrorCode::JobNotFound, format!("no job {job_id}")),
            false,
        )),
        Err(error) => Err((registry_to_rpc(error), false)),
    }
}

/// `set_checkin` (wave 4 §1): validate, call the registry and translate the outcome.
///
/// Stale tokens carry `data.current_fencing_token` and `data.state` so a caller can retry with
/// the current owner token; a terminal job is `ERR_INVALID_STATE` and a missing one
/// `ERR_JOB_NOT_FOUND`.
fn handle_set_checkin(
    session: &Arc<Session>,
    params: SetCheckinParams,
) -> Result<SetCheckinResult, JsonRpcError> {
    crate::checkin::validate_set_checkin(&params)
        .map_err(|detail| rpc_error(ErrorCode::InvalidRequest, detail))?;
    match session.registry().set_checkin(
        &params.job_id,
        params.expected_fencing_token,
        params.check_every_ms,
        params.expected_max_ms,
        params.clear,
        params.progress_contract.clone(),
        crate::unix_ms_now(),
    ) {
        Ok(row) => Ok(SetCheckinResult {
            job_id: row.job_id,
            fencing_token: row.fencing_token,
            check_every_ms: row.check_every_ms,
            expected_max_ms: row.expected_max_ms,
            next_check_due_ms: row.next_check_due_ms,
            deadline_at_ms: row.deadline_at_ms,
            progress_contract: row.progress_contract,
        }),
        Err(RegistryError::StaleFencingToken) => {
            match session.registry().get_job(&params.job_id) {
                Ok(Some(row)) => Err(crate::watchdog::stale_fencing_error(
                    row.fencing_token,
                    row.state,
                )),
                Ok(None) => Err(rpc_error(
                    ErrorCode::JobNotFound,
                    format!("no job {}", params.job_id),
                )),
                Err(error) => Err(registry_to_rpc(error)),
            }
        }
        Err(error) => Err(registry_to_rpc(error)),
    }
}

fn handle_read_output(
    session: &Arc<Session>,
    params: ReadOutputParams,
) -> Result<ReadOutputResult, JsonRpcError> {
    let row = session
        .registry()
        .get_job(&params.job_id)
        .map_err(registry_to_rpc)?
        .ok_or_else(|| rpc_error(ErrorCode::JobNotFound, format!("no job {}", params.job_id)))?;
    if let Some(session_id) = params.session_id.as_deref() {
        if session_id != row.session_id {
            return Err(rpc_error(
                ErrorCode::JobNotFound,
                format!("job {} belongs to another session", params.job_id),
            ));
        }
    }
    let file_len = std::fs::metadata(&row.log_path)
        .map(|metadata| metadata.len())
        .unwrap_or(0);
    let total_written = file_len.max(row.output_bytes_written);
    let dropped_from = total_written.saturating_sub(file_len);
    let start = params.offset_bytes.max(dropped_from);
    let truncated = start > params.offset_bytes;
    let max_bytes = params.max_bytes.clamp(1, crate::MAX_READ_BYTES) as usize;
    let payload = match read_at(Path::new(&row.log_path), start, max_bytes) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => {
            return Err(rpc_error(
                ErrorCode::DbError,
                format!("read log {}: {error}", row.log_path),
            ));
        }
    };
    Ok(ReadOutputResult {
        data_b64: base64_encode(&payload),
        offset_bytes: start,
        next_offset: start.saturating_add(payload.len() as u64),
        total_written,
        truncated,
        rotated: row.output_rotated,
        state: row.state,
        exit_code: row.exit_code,
    })
}

fn handle_diagnose_lock(params: &DiagnoseLockParams) -> Result<DiagnoseLockResult, JsonRpcError> {
    if params.path.trim().is_empty() {
        return Err(rpc_error(ErrorCode::InvalidRequest, "path must not be empty"));
    }
    match win_ffi::rm::holders_of_file(&params.path) {
        Ok(processes) => {
            let holders = processes
                .iter()
                .map(|process| LockHolder {
                    pid: process.pid(),
                    process_seq: None,
                    image: Some(process.app_name()),
                })
                .collect();
            Ok(DiagnoseLockResult {
                supported: true,
                holders,
                notes: vec!["rm_session".to_string()],
            })
        }
        Err(error) => Err(rpc_error(
            ErrorCode::LockDiagnosisUnsupported,
            format!("restart manager session failed: {error}"),
        )),
    }
}

fn read_at(path: &Path, offset: u64, max_bytes: usize) -> std::io::Result<Vec<u8>> {
    let mut file = std::fs::File::open(path)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut buffer = vec![0u8; max_bytes];
    let mut filled = 0usize;
    while filled < max_bytes {
        match file.read(&mut buffer[filled..])? {
            0 => break,
            read => filled += read,
        }
    }
    buffer.truncate(filled);
    Ok(buffer)
}

/// Params with no sensible default: omitting them is an invalid request.
fn parse_params<T: DeserializeOwned>(params: Option<Value>) -> Result<T, (JsonRpcError, bool)> {
    match params {
        None | Some(Value::Null) => Err((
            rpc_error(ErrorCode::InvalidRequest, "params are required"),
            false,
        )),
        Some(value) => serde_json::from_value(value).map_err(|error| {
            (
                rpc_error(ErrorCode::InvalidRequest, format!("params: {error}")),
                false,
            )
        }),
    }
}

/// Params where an empty object is meaningful (`list_jobs`, `reconcile`).
fn parse_optional_params<T: DeserializeOwned + Default>(
    params: Option<Value>,
) -> Result<T, (JsonRpcError, bool)> {
    match params {
        None | Some(Value::Null) => Ok(T::default()),
        Some(value) => serde_json::from_value(value).map_err(|error| {
            (
                rpc_error(ErrorCode::InvalidRequest, format!("params: {error}")),
                false,
            )
        }),
    }
}

fn to_value<T: serde::Serialize>(value: T) -> Result<Value, (JsonRpcError, bool)> {
    serde_json::to_value(value).map_err(|error| {
        (
            rpc_error(ErrorCode::DbError, format!("serialize result: {error}")),
            false,
        )
    })
}

fn encode_response(response: JsonRpcResponse) -> Vec<u8> {
    match serde_json::to_vec(&response) {
        Ok(payload) => match jobd_proto::encode_frame(&payload) {
            Ok(frame) => frame,
            Err(error) => fallback_frame(error.to_string()),
        },
        Err(error) => fallback_frame(error.to_string()),
    }
}

fn fallback_frame(detail: String) -> Vec<u8> {
    let reply = JsonRpcResponse::err(None, rpc_error(ErrorCode::InvalidRequest, detail));
    match serde_json::to_vec(&reply) {
        Ok(payload) => jobd_proto::encode_frame(&payload).unwrap_or_default(),
        Err(_) => Vec::new(),
    }
}

/// Decode one response frame into a [`JsonRpcResponse`] (used by the loopback test client).
pub fn decode_response_frame(frame: &[u8]) -> Option<JsonRpcResponse> {
    if frame.len() < 4 {
        return None;
    }
    let declared = u32::from_le_bytes([frame[0], frame[1], frame[2], frame[3]]) as usize;
    if frame.len() != declared + 4 {
        return None;
    }
    serde_json::from_slice(&frame[4..]).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::UnavailableBackend;
    use crate::registry::Transition;
    use crate::registry::tests_support::temp_dir;
    use crate::session::{Session, SessionConfig};
    use jobd_proto::RequestId;

    fn test_session(tag: &str) -> (std::path::PathBuf, Arc<Session>, String) {
        let dir = temp_dir(tag);
        let token_hex = "0f".repeat(32);
        let cfg = SessionConfig {
            state_dir: dir.clone(),
            pipe_name: "\\\\.\\pipe\\dsh-jobd-test".to_string(),
            token_hex: token_hex.clone(),
            pid: 1234,
            user_hash: "cafebabe".to_string(),
            stop_budget_ms: 500,
        };
        let session = Session::new(cfg, Arc::new(UnavailableBackend::default())).expect("session");
        (dir, session, token_hex)
    }

    fn hello_frame(token: &str, proto: u32) -> Vec<u8> {
        let request = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "hello",
            "params": { "token": token, "client_name": "test", "proto_version": proto }
        });
        request.to_string().into_bytes()
    }

    fn call_frame(id: u64, method: &str, params: Value) -> Vec<u8> {
        let request = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        request.to_string().into_bytes()
    }

    #[test]
    fn hello_is_required_and_success_marks_the_connection() {
        let (dir, session, token_hex) = test_session("dispatch-hello");
        let mut state = ConnectionState::default();
        // Nothing but `hello` is served before the handshake, and the violation closes the pipe.
        let (reply, close) = process_frame(
            &call_frame(9, "list_jobs", json!({})),
            &session,
            &token_hex,
            &mut state,
        );
        assert!(close);
        let parsed = decode_response_frame(&reply).expect("response");
        assert_eq!(parsed.error.as_ref().map(|error| error.code), Some(-32001));
        assert!(!state.handshaken);

        // A fresh connection completes the handshake and records it on the connection state.
        let mut state = ConnectionState::default();
        let (reply, close) = process_frame(&hello_frame(&token_hex, 1), &session, &token_hex, &mut state);
        assert!(!close);
        let parsed = decode_response_frame(&reply).expect("response");
        assert!(parsed.error.is_none(), "{:?}", parsed.error);
        assert!(state.handshaken);
        let result = parsed.result.expect("hello result");
        assert_eq!(result["proto_version"], json!(1));
        assert_eq!(result["pid"], json!(1234));
        assert_eq!(result["user_hash"], json!("cafebabe"));
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn wrong_token_and_wrong_proto_close_the_connection() {
        let (dir, session, token_hex) = test_session("dispatch-auth");
        let mut state = ConnectionState::default();
        let (reply, close) = process_frame(
            &hello_frame(&"11".repeat(32), 1),
            &session,
            &token_hex,
            &mut state,
        );
        assert!(close);
        let parsed = decode_response_frame(&reply).expect("response");
        assert_eq!(parsed.error.as_ref().map(|error| error.code), Some(-32001));
        assert!(!state.handshaken);

        let (reply, close) = process_frame(&hello_frame(&token_hex, 2), &session, &token_hex, &mut state);
        assert!(close);
        let parsed = decode_response_frame(&reply).expect("response");
        assert_eq!(parsed.error.as_ref().map(|error| error.code), Some(-32002));
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn unknown_method_and_malformed_json_use_the_contract_codes() {
        let (dir, session, token_hex) = test_session("dispatch-unknown");
        let mut state = ConnectionState { handshaken: true };
        let (reply, close) = process_frame(
            &call_frame(2, "no_such_method", json!({})),
            &session,
            &token_hex,
            &mut state,
        );
        assert!(!close);
        let parsed = decode_response_frame(&reply).expect("response");
        assert_eq!(parsed.error.as_ref().map(|error| error.code), Some(-32601));
        assert_eq!(
            parsed.error.as_ref().map(|error| error.message.clone()),
            Some("ERR_METHOD_NOT_FOUND".to_string())
        );

        let (reply, close) = process_frame(b"{not json", &session, &token_hex, &mut state);
        assert!(!close);
        let parsed = decode_response_frame(&reply).expect("response");
        assert_eq!(parsed.error.as_ref().map(|error| error.code), Some(-32700));
        assert_eq!(parsed.id, None);
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_output_clamps_to_one_mib_and_reports_offsets() {
        let (dir, session, token_hex) = test_session("dispatch-read");
        let mut state = ConnectionState { handshaken: true };
        let log_path = dir.join("job.log");
        let body = "hello world";
        std::fs::write(&log_path, body).expect("write log");
        let now = crate::unix_ms_now();
        session
            .registry()
            .insert_job(crate::registry::NewJob {
                job_id: "job-read".to_string(),
                session_id: "s1".to_string(),
                workspace_id: None,
                command: "cmd /c echo hi".to_string(),
                cwd: "C:/tmp".to_string(),
                cwd_norm: crate::paths::normalize_cwd("C:/tmp"),
                done_condition: String::new(),
                mode: jobd_proto::JobMode::Pipe,
                log_path: log_path.to_string_lossy().to_string(),
                output_bytes_cap: 1024,
                lease_expires_at_ms: now + 1_000,
                created_at_ms: now,
                startup_grace_ms: 0,
                check_every_ms: None,
                expected_max_ms: None,
                next_check_due_ms: None,
                deadline_at_ms: None,
                progress_contract: None,
            })
            .expect("insert");

        let (reply, _) = process_frame(
            &call_frame(
                3,
                "read_output",
                json!({ "job_id": "job-read", "offset_bytes": 6, "max_bytes": 4096 }),
            ),
            &session,
            &token_hex,
            &mut state,
        );
        let parsed = decode_response_frame(&reply).expect("response");
        assert!(parsed.error.is_none(), "{:?}", parsed.error);
        let result = parsed.result.expect("result");
        assert_eq!(result["offset_bytes"], json!(6));
        assert_eq!(result["next_offset"], json!(11));
        assert_eq!(result["total_written"], json!(11));
        assert_eq!(result["truncated"], json!(false));
        assert_eq!(result["data_b64"], json!(base64_encode(b"world")));

        let (reply, _) = process_frame(
            &call_frame(4, "read_output", json!({ "job_id": "missing", "offset_bytes": 0, "max_bytes": 8 })),
            &session,
            &token_hex,
            &mut state,
        );
        let parsed = decode_response_frame(&reply).expect("response");
        assert_eq!(parsed.error.as_ref().map(|error| error.code), Some(-32003));
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn attach_events_replays_after_since_seq() {
        let (dir, session, token_hex) = test_session("dispatch-events");
        let mut state = ConnectionState { handshaken: true };
        let now = crate::unix_ms_now();
        session
            .registry()
            .insert_job(crate::registry::NewJob {
                job_id: "job-e".to_string(),
                session_id: "s1".to_string(),
                workspace_id: None,
                command: "cmd /c echo e".to_string(),
                cwd: "C:/tmp".to_string(),
                cwd_norm: crate::paths::normalize_cwd("C:/tmp"),
                done_condition: String::new(),
                mode: jobd_proto::JobMode::Pipe,
                log_path: dir.join("e.log").to_string_lossy().to_string(),
                output_bytes_cap: 8,
                lease_expires_at_ms: now + 1_000,
                created_at_ms: now,
                startup_grace_ms: 0,
                check_every_ms: None,
                expected_max_ms: None,
                next_check_due_ms: None,
                deadline_at_ms: None,
                progress_contract: None,
            })
            .expect("insert");
        session
            .registry()
            .apply(Transition {
                job_id: "job-e".to_string(),
                expected_fencing_token: None,
                bump_fencing_token: true,
                state: jobd_proto::JobState::Cancelled,
                exit_code: None,
                failure_class: None,
                incident_receipt_path: None,
                settle: true,
                event_kind: "settled".to_string(),
                event_payload_json: "{}".to_string(),
                now_ms: now + 1,
                allow_terminal: false,
            })
            .expect("settle");

        let (reply, _) = process_frame(
            &call_frame(5, "attach_events", json!({ "since_seq": 0 })),
            &session,
            &token_hex,
            &mut state,
        );
        let parsed = decode_response_frame(&reply).expect("response");
        let result = parsed.result.expect("result");
        let events = result["events"].as_array().expect("events array");
        assert_eq!(events.len(), 2);
        assert_eq!(events[0]["kind"], json!("registered"));
        assert_eq!(events[1]["kind"], json!("settled"));
        assert_eq!(events[1]["fencing_token"], json!(2));

        let (reply, _) = process_frame(
            &call_frame(6, "attach_events", json!({ "since_seq": 1 })),
            &session,
            &token_hex,
            &mut state,
        );
        let parsed = decode_response_frame(&reply).expect("response");
        let result = parsed.result.expect("result");
        assert_eq!(result["events"].as_array().map(|events| events.len()), Some(1));
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn list_jobs_projects_rows_for_the_calling_session() {
        let (dir, session, token_hex) = test_session("dispatch-list");
        let mut state = ConnectionState { handshaken: true };
        let now = crate::unix_ms_now();
        for (index, session_id) in ["s1", "s2"].iter().enumerate() {
            session
                .registry()
                .insert_job(crate::registry::NewJob {
                    job_id: format!("job-l{index}"),
                    session_id: (*session_id).to_string(),
                    workspace_id: None,
                    command: format!("cmd /c echo {index}"),
                    cwd: "C:/tmp".to_string(),
                    cwd_norm: crate::paths::normalize_cwd("C:/tmp"),
                    done_condition: String::new(),
                    mode: jobd_proto::JobMode::Pipe,
                    log_path: dir.join(format!("l{index}.log")).to_string_lossy().to_string(),
                    output_bytes_cap: 8,
                    lease_expires_at_ms: now + 1_000,
                    created_at_ms: now + index as i64,
                    startup_grace_ms: 0,
                    check_every_ms: None,
                    expected_max_ms: None,
                    next_check_due_ms: None,
                    deadline_at_ms: None,
                    progress_contract: None,
                })
                .expect("insert");
        }
        let (reply, _) = process_frame(
            &call_frame(7, "list_jobs", json!({ "session_id": "s2" })),
            &session,
            &token_hex,
            &mut state,
        );
        let parsed = decode_response_frame(&reply).expect("response");
        let result = parsed.result.expect("result");
        let jobs = result["jobs"].as_array().expect("jobs array");
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0]["job_id"], json!("job-l1"));
        assert_eq!(jobs[0]["state"], json!("spawning"));
        assert_eq!(jobs[0]["session_id"], json!("s2"));
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn stop_job_on_an_unknown_job_is_job_not_found() {
        let (dir, session, token_hex) = test_session("dispatch-stop");
        let mut state = ConnectionState { handshaken: true };
        let (reply, _) = process_frame(
            &call_frame(8, "stop_job", json!({ "job_id": "nope", "force_user_stop": true })),
            &session,
            &token_hex,
            &mut state,
        );
        let parsed = decode_response_frame(&reply).expect("response");
        assert_eq!(parsed.error.as_ref().map(|error| error.code), Some(-32003));
        assert_eq!(parsed.id, Some(RequestId::Num(8)));
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[test]
    fn read_output_reports_truncation_after_rotation() {
        let (dir, session, token_hex) = test_session("dispatch-truncated");
        let mut state = ConnectionState { handshaken: true };
        let log_path = dir.join("rotated.log");
        std::fs::write(&log_path, "0123456789").expect("write log");
        let now = crate::unix_ms_now();
        session
            .registry()
            .insert_job(crate::registry::NewJob {
                job_id: "job-rot".to_string(),
                session_id: "s1".to_string(),
                workspace_id: None,
                command: "cmd /c echo hi".to_string(),
                cwd: "C:/tmp".to_string(),
                cwd_norm: crate::paths::normalize_cwd("C:/tmp"),
                done_condition: String::new(),
                mode: jobd_proto::JobMode::Pipe,
                log_path: log_path.to_string_lossy().to_string(),
                output_bytes_cap: 8,
                lease_expires_at_ms: now + 1_000,
                created_at_ms: now,
                startup_grace_ms: 0,
                check_every_ms: None,
                expected_max_ms: None,
                next_check_due_ms: None,
                deadline_at_ms: None,
                progress_contract: None,
            })
            .expect("insert");
        // 100 bytes were written in total, but only the last 10 survived on disk.
        session
            .registry()
            .record_output("job-rot", 100, true, now + 1)
            .expect("record output");

        let (reply, _) = process_frame(
            &call_frame(11, "read_output", json!({ "job_id": "job-rot", "offset_bytes": 0, "max_bytes": 4096 })),
            &session,
            &token_hex,
            &mut state,
        );
        let parsed = decode_response_frame(&reply).expect("response");
        assert!(parsed.error.is_none(), "{:?}", parsed.error);
        let result = parsed.result.expect("result");
        assert_eq!(result["total_written"], json!(100));
        assert_eq!(result["truncated"], json!(true));
        assert_eq!(result["rotated"], json!(true));
        assert_eq!(result["offset_bytes"], json!(90));
        assert_eq!(result["next_offset"], json!(90));
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn stop_job_with_a_stale_fencing_token_is_rejected() {
        let (dir, session, token_hex) = test_session("dispatch-stop-stale");
        let mut state = ConnectionState { handshaken: true };
        let now = crate::unix_ms_now();
        session
            .registry()
            .insert_job(crate::registry::NewJob {
                job_id: "job-stale".to_string(),
                session_id: "s1".to_string(),
                workspace_id: None,
                command: "cmd /c ping -n 5 127.0.0.1 >nul".to_string(),
                cwd: "C:/tmp".to_string(),
                cwd_norm: crate::paths::normalize_cwd("C:/tmp"),
                done_condition: String::new(),
                mode: jobd_proto::JobMode::Pipe,
                log_path: dir.join("stale.log").to_string_lossy().to_string(),
                output_bytes_cap: 1 << 20,
                lease_expires_at_ms: now + 1_000,
                created_at_ms: now,
                startup_grace_ms: 0,
                check_every_ms: None,
                expected_max_ms: None,
                next_check_due_ms: None,
                deadline_at_ms: None,
                progress_contract: None,
            })
            .expect("insert");
        let (reply, _) = process_frame(
            &call_frame(
                12,
                "stop_job",
                json!({ "job_id": "job-stale", "force_user_stop": false, "expected_fencing_token": 99 }),
            ),
            &session,
            &token_hex,
            &mut state,
        );
        let parsed = decode_response_frame(&reply).expect("response");
        assert_eq!(parsed.error.as_ref().map(|error| error.code), Some(-32009));
        let row = session
            .registry()
            .get_job("job-stale")
            .expect("select")
            .expect("row");
        assert_eq!(row.state, jobd_proto::JobState::Spawning);
        assert_eq!(row.fencing_token, 1);
        session.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
