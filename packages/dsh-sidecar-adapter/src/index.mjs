/**
 * Windows background-job sidecar adapters for DeepSeek Harness.
 *
 * Two faces: {@link PipeTransport} + {@link SidecarClient} speak the frozen v1
 * wire contract, and {@link SidecarJobRegistry} implements the `ctx.jobs`
 * seam on top of them. Load this package as a plugin row to register
 * `ctx.jobs`; the transport is created from the composition config, or
 * injected through `config.transport` for tests.
 * @module dsh-sidecar-adapter
 */

export { SidecarClient, READ_OUTPUT_MAX_BYTES, WRITE_STDIN_MAX_BYTES, isTerminalState } from './client.mjs'
export {
  PIPE_FAILED,
  SIDECAR_ERRORS,
  SIDECAR_ERROR_BY_CODE,
  SIDECAR_ERROR_BY_NAME,
  SidecarRpcError,
  rpcErrorFrom,
  toJobFailure,
} from './errors.mjs'
export {
  FRAME_ERROR,
  FrameError,
  MAX_FRAME_BYTES,
  PREFIX_BYTES,
  decodeFrame,
  decodeFrames,
  encodeFrame,
  encodeJsonFrame,
} from './frame.mjs'
export {
  LOCK_ENV,
  LOCK_FILE_NAME,
  PIPE_ENV,
  PIPE_HASH_LENGTH,
  PIPE_PREFIX,
  PROFILE_ENV,
  PROFILE_HASH_LENGTH,
  TOKEN_ENV,
  ownerHash,
  pipePathFor,
  profileHash,
  readSidecarLock,
  resolveSidecarCoordinates,
  userHash,
} from './pipe.mjs'
export { OutputRing } from './ring.mjs'
export {
  DEFAULT_STARTUP_TIMEOUT_MS,
  DEFAULT_STOP_TIMEOUT_MS,
  SIDECAR_SPAWN_OPTIONS,
  launchSidecar,
  readStartupBanner,
  spawnSidecar,
  stopSidecar,
} from './launch.mjs'
export {
  DEFAULT_CONFIG,
  DEFAULT_DRAIN_BYTES,
  SIDECAR_JOB_MODE,
  SIDECAR_JOB_STATE,
  SidecarJobRegistry,
  seamStatusFor,
} from './registry.mjs'
export {
  HELLO_CLIENT_NAME_MAX,
  HELLO_TOKEN_HEX_LENGTH,
  JSONRPC_VERSION,
  METHODS,
  METHOD_NAMES,
  PROTO_VERSION,
  ContractError,
  assertHelloParams,
  assertHelloResult,
  isResponse,
  parseMessage,
  requestEnvelope,
} from './rpc.mjs'
export { SEAM_SPECIFIER, SEAM_URL_ENV, jobSeam, loadJobSeam } from './seam.mjs'
export { DEFAULT_HELLO_TIMEOUT_MS, DEFAULT_RECONNECT, DEFAULT_REQUEST_TIMEOUT_MS, PipeTransport, TRANSPORT_STATE } from './transport.mjs'
export {
  WATCHDOG_VERDICT,
  WATCHDOG_VERDICTS,
  assertWatchdogVerdict,
  isStaleFencingToken,
  isWatchdogEventKind,
  isWatchdogVerdict,
  parseEventPayload,
} from './watchdog.mjs'

export { SidecarJobRegistry as default } from './registry.mjs'
