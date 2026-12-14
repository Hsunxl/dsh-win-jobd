/**
 * The four watchdog verdicts of protocol v1, and the message shapes the
 * adapter exchanges with a reviewer hook.
 *
 * A verdict is a request to the sidecar, never a local state change: every one
 * of them bumps the fencing token under compare-and-swap, so a verdict issued
 * against a token the caller no longer owns is refused with
 * `ERR_STALE_FENCING_TOKEN` (-32009) instead of acting on a job somebody else
 * has taken over. The reviewer hook therefore never decides on its own; it
 * returns one of these strings and the registry applies it with the token it
 * holds at that moment.
 * @module dsh-sidecar-adapter/watchdog
 */

import { SidecarRpcError } from './errors.mjs'

/** The four verdicts, in the order `docs/WAVE2_CONTRACT.md` lists them. */
export const WATCHDOG_VERDICT = Object.freeze({
  /** Extend the lease and force `working`; the quiet-job default (never kill on silence). */
  RENEW_LEASE: 'RENEW_LEASE',
  /** The job is most likely waiting for a human: state `input_required`. */
  ESCALATE_INPUT_REQUIRED: 'ESCALATE_INPUT_REQUIRED',
  /** Emit `foreground_nudge` so the host can show the job to the user. */
  NUDGE_FOREGROUND: 'NUDGE_FOREGROUND',
  /** The only verdict that stops a job; persists `failure_class = "watchdog_terminated"`. */
  TERMINATE_AND_POSTMORTEM: 'TERMINATE_AND_POSTMORTEM',
})

/** Every verdict as a list, for validation and coverage assertions. */
export const WATCHDOG_VERDICTS = Object.freeze(Object.values(WATCHDOG_VERDICT))

/** True when `value` is one of the four wire verdicts. */
export function isWatchdogVerdict(value) {
  return typeof value === 'string' && WATCHDOG_VERDICTS.includes(value)
}

/**
 * Reject a values that is not one of the four verdicts, before it reaches the wire.
 * @param {unknown} verdict - candidate verdict.
 * @returns {string} the same verdict.
 * @throws {TypeError} when the value is not a verdict.
 */
export function assertWatchdogVerdict(verdict) {
  if (!isWatchdogVerdict(verdict)) {
    throw new TypeError(`watchdog verdict must be one of ${WATCHDOG_VERDICTS.join(', ')}, got ${JSON.stringify(verdict)}`)
  }
  return verdict
}

/**
 * Decode one wire event payload without trusting its shape.
 *
 * `attach_events` carries payloads as JSON text, and a malformed or absent
 * payload must not turn into a thrown parse error inside the mirror pump: the
 * event kind alone is still worth relaying.
 * @param {unknown} payloadJson - the `payload_json` member of one event.
 * @returns {Record<string, any>} the decoded object, or an empty object.
 */
export function parseEventPayload(payloadJson) {
  if (typeof payloadJson !== 'string' || payloadJson.length === 0) return {}
  try {
    const parsed = JSON.parse(payloadJson)
    return parsed !== null && typeof parsed === 'object' ? parsed : {}
  } catch {
    return {}
  }
}

/**
 * True for the three events protocol v1 pushes beyond the settled stream.
 * @param {unknown} kind - the event kind.
 * @returns {boolean} whether the kind is one of the watchdog-facing events.
 */
export function isWatchdogEventKind(kind) {
  return kind === 'input_required' || kind === 'watchdog_escalation' || kind === 'foreground_nudge'
}

/**
 * Whether a failure is the fencing CAS refusal, so a caller can re-read the token and retry.
 * @param {unknown} failure - any thrown value.
 * @returns {boolean} true for `ERR_STALE_FENCING_TOKEN`.
 */
export function isStaleFencingToken(failure) {
  return failure instanceof SidecarRpcError && failure.wireCode === -32009
}
