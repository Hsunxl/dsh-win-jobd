import assert from 'node:assert/strict'
import test from 'node:test'
import {
  SIDECAR_ERRORS,
  SIDECAR_ERROR_BY_CODE,
  SIDECAR_ERROR_BY_NAME,
  SidecarRpcError,
  rpcErrorFrom,
  toJobFailure,
} from '../src/errors.mjs'

/** Stand-in for the seam's JobError, so this suite needs no harness install. */
class StubJobError extends Error {
  constructor(message, code, options) {
    super(message, options)
    this.name = 'JobError'
    this.code = code
  }
}

test('errors: the table covers every v1 code exactly once', () => {
  assert.equal(SIDECAR_ERRORS.length, 15)
  const codes = SIDECAR_ERRORS.map(entry => entry.wireCode)
  assert.equal(new Set(codes).size, codes.length, 'no duplicated wire codes')
  const names = SIDECAR_ERRORS.map(entry => entry.name)
  assert.equal(new Set(names).size, names.length, 'no duplicated symbolic names')
  for (const entry of SIDECAR_ERRORS) {
    assert.ok(entry.wireCode < 0, 'sidecar codes are negative')
    assert.ok(entry.meaning.length > 0)
  }
})

test('errors: the JSON-RPC reserved and contract codes keep their published numbers', () => {
  assert.equal(SIDECAR_ERROR_BY_NAME.get('ERR_PARSE').wireCode, -32700)
  assert.equal(SIDECAR_ERROR_BY_NAME.get('ERR_INVALID_REQUEST').wireCode, -32600)
  assert.equal(SIDECAR_ERROR_BY_NAME.get('ERR_METHOD_NOT_FOUND').wireCode, -32601)
  assert.equal(SIDECAR_ERROR_BY_NAME.get('ERR_UNAUTHENTICATED').wireCode, -32001)
  assert.equal(SIDECAR_ERROR_BY_NAME.get('ERR_STALE_FENCING_TOKEN').wireCode, -32009)
  assert.equal(SIDECAR_ERROR_BY_NAME.get('ERR_CWD_QUARANTINED').wireCode, -32010)
  assert.equal(SIDECAR_ERROR_BY_NAME.get('ERR_NOT_IMPLEMENTED').wireCode, -32012)
  assert.equal(SIDECAR_ERROR_BY_CODE.get(-32009).name, 'ERR_STALE_FENCING_TOKEN')
})

test('errors: -32009 maps onto the lost-owner code', () => {
  const error = rpcErrorFrom({ code: -32009, message: 'ERR_STALE_FENCING_TOKEN', data: { expected: 3 } }, 'renew_lease')
  assert.ok(error instanceof SidecarRpcError)
  assert.equal(error.wireCode, -32009)
  assert.equal(error.symbolicName, 'ERR_STALE_FENCING_TOKEN')
  assert.equal(error.jobCode, 'JOB_OWNER_NOT_LIVE')
  assert.equal(error.method, 'renew_lease')
  assert.deepEqual(error.data, { expected: 3 })
})

test('errors: -32010 maps onto the unavailable-controller code', () => {
  const error = rpcErrorFrom({ code: -32010, message: 'ERR_CWD_QUARANTINED' }, 'start_job')
  assert.equal(error.jobCode, 'JOB_CONTROLLER_UNAVAILABLE')
  assert.equal(error.symbolicName, 'ERR_CWD_QUARANTINED')
})

test('errors: a quarantine refusal becomes a JobError that keeps the sidecar cause', () => {
  const refusal = rpcErrorFrom({ code: -32010, message: 'ERR_CWD_QUARANTINED' }, 'start_job')
  const failure = toJobFailure(refusal, StubJobError, 'background job start')
  assert.ok(failure instanceof StubJobError)
  assert.equal(failure.code, 'JOB_CONTROLLER_UNAVAILABLE')
  assert.match(failure.message, /background job start: ERR_CWD_QUARANTINED/)
  assert.equal(failure.cause, refusal)
})

test('errors: every mapped code lands on one of the seam codes', () => {
  const seamCodes = new Set([
    'JOB_CONTROLLER_UNAVAILABLE',
    'JOB_NOT_FOUND',
    'JOB_FOREIGN_SESSION',
    'JOB_OWNER_NOT_LIVE',
    'JOB_OWNER_REGISTRY_UNAVAILABLE',
    'JOB_LIMIT_REACHED',
  ])
  for (const entry of SIDECAR_ERRORS) {
    if (entry.jobCode === null) continue
    assert.ok(seamCodes.has(entry.jobCode), `${entry.name} maps onto a real seam code`)
  }
})

test('errors: a state refusal stays a plain error the call site can shape', () => {
  const refusal = rpcErrorFrom({ code: -32004, message: 'ERR_INVALID_STATE' }, 'stop_job')
  assert.equal(refusal.jobCode, null)
  const failure = toJobFailure(refusal, StubJobError, 'background job stop')
  assert.ok(!(failure instanceof StubJobError), 'no seam code is invented for a state refusal')
  assert.equal(failure.cause, refusal)
  assert.match(failure.message, /ERR_INVALID_STATE/)
})

test('errors: an unknown code is preserved verbatim', () => {
  const error = rpcErrorFrom({ code: -32999, message: 'something new' }, 'query_health')
  assert.equal(error.entry, null)
  assert.equal(error.symbolicName, 'ERR_UNKNOWN(-32999)')
  assert.equal(error.jobCode, null)
  assert.equal(error.message, 'something new')
})

test('errors: a reply without a code is treated as a pipe failure', () => {
  const error = rpcErrorFrom({}, 'list_jobs')
  assert.equal(error.wireCode, -32007)
  assert.match(error.message, /without a message/)
})

test('errors: quota exhaustion maps onto the limit code', () => {
  assert.equal(rpcErrorFrom({ code: -32005, message: 'ERR_OUTPUT_QUOTA' }).jobCode, 'JOB_LIMIT_REACHED')
  assert.equal(rpcErrorFrom({ code: -32003, message: 'ERR_JOB_NOT_FOUND' }).jobCode, 'JOB_NOT_FOUND')
  assert.equal(rpcErrorFrom({ code: -32001, message: 'ERR_UNAUTHENTICATED' }).jobCode, 'JOB_CONTROLLER_UNAVAILABLE')
})