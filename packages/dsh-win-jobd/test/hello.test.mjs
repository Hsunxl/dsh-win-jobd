import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import test from 'node:test'
import { decodeFrames, encodeJsonFrame } from '../src/frame.mjs'
import { ContractError, HELLO_TOKEN_HEX_LENGTH, assertHelloParams, assertHelloResult } from '../src/rpc.mjs'
import { SidecarRpcError } from '../src/errors.mjs'
import { PipeTransport, TRANSPORT_STATE } from '../src/transport.mjs'

const TOKEN = 'a'.repeat(HELLO_TOKEN_HEX_LENGTH)

/**
 * In-memory stand-in for a connected pipe: it parses what the transport writes
 * and answers through the `data` event, so framing plus the handshake run for
 * real without a socket.
 */
class FakePipe extends EventEmitter {
  connecting = false
  destroyed = false
  sent = []

  constructor(responder) {
    super()
    this.responder = responder
  }

  write(frame, callback) {
    const drained = decodeFrames(frame)
    for (const payload of drained.payloads) {
      const message = JSON.parse(payload.toString('utf8'))
      this.sent.push(message)
      const reply = this.responder(message)
      if (reply !== undefined) setImmediate(() => this.emit('data', encodeJsonFrame(reply)))
    }
    callback?.()
    return true
  }

  destroy() {
    if (this.destroyed) return
    this.destroyed = true
    setImmediate(() => this.emit('close'))
  }
}

/** A pipe that completes the handshake and echoes a canned result for other methods. */
function healthyPipe(resultFor = () => ({ ok: true })) {
  return new FakePipe((message) => {
    if (message.method === 'hello') {
      return { jsonrpc: '2.0', id: message.id, result: { proto_version: 1, pid: 9001, user_hash: 'deadbeef' } }
    }
    return { jsonrpc: '2.0', id: message.id, result: resultFor(message) }
  })
}

test('hello: a token shorter than 32 bytes is rejected locally', () => {
  assert.throws(
    () => assertHelloParams({ token: 'abc', client_name: 'x', proto_version: 1 }),
    (error) => {
      assert.ok(error instanceof ContractError)
      assert.equal(error.code, 'ERR_HELLO_TOKEN')
      return true
    },
  )
})

test('hello: an uppercase or non-hex token is rejected', () => {
  assert.throws(() => assertHelloParams({ token: 'A'.repeat(64), client_name: 'x', proto_version: 1 }), /lowercase hex/)
  assert.throws(() => assertHelloParams({ token: 'z'.repeat(64), client_name: 'x', proto_version: 1 }), /lowercase hex/)
  assert.throws(() => assertHelloParams({ token: TOKEN + 'a', client_name: 'x', proto_version: 1 }), /lowercase hex/)
})

test('hello: a missing or over-long client name is rejected', () => {
  assert.throws(() => assertHelloParams({ token: TOKEN, proto_version: 1 }), /client_name/)
  assert.throws(() => assertHelloParams({ token: TOKEN, client_name: '', proto_version: 1 }), /client_name/)
  assert.throws(() => assertHelloParams({ token: TOKEN, client_name: 'n'.repeat(129), proto_version: 1 }), /client_name/)
})

test('hello: a proto_version other than 1 is rejected with the contract code', () => {
  assert.throws(
    () => assertHelloParams({ token: TOKEN, client_name: 'x', proto_version: 2 }),
    (error) => {
      assert.equal(error.code, 'ERR_UNSUPPORTED_PROTO')
      return true
    },
  )
  assert.throws(() => assertHelloParams(null), /params must be an object/)
})

test('hello: a valid handshake is accepted and frozen', () => {
  const accepted = assertHelloParams({ token: TOKEN, client_name: 'adapter', proto_version: 1 })
  assert.deepEqual(accepted, { token: TOKEN, client_name: 'adapter', proto_version: 1 })
  assert.ok(Object.isFrozen(accepted))
})

test('hello: a reply carrying another proto_version is rejected', () => {
  assert.throws(
    () => assertHelloResult({ proto_version: 2, pid: 1, user_hash: 'h' }),
    (error) => {
      assert.equal(error.code, 'ERR_UNSUPPORTED_PROTO')
      return true
    },
  )
  assert.throws(() => assertHelloResult({ proto_version: 1, pid: 0, user_hash: 'h' }), /pid must be a positive integer/)
  assert.throws(() => assertHelloResult({ proto_version: 1, pid: 1 }), /user_hash must be a string/)
})

test('transport: the first frame on a fresh connection is hello with the contract fields', async () => {
  const pipe = healthyPipe()
  const transport = new PipeTransport({ pipePath: 'pipe-test', token: TOKEN, clientName: 'adapter', connect: () => pipe })
  assert.deepEqual(await transport.call('list_jobs', {}), { ok: true })
  assert.equal(pipe.sent[0].method, 'hello')
  assert.equal(pipe.sent[0].jsonrpc, '2.0')
  assert.deepEqual(pipe.sent[0].params, { token: TOKEN, client_name: 'adapter', proto_version: 1 })
  assert.equal(pipe.sent[1].method, 'list_jobs')
  assert.equal(transport.state, TRANSPORT_STATE.READY)
  assert.equal(transport.helloCount, 1)
  assert.equal(transport.helloResult.pid, 9001)
  await transport.close()
})

test('transport: an invalid token never reaches the wire', async () => {
  const pipe = healthyPipe()
  const transport = new PipeTransport({ pipePath: 'pipe-test', token: 'short', connect: () => pipe })
  await assert.rejects(() => transport.call('list_jobs', {}), (error) => {
    assert.equal(error.code, 'ERR_HELLO_TOKEN')
    return true
  })
  assert.equal(pipe.sent.length, 0)
  await transport.close()
})

test('transport: a token provider is used, so the lock file can appear later', async () => {
  const pipe = healthyPipe()
  const transport = new PipeTransport({ pipePath: 'pipe-test', token: async () => TOKEN, connect: () => pipe })
  await transport.call('list_jobs', {})
  assert.equal(pipe.sent[0].params.token, TOKEN)
  await transport.close()
})

test('transport: an unauthenticated reply maps onto the unavailable-controller code', async () => {
  const pipe = new FakePipe(message => {
    if (message.method === 'hello') {
      return { jsonrpc: '2.0', id: message.id, result: { proto_version: 1, pid: 9001, user_hash: 'deadbeef' } }
    }
    return { jsonrpc: '2.0', id: message.id, error: { code: -32001, message: 'ERR_UNAUTHENTICATED', data: { need: 'hello' } } }
  })
  const transport = new PipeTransport({ pipePath: 'pipe-test', token: TOKEN, connect: () => pipe })
  await assert.rejects(() => transport.call('list_jobs', {}), (error) => {
    assert.ok(error instanceof SidecarRpcError)
    assert.equal(error.wireCode, -32001)
    assert.equal(error.symbolicName, 'ERR_UNAUTHENTICATED')
    assert.equal(error.jobCode, 'JOB_CONTROLLER_UNAVAILABLE')
    return true
  })
  await transport.close()
})

test('transport: a refused handshake is reported once, without reconnect churn', async () => {
  let dials = 0
  const transport = new PipeTransport({
    pipePath: 'pipe-test',
    token: TOKEN,
    sleep: async () => {},
    reconnect: { attempts: 4, baseMs: 0, maxMs: 0, factor: 1 },
    connect: () => {
      dials += 1
      return new FakePipe(message => ({
        jsonrpc: '2.0',
        id: message.id,
        error: { code: -32002, message: 'ERR_UNSUPPORTED_PROTO' },
      }))
    },
  })
  await assert.rejects(() => transport.call('list_jobs', {}), (error) => {
    assert.equal(error.wireCode, -32002)
    return true
  })
  assert.equal(dials, 1, 'the refusal ends the dial loop instead of retrying it')
})

test('transport: a silent peer times the call out instead of hanging', async () => {
  const pipe = new FakePipe(message => (message.method === 'hello'
    ? { jsonrpc: '2.0', id: message.id, result: { proto_version: 1, pid: 1, user_hash: 'h' } }
    : undefined))
  const transport = new PipeTransport({ pipePath: 'pipe-test', token: TOKEN, connect: () => pipe })
  await assert.rejects(
    () => transport.call('query_health', { job_id: 'x' }, { timeoutMs: 40 }),
    /timed out after 40ms/,
  )
  await transport.close()
})

test('transport: a pipe that never answers the handshake fails with the pipe code', async () => {
  const transport = new PipeTransport({
    pipePath: 'pipe-test',
    token: TOKEN,
    helloTimeoutMs: 20,
    sleep: async () => {},
    reconnect: { attempts: 2, baseMs: 0, maxMs: 0, factor: 1 },
    connect: () => new FakePipe(() => undefined),
  })
  await assert.rejects(() => transport.call('list_jobs', {}), (error) => {
    assert.ok(error instanceof SidecarRpcError)
    assert.equal(error.wireCode, -32007)
    return true
  })
})

test('transport: dial failures retry with the reconnect policy, then succeed', async () => {
  const pipe = healthyPipe()
  let attempts = 0
  const transport = new PipeTransport({
    pipePath: 'pipe-test',
    token: TOKEN,
    reconnect: { attempts: 3, baseMs: 0, maxMs: 0, factor: 1 },
    sleep: async () => {},
    connect: () => {
      attempts += 1
      if (attempts < 3) throw new Error('pipe is not up yet')
      return pipe
    },
  })
  const result = await transport.call('list_jobs', {})
  assert.deepEqual(result, { ok: true })
  assert.equal(attempts, 3, 'two failed dials were retried')
  assert.equal(transport.connectCount, 3)
  assert.equal(transport.state, TRANSPORT_STATE.READY)
  await transport.close()
})

test('transport: exhausted reconnect attempts surface the pipe error', async () => {
  let attempts = 0
  const transport = new PipeTransport({
    pipePath: 'pipe-test',
    token: TOKEN,
    reconnect: { attempts: 2, baseMs: 0, maxMs: 0, factor: 1 },
    sleep: async () => {},
    connect: () => {
      attempts += 1
      throw new Error('no listener')
    },
  })
  await assert.rejects(() => transport.call('list_jobs', {}), (error) => {
    assert.ok(error instanceof SidecarRpcError)
    assert.equal(error.wireCode, -32007)
    return true
  })
  assert.equal(attempts, 2)
})

test('transport: a closed transport refuses new calls', async () => {
  const pipe = healthyPipe()
  const transport = new PipeTransport({ pipePath: 'pipe-test', token: TOKEN, connect: () => pipe })
  await transport.call('list_jobs', {})
  await transport.close()
  assert.equal(transport.state, TRANSPORT_STATE.CLOSED)
  await assert.rejects(() => transport.call('list_jobs', {}), /transport closed/)
})