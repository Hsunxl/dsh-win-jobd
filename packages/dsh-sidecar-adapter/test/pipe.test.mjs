import assert from 'node:assert/strict'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import {
  LOCK_FILE_NAME,
  PIPE_PREFIX,
  PROFILE_HASH_LENGTH,
  pipePathFor,
  profileHash,
  readSidecarLock,
  resolveSidecarCoordinates,
  userHash,
} from '../src/pipe.mjs'

const BACKSLASH = String.fromCharCode(92)

/** Create a scratch directory under the OS temp directory. */
async function scratch() {
  return await mkdtemp(join(tmpdir(), 'dsh-sidecar-adapter-test-'))
}

test('pipe: the prefix is the documented Win32 local pipe namespace', () => {
  const expected = BACKSLASH + BACKSLASH + '.' + BACKSLASH + 'pipe' + BACKSLASH + 'dsh-win-sidecar-v1-'
  assert.equal(PIPE_PREFIX, expected)
})

test('pipe: the default name carries the owner hash and the profile hash8', () => {
  const owner = userHash({ hostname: 'HOST', username: 'ACCOUNT' })
  assert.match(owner, /^[0-9a-f]{16}$/)
  const profile = profileHash('C:/profiles/example')
  assert.match(profile, new RegExp('^[0-9a-f]{' + PROFILE_HASH_LENGTH + '}$'))
  assert.equal(pipePathFor(owner, profile), PIPE_PREFIX + owner + '-' + profile)
  assert.equal(pipePathFor(owner), PIPE_PREFIX + owner)
})

test('pipe: the owner hash is stable per host and account, and differs across accounts', () => {
  assert.equal(
    userHash({ hostname: 'h', username: 'a' }),
    userHash({ hostname: 'H', username: 'A' }),
    'the digest is case-insensitive',
  )
  assert.notEqual(userHash({ hostname: 'h', username: 'a' }), userHash({ hostname: 'h', username: 'b' }))
})

test('pipe: profileHash rejects an empty id', () => {
  assert.throws(() => profileHash(''), /non-empty string/)
  assert.throws(() => profileHash(undefined), /non-empty string/)
})

test('pipe: a lock file written by the sidecar is read through the frozen keys', async () => {
  const dir = await scratch()
  try {
    const path = join(dir, LOCK_FILE_NAME)
    const pipePath = pipePathFor('0123456789abcdef', 'deadbeef')
    await writeFile(path, JSON.stringify({
      pid: 4321,
      process_seq: 9,
      pipe: pipePath,
      token_hex: 'a'.repeat(64),
      proto_version: 1,
    }), 'utf8')
    const lock = await readSidecarLock(path)
    assert.equal(lock.pipePath, pipePath)
    assert.equal(lock.token, 'a'.repeat(64))
    assert.equal(lock.pid, 4321)
    assert.equal(lock.processSeq, 9)
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('pipe: a hand-written lock file with pipe_path and token is still accepted', async () => {
  const dir = await scratch()
  try {
    const path = join(dir, LOCK_FILE_NAME)
    await writeFile(path, JSON.stringify({ pipe_path: pipePathFor('abc'), token: 'b'.repeat(64) }), 'utf8')
    const lock = await readSidecarLock(path)
    assert.equal(lock.pipePath, pipePathFor('abc'))
    assert.equal(lock.pid, undefined)
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('pipe: a missing or malformed lock file returns null instead of throwing', async () => {
  const dir = await scratch()
  try {
    assert.equal(await readSidecarLock(join(dir, 'nope.json')), null)
    assert.equal(await readSidecarLock(''), null)
    await writeFile(join(dir, 'bad.json'), '{not json', 'utf8')
    assert.equal(await readSidecarLock(join(dir, 'bad.json')), null)
    await writeFile(join(dir, 'empty.json'), '{}', 'utf8')
    assert.equal(await readSidecarLock(join(dir, 'empty.json')), null)
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('pipe: DSH_SIDECAR_PIPE wins over the lock file and over the computed default', async () => {
  const dir = await scratch()
  try {
    const path = join(dir, LOCK_FILE_NAME)
    await writeFile(path, JSON.stringify({ pipe: pipePathFor('fromlock'), token_hex: 'c'.repeat(64) }), 'utf8')
    const resolved = await resolveSidecarCoordinates({
      env: { DSH_SIDECAR_PIPE: pipePathFor('fromenv'), DSH_SIDECAR_LOCK: path },
      identity: { hostname: 'h', username: 'a' },
    })
    assert.equal(resolved.source, 'env')
    assert.equal(resolved.pipePath, pipePathFor('fromenv'))
    assert.equal(resolved.token, 'c'.repeat(64), 'the token still comes from the lock file')
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('pipe: discovery falls back to the lock file, then to the derived default', async () => {
  const dir = await scratch()
  try {
    const path = join(dir, LOCK_FILE_NAME)
    await writeFile(path, JSON.stringify({ pipe: pipePathFor('fromlock'), token_hex: 'd'.repeat(64) }), 'utf8')
    const fromLock = await resolveSidecarCoordinates({
      env: { DSH_SIDECAR_LOCK: path },
      identity: { hostname: 'h', username: 'a' },
    })
    assert.equal(fromLock.source, 'lock')
    assert.equal(fromLock.pipePath, pipePathFor('fromlock'))

    const fallback = await resolveSidecarCoordinates({
      env: {},
      lockPath: join(dir, 'absent.json'),
      identity: { hostname: 'h', username: 'a' },
      profileId: 'C:/profiles/example',
    })
    assert.equal(fallback.source, 'default')
    assert.equal(fallback.token, null)
    assert.equal(
      fallback.pipePath,
      pipePathFor(userHash({ hostname: 'h', username: 'a' }), profileHash('C:/profiles/example')),
      'the derived name carries both hashes',
    )
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
})

test('pipe: a known profile derives the per-profile lock path', async () => {
  const resolved = await resolveSidecarCoordinates({
    env: { LOCALAPPDATA: join(tmpdir(), 'dsh-adapter-local-appdata') },
    identity: { hostname: 'h', username: 'a' },
    profileId: 'C:/profiles/example',
  })
  assert.equal(resolved.source, 'default')
  assert.equal(
    resolved.lockPath,
    join(tmpdir(), 'dsh-adapter-local-appdata', 'dsh-win-sidecar', profileHash('C:/profiles/example'), LOCK_FILE_NAME),
  )
})
