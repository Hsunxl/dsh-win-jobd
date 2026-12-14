/**
 * Named-pipe discovery.
 *
 * The default name is `\\.\pipe\dsh-win-sidecar-v1-<owner-hash>-<profile-hash8>`,
 * matching `docs/CONTRACT_V1.md`. Discovery is layered so no caller has to guess:
 * an explicit `DSH_SIDECAR_PIPE`, then the coordinates the sidecar publishes in
 * its lock file (`pipe`, `token_hex`), then the computed default name.
 *
 * The account and host are only ever rendered as a digest, and the raw values
 * are never logged, so a pipe name cannot leak who is running the adapter.
 * @module dsh-sidecar-adapter/pipe
 */

import { createHash } from 'node:crypto'
import { readFile } from 'node:fs/promises'
import { hostname as osHostname, userInfo } from 'node:os'
import { join } from 'node:path'

/** Pipe namespace prefix for protocol v1. */
export const PIPE_PREFIX = '\\\\.\\pipe\\dsh-win-sidecar-v1-'

/** Environment variable that overrides the whole pipe path. */
export const PIPE_ENV = 'DSH_SIDECAR_PIPE'

/** Environment variable that names the sidecar lock file to read discovery facts from. */
export const LOCK_ENV = 'DSH_SIDECAR_LOCK'

/** Environment variable that carries the hello token, for hosts without a lock file. */
export const TOKEN_ENV = 'DSH_SIDECAR_TOKEN'

/** Environment variable that names the profile whose sidecar directory holds the lock file. */
export const PROFILE_ENV = 'DSH_SIDECAR_PROFILE'

/** Lock-file name the sidecar writes inside its per-profile state directory. */
export const LOCK_FILE_NAME = 'sidecar.lock.json'

/** Length of the rendered owner hash suffix. */
export const PIPE_HASH_LENGTH = 16

/** Length of the rendered profile hash suffix. */
export const PROFILE_HASH_LENGTH = 8

/**
 * Stable short hash of the account and host a sidecar serves.
 * @param {{ hostname?: string, username?: string }} [identity] - overrides for tests.
 * @returns {string} {@link PIPE_HASH_LENGTH} lowercase hex characters.
 */
export function userHash(identity = {}) {
  const host = identity.hostname ?? osHostname()
  const account = identity.username ?? userInfo().username
  const material = `${host.toLowerCase()}\n${account.toLowerCase()}`
  return createHash('sha256').update(material, 'utf8').digest('hex').slice(0, PIPE_HASH_LENGTH)
}

/** Alias of {@link userHash}, named for the contract's `<owner-hash>` segment. */
export const ownerHash = userHash

/**
 * Short digest of one profile id, the `<profile-hash8>` path segment.
 * @param {string} profileId - stable profile identifier (normally the profile directory).
 * @returns {string} {@link PROFILE_HASH_LENGTH} lowercase hex characters.
 */
export function profileHash(profileId) {
  if (typeof profileId !== 'string' || profileId.length === 0) {
    throw new TypeError('profileHash: profileId must be a non-empty string')
  }
  return createHash('sha256').update(profileId, 'utf8').digest('hex').slice(0, PROFILE_HASH_LENGTH)
}

/**
 * Compose the pipe path for one owner and, when known, one profile.
 * @param {string} owner - {@link userHash} output.
 * @param {string} [profile] - {@link profileHash} output.
 * @returns {string} the full `\\.\pipe\...` path.
 */
export function pipePathFor(owner, profile) {
  return profile === undefined ? `${PIPE_PREFIX}${owner}` : `${PIPE_PREFIX}${owner}-${profile}`
}

/**
 * Read and validate the sidecar lock file.
 *
 * The frozen contract writes `{ pid, process_seq, pipe, token_hex, proto_version }`;
 * the adapter also accepts `pipe_path`/`token` so a hand-written discovery file
 * and the CLI's stdout shape both work. Missing files and malformed content
 * return `null` rather than throwing, so discovery can fall through.
 * @param {string} path - absolute path to the lock file.
 * @returns {Promise<{ pipePath: string, token: string, pid?: number, processSeq?: number }|null>} validated facts.
 */
export async function readSidecarLock(path) {
  if (typeof path !== 'string' || path.length === 0) return null
  let text
  try {
    text = await readFile(path, 'utf8')
  } catch {
    return null
  }
  let parsed
  try {
    parsed = JSON.parse(text)
  } catch {
    return null
  }
  if (parsed === null || typeof parsed !== 'object') return null
  const pipePath = typeof parsed.pipe === 'string' && parsed.pipe.length > 0 ? parsed.pipe : parsed.pipe_path
  const token = typeof parsed.token_hex === 'string' && parsed.token_hex.length > 0 ? parsed.token_hex : parsed.token
  if (typeof pipePath !== 'string' || pipePath.length === 0) return null
  if (typeof token !== 'string' || token.length === 0) return null
  const pid = Number.isInteger(parsed.pid) ? parsed.pid : undefined
  const processSeq = Number.isInteger(parsed.process_seq) ? parsed.process_seq : undefined
  return { pipePath, token, pid, processSeq }
}

/**
 * Default lock path inside the per-profile state directory.
 * @param {{ env: Record<string, string|undefined>, profileId?: string }} options - environment and profile.
 * @returns {string|undefined} the lock path, when a directory can be derived.
 */
function defaultLockPath(options) {
  const base = options.env.LOCALAPPDATA
  if (options.profileId === undefined || typeof base !== 'string' || base.length === 0) return undefined
  return join(base, 'dsh-win-sidecar', profileHash(options.profileId), LOCK_FILE_NAME)
}

/**
 * Resolve the pipe path and hello token for this process.
 *
 * Order, highest first: `DSH_SIDECAR_PIPE` / `DSH_SIDECAR_TOKEN`, the lock
 * file, then the computed default name. A path from the environment is
 * authoritative even when the lock file disagrees, because an operator who set
 * it is overriding discovery on purpose.
 * @param {{ env?: Record<string, string|undefined>, lockPath?: string, profileId?: string,
 *   identity?: { hostname?: string, username?: string } }} [options] - overrides.
 * @returns {Promise<{ pipePath: string, token: string|null, source: string, lockPath?: string }>} the coordinates.
 */
export async function resolveSidecarCoordinates(options = {}) {
  const env = options.env ?? process.env
  const identity = options.identity ?? {}
  const profileId = options.profileId ?? env[PROFILE_ENV]
  const lockPath = options.lockPath ?? env[LOCK_ENV] ?? defaultLockPath({ env, profileId })
  const lock = await readSidecarLock(lockPath ?? '')
  const envPath = env[PIPE_ENV]
  const envToken = env[TOKEN_ENV]
  const defaultPath = pipePathFor(userHash(identity), profileId === undefined ? undefined : profileHash(profileId))
  if (typeof envPath === 'string' && envPath.length > 0) {
    return { pipePath: envPath, token: envToken ?? lock?.token ?? null, source: 'env' }
  }
  if (lock !== null) {
    return { pipePath: lock.pipePath, token: envToken ?? lock.token, source: 'lock', lockPath }
  }
  return { pipePath: defaultPath, token: envToken ?? null, source: 'default', ...(lockPath === undefined ? {} : { lockPath }) }
}
