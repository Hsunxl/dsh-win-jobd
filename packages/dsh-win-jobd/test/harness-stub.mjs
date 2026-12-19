/**
 * Placeholder for the installed `@deepseek-ai/dsh*` packages.
 *
 * `_fixture.mjs` points the harness URLs here when no install is found, only so a
 * harness-dependent suite can be *loaded* and then report every test as skipped. Nothing in this
 * file is exercised: `suiteTest` skips those tests, and the real runs resolve the installed
 * packages instead (see `DSH_INSTALL_ROOT`).
 * @module dsh-win-jobd/test/harness-stub
 */

/** Stand-in for the seam's error class. */
export class JobError extends Error {
  /**
   * @param {string} message - error text.
   * @param {string} [code] - seam error code.
   */
  constructor(message, code) {
    super(message)
    this.code = code
  }
}

/** Stand-in for the seam's `JobRegistry` service base class. */
export class JobRegistry {}

/** Stand-in for the cordis `Context`. */
export class Context {}

/**
 * Stand-in for the composition patch parser.
 * @param {any} entries - anything.
 * @returns {any} the input.
 */
export function applyEntryPatches(entries) {
  return entries
}

/** Stand-in for the in-memory seam implementation. */
export default class LocalJobRegistry extends JobRegistry {}
