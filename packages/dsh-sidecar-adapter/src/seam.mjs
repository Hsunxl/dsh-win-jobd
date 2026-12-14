/**
 * Resolve the `ctx.jobs` seam package.
 *
 * The adapter must extend the *installed* `JobRegistry` class, so the seam is
 * resolved at load time instead of being duplicated here. In a composed
 * profile the bare specifier resolves through the profile's `node_modules`;
 * a test or a standalone harness points `DSH_JOBS_SEAM_URL` at an absolute
 * `file:` URL of the installed package.
 * @module dsh-sidecar-adapter/seam
 */

/** Environment variable holding an absolute `file:` URL of `@deepseek-ai/dsh-jobs`. */
export const SEAM_URL_ENV = 'DSH_JOBS_SEAM_URL'

/** Bare specifier used when no override is set. */
export const SEAM_SPECIFIER = '@deepseek-ai/dsh-jobs'

/**
 * Import the seam and assert it exports the two symbols the adapter needs.
 * @param {{ url?: string }} [options] - explicit module URL.
 * @returns {Promise<{ JobRegistry: Function, JobError: Function, url: string }>} the seam classes.
 */
export async function loadJobSeam(options = {}) {
  const url = options.url ?? process.env[SEAM_URL_ENV] ?? SEAM_SPECIFIER
  let mod
  try {
    mod = await import(url)
  } catch (error) {
    throw new Error(
      `dsh-sidecar-adapter: cannot load the ctx.jobs seam from "${url}"; `
      + `install @deepseek-ai/dsh-jobs or point ${SEAM_URL_ENV} at its lib/index.js (${String(error)})`,
      { cause: error },
    )
  }
  if (typeof mod.JobRegistry !== 'function' || typeof mod.JobError !== 'function') {
    throw new Error(`dsh-sidecar-adapter: "${url}" does not export JobRegistry and JobError`)
  }
  return { JobRegistry: mod.JobRegistry, JobError: mod.JobError, url }
}

/** The resolved seam, loaded once per process. */
export const jobSeam = await loadJobSeam()
