/**
 * Cordis plugin mounting the win-jobd supervision tools.
 *
 * `job_watch` and `job_health` exist only while the active `jobs` provider
 * exposes `watch()` and `health()` (the `WinJobdRegistry` surface; the local
 * jobs provider exposes neither). Mounting the row beside a local provider is
 * therefore inert; a service swap re-runs the registration through
 * `ctx.inject`. The tool logic lives in `checkin-tool.mjs` so its tests stay
 * host-free.
 * @module dsh-win-jobd/tool
 */

import { defineTool } from '@deepseek-ai/dsh-tools'
import { createCheckinTools } from './checkin-tool.mjs'

/** Plugin name registered with the Loader. */
export const name = 'win-jobd-tool'

/** Host services this plugin consumes; `jobs` is resolved reactively below. */
export const inject = ['tools']

/**
 * Register the two supervision tools when the active jobs provider supports them.
 * @param {any} ctx - Cordis context providing `tools` and the `jobs` service.
 * @returns {void}
 */
export function apply(ctx) {
  ctx.inject(['jobs'], (scoped) => {
    const jobs = scoped.jobs
    if (typeof jobs?.watch !== 'function' || typeof jobs?.health !== 'function') return
    const definitions = createCheckinTools({
      defineTool: options => defineTool(options),
      getJobs: () => scoped.get('jobs'),
    })
    for (const definition of definitions) scoped.tools.register(definition)
  })
}