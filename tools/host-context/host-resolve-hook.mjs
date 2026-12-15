/**
 * Node ESM resolve hooks used by verify-tools.mjs.
 *
 * The production plugin `packages/dsh-win-jobd/src/tool.mjs` imports its peer
 * dependency with the bare specifier `@deepseek-ai/dsh-tools`. That specifier is
 * not resolvable from this repository (the peer is installed with the host CLI),
 * so the harness installs these resolve hooks with `module.registerHooks()` and
 * maps the bare specifier to the installed host package entry without editing the
 * production plugin. Every other specifier falls through to normal resolution.
 * @module tools/host-context/host-resolve-hook
 */

/**
 * Build the resolve hooks mapping `@deepseek-ai/dsh-tools` to one installed URL.
 * @param {string} hostToolsUrl - `file:` URL of the installed dsh-tools entry.
 * @returns {{ resolve: (specifier: string, context: object, nextResolve: Function) => any }} hooks for `module.registerHooks()`.
 */
export function createHostToolsResolveHook(hostToolsUrl) {
  if (typeof hostToolsUrl !== 'string' || hostToolsUrl.length === 0) {
    throw new TypeError('createHostToolsResolveHook: hostToolsUrl must be a non-empty file URL')
  }
  return {
    resolve(specifier, context, nextResolve) {
      if (specifier === '@deepseek-ai/dsh-tools') {
        return { url: hostToolsUrl, shortCircuit: true }
      }
      return nextResolve(specifier, context)
    },
  }
}
