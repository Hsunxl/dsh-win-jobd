/**
 * Real installed host pieces, booted in-process for host-context verification.
 *
 * Everything here is the published @deepseek-ai/dsh 0.3.0-rc.1 JavaScript
 * runtime under DSH_INSTALL_ROOT (resolved from Node when the variable is unset):
 * Cordis, the LLM runtime, session store/data/projections, system prompt, tool
 * runtime, native tool registry, agent registry and the real agent loop.
 *
 * The only scripted pieces are the LLM provider (a recording LlmAdapter that
 * returns scripted replies) and whatever the caller injects for jobs/events.
 * @module tools/host-context/host-stack
 */

import { existsSync, readFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { dirname, join } from 'node:path'
import { pathToFileURL } from 'node:url'

/**
 * Resolve the dsh package root: `DSH_INSTALL_ROOT` first, then Node's own resolution.
 *
 * No machine-specific default is hard-coded here; `scripts/privacy-audit.mjs` rejects absolute
 * install roots, and a checkout on another machine would point at nothing anyway.
 * @returns {string} the install root.
 */
function resolveInstallRoot() {
  const fromEnv = process.env.DSH_INSTALL_ROOT
  if (typeof fromEnv === 'string' && fromEnv.length > 0) return fromEnv
  try {
    return dirname(createRequire(import.meta.url).resolve('@deepseek-ai/dsh/package.json'))
  } catch {
    throw new Error('host-stack: no dsh install resolved; set DSH_INSTALL_ROOT to the @deepseek-ai/dsh package directory')
  }
}

/**
 * Absolute dsh package root from DSH_INSTALL_ROOT or Node resolution.
 * @returns {string} the existing install root.
 */
export function installRoot() {
  const root = resolveInstallRoot()
  if (!existsSync(join(root, 'package.json'))) {
    throw new Error(`host-stack: no dsh install at "${root}"; set DSH_INSTALL_ROOT to the @deepseek-ai/dsh package directory`)
  }
  return root
}

/**
 * Absolute directory holding the installed @deepseek-ai/* sibling packages.
 * @returns {string} the scoped packages directory.
 */
export function hostPackagesDir() {
  return join(installRoot(), 'node_modules', '@deepseek-ai')
}

/**
 * Module URL of one installed host package entry.
 * @param {string} name - package directory name, e.g. `dsh-agent-loop`.
 * @param {string} [entry] - entry path inside the package.
 * @returns {string} file: URL.
 */
export function hostPackageUrl(name, entry = 'lib/index.js') {
  const path = join(hostPackagesDir(), name, entry)
  if (!existsSync(path)) {
    throw new Error(`host-stack: "${path}" is missing; the harness targets the published @deepseek-ai/dsh 0.3.0-rc.1 install`)
  }
  return pathToFileURL(path).href
}

/**
 * Read the installed version of one host package.
 * @param {string} name - package directory name.
 * @returns {string} version string.
 */
export function hostPackageVersion(name) {
  const manifest = JSON.parse(readFileSync(join(hostPackagesDir(), name, 'package.json'), 'utf8'))
  return String(manifest.version)
}

// The installed modules are loaded from their real package entries, so their
// own bare imports resolve through the install's node_modules tree.
const { Context } = await import(hostPackageUrl('cordis'))
const llm = await import(hostPackageUrl('dsh-llm'))
const { default: LlmRuntime, LlmAdapter, createUserMessage } = llm
const { default: SessionStore } = await import(hostPackageUrl('dsh-session-store'))
const { default: PersistedSessionDataService } = await import(hostPackageUrl('dsh-session-data-persisted'))
const { default: SessionProjectionRegistry } = await import(hostPackageUrl('dsh-session-projection'))
const { default: SystemPrompt } = await import(hostPackageUrl('dsh-system-prompt'))
const { default: ToolRuntime } = await import(hostPackageUrl('dsh-tools'))
const NativeToolRegistry = await import(hostPackageUrl('dsh-tool-registry-native'))
const { default: AgentRegistry } = await import(hostPackageUrl('dsh-agent'))
const { default: AgentLoop } = await import(hostPackageUrl('dsh-agent-loop'))
const { brandString } = await import(hostPackageUrl('dsh-brand'))

export { Context, createUserMessage, brandString, LlmRuntime, LlmAdapter }

/** Host pieces mounted for each boot, for evidence output. */
export const MOUNTED_PACKAGES = Object.freeze([
  'cordis',
  'dsh-llm',
  'dsh-session-store',
  'dsh-session-data-persisted',
  'dsh-session-projection',
  'dsh-system-prompt',
  'dsh-tools',
  'dsh-tool-registry-native',
  'dsh-agent',
  'dsh-agent-loop',
])

/**
 * Installed versions of every host package the harness boots.
 * @returns {Record<string, string>} package name to version.
 */
export function hostVersions() {
  return Object.fromEntries([...MOUNTED_PACKAGES, 'dsh-jobs', 'dsh-tool-jobs'].map(name => [name, hostPackageVersion(name)]))
}

/**
 * Build the StreamChunk sequence for one plain text model reply.
 * @param {string} text - reply text.
 * @returns {Array<Record<string, unknown>>} ordered chunks.
 */
export function textResponse(text) {
  return [
    { type: 'block-start', index: 0, blockType: 'text' },
    ...Array.from(text, char => ({ type: 'text-delta', index: 0, text: char })),
    { type: 'block-end', index: 0, block: { type: 'text', text } },
    { type: 'usage', usage: { inputTokens: 10, outputTokens: text.length } },
    { type: 'finish', reason: { kind: 'stop' } },
  ]
}

/**
 * One recorded model request: the exact GenerateOptions the loop handed the adapter.
 * @typedef {object} RecordedCall
 * @property {number} index - zero-based call order for this adapter.
 * @property {any} options - the full GenerateOptions request.
 * @property {Array<{ role: string, source: any, texts: string[] }>} messages - flattened view.
 */

/**
 * Flatten the request messages the provider actually receives.
 * @param {any} options - GenerateOptions.
 * @returns {Array<{ role: string, source: any, texts: string[] }>} message view.
 */
export function requestMessages(options) {
  return (options.messages ?? []).map(message => ({
    role: message.role,
    source: message.source ?? null,
    texts: (message.content ?? []).flatMap(block => block.type === 'text' ? [block.text] : []),
  }))
}

/**
 * Fake LLM provider that records every request and returns scripted replies.
 *
 * It subclasses the installed `LlmAdapter`, so it is registered exactly like a
 * real provider (`ctx.llm.registerAdapter`); `respond` may be async and may
 * return a plain string or an explicit StreamChunk list.
 */
export class RecordingAdapter extends LlmAdapter {
  /** @type {RecordedCall[]} */
  calls = []

  /** @param {(call: { index: number, options: any }) => (string | Array<Record<string, unknown>> | Promise<string | Array<Record<string, unknown>>>)} respond - reply script. */
  constructor(respond) {
    super()
    this.respond = respond
  }

  /**
   * Stream one model reply, recording the request first.
   * @param {any} options - GenerateOptions.
   * @returns {AsyncGenerator<Record<string, unknown>>} streamed chunks.
   */
  async * stream(options) {
    const index = this.calls.length
    this.calls.push({ index, options, messages: requestMessages(options) })
    const reply = await this.respond({ index, options })
    const chunks = typeof reply === 'string' ? textResponse(reply) : reply
    for (const chunk of chunks) yield chunk
  }
}

/**
 * Boot the real installed host stack with a recording fake LLM provider.
 *
 * @param {{ respond?: (call: { index: number, options: any }) => any, persona?: string }} [options] - fake provider script.
 * @returns {Promise<{
 *   ctx: any,
 *   adapter: RecordingAdapter,
 *   createAgent: (sessionId: string) => Promise<{ agent: any, dispose: () => Promise<void> }>,
 *   dispose: () => Promise<void>,
 * }>} the live host pieces.
 */
export async function bootHost(options = {}) {
  const ctx = new Context()
  await ctx.plugin(LlmRuntime)
  await ctx.plugin(SessionStore)
  await ctx.plugin(PersistedSessionDataService)
  await ctx.plugin(SessionProjectionRegistry)
  await ctx.plugin(SystemPrompt, options.persona === undefined ? {} : { personaPrefix: options.persona })
  await ctx.plugin(ToolRuntime)
  await ctx.plugin(NativeToolRegistry)
  await ctx.plugin(AgentRegistry)
  await ctx.plugin(AgentLoop, {})

  const adapter = new RecordingAdapter(options.respond ?? (() => 'scripted reply'))
  ctx.llm.registerAdapter(['mock'], adapter)

  return {
    ctx,
    adapter,
    async createAgent(sessionId) {
      return await ctx.agents.create({
        sessionId: brandString(sessionId),
        agentOptions: { provider: 'mock', model: 'mock' },
      })
    },
    async dispose() {
      await ctx.fiber.dispose()
    },
  }
}
