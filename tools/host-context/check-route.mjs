/**
 * Fresh route evidence for the live TUI profile composition.
 *
 * Reads (never writes) the installed bundle patch layers that the live
 * `dsh-tui` profile actually applies, plus the profile's own patch layer,
 * and reports whether any row mounts the `schedule` / `tool-schedule`
 * service. A row is an `- id:` patch entry; a row matches when its id or its
 * package name mentions "schedule" or names @deepseek-ai/dsh-schedule /
 * @deepseek-ai/dsh-tool-schedule.
 *
 * The profile tree is described by `~/.dsh/profiles/dsh-tui/package.json`:
 * bundles in `dsh.profile.bundles`, each contributing its `dsh.bundle.patch`
 * (cordis.patch.yml by default), then the profile's own cordis.patch.yml,
 * over the profile root cordis.yml (an empty patch base).
 *
 * Usage: node tools/host-context/check-route.mjs [profileDir]
 * Exit 0 when no schedule/tool-schedule row is mounted; exit 1 otherwise.
 * @module tools/host-context/check-route
 */

import { existsSync, readdirSync, readFileSync, realpathSync } from 'node:fs'
import { createRequire } from 'node:module'
import { homedir } from 'node:os'
import { dirname, isAbsolute, join, relative, resolve } from 'node:path'

const DEFAULT_PROFILE_DIR = join(homedir(), '.dsh', 'profiles', 'dsh-tui')

/**
 * Resolve the dsh package root: `DSH_INSTALL_ROOT` first, then Node's own resolution.
 * @returns {string} the install root.
 */
function resolveInstallRoot() {
  const fromEnv = process.env.DSH_INSTALL_ROOT
  if (typeof fromEnv === 'string' && fromEnv.length > 0) return fromEnv
  try {
    return dirname(createRequire(import.meta.url).resolve('@deepseek-ai/dsh/package.json'))
  } catch {
    throw new Error('check-route: no dsh install resolved; set DSH_INSTALL_ROOT to the @deepseek-ai/dsh package directory')
  }
}

const profileDir = resolve(process.argv[2] ?? process.env.DSH_PROFILE_DIR ?? DEFAULT_PROFILE_DIR)
const installRoot = resolve(resolveInstallRoot())

function readJson(path) {
  return JSON.parse(readFileSync(path, 'utf8'))
}

function resolveBundleManifest(bundle) {
  const fromProfile = createRequire(join(profileDir, 'package.json'))
  try {
    return realpathSync(fromProfile.resolve(`${bundle}/package.json`))
  } catch {
    // Base bundles (e.g. @deepseek-ai/dsh-base) are provided by the installed CLI tree.
  }
  const fromInstall = createRequire(join(installRoot, 'package.json'))
  try {
    return realpathSync(fromInstall.resolve(`${bundle}/package.json`))
  } catch {
    return null
  }
}

function layerOf(label, source, patchPath) {
  return { label, source, path: patchPath }
}

function bundleLayer(bundle) {
  const manifestPath = resolveBundleManifest(bundle)
  if (manifestPath === null) {
    return { label: bundle, source: 'unresolved', path: null, version: null, error: 'bundle package not resolvable from profile or install root' }
  }
  const manifest = readJson(manifestPath)
  const packageDir = dirname(manifestPath)
  const patchRelative = manifest.dsh?.bundle?.patch ?? 'cordis.patch.yml'
  const patchPath = isAbsolute(patchRelative) ? patchRelative : join(packageDir, patchRelative)
  return { label: bundle, source: packageDir, path: patchPath, version: manifest.version ?? null }
}

/**
 * Scan one composition file for rows and schedule-related tokens.
 * @param {{ label: string, source: string, path: string | null, version?: string | null }} layer - one layer.
 * @returns {object} scan result.
 */
function scanLayer(layer) {
  if (layer.path === null || !existsSync(layer.path)) {
    return { ...layer, exists: false }
  }
  const text = readFileSync(layer.path, 'utf8')
  const lines = text.split(/\r?\n/u)
  const rows = []
  const scheduleRows = []
  const scheduleMentions = []
  const schedulePackageRefs = []
  let current = null
  const flush = () => {
    if (current === null) return
    rows.push(current)
    const idMatches = /schedul/iu.test(current.id ?? '')
    const nameMatches = /schedul/iu.test(current.name ?? '')
    const pkgMatches = /@deepseek-ai\/dsh-(?:tool-)?schedule\b/u.test(current.name ?? '')
    if (idMatches || nameMatches || pkgMatches) scheduleRows.push(current)
    if (pkgMatches) schedulePackageRefs.push({ line: current.line, name: current.name })
  }
  for (let index = 0; index < lines.length; index += 1) {
    const line = lines[index]
    const lineNo = index + 1
    const idMatch = /^\s*-\s+id:\s*(.+?)\s*$/u.exec(line)
    if (idMatch !== null) {
      flush()
      current = { line: lineNo, id: idMatch[1].replace(/^['"]|['"]$/gu, ''), name: null }
      continue
    }
    const nameMatch = /^\s+name:\s*(.+?)\s*$/u.exec(line)
    if (nameMatch !== null && current !== null && current.name === null) {
      current.name = nameMatch[1].replace(/\s+#.*$/u, '').replace(/^['"]|['"]$/gu, '')
    }
    if (/schedul/iu.test(line)) scheduleMentions.push({ line: lineNo, text: line.trim() })
    if (/@deepseek-ai\/dsh-(?:tool-)?schedule\b/u.test(line)) schedulePackageRefs.push({ line: lineNo, name: line.trim() })
  }
  flush()
  const jobsRows = rows.filter(row => /jobs/iu.test(row.id ?? '') || /jobs/iu.test(row.name ?? ''))
  return {
    ...layer,
    exists: true,
    lineCount: lines.length,
    rowCount: rows.length,
    jobsRows,
    scheduleRows,
    scheduleMentions,
    schedulePackageRefs,
  }
}

const failures = []
const output = []
const say = (line = '') => { output.push(line) }

say('== Host-context route evidence ==')
say(`profile: ${profileDir}`)
say(`install root: ${installRoot}`)
if (!existsSync(join(profileDir, 'package.json'))) {
  failures.push(`profile manifest missing: ${join(profileDir, 'package.json')}`)
}

const profileManifest = existsSync(join(profileDir, 'package.json')) ? readJson(join(profileDir, 'package.json')) : {}
const bundles = profileManifest.dsh?.profile?.bundles ?? []
say(`profile bundles (${bundles.length}): ${bundles.join(', ') || '(none)'}`)
say()

const layers = []
for (const bundle of bundles) layers.push(bundleLayer(bundle))
layers.push(layerOf('profile:cordis.patch.yml', profileDir, join(profileDir, 'cordis.patch.yml')))
layers.push(layerOf('profile:cordis.yml', profileDir, join(profileDir, 'cordis.yml')))

const scans = layers.map(scanLayer)
let mountedScheduleRows = 0
let scheduleRefs = 0
for (const scan of scans) {
  say(`layer: ${scan.label} (version ${scan.version ?? 'n/a'})`)
  say(`  source: ${scan.source}`)
  say(`  patch:  ${scan.path ?? '(unresolved)'}`)
  if (scan.error !== undefined) {
    failures.push(`${scan.label}: ${scan.error}`)
    say(`  ERROR: ${scan.error}`)
  }
  if (!scan.exists) {
    say('  exists: false')
  } else {
    say(`  lines: ${scan.lineCount}, rows: ${scan.rowCount}, scheduleRows: ${scan.scheduleRows.length}, scheduleMentions: ${scan.scheduleMentions.length}, schedulePackageRefs: ${scan.schedulePackageRefs.length}`)
    for (const row of scan.scheduleRows) say(`  SCHEDULE ROW line ${row.line}: id=${row.id ?? '-'} name=${row.name ?? '-'}`)
    for (const mention of scan.scheduleMentions) say(`  schedule mention line ${mention.line}: ${mention.text}`)
    for (const row of scan.jobsRows) say(`  jobs row line ${row.line}: id=${row.id ?? '-'} name=${row.name ?? '-'}`)
  }
  mountedScheduleRows += scan.exists ? scan.scheduleRows.length : 0
  scheduleRefs += scan.exists ? scan.schedulePackageRefs.length : 0
  say()
}

// Extra context: the standalone TUI cordis.yml is not part of bundle patch
// composition, but it is the TUI's own `--config cordis.yml` front door and is
// checked so neither entry point carries a schedule row.
const tuiManifestPath = resolveBundleManifest('@deepseek-harness-tui/dsh-tui')
if (tuiManifestPath !== null) {
  const standalone = join(dirname(tuiManifestPath), 'cordis.yml')
  if (existsSync(standalone)) {
    const scan = scanLayer(layerOf('@deepseek-harness-tui/dsh-tui:cordis.yml (standalone, informational)', dirname(tuiManifestPath), standalone))
    say(`informational layer: ${scan.label}`)
    say(`  lines: ${scan.lineCount}, rows: ${scan.rowCount}, scheduleRows: ${scan.scheduleRows.length}, scheduleMentions: ${scan.scheduleMentions.length}, schedulePackageRefs: ${scan.schedulePackageRefs.length}`)
    for (const mention of scan.scheduleMentions) say(`  schedule mention line ${mention.line}: ${mention.text}`)
  }
}

// Context: where schedule rows do live in the installed bundles.
const bundlesDir = join(installRoot, 'node_modules', '@deepseek-ai')
if (existsSync(bundlesDir)) {
  const schedulePackages = ['dsh-schedule', 'dsh-tool-schedule'].filter(name => existsSync(join(bundlesDir, name)))
  say(`installed schedule packages present in the install (not mounted by this profile): ${schedulePackages.join(', ') || '(none)'}`)
  const mounting = []
  for (const name of readdirSync(bundlesDir)) {
    const patchPath = join(bundlesDir, name, 'cordis.patch.yml')
    if (!existsSync(patchPath)) continue
    const scan = scanLayer(layerOf(name, join(bundlesDir, name), patchPath))
    if (scan.scheduleRows.length > 0) mounting.push({ name, rows: scan.scheduleRows })
  }
  say(`installed bundles mounting schedule rows elsewhere in the install (context, not live profile layers): ${mounting.length === 0 ? '(none)' : mounting.map(item => `${item.name}:${item.rows.map(row => row.id ?? row.name).join(',')}`).join('; ')}`)
}

if (mountedScheduleRows > 0 || scheduleRefs > 0 || failures.length > 0) {
  say()
  say(`FAIL: mountedScheduleRows=${mountedScheduleRows} schedulePackageRefs=${scheduleRefs} failures=${failures.length}`)
  console.log(output.join('\n'))
  process.exit(1)
}
say()
say('PASS: live TUI composition mounts no schedule/tool-schedule row (adapter-owned timer + ctx.agents wake route is the active path)')
console.log(output.join('\n'))
