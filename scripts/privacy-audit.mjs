#!/usr/bin/env node
/**
 * Repository privacy gate.
 *
 * Scans the content of every file `git ls-files` reports for the account,
 * vendor, and private-channel tokens that must never reach this repository,
 * plus any absolute path that names a real user account. A hit prints
 * `path:line: token` and the process exits 1.
 *
 * The deny list is assembled from fragments on purpose: this file is itself
 * tracked, so a literal copy of a token here would trip the very check it
 * implements.
 *
 * Usage: node scripts/privacy-audit.mjs [--quiet]
 * Exit: 0 clean, 1 hits, 2 the audit could not run.
 */

import { execFileSync } from 'node:child_process'
import { readFileSync, statSync } from 'node:fs'
import { userInfo } from 'node:os'
import { isAbsolute, join, relative, sep } from 'node:path'

/** Build one token from parts so the literal never appears in this file. */
const token = (...parts) => parts.join('')

/** Directories that are build output or dependencies, never reviewed content. */
const SKIP_DIRS = new Set([
  '.git',
  '.cache',
  'coverage',
  'dist',
  'node_modules',
  'out',
  'target',
])

/** Files above this size are data blobs, not source; the gate skips them. */
const MAX_FILE_BYTES = 2 * 1024 * 1024

/** Matched anywhere, case-insensitively. */
const SUBSTRING_TOKENS = [
  { label: 'vendor', needle: token('anti', 'grav', 'ity') },
  { label: 'vendor', needle: token('command', 'cod', 'e') },
  { label: 'channel', needle: token('or', 'c', 'a') },
]

/** Matched as whole words, case-insensitively, so ordinary words are safe. */
const WORD_TOKENS = [
  { label: 'channel', needle: token('x', 'un') },
  { label: 'channel', needle: token('a', 'gy') },
]

/** Matched as an environment-variable / secret prefix. */
const PREFIX_TOKENS = [
  { label: 'secret-prefix', needle: token('a', 'gy') },
  { label: 'secret-prefix', needle: token('or', 'ca') },
  { label: 'secret-prefix', needle: token('x', 'un') },
]

/** Path segments that are legitimate placeholders rather than account names. */
const PLACEHOLDER_ACCOUNTS = new Set([
  'all',
  'default',
  'me',
  'public',
  'runner',
  'shared',
  'user',
  'username',
  'users',
  'your-name',
  'yourname',
])

/** `C:\Users\<account>` and `/home/<account>` style absolute account paths. */
const ACCOUNT_PATH = new RegExp(
  `(?:^|[^A-Za-z0-9])(?:Users|home)[\\\\/]+([A-Za-z0-9._-]{2,})`,
  'gi',
)

/**
 * Machine-specific install roots: an absolute path that ends in a `node_modules` directory.
 *
 * The account-path rule above only sees `Users`/`home`, so a hard-coded install root such as the
 * one the test fixture used to carry (a drive letter, then a `node_modules` tree) slipped through.
 * This rule closes that shape for executable code. Documentation (`.md`) is exempt: it quotes an
 * install path as an example or as recorded evidence, which is not a machine-specific default.
 * The pattern only accepts an absolute root at a token boundary, so a glob like `**\/node_modules/`
 * and a bare `node_modules` mention do not match.
 */
const INSTALL_ROOT_PATH = new RegExp(
  `(?:^|[\\s"'(=])(?:[A-Za-z]:[\\\\/]|/)[^\\s"'\`)]*node_modules[\\\\/]`,
  'gi',
)

/** Whether the install-root rule applies to a file. */
function scansInstallRoots(relativePath) {
  return !relativePath.toLowerCase().endsWith('.md')
}

/**
 * Escape one literal for a regular expression.
 * @param {string} text - literal source text.
 * @returns {string} the escaped pattern.
 */
function escapeRegExp(text) {
  return text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
}

/** Compiled matchers, built once. */
const MATCHERS = [
  ...SUBSTRING_TOKENS.map(entry => ({
    label: entry.label,
    pattern: new RegExp(escapeRegExp(entry.needle), 'gi'),
  })),
  ...WORD_TOKENS.map(entry => ({
    label: entry.label,
    pattern: new RegExp(`\\b${escapeRegExp(entry.needle)}\\b`, 'gi'),
  })),
  ...PREFIX_TOKENS.map(entry => ({
    label: entry.label,
    pattern: new RegExp(`(?:^|[^A-Za-z0-9])${escapeRegExp(entry.needle)}_[A-Za-z0-9]`, 'gi'),
  })),
]

/**
 * Run one git query in the repository root.
 * @param {string} root - repository root.
 * @param {string[]} args - git arguments.
 * @returns {string} stdout.
 */
function git(root, args) {
  return execFileSync('git', ['-C', root, ...args], {
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024,
    windowsHide: true,
  })
}

/**
 * Locate the repository root.
 * @returns {string} absolute root path.
 */
function repoRoot() {
  return git(process.cwd(), ['rev-parse', '--show-toplevel']).trim()
}

/**
 * List every file the gate must read: tracked files plus untracked files that
 * are not ignored. Build output and dependency trees are excluded by pathspec
 * so a `target/` directory with thousands of artifacts costs nothing.
 * @param {string} root - repository root.
 * @returns {string[]} repository-relative paths, POSIX separators.
 */
function listFiles(root) {
  const output = git(root, [
    'ls-files',
    '-z',
    '--cached',
    '--others',
    '--exclude-standard',
    '--',
    '.',
    ':(exclude,glob)**/target/**',
    ':(exclude,glob)**/node_modules/**',
  ])
  return output.split('\0').filter(entry => entry.length > 0)
}

/**
 * Whether a repository-relative path is reviewable content.
 * @param {string} relativePath - git-reported path.
 * @returns {boolean} true when the file should be scanned.
 */
function isReviewable(relativePath) {
  const segments = relativePath.split('/')
  for (const segment of segments.slice(0, -1)) {
    if (SKIP_DIRS.has(segment)) return false
  }
  const name = segments[segments.length - 1]
  return !SKIP_DIRS.has(name)
}

/**
 * Redact a matched secret before printing it, so the report does not spray the
 * value it is reporting into a terminal log.
 * @param {string} match - the raw match.
 * @returns {string} a shortened, partially masked form.
 */
function redact(match) {
  const visible = match.slice(0, 2)
  return `${visible}${'*'.repeat(Math.max(1, Math.min(6, match.length - 2)))}`
}

/**
 * Scan one line against every matcher.
 * @param {string} line - file line.
 * @param {number} lineNumber - 1-based line number.
 * @param {string} file - repository-relative path.
 * @param {string[]} hits - accumulator.
 * @param {Set<string>|null} liveAccounts - account names that must never appear in a path.
 * @returns {void}
 */
function scanLine(line, lineNumber, file, hits, liveAccounts) {
  for (const matcher of MATCHERS) {
    matcher.pattern.lastIndex = 0
    if (matcher.pattern.test(line)) {
      hits.push(`${file}:${lineNumber}: ${matcher.label} token`)
    }
  }
  ACCOUNT_PATH.lastIndex = 0
  let match
  while ((match = ACCOUNT_PATH.exec(line)) !== null) {
    const account = match[1]
    if (PLACEHOLDER_ACCOUNTS.has(account.toLowerCase())) continue
    hits.push(`${file}:${lineNumber}: absolute account path (${redact(account)})`)
  }
  INSTALL_ROOT_PATH.lastIndex = 0
  if (scansInstallRoots(file) && INSTALL_ROOT_PATH.test(line)) {
    hits.push(`${file}:${lineNumber}: machine-specific install path`)
  }
  if (liveAccounts === null) return
  for (const account of liveAccounts) {
    const pattern = new RegExp(`(?:Users|home)[\\\\/]+${escapeRegExp(account)}(?![A-Za-z0-9])`, 'i')
    if (!pattern.test(line)) continue
    const already = hits.some(hit => hit.startsWith(`${file}:${lineNumber}: absolute account path`))
    if (!already) hits.push(`${file}:${lineNumber}: live account name in a path`)
  }
}

/**
 * Scan one file.
 * @param {string} root - repository root.
 * @param {string} relativePath - repository-relative path.
 * @param {string[]} hits - accumulator.
 * @param {Set<string>|null} liveAccounts - account names that must never appear in a path.
 * @returns {boolean} whether the file was scanned.
 */
function scanFile(root, relativePath, hits, liveAccounts) {
  const absolute = join(root, relativePath)
  let info
  try {
    info = statSync(absolute)
  } catch {
    return false
  }
  if (!info.isFile()) return false
  if (info.size > MAX_FILE_BYTES) return false
  let buffer
  try {
    buffer = readFileSync(absolute)
  } catch {
    return false
  }
  if (buffer.includes(0)) return false
  const lines = buffer.toString('utf8').split(/\r?\n/)
  for (let index = 0; index < lines.length; index += 1) {
    scanLine(lines[index], index + 1, relativePath, hits, liveAccounts)
  }
  return true
}

/**
 * Account names the gate treats as a leak when they appear inside a path.
 * @returns {Set<string>|null} names of at least three characters, or null.
 */
function liveAccounts() {
  const accounts = new Set()
  try {
    const name = userInfo().username
    if (typeof name === 'string' && name.length >= 3) accounts.add(name.toLowerCase())
  } catch {
    return null
  }
  return accounts.size === 0 ? null : accounts
}

/** Entry point. */
function main() {
  const quiet = process.argv.includes('--quiet')
  let root
  try {
    root = repoRoot()
  } catch (error) {
    process.stderr.write(`privacy-audit: cannot locate the repository root (${String(error)})\n`)
    process.exit(2)
  }
  const files = listFiles(root)
  const accounts = liveAccounts()
  const hits = []
  let scanned = 0
  for (const file of files) {
    if (!isReviewable(file)) continue
    if (scanFile(root, file, hits, accounts)) scanned += 1
  }
  if (hits.length > 0) {
    for (const hit of hits) process.stdout.write(`${hit}\n`)
    process.stdout.write(`privacy-audit: ${hits.length} hit(s) across ${scanned} file(s) [${relative(process.cwd(), root) || '.'}]\n`)
    process.exit(1)
  }
  if (!quiet) {
    process.stdout.write(`privacy-audit: 0 hits across ${scanned} file(s) [${relative(process.cwd(), root) || '.'}]\n`)
  }
  process.exit(0)
}

main()
