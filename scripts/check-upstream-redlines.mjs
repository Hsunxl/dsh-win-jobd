#!/usr/bin/env node
/**
 * Stop-work redline check against a local `deepseek-ai/deepseek-harness` checkout.
 *
 * Usage:
 *   node scripts/check-upstream-redlines.mjs [upstream-root]
 *   DSH_UPSTREAM_ROOT=D:/path/to/deepseek-harness node scripts/check-upstream-redlines.mjs
 *
 * Exit code 0 when all redlines have 0 hits; 2 when at least one redline fires.
 */
import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs'
import { join } from 'node:path'
import { execFileSync } from 'node:child_process'

const root = process.argv[2] || process.env.DSH_UPSTREAM_ROOT || 'D:/A_Whats_DSH/deepseek-harness'

if (!existsSync(root)) {
  console.error(JSON.stringify({ error: 'upstream_missing', root }))
  process.exit(2)
}

function walk(dir, out = []) {
  let entries
  try {
    entries = readdirSync(dir, { withFileTypes: true })
  } catch {
    return out
  }
  for (const entry of entries) {
    if (entry.name === 'node_modules' || entry.name === 'dist' || entry.name === '.git' || entry.name === 'coverage') continue
    const full = join(dir, entry.name)
    let st
    try {
      st = statSync(full)
    } catch {
      continue
    }
    if (st.isDirectory()) walk(full, out)
    else if (st.isFile() && /\.(ts|tsx|js|mjs|cjs|json|yml|yaml|md|h|hpp|c|cpp)$/i.test(entry.name)) out.push(full)
  }
  return out
}

function scan(files, regex) {
  const hits = []
  for (const file of files) {
    let text
    try {
      text = readFileSync(file, 'utf8')
    } catch {
      continue
    }
    const lines = text.split(/\r?\n/)
    for (let i = 0; i < lines.length; i++) {
      if (regex.test(lines[i])) {
        hits.push({ file: file.slice(root.length + 1).replaceAll('\\', '/'), line: i + 1, text: lines[i].trim().slice(0, 160) })
      }
      regex.lastIndex = 0
    }
  }
  return hits
}

const subFiles = walk(join(root, 'packages', 'subprocess'))
const jobsFiles = walk(join(root, 'packages', 'jobs'))
const allPkgFiles = walk(join(root, 'packages'))

const jobsLocalIndex = join(root, 'packages', 'jobs', 'jobs-local', 'src', 'index.ts')
let jobsLocalStillInMemoryMap = false
if (existsSync(jobsLocalIndex)) {
  const src = readFileSync(jobsLocalIndex, 'utf8')
  jobsLocalStillInMemoryMap = /new Map</.test(src)
}

const results = {
  R_UP1_job_list_in_subprocess: scan(subFiles, /PROC_THREAD_ATTRIBUTE_JOB_LIST/),
  R_UP2_class8_or_iocp_in_subprocess: scan(subFiles, /JobObjectBasicAndIoAccountingInformation|ACTIVE_PROCESS_ZERO/),
  R_UP3_jobs_local_persistent_or_map_replaced: [
    ...scan(jobsFiles, /better-sqlite3|sqlite3?|leveldb|lmdb|writeFileSync|journal_mode/i),
    ...(existsSync(jobsLocalIndex) && !jobsLocalStillInMemoryMap
      ? [{ file: 'packages/jobs/jobs-local/src/index.ts', line: 0, text: 'in-memory Map store no longer present' }]
      : []),
  ],
  R_UP4_custody_probe_lease_primitives: scan(allPkgFiles, /fencingToken|fencing_token|ProcessSequenceNumber|OpenThreadWaitChainSession|GetConsoleMode|RmStartSession|CreateIoCompletionPort/),
}

let head = null
try {
  head = execFileSync('git', ['-C', root, 'rev-parse', '--short', 'HEAD'], { encoding: 'utf8' }).trim()
} catch {
  head = null
}

const counts = Object.fromEntries(Object.entries(results).map(([k, v]) => [k, v.length]))
const total = Object.values(counts).reduce((a, b) => a + b, 0)
const output = {
  upstream_root: root,
  upstream_head: head,
  stop_work_redlines: counts,
  total_hits: total,
  status: total === 0 ? 'CLEAR' : 'REDLINE_HIT',
  hits: results,
}
console.log(JSON.stringify(output, null, 2))
process.exit(total === 0 ? 0 : 2)
