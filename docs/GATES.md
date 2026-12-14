# P0 acceptance gates (G1–G4)

Driven by `tools/run-gates.mjs` over `tools/gate-client.mjs` (wire client + gate bodies). Protocol under test:
`crates/sidecar-proto/src/types.rs` — u32 LE length prefix + JSON-RPC 2.0 over a named pipe, `hello` with the
lock-file token (`docs/CONTRACT_V1.md`, `docs/SIDECAR_CLI.md`). Each gate boots its own sidecar with a private
`--state-dir`, parses the one-line stdout banner, drives the scenario, then tears everything down.

```bash
node tools/run-gates.mjs --exe <dsh-win-sidecar.exe>            # all four gates, JSON on stdout
node tools/run-gates.mjs --exe "node tools/mock-sidecar.mjs"    # harness self-test, G4 auto-SKIP
node tools/run-gates.mjs --only G1_50_CONCURRENT_EOF --keep --out gates.json
node tools/gate-client.mjs G3_OUTPUT_QUOTA_BOMB --exe <exe>      # one gate, single JSON line
```

Flags: `--exe` binary or `'node script.mjs'`, `--only a,b`, `--skip a,b`, `--out <path>`, `--keep`, `--force-real`.
Exit: `0` no FAIL, `1` at least one FAIL, `2` bad arguments; `SKIP` never fails a run. Result shape:
`{gate, status, duration_ms, detail, checks[], samples[], budget_ms, within_budget, sidecar}` — `detail` names
every failing check with its observed value, error code or errno, `checks[]` is the machine-readable copy.
## G1_50_CONCURRENT_EOF — budget 120 s
- Scenario: temp `git init` repo; 50 concurrent `start_job "git status"` (env `GIT_OPTIONAL_LOCKS=0`, so git never
  fights over `index.lock`) plus 2 × `cmd /c ping -n 30 127.0.0.1 >nul`.
- Pass: 52/52 accepted; 50/50 `completed` with `exit_code == 0`; every job read to its last byte inside a 5 s call
  timeout (no EOF hang); both long jobs still alive and `stop_job` → `cancelled`; wall clock ≤ 120 s.
- Observe: `samples[].max_read_ms` (worst read per job), `samples[start_burst].elapsed_ms`, per-job `reads`.
- Fails on: `TimeoutError read_output#<id>` (a read that never returns), a job stuck in `spawning`, a non-zero exit.

## G2_CRASH_RECONCILE_STOP — budget 120 s
- Scenario: a child client (`--as-client`) starts a long job, persists its id, then `process.kill(self, SIGKILL)`;
  the parent opens a brand-new connection and calls `reconcile`.
- Pass: child died non-zero; `reconciled[job].process_seq_matched == true` and `verdict == "alive"`; then
  `stop_job {force_user_stop: true}` returns `state == "cancelled"` with `active_processes_after == 0`.
- Observe: `samples[crash_child].exit`, `samples[reconcile].entry`, `health_after_stop.health.active_processes`.
- Fails on: job missing from `reconcile` (row lost with the client), `verdict` `gone`/`unknown` (the identity triple
  did not survive), or a stop that leaves processes alive.

## G3_OUTPUT_QUOTA_BOMB — budget 90 s
- Scenario: `cmd /c for /L %i in (1,1,200000) do @echo <40 chars>` with `output_bytes_cap = 16 MiB`; the client
  never stops it, it must settle by itself.
- Pass: settles `cancelled|failed` within 80 s of polling; `failure_class`/`notes` (or the `settled` event payload)
  names quota/output/cap; log on disk ≤ cap + 1 MiB and ≥ 90 % of cap (proves the flood really ran).
- Observe: `samples[step=state]` transitions, `poll_summary.peak_log_size`, `evidence.matched`.
- Fails on: never settling, a log past cap + 1 MiB, or a settle with no quota reason — `evidence.sample` then shows
  exactly what the sidecar emitted.

## G4_TREE_IMMEDIATE_RMDIR — budget 120 s
- Scenario: `cmd /c cmd /c node -e "..."` (3 levels) opens `hold.txt` in the job cwd; the moment `stop_job`
  returns `cancelled` the harness calls `fs.rmSync(cwd, {recursive: true, force: true})` with no delay.
- Pass: job reaches `working`, `hold.txt` exists, stop returns `cancelled`, `rmSync` throws nothing and the dir is
  gone with `delay_after_stop_ms ≈ 0`.
- Observe: `samples[step=rmdir]` (`rm_ms`, `rm_error.code`, `rm_error.errno`), `tree_ready.active_processes`
  (≥ 3 shows a real tree; recorded, not asserted).
- Fails on: `EBUSY` / `EPERM` / `EACCES` / `ERROR_SHARING_VIOLATION` / `ERROR_ACCESS_DENIED` from `rmSync` —
  teardown returned before the tree died, or cwd/handle release was not gated on `ActiveProcesses == 0`.

## Triage
- `startup_failure: ...` — no banner: `detail` carries `sidecar_stderr` and `sidecar_rc` verbatim.
- Run the mock first (`--exe "node tools/mock-sidecar.mjs"`): a mock PASS with a real FAIL isolates protocol work
  from kernel work. The mock has no process semantics, so G4 is auto-skipped for it (override: `--force-real`).
- `--keep` keeps each gate's scratch tree and sidecar `--state-dir`; the real path goes to stderr while the JSON
  report redacts `os.tmpdir()` as `<tmp>`.
