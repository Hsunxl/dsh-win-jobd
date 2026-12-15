# Host-context verification — wake notices reach the model context (Wave 4 item 6)

Status: **PASS** — 4/4 checks in `tools/host-context/verify-wake.mjs` (run on
2026-12-15, win32, Node v26.14.0) and PASS in `tools/host-context/check-route.mjs`
against the installed `@deepseek-ai/dsh@0.3.0-rc.1` host packages.

## Purpose

Wave 4 moves check-in supervision timers into the sidecar and delivers due
events as model-facing notices through our adapter (`packages/dsh-win-jobd`).
Adapter unit tests use a host-free stub; they cannot prove that a notice handed
to a stub agent actually crosses the host wake interface into the messages sent
to the LLM.

This harness boots the **real installed host agent loop in-process** (Cordis,
`dsh-llm`, session store/projections, system prompt, tools, `dsh-agent`, and
`dsh-agent-loop`), composes our real `WinJobdRegistry` plugin on a scripted
sidecar transport, delivers a wire-shaped `checkin_due` event through the
adapter's real event path, and asserts that the next recorded LLM request
contains the notice text with source kind `win-jobd-checkin`:

1. **idle owner** — `agent.followup(message)` opens a turn; the first request
   messages include the notice;
2. **busy owner** — `agent.inject(message)` parks the notice in `next-step`;
   it lands in the second step of the **same** active turn, not a new turn;
3. **missing owner agent** — the adapter logs one warning and opens no model
   turn; the job mirror stays live.

Route evidence re-verifies that the live TUI composition mounts no
`schedule`/`tool-schedule` row, so no host schedule service competes with the
adapter-owned timer + `ctx.agents` wake route.

## Files

| File | Role |
| --- | --- |
| `tools/host-context/verify-wake.mjs` | Runnable host-context harness (4 checks). |
| `tools/host-context/host-stack.mjs` | Boots the real installed host stack and the recording fake LLM adapter. |
| `tools/host-context/fake-sidecar.mjs` | Scripted in-memory sidecar wire + replayable registry-event queue. |
| `tools/host-context/check-route.mjs` | Fresh read-only route evidence for the live TUI profile composition. |
| `docs/HOST_CONTEXT_VERIFICATION.md` | This evidence record. |

## How to run

From the repository root (`D:/A_Whats_DSH/dsh-win-jobd`):

```
node tools/host-context/verify-wake.mjs
node tools/host-context/check-route.mjs
```

Both scripts exit 0 only on success. Optional overrides:

- `DSH_INSTALL_ROOT` — `@deepseek-ai/dsh` package directory; default
  `D:/lib/nodejs/node_modules/@deepseek-ai/dsh`. Installed sibling packages are
  resolved under `<root>/node_modules/@deepseek-ai/<name>/lib/index.js`.
- `DSH_PROFILE_DIR` — profile directory for route evidence; default
  `~/.dsh/profiles/dsh-tui` (`%USERPROFILE%\.dsh\profiles\dsh-tui`).
- The harness needs no network, no API key, no sidecar executable, and no
  writable repository state. It creates one temporary directory per adapter
  scenario under the OS temp dir (`dsh-host-context-*`) for the adapter log
  dir/cwd, removes it in `finally` (and on fixture setup failure), and asserts
  it is gone; a fresh run leaves zero `dsh-host-context-*` entries.

## Real vs fake

**Real (installed published packages, loaded from their real `lib/index.js`
entries and mounted in-process):**

| Piece | Version | What it does here |
| --- | --- | --- |
| `@deepseek-ai/cordis` | 4.2.0 | Real `Context`, `ctx.plugin`, service lifecycle/teardown. |
| `@deepseek-ai/dsh-llm` | 0.3.0-rc.1 | Real `LlmRuntime`, real `LlmAdapter` base class, real `createUserMessage` (used by host-control and exported by host-stack); routes registered through real `ctx.llm.registerAdapter`. |
| `@deepseek-ai/dsh-session-store` | 0.3.0-rc.1 | Real session log/validation (`Session`, `user/message`, `turn/*`, `step/*` events). |
| `@deepseek-ai/dsh-session-data-persisted` | 0.3.0-rc.1 | Real `SessionDataService`; runs in-memory because no `sessionPersistence` service is mounted (no disk session writes). |
| `@deepseek-ai/dsh-session-projection` | 0.3.0-rc.1 | Real projection registry (inbox/model selection/turn boundary folds). |
| `@deepseek-ai/dsh-system-prompt` | 0.3.0-rc.1 | Real system prompt assembly (request's leading system message). |
| `@deepseek-ai/dsh-tools` | 0.3.0-rc.1 | Real tool runtime needed by the loop. |
| `@deepseek-ai/dsh-tool-registry-native` | 0.3.0-rc.1 | Real native tool registry plugin. |
| `@deepseek-ai/dsh-agent` | 0.3.0-rc.1 | Real `AgentRegistry` (`ctx.agents.create`, `get`, `dispose`). |
| `@deepseek-ai/dsh-agent-loop` | 0.3.0-rc.1 | Real `AgentLoop` / `ReactLoopAgent`: `followup` (next-turn + wake), `inject` (next-step, no wake), `status`, inbox claims, and `GenerateOptions` request assembly. |
| `@deepseek-ai/dsh-jobs` | 0.3.0-rc.1 | Real `JobRegistry` seam class our adapter extends (resolved via `DSH_JOBS_SEAM_URL`). |
| `packages/dsh-win-jobd/src/registry.mjs` | working tree | Our real `WinJobdRegistry` plugin: real `SidecarClient`, outbox, mirror pump, `_replayEvents`, `_applyEvent` / `_applyCheckinEvent`, `_flushCheckinNotices`, `_deliverCheckinNotice`, `watch()` → `set_checkin`, and `src/checkin.mjs` notice text/summary/message builder. |

**Fake / scripted (documented boundaries):**

- **LLM provider** — `RecordingAdapter extends LlmAdapter` records every
  `GenerateOptions` the loop passes to `stream()` (the provider-facing request:
  system/user/assistant/tool messages; loop-built requests arrive deep-frozen)
  and returns scripted text replies. No network, no real model.
- **Sidecar wire** — `FakeSidecar` implements the transport `call(method, params)`
  surface in memory. It answers `start_job`, `read_output`, `query_health`,
  `set_checkin`, `attach_events`, `stop_job`, `renew_lease`, etc.; there is no
  named pipe, no sidecar executable, and no spawned job process. The job is
  reported as `working` with one active process and a wave-4-shaped health
  record.
- **Due event** — one synthetic `RegistryEvent` of kind `checkin_due` with a
  payload matching `crates/jobd-proto/src/types.rs` (`CheckinDueEvent`), queued
  for the adapter's next `attach_events` replay. It therefore travels through
  the adapter's real pump → replay → apply → notice-flush → delivery path; only
  the sidecar's timer thread is absent.
- **Composition omissions** — no `dsh-jobs-local` row (the adapter is the sole
  `ctx.jobs` provider under test), no `dsh-win-jobd/tool` plugin row, no
  persistence backend, no sandbox/shell/tool-production services. The mounted
  set mirrors the reference `agent-loop` test composition
  (`mountAgentLoopTestDependencies` + `AgentLoop`).

## Captured evidence

### `node tools/host-context/verify-wake.mjs` (fresh run, exit 0)

A rerun after the adapter's final check-in delivery landed produced the same
normalized output and exit 0 (only random job ids and timestamps differ).

```
== Host-context wake verification ==
node: v26.14.0 platform: win32
install root: D:/lib/nodejs/node_modules/@deepseek-ai/dsh
host packages: {"cordis":"4.2.0","dsh-llm":"0.3.0-rc.1","dsh-session-store":"0.3.0-rc.1","dsh-session-data-persisted":"0.3.0-rc.1","dsh-session-projection":"0.3.0-rc.1","dsh-system-prompt":"0.3.0-rc.1","dsh-tools":"0.3.0-rc.1","dsh-tool-registry-native":"0.3.0-rc.1","dsh-agent":"0.3.0-rc.1","dsh-agent-loop":"0.3.0-rc.1","dsh-jobs":"0.3.0-rc.1","dsh-tool-jobs":"0.3.0-rc.1"}
adapter: packages/dsh-win-jobd/src/registry.mjs (WinJobdRegistry)
fake pieces: RecordingAdapter (LLM), runningJobSidecar (wire), synthetic checkin_due event

[PASS] host-control
  requests=1
  request messages:
    [0] system source={"kind":"system-prompt","sections":[{"name":"harness:identity","order":-1000,"state":"active","contentIndex":0}]} text="You are an AI agent powered by DeepSeek Harness."
    [1] user source={"kind":"user"} text="HOST CONTROL PING"

[PASS] idle-checkin-followup
  jobId=bash-34015f20cad84606 sidecarJobId=sidecar-job-1 owner=idle-checkin-session
  watch result={"job_id":"sidecar-job-1","fencing_token":1,"check_every_ms":60000,"expected_max_ms":600000,"next_check_due_ms":1797321858679,"deadline_at_ms":1797322398679}
  set_checkin params={"job_id":"sidecar-job-1","expected_fencing_token":1,"check_every_ms":60000,"expected_max_ms":600000}
  queued checkin_due seq=1 payload={"job_id":"sidecar-job-1","fencing_token":1,"due_at_ms":1797321798674,"fired_at_ms":1797321798679,"check_every_ms":60000,"missed_periods":1,"next_check_due_ms":1797321858679,"state":"working"}
  requests=1 notice.source={"kind":"win-jobd-checkin","form":"notice","summary":"check-in due: bash-34015f20cad84606 (bash: node long-task.js) [state: working]"}
  notice text:
  Periodic check-in for background job bash-34015f20cad84606 (bash: node long-task.js) [state: working].
  Health: silent_windows=0, busy_no_output_windows=0, output_progress=false, contract_satisfied=false.
  Next check-in due at 2026-12-15T08:04:18.679Z (1797321858679 ms) (every 60000 ms; missed_periods=1).
  No deadline timer is armed.
  Suggested actions: call job_output to read new output since your last read, job_health for a fresh health sample (with optional memory/files probes), or job_watch to adjust check_every_ms/expected_max_ms. Continue other work if the job is healthy; stop it with job_kill if it is stuck.
  request messages:
    [0] system source={"kind":"system-prompt","sections":[{"name":"harness:identity","order":-1000,"state":"active","contentIndex":0}]} text="You are an AI agent powered by DeepSeek Harness."
    [1] user source={"kind":"win-jobd-checkin","form":"notice","summary":"check-in due: bash-34015f20cad84606 (bash: node long-task.js) [state: working]"} text="Periodic check-in for background job bash-34015f20cad84606 (bash: node long-task.js) [state: working].\nHealth: silent_windows=0, busy_no_output_windows=0, output_progress=false, contract_satisfied=false.\nNext check-in due at 2026-12-15T08:04:18.679Z (1797321858679 ms) (every 60000 ms; missed_periods=1).\nNo deadline timer is armed.\nSuggested actions: call job_output to read new output since your last read, job_health for a fresh health sample (with optional memory/files probes), or job_watch to adjust check_every_ms/expected_max_ms. Continue other work if the job is healthy; stop it with job_kill if it is stuck."
  session events: turn/start=1 step/start=1 user/message kinds=["win-jobd-checkin"]

[PASS] busy-checkin-inject
  owner status before delivery=running, requests in flight=1
  queued checkin_due seq=1 while owner is running
  while running: nextStep=1 nextTurn=0 parked.kind=[{"kind":"win-jobd-checkin","form":"notice","summary":"check-in due: bash-f4506235630c45c8 (bash: node busy-task.js) [state: working]"}]
  requests=2 notice.source={"kind":"win-jobd-checkin","form":"notice","summary":"check-in due: bash-f4506235630c45c8 (bash: node busy-task.js) [state: working]"}
  notice text:
  Periodic check-in for background job bash-f4506235630c45c8 (bash: node busy-task.js) [state: working].
  Health: silent_windows=0, busy_no_output_windows=0, output_progress=false, contract_satisfied=false.
  Next check-in due at 2026-12-15T08:04:18.742Z (1797321858742 ms) (every 60000 ms; missed_periods=1).
  No deadline timer is armed.
  Suggested actions: call job_output to read new output since your last read, job_health for a fresh health sample (with optional memory/files probes), or job_watch to adjust check_every_ms/expected_max_ms. Continue other work if the job is healthy; stop it with job_kill if it is stuck.
  request[0] messages:
    [0] system source={"kind":"system-prompt","sections":[{"name":"harness:identity","order":-1000,"state":"active","contentIndex":0}]} text="You are an AI agent powered by DeepSeek Harness."
    [1] user source={"kind":"user"} text="start a foreground turn"
  request[1] messages:
    [0] system source={"kind":"system-prompt","sections":[{"name":"harness:identity","order":-1000,"state":"active","contentIndex":0}]} text="You are an AI agent powered by DeepSeek Harness."
    [1] user source={"kind":"user"} text="start a foreground turn"
    [2] assistant source={"kind":"model","provider":"mock","model":"mock"} text="first-step reply"
    [3] user source={"kind":"win-jobd-checkin","form":"notice","summary":"check-in due: bash-f4506235630c45c8 (bash: node busy-task.js) [state: working]"} text="Periodic check-in for background job bash-f4506235630c45c8 (bash: node busy-task.js) [state: working].\nHealth: silent_windows=0, busy_no_output_windows=0, output_progress=false, contract_satisfied=false.\nNext check-in due at 2026-12-15T08:04:18.742Z (1797321858742 ms) (every 60000 ms; missed_periods=1).\nNo deadline timer is armed.\nSuggested actions: call job_output to read new output since your last read, job_health for a fresh health sample (with optional memory/files probes), or job_watch to adjust check_every_ms/expected_max_ms. Continue other work if the job is healthy; stop it with job_kill if it is stuck."
  session events: turn/start=1 step/start=2 user/message kinds=["user","win-jobd-checkin"]

[PASS] missing-agent-fallback
  queued checkin_due seq=1 for owner=missing-agent-session after agent disposal
  warning="sidecar jobs: dropped checkin_due notice for bash-1bd897b60e484ba1: no live agent for owner \"missing-agent-session\""
  requests=0 jobStatus=running

RESULT: PASS (4/4 checks; wake notices entered the model context)
```

What the assertions pin down:

- **host-control**: a direct user message sent with the real host
  `createUserMessage` reaches `GenerateOptions.messages` (baseline: the host
  loop and fake provider are wired correctly).
- **idle-checkin-followup**: after `registry.watch(jobId, { owner, checkEveryMs,
  expectedMaxMs })` the fake sidecar's `set_checkin` handler is called through
  the adapter outbox; one synthetic `checkin_due` event is replayed via
  `attach_events`; the idle owner receives `followup`; exactly one model
  request is made and its messages are
  `system(system-prompt)` + `user(win-jobd-checkin, form=notice, summary=...)`.
  The notice is an identified host user message (`id` present); its text names
  the job id, label, state, health highlights, next-due time, and tells the
  model to call `job_output` / `job_health` / `job_watch`. Session log shows
  one `turn/start`, one `step/start`, and one durable `user/message` with
  source kind `win-jobd-checkin`.
- **busy-checkin-inject**: the first model stream is held open until the notice
  is parked. While `agent.status === 'running'`, the adapter calls `inject`,
  leaving `nextStep=1`, `nextTurn=0`. Releasing the first reply runs step 2 in
  the same turn: request[0] has no notice, request[1] has
  `assistant(model)` + `user(win-jobd-checkin, form=notice)`; session log shows
  `turn/start=1`, `step/start=2`, user-message source kinds
  `["user","win-jobd-checkin"]`.
- **missing-agent-fallback**: after disposing the real agent handle, the
  replayed `checkin_due` is dropped with the warning
  `sidecar jobs: dropped checkin_due notice for <jobId>: no live agent for owner
  "<sessionId>"`; `adapter.calls.length === 0` after extra pump intervals; the
  job mirror still reports `running`.

## Route evidence (no host schedule service)

`node tools/host-context/check-route.mjs` resolves the live profile's bundle
layers from `~/.dsh/profiles/dsh-tui/package.json` (`dsh.profile.bundles`) and
each bundle's `dsh.bundle.patch`, plus the profile's own `cordis.patch.yml` and
root `cordis.yml`. Fresh run (exit 0):

```
== Host-context route evidence ==
profile: %USERPROFILE%\.dsh\profiles\dsh-tui
install root: D:\lib\nodejs\node_modules\@deepseek-ai\dsh
profile bundles (5): @deepseek-ai/dsh-base, @deepseek-harness-tui/dsh-tui, dsh-tui-market, dsh-flash-presets, dsh-tui-team-board

layer: @deepseek-ai/dsh-base (version 0.3.0-rc.1)
  source: D:\lib\nodejs\node_modules\@deepseek-ai\dsh\node_modules\@deepseek-ai\dsh-base
  patch:  D:\lib\nodejs\node_modules\@deepseek-ai\dsh\node_modules\@deepseek-ai\dsh-base\cordis.patch.yml
  lines: 578, rows: 104, scheduleRows: 0, scheduleMentions: 1, schedulePackageRefs: 0
  schedule mention line 243: scheduledDelayMillis: 10000
  jobs row line 96: id=jobs name=@deepseek-ai/dsh-jobs-local
  jobs row line 308: id=tool-jobs name=@deepseek-ai/dsh-tool-jobs

layer: @deepseek-harness-tui/dsh-tui (version 0.21.2)
  source: %USERPROFILE%\.dsh\profiles\dsh-tui\node_modules\@deepseek-harness-tui\dsh-tui
  patch:  %USERPROFILE%\.dsh\profiles\dsh-tui\node_modules\@deepseek-harness-tui\dsh-tui\cordis.patch.yml
  lines: 547, rows: 49, scheduleRows: 0, scheduleMentions: 0, schedulePackageRefs: 0
  jobs row line 151: id=tool-jobs name=-

layer: dsh-tui-market (version 0.2.0)
  source: D:\dsh\plugins\dsh-tui-market
  patch:  D:\dsh\plugins\dsh-tui-market\cordis.patch.yml
  lines: 13, rows: 1, scheduleRows: 0, scheduleMentions: 0, schedulePackageRefs: 0

layer: dsh-flash-presets (version 0.4.1)
  source: %USERPROFILE%\.dsh\profiles\dsh-tui\node_modules\dsh-flash-presets
  patch:  %USERPROFILE%\.dsh\profiles\dsh-tui\node_modules\dsh-flash-presets\cordis.patch.yml
  lines: 424, rows: 71, scheduleRows: 0, scheduleMentions: 0, schedulePackageRefs: 0
  jobs row line 85: id=tool-jobs name=@deepseek-ai/dsh-tool-jobs
  jobs row line 249: id=tool-jobs name=@deepseek-ai/dsh-tool-jobs

layer: dsh-tui-team-board (version 0.1.0)
  source: D:\dsh\plugins\dsh-tui-team-board
  patch:  D:\dsh\plugins\dsh-tui-team-board\cordis.patch.yml
  lines: 13, rows: 1, scheduleRows: 0, scheduleMentions: 0, schedulePackageRefs: 0

layer: profile:cordis.patch.yml (version n/a)
  source: %USERPROFILE%\.dsh\profiles\dsh-tui
  patch:  %USERPROFILE%\.dsh\profiles\dsh-tui\cordis.patch.yml
  lines: 46, rows: 6, scheduleRows: 0, scheduleMentions: 0, schedulePackageRefs: 0

layer: profile:cordis.yml (version n/a)
  source: %USERPROFILE%\.dsh\profiles\dsh-tui
  patch:  %USERPROFILE%\.dsh\profiles\dsh-tui\cordis.yml
  lines: 5, rows: 0, scheduleRows: 0, scheduleMentions: 0, schedulePackageRefs: 0

informational layer: @deepseek-harness-tui/dsh-tui:cordis.yml (standalone, informational)
  lines: 262, rows: 31, scheduleRows: 0, scheduleMentions: 0, schedulePackageRefs: 0
installed schedule packages present in the install (not mounted by this profile): dsh-schedule, dsh-tool-schedule
installed bundles mounting schedule rows elsewhere in the install (context, not live profile layers): dsh-sdk-app:schedule,tool-schedule; dsh-sdk-preset:tool-schedule; dsh-web-app:schedule,ui-schedule

PASS: live TUI composition mounts no schedule/tool-schedule row (adapter-owned timer + ctx.agents wake route is the active path)
```

Interpretation:

- Every live layer has `scheduleRows: 0` and `schedulePackageRefs: 0`.
- The single case-insensitive "schedule" mention in the base bundle is
  `scheduledDelayMillis: 10000` on line 243 — an OpenTelemetry exporter
  processor setting, not a `- id:` row. (The script classifies raw mentions
  separately from row ids/package names so this cannot mask a real schedule
  row.)
- The live layers mount `jobs` → `@deepseek-ai/dsh-jobs-local` (base line 96)
  and `tool-jobs` → `@deepseek-ai/dsh-tool-jobs` (base line 308, overriding /
  preset entries in TUI and presets patches), i.e. no host schedule service is
  present; `dsh-schedule` / `dsh-tool-schedule` are installed but only mounted
  by the web/sdk bundles not in this profile.
- Observed live bundle list from `~/.dsh/profiles/dsh-tui/package.json`:
  `@deepseek-ai/dsh-base`, `@deepseek-harness-tui/dsh-tui`,
  `dsh-tui-market`, `dsh-flash-presets`, `dsh-tui-team-board`
  (`dsh-working-activity` is installed in the profile node_modules but is not
  currently in `dsh.profile.bundles`; its patch has no schedule rows either).

The same conclusion can be checked directly with grep (no rows match):

```
grep -nE '(- id:|name:).*schedul' \
  D:/lib/nodejs/node_modules/@deepseek-ai/dsh/node_modules/@deepseek-ai/dsh-base/cordis.patch.yml \
  ~/.dsh/profiles/dsh-tui/node_modules/@deepseek-harness-tui/dsh-tui/cordis.patch.yml \
  ~/.dsh/profiles/dsh-tui/cordis.patch.yml \
  ~/.dsh/profiles/dsh-tui/node_modules/dsh-flash-presets/cordis.patch.yml \
  ~/.dsh/profiles/dsh-tui/node_modules/dsh-tui-market/cordis.patch.yml \
  ~/.dsh/profiles/dsh-tui/node_modules/dsh-tui-team-board/cordis.patch.yml || echo '(no rows)'
```

## Limitations

- **Provider boundary**: the harness asserts on `GenerateOptions.messages` — the
  exact request object handed to the LLM adapter `stream()`. It does not run a
  real provider HTTP call; a concrete provider adapter may omit host-only
  message metadata (`source`) when serializing the wire payload, but the notice
  **text** is in the message content and therefore in the model context. No
  credentials/network are used.
- **Minimal composition**: the real installed host loop and its prerequisite
  services are mounted manually (mirroring the upstream
  `mountAgentLoopTestDependencies` order) instead of booting the full
  `dsh-base` profile. Services unrelated to the wake route (persistence,
  sandbox, bash/fs tools, MCP, telemetry, UI) are absent. The route evidence
  shows the live composition adds no schedule service, so the `ctx.agents`
  interface exercised here is the one the live host exposes.
- **Scripted sidecar**: no named pipe, sidecar exe, Windows Job object, or real
  timer thread. `checkin_due` is synthetic and delivered through the adapter's
  real `attach_events` replay path on its polling pump (`pollMs=10` in the
  harness; default 150 ms in production). Daemon timer/coalescing/grace/rotation
  behavior is covered by the Rust and adapter tests and the real-daemon gate
  (G11), not by this harness.
- **Not exercised here**: `checkin_deadline`, `startup_no_progress`,
  `no_output_hint`, `suspected_spin`, idle-wake budget exhaustion / `quiet`
  delivery mode, coalescing of multiple events in one batch, and the
  `dsh-win-jobd/tool` model-facing plugins (`job_watch`/`job_health`). The
  harness uses the adapter's default `createUserMessage: null` path; the real
  host accepted the resulting identified frozen user message (durable
  `user/message` + model request).
- **Windows paths**: defaults target this machine's install
  (`D:/lib/nodejs/node_modules/@deepseek-ai/dsh`); override
  `DSH_INSTALL_ROOT`/`DSH_PROFILE_DIR` elsewhere.
