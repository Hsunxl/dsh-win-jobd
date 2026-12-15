# Host-context verification — wake notices and supervision tools in the real host context (Wave 4 item 6, Wave 5 §7)

Status: **PASS** — 4/4 checks in `tools/host-context/verify-wake.mjs`, 4/4 checks
in `tools/host-context/verify-tools.mjs`, and PASS in
`tools/host-context/check-route.mjs` (fresh run on 2026-12-15, win32, Node
v26.14.0) against the installed `@deepseek-ai/dsh@0.3.0-rc.1` host packages.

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

Wave 5 §7 adds the model-facing supervision tools (`job_watch`, `job_health`)
mounted by `dsh-win-jobd/tool`. `verify-tools.mjs` boots the same real installed
host stack, composes `WinJobdRegistry` on `FakeSidecar` and the production
`packages/dsh-win-jobd/src/tool.mjs` plugin on the real `ctx.tools`
(`ToolsService`), and proves:

1. the plugin mounts `job_watch` and `job_health` into `ctx.tools` with
   descriptions and parameter schemas, and a real agent turn's recorded
   `GenerateOptions.tools` carries both schemas equal to the registered
   definitions;
2. a real agent turn executing both tools through the real tool runtime
   (`ctx.tools.execute` → tool pipeline → tool body) reaches
   `FakeSidecar.set_checkin` with the expected params and `query_health` with
   the optional probes, and both results (timer state, health payload) return to
   the next model request;
3. beside the real installed `@deepseek-ai/dsh-jobs-local` provider (no
   `watch()`/`health()`) the plugin registers nothing, fires no
   `tools/change`, and the turn's `GenerateOptions.tools` carries no
   supervision tool schemas (undefined in this composition);
4. disposing the local provider and mounting `WinJobdRegistry` in the same
   context re-runs `ctx.inject` and both tools register.

The resolved `dsh-schedule` API and the deferral decision for optional schedule
delegation are recorded below under "Schedule delegation decision".

## Files

| File | Role |
| --- | --- |
| `tools/host-context/verify-wake.mjs` | Runnable host-context wake harness (4 checks). |
| `tools/host-context/verify-tools.mjs` | Runnable host-context tool-plugin harness (4 checks). |
| `tools/host-context/host-resolve-hook.mjs` | Node ESM resolve hooks mapping `@deepseek-ai/dsh-tools` to the installed host package URL for `verify-tools.mjs`. |
| `tools/host-context/host-stack.mjs` | Boots the real installed host stack and the recording fake LLM adapter. |
| `tools/host-context/fake-sidecar.mjs` | Scripted in-memory sidecar wire + replayable registry-event queue; echoes requested health probes. |
| `tools/host-context/check-route.mjs` | Fresh read-only route evidence for the live TUI profile composition. |
| `docs/HOST_CONTEXT_VERIFICATION.md` | This evidence record. |

## How to run

From the repository root (`D:/A_Whats_DSH/dsh-win-jobd`):

```
node tools/host-context/verify-wake.mjs
node tools/host-context/verify-tools.mjs
node tools/host-context/check-route.mjs
```

All three scripts exit 0 only on success. Optional overrides:

- `DSH_INSTALL_ROOT` — `@deepseek-ai/dsh` package directory. When unset it is resolved from
  Node (`@deepseek-ai/dsh/package.json`); no machine-specific path is baked into the scripts.
  Installed sibling packages are resolved under `<root>/node_modules/@deepseek-ai/<name>/lib/index.js`.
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
| `@deepseek-ai/dsh-tools` | 0.3.0-rc.1 | Real tool runtime: `ToolsService` (`ctx.tools.register/get/getAll/execute`), `defineTool()`, and model-facing schema projection; the plugin's peer import resolves here through `host-resolve-hook.mjs`. |
| `@deepseek-ai/dsh-tool-registry-native` | 0.3.0-rc.1 | Real native tool registry plugin. |
| `@deepseek-ai/dsh-agent` | 0.3.0-rc.1 | Real `AgentRegistry` (`ctx.agents.create`, `get`, `dispose`). |
| `@deepseek-ai/dsh-agent-loop` | 0.3.0-rc.1 | Real `AgentLoop` / `ReactLoopAgent`: `followup` (next-turn + wake), `inject` (next-step, no wake), `status`, inbox claims, `ToolStep` capture, `ctx.tools.execute()`, and `GenerateOptions` request assembly. |
| `@deepseek-ai/dsh-jobs` | 0.3.0-rc.1 | Real `JobRegistry` seam class our adapter extends (resolved via `DSH_JOBS_SEAM_URL`). |
| `@deepseek-ai/dsh-jobs-local` | 0.3.0-rc.1 | Real local jobs provider (`LocalJobRegistry`); exposes no `watch()`/`health()`. Mounted in `verify-tools.mjs` checks 3–4 to prove the plugin stays inert and activates after a provider swap. |
| `packages/dsh-win-jobd/src/registry.mjs` | working tree | Our real `WinJobdRegistry` plugin: real `SidecarClient`, outbox, mirror pump, `_replayEvents`, `_applyEvent` / `_applyCheckinEvent`, `_flushCheckinNotices`, `_deliverCheckinNotice`, `watch()` → `set_checkin`, `health()` → `query_health`, and `src/checkin.mjs` notice text/summary/message builder. |
| `packages/dsh-win-jobd/src/tool.mjs`, `src/checkin-tool.mjs` | working tree | Our real `dsh-win-jobd/tool` Cordis plugin (`name = win-jobd-tool`, `inject = ['tools']`) and tool definitions: registers `job_watch`/`job_health` through real `defineTool()` only while the active `jobs` provider exposes `watch()` and `health()`. |

**Fake / scripted (documented boundaries):**

- **LLM provider** — `RecordingAdapter extends LlmAdapter` records every
  `GenerateOptions` the loop passes to `stream()` (the provider-facing request:
  system/user/assistant/tool messages; loop-built requests arrive deep-frozen)
  and returns scripted replies. In `verify-tools.mjs` the scripted replies are
  tool-call stream chunks (`block-start` + `tool-call-delta` + `block-end`,
  finish `tool-calls`) followed by a text reply, so the real loop dispatches the
  two tools through `ctx.tools.execute()`. No network, no real model.
- **Sidecar wire** — `FakeSidecar` implements the transport `call(method, params)`
  surface in memory. It answers `start_job`, `read_output`, `query_health`,
  `set_checkin`, `attach_events`, `stop_job`, `renew_lease`, etc.; there is no
  named pipe, no sidecar executable, and no spawned job process. The job is
  reported as `working` with one active process and a wave-4-shaped health
  record. For `verify-tools.mjs`, `query_health` adds `memory` (working set
  and process list) and `files` (`{path, exists, size_bytes, modified_at_ms}`)
  only when `probes` asks for them, mirroring `docs/CONTRACT_V1.md` §8, so
  periodic calls without probes keep the base sample.
- **Due event** — one synthetic `RegistryEvent` of kind `checkin_due` with a
  payload matching `crates/jobd-proto/src/types.rs` (`CheckinDueEvent`), queued
  for the adapter's next `attach_events` replay. It therefore travels through
  the adapter's real pump → replay → apply → notice-flush → delivery path; only
  the sidecar's timer thread is absent.
- **Composition omissions** — no profile loader or `cordis.patch.yml`
  composition: each harness mounts the needed plugins directly on a fresh
  `Context`. `verify-wake.mjs` mounts `WinJobdRegistry` as the sole `ctx.jobs`
  provider without the tool plugin. `verify-tools.mjs` mounts the tool plugin
  beside `WinJobdRegistry` (checks 1–2) or beside the real `dsh-jobs-local`
  provider (checks 3–4). Neither harness mounts a persistence backend, sandbox,
  shell, or tool-production services; the mounted set mirrors the reference
  `agent-loop` test composition (`mountAgentLoopTestDependencies` +
  `AgentLoop`).

## Captured evidence

### `node tools/host-context/verify-wake.mjs` (fresh run, exit 0)

Fresh rerun on 2026-12-15 after `host-resolve-hook.mjs`/`verify-tools.mjs`, the
FakeSidecar probe echo, and the check-in notice tuning landed: exit 0, 4/4 PASS.
The snapshot below is from that run (only random job ids and timestamps differ);
the notice now names the job id/kind/label/state, adds `active_processes` and
`grace_active` to the health line, and shows concrete tool-call arguments.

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
  jobId=bash-aa93e450bf1c405a sidecarJobId=sidecar-job-1 owner=idle-checkin-session
  watch result={"job_id":"sidecar-job-1","fencing_token":1,"check_every_ms":60000,"expected_max_ms":600000,"next_check_due_ms":1797326211640,"deadline_at_ms":1797326751640}
  set_checkin params={"job_id":"sidecar-job-1","expected_fencing_token":1,"check_every_ms":60000,"expected_max_ms":600000}
  queued checkin_due seq=1 payload={"job_id":"sidecar-job-1","fencing_token":1,"due_at_ms":1797326151635,"fired_at_ms":1797326151640,"check_every_ms":60000,"missed_periods":1,"next_check_due_ms":1797326211640,"state":"working"}
  requests=1 notice.source={"kind":"win-jobd-checkin","form":"notice","summary":"check-in due: job bash-aa93e450bf1c405a (kind: bash, label: node long-task.js) [state: working]"}
  notice text:
  Periodic check-in for background job bash-aa93e450bf1c405a (kind: bash, label: node long-task.js) [state: working].
  Health: silent_windows=0, busy_no_output_windows=0, active_processes=1, grace_active=false, output_progress=false, contract_satisfied=false.
  Next check-in due at 2026-12-15T09:16:51.640Z (1797326211640 ms) (every 60000 ms; missed_periods=1).
  No deadline timer is armed.
  Suggested actions: call job_output({ job_id: "bash-aa93e450bf1c405a" }) to read output since your last read; job_health({ job_id: "bash-aa93e450bf1c405a", memory: true }) for a fresh health sample (files: [...] is optional); or job_watch({ job_id: "bash-aa93e450bf1c405a", check_every_ms, expected_max_ms, progress_contract }) to adjust the timers or declare a contract. Continue other work while the job is healthy; if it is stuck, stop it with job_kill({ job_id: "bash-aa93e450bf1c405a" }).
  request messages:
    [0] system source={"kind":"system-prompt","sections":[{"name":"harness:identity","order":-1000,"state":"active","contentIndex":0}]} text="You are an AI agent powered by DeepSeek Harness."
    [1] user source={"kind":"win-jobd-checkin","form":"notice","summary":"check-in due: job bash-aa93e450bf1c405a (kind: bash, label: node long-task.js) [state: working]"} text="Periodic check-in for background job bash-aa93e450bf1c405a (kind: bash, label: node long-task.js) [state: working].\nHealth: silent_windows=0, busy_no_output_windows=0, active_processes=1, grace_active=false, output_progress=false, contract_satisfied=false.\nNext check-in due at 2026-12-15T09:16:51.640Z (1797326211640 ms) (every 60000 ms; missed_periods=1).\nNo deadline timer is armed.\nSuggested actions: call job_output({ job_id: \"bash-aa93e450bf1c405a\" }) to read output since your last read; job_health({ job_id: \"bash-aa93e450bf1c405a\", memory: true }) for a fresh health sample (files: [...] is optional); or job_watch({ job_id: \"bash-aa93e450bf1c405a\", check_every_ms, expected_max_ms, progress_contract }) to adjust the timers or declare a contract. Continue other work while the job is healthy; if it is stuck, stop it with job_kill({ job_id: \"bash-aa93e450bf1c405a\" })."
  session events: turn/start=1 step/start=1 user/message kinds=["win-jobd-checkin"]

[PASS] busy-checkin-inject
  owner status before delivery=running, requests in flight=1
  queued checkin_due seq=1 while owner is running
  while running: nextStep=1 nextTurn=0 parked.kind=[{"kind":"win-jobd-checkin","form":"notice","summary":"check-in due: job bash-dee79ef7360d44cd (kind: bash, label: node busy-task.js) [state: working]"}]
  requests=2 notice.source={"kind":"win-jobd-checkin","form":"notice","summary":"check-in due: job bash-dee79ef7360d44cd (kind: bash, label: node busy-task.js) [state: working]"}
  notice text:
  Periodic check-in for background job bash-dee79ef7360d44cd (kind: bash, label: node busy-task.js) [state: working].
  Health: silent_windows=0, busy_no_output_windows=0, active_processes=1, grace_active=false, output_progress=false, contract_satisfied=false.
  Next check-in due at 2026-12-15T09:16:51.685Z (1797326211685 ms) (every 60000 ms; missed_periods=1).
  No deadline timer is armed.
  Suggested actions: call job_output({ job_id: "bash-dee79ef7360d44cd" }) to read output since your last read; job_health({ job_id: "bash-dee79ef7360d44cd", memory: true }) for a fresh health sample (files: [...] is optional); or job_watch({ job_id: "bash-dee79ef7360d44cd", check_every_ms, expected_max_ms, progress_contract }) to adjust the timers or declare a contract. Continue other work while the job is healthy; if it is stuck, stop it with job_kill({ job_id: "bash-dee79ef7360d44cd" }).
  request[0] messages:
    [0] system source={"kind":"system-prompt","sections":[{"name":"harness:identity","order":-1000,"state":"active","contentIndex":0}]} text="You are an AI agent powered by DeepSeek Harness."
    [1] user source={"kind":"user"} text="start a foreground turn"
  request[1] messages:
    [0] system source={"kind":"system-prompt","sections":[{"name":"harness:identity","order":-1000,"state":"active","contentIndex":0}]} text="You are an AI agent powered by DeepSeek Harness."
    [1] user source={"kind":"user"} text="start a foreground turn"
    [2] assistant source={"kind":"model","provider":"mock","model":"mock"} text="first-step reply"
    [3] user source={"kind":"win-jobd-checkin","form":"notice","summary":"check-in due: job bash-dee79ef7360d44cd (kind: bash, label: node busy-task.js) [state: working]"} text="Periodic check-in for background job bash-dee79ef7360d44cd (kind: bash, label: node busy-task.js) [state: working].\nHealth: silent_windows=0, busy_no_output_windows=0, active_processes=1, grace_active=false, output_progress=false, contract_satisfied=false.\nNext check-in due at 2026-12-15T09:16:51.685Z (1797326211685 ms) (every 60000 ms; missed_periods=1).\nNo deadline timer is armed.\nSuggested actions: call job_output({ job_id: \"bash-dee79ef7360d44cd\" }) to read output since your last read; job_health({ job_id: \"bash-dee79ef7360d44cd\", memory: true }) for a fresh health sample (files: [...] is optional); or job_watch({ job_id: \"bash-dee79ef7360d44cd\", check_every_ms, expected_max_ms, progress_contract }) to adjust the timers or declare a contract. Continue other work while the job is healthy; if it is stuck, stop it with job_kill({ job_id: \"bash-dee79ef7360d44cd\" })."
  session events: turn/start=1 step/start=2 user/message kinds=["user","win-jobd-checkin"]

[PASS] missing-agent-fallback
  queued checkin_due seq=1 for owner=missing-agent-session after agent disposal
  warning="sidecar jobs: dropped checkin_due notice for bash-729678ec44cb4118: no live agent for owner \"missing-agent-session\""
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
  the job id, kind, label, state, health highlights (`active_processes`,
  `grace_active`, ...), next-due time, and gives concrete call arguments for
  `job_output` / `job_health` / `job_watch` / `job_kill`. Session log shows one
  `turn/start`, one `step/start`, and one durable `user/message` with source
  kind `win-jobd-checkin`.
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

## Wave 5 §7 tool plugin verification

`dsh-win-jobd/tool` imports its peer dependency with the bare specifier
`@deepseek-ai/dsh-tools`, which is not resolvable from this repository. The
production plugin is unchanged: `verify-tools.mjs` installs
`host-resolve-hook.mjs` through `module.registerHooks()` before importing the
plugin, mapping that specifier to `hostPackageUrl('dsh-tools')` (the installed
`@deepseek-ai/dsh 0.3.0-rc.1` package). As in `verify-wake.mjs`, the adapter's
`ctx.jobs` seam is resolved from `DSH_JOBS_SEAM_URL = hostPackageUrl('dsh-jobs')`.

### `node tools/host-context/verify-tools.mjs` (fresh run, exit 0)

A rerun produces the same normalized output and exit 0 (random job ids,
`next_check_due_ms`/`deadline_at_ms`, and file `modified_at_ms` timestamps and
the optional pump `query_health` count differ).

```
== Host-context tool plugin verification ==
node: v26.14.0 platform: win32
install root: D:/lib/nodejs/node_modules/@deepseek-ai/dsh
host packages: {"cordis":"4.2.0","dsh-llm":"0.3.0-rc.1","dsh-session-store":"0.3.0-rc.1","dsh-session-data-persisted":"0.3.0-rc.1","dsh-session-projection":"0.3.0-rc.1","dsh-system-prompt":"0.3.0-rc.1","dsh-tools":"0.3.0-rc.1","dsh-tool-registry-native":"0.3.0-rc.1","dsh-agent":"0.3.0-rc.1","dsh-agent-loop":"0.3.0-rc.1","dsh-jobs":"0.3.0-rc.1","dsh-tool-jobs":"0.3.0-rc.1","dsh-jobs-local":"0.3.0-rc.1"}
plugin: packages/dsh-win-jobd/src/tool.mjs (win-jobd-tool) via @deepseek-ai/dsh-tools -> installed host package (module.registerHooks)
adapter: packages/dsh-win-jobd/src/registry.mjs (WinJobdRegistry) on FakeSidecar
fake pieces: RecordingAdapter (LLM), runningJobSidecar (wire + probe echo), scripted tool-call stream chunks

[PASS] plugin-registers-tools
  ctx.tools.getAll() names=["job_health","job_watch"]
  registered job_watch required=["job_id"] properties=[job_id:string, expected_max_ms:integer, check_every_ms:integer, clear:boolean, progress_contract:object{files:array<string>,log_patterns:array<string>}]
  registered job_health required=["job_id"] properties=[job_id:string, memory:boolean, files:array<string>]
  requests=1 request messages: system, user
  GenerateOptions.tools (2): job_health required=["job_id"] properties=[job_id, memory, files]; job_watch required=["job_id"] properties=[job_id, expected_max_ms, check_every_ms, clear, progress_contract]
  wire schemas equal registered definitions (name/description/parameters): job_watch, job_health; no callbacks leaked

[PASS] tool-runtime-path
  jobId=bash-3fcd3436f12b4db7 sidecarJobId=sidecar-job-1 owner=tool-path-session agent.id=tool-path-session
  periodic query_health probes before tool call: none (calls=1, sample={"job_id":"sidecar-job-1"})
  requests=3 turn/start=1 step/start=3 tool/call=["job_watch","job_health"] tool/result=2 errors=0
  set_checkin params={"job_id":"sidecar-job-1","expected_fencing_token":1,"check_every_ms":60000,"expected_max_ms":300000,"progress_contract":{"files":[],"log_patterns":["DONE"]}}
  watch result={"job_id":"sidecar-job-1","fencing_token":1,"check_every_ms":60000,"expected_max_ms":300000,"next_check_due_ms":1797325941776,"deadline_at_ms":1797326181776,"progress_contract":{"files":[],"log_patterns":["DONE"]}}
  query_health calls: total=3 periodic(no probes)=2 probed=1
  probed query_health params={"job_id":"sidecar-job-1","probes":{"memory":true,"files":["C:/tmp/out.log","C:/tmp/metrics.json"]}}
  health result={"job_id":"sidecar-job-1","health":{"state":"working","active_processes":1,"output_progress":false,"has_progress_contract":true,"checkin":{"check_every_ms":60000,"expected_max_ms":300000,"next_check_due_ms":1797325941776,"deadline_at_ms":1797326181776},"memory":{"working_set_bytes":50331648,"processes":[{"pid":4242,"working_set_bytes":50331648}]},"files":[{"path":"C:/tmp/out.log","exists":true,"size_bytes":4096,"modified_at_ms":1797325881781},{"path":"C:/tmp/metrics.json","exists":true,"size_bytes":4096,"modified_at_ms":1797325881781}]}}
  tool result messages: request[1] callId=call-watch-1 (JSON timer state); request[2] callId=call-health-1 (JSON health payload)

[PASS] inert-without-watch-health
  jobs provider: @deepseek-ai/dsh-jobs-local (LocalJobRegistry) watch=undefined health=undefined
  registered job tools after 150 ms: [] (tools/change events=0)
  GenerateOptions.tools=undefined requests=1

[PASS] provider-swap-activates
  before swap: ctx.jobs=LocalJobRegistry job tools=[]
  after swap: ctx.jobs=WinJobdRegistry job tools=["job_health","job_watch"]
  GenerateOptions.tools=["job_health","job_watch"] requests=1

RESULT: PASS (4/4 checks; job_watch/job_health mount on the real tool registry and run through the real tool runtime)
```

What the assertions pin down:

- **plugin-registers-tools**: after `ctx.plugin(toolModule)` settles,
  `ctx.tools.getAll()` lists exactly `job_health` and `job_watch`. Both
  definitions carry a non-empty description, a `job_id`-required `object`
  parameter schema with the expected properties (`job_watch`: `job_id`,
  `expected_max_ms`, `check_every_ms`, `clear`, `progress_contract` with
  `files`/`log_patterns`; `job_health`: `job_id`, `memory`, `files`) and an
  `execute` body. A real turn recorded in `GenerateOptions.tools` carries both
  tool schemas; each wire schema equals the registered definition field by field
  (name/description/parameters) and leaks no callbacks (`execute`, `output`,
  `presentCall`, `presentResult`, `isConcurrencySafe`, `host`, `guidance`).
- **tool-runtime-path**: the job is started for `tool-path-session`, whose real
  `agent.id` is the same session id (so the tool's `exec.agent.id` owner fence
  is exercised when `watch()`/`health()` look up the job). Before the tool call,
  the mirror pump's first `query_health` carries no `probes`. The scripted model
  turn emits a `job_watch` call (`job_id`, `check_every_ms=60000`,
  `expected_max_ms=300000`, `progress_contract={files:[],log_patterns:["DONE"]}`)
  and a `job_health` call (`job_id`, `memory=true`, two `files`), then a text
  reply. The session log shows `turn/start=1`, `step/start=3`,
  `tool/call=["job_watch","job_health"]`, `tool/result=2` with no errors.
  `FakeSidecar` records exactly one `set_checkin` call with
  `{job_id, expected_fencing_token, check_every_ms, expected_max_ms,
  progress_contract}`; the returned timer state reaches request[1] as a `tool`
  message (`call-watch-1`) and the mirror adopts `checkEveryMs`, `expectedMaxMs`,
  `nextCheckDueAt`, `deadlineAt` and `progressContract`. `query_health` is called
  once with `probes={memory:true, files:[...]}` while every periodic call stays
  probe-free; the returned health payload reaches request[2] (`call-health-1`)
  with `state=working`, `active_processes=1`, the echoed `checkin` timers, the
  memory working set/process list and the file stamps (`exists`, `size_bytes`,
  `modified_at_ms`).
- **inert-without-watch-health**: the real installed `dsh-jobs-local` provider
  registers `ctx.jobs` with `watch`/`health` undefined. Mounting our tool plugin
  beside it registers nothing over a 150 ms observation window: `ctx.tools.getAll()`
  has no supervision tools, `ctx.tools.get()` returns undefined for both names,
  no `tools/change` event fires, and a real agent turn's `GenerateOptions.tools`
  stays undefined in this composition.
- **provider-swap-activates**: disposing the local provider fiber and mounting
  `WinJobdRegistry` in the same context re-runs the plugin's `ctx.inject(['jobs'])`
  callback; both tools appear in `ctx.tools` and the next turn's
  `GenerateOptions.tools` carries both schemas.

## Route evidence (no host schedule service)

`node tools/host-context/check-route.mjs` resolves the live profile's bundle
layers from `~/.dsh/profiles/dsh-tui/package.json` (`dsh.profile.bundles`) and
each bundle's `dsh.bundle.patch`, plus the profile's own `cordis.patch.yml` and
root `cordis.yml`. The fresh run on 2026-12-15 exited 0 with PASS and identical
layer counts:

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

## Schedule delegation decision (`@deepseek-ai/dsh-schedule`)

Investigated the installed schedule packages (`dsh-schedule@0.3.0-rc.1`,
`dsh-tool-schedule@0.3.0-rc.1`; both present under the install's
`node_modules/@deepseek-ai`). The route evidence above is the first constraint:
no live layer mounts a `schedule`/`tool-schedule` row, so `ctx.schedule` is
absent from the active TUI profile and only the sdk/web bundles mount it
(`dsh-sdk-app:schedule,tool-schedule`, `dsh-sdk-preset:tool-schedule`,
`dsh-web-app:schedule,ui-schedule`).

Installed API surface (from the installed `src/*.ts` and package READMEs):

- **Service**: `ScheduleService` registers `ctx.schedule`;
  `static inject = ['agents', 'sessions', 'storageDomain', 'sessionPersistence']`,
  and `new`/`new_once` destinations require the optional `sessionController`
  provider. It owns durable task storage (storage domain `schedule`, version 2;
  SQLite or JSON) and restores tasks when the Host opens.
- **Timing kinds**: `after`, `at`, `every`, `daily`, `weekly`, `cron`, `rrule`.
  The smallest interval is 60 s: `MIN_EVERY_INTERVAL_SECONDS = 60`
  (`everySeconds >= 60`; minimum delivery interval 60 s; the `new` target's
  `newSessionIntervalSeconds` floor is 60–604800 s, default 60 s). Tasks survive
  restarts but need the Host running; after a restart a recurring task delivers
  only its latest missed occurrence.
- **Destinations**: existing `session`, reserved-and-reused `new_once`, or a new
  Session per delivery `new`. Each delivery writes the stored instruction into a
  Session inbox as a `schedule`-sourced message, flushed through
  `ctx.sessions.flush()` and acknowledged by a persistence-backed
  `session/flush`.
- **Management API**: `create`, `list`, `catalog`, `view`, `history`, `edit`,
  `run`, `deleteInactive`, `deliveryLimits`, plus source delivery
  `submit(id, { text })` (`AutomationCandidate`) for plugins to deliver
  observation text to an existing active task; admission rejects missing,
  inactive/busy, and over-10-MiB candidates with `SOURCE_*` errors.
- **Model tools**: `dsh-tool-schedule` contributes `schedule_create`,
  `schedule_list`, `schedule_view`, and `schedule_edit` (preset-scoped, with a
  shared `tool:schedule` guidance section requiring explicit user authorization
  to create or modify tasks); a composition that omits the package or the
  `schedule` service exposes no Schedule tools.

**Decision: no schedule delegation in the adapter; deferred.** Check-in
supervision stays on the adapter-owned daemon timers (`set_checkin` in the
sidecar) + `attach_events` replay + `ctx.agents` followup/inject wake route
verified by `verify-wake.mjs` (4/4) and the real tool path verified by
`verify-tools.mjs` (4/4). Reasons:

1. **Route**: the live TUI profile mounts no `schedule` service or tools
   (`check-route.mjs` PASS), so a plugin requiring `ctx.schedule` would be inert
   or fail in the active profile and would only work in SDK/Web compositions.
2. **Semantics**: schedule tasks are durable, user-authorized reminders that
   deliver a stored instruction to a conversation, with a 60 s minimum
   recurrence/delivery floor and Session-inbox semantics (`new_once`
   reservation, per-target delivery slot, archive admission, `schedule/*`
   conflict/input errors). Check-ins are per-job daemon timers at arbitrary
   millisecond cadence (periods below 60 s are allowed), coalesced per missed
   window, auto-cancelled when the job settles or is removed, and tied to the
   sidecar's fencing token, lease, progress contract and health state.
   `ctx.schedule` cannot observe job settlement, so mapping check-ins onto
   scheduled tasks would duplicate state, leave stale reminders for finished
   jobs, and lose sub-minute cadence/coalescing.
3. **Existing verified path**: the daemon timer fires `checkin_due` events that
   the adapter relays over `attach_events` and delivers into the owner agent's
   context (`verify-wake.mjs`), and the model-facing controls
   (`job_watch`/`job_health`) reach the sidecar through the real tool runtime
   (`verify-tools.mjs`). No delegation layer is needed.
4. **Optional future use**: if a product flow wants durable user reminders such
   as "remind me tomorrow at 09:00", that is a separate feature to surface
   through a profile's `schedule` tools when mounted, not a replacement for
   supervision timers. Wave 5 adds no adapter code and no `schedule` row.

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
  `dsh-base` profile. Services unrelated to the wake/tool routes (persistence,
  sandbox, bash/fs tools, MCP, telemetry, UI) are absent. `verify-tools.mjs`
  mounts the real plugin and `ctx.tools` root but not the profile's job/tool
  rows; the route evidence shows the live composition adds no schedule service,
  so the `ctx.tools`/`ctx.agents` interfaces exercised here are the ones the
  live host exposes.
- **Resolve hook**: `host-resolve-hook.mjs` maps only the exact bare specifier
  `@deepseek-ai/dsh-tools` to the installed host package entry; host packages
  still resolve their own imports from the installed tree. The hook exists only
  for the harness so `packages/dsh-win-jobd/src/tool.mjs` keeps its production
  import unchanged.
- **Scripted sidecar**: no named pipe, sidecar exe, Windows Job object, or real
  timer thread. `checkin_due` is synthetic and delivered through the adapter's
  real `attach_events` replay path on its polling pump (`pollMs=10` in the
  harness; default 150 ms in production). Daemon timer/coalescing/grace/rotation
  behavior is covered by the Rust and adapter tests and the real-daemon gate
  (G11), not by this harness.
- **Not exercised here**: `checkin_deadline`, `startup_no_progress`,
  `no_output_hint`, `suspected_spin`, idle-wake budget exhaustion / `quiet`
  delivery mode, and coalescing of multiple events in one batch. The wake
  harness uses the adapter's default `createUserMessage: null` path; the real
  host accepted the resulting identified frozen user message (durable
  `user/message` + model request). The tool harness exercises the native
  `dsh-tool-registry-native` root with full tool visibility; PTC-root schema
  projection, per-agent tool restrictions/guards/policies, and provider HTTP
  serialization are not exercised. No `dsh-schedule` service was mounted and no
  schedule delegation exists to exercise (decision above).
- **Windows paths**: defaults target this machine's install
  (`D:/lib/nodejs/node_modules/@deepseek-ai/dsh`); override
  `DSH_INSTALL_ROOT`/`DSH_PROFILE_DIR` elsewhere.
