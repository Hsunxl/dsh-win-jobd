# dsh-win-jobd

Cordis adapters that move Windows background-job execution out of the DeepSeek
Harness process and behind a named-pipe sidecar. Zero third-party dependencies,
plain ESM, no build step.

The adapter modules import nothing outside `node:` builtins except the harness
seam package (`@deepseek-ai/dsh-jobs`), which the host profile already provides;
because the adapter must extend the *installed* `JobRegistry` class, that module
is resolved at load time and `DSH_JOBS_SEAM_URL` can point it at an absolute
`file:` URL. The optional tool plugin (`src/tool.mjs`) additionally imports
`defineTool` from `@deepseek-ai/dsh-tools` (an optional peer dependency).

- `src/frame.mjs` — `u32` little-endian length prefix + UTF-8 payload, 4 MiB cap.
- `src/rpc.mjs` — JSON-RPC 2.0 envelopes, the fifteen v1 methods, `hello` validation.
- `src/errors.mjs` — the fifteen wire error codes and their projection onto `ctx.jobs`.
- `src/pipe.mjs` — pipe discovery: `DSH_JOBD_PIPE`, then the sidecar lock file
  (`{ pid, process_seq, pipe, token_hex, proto_version }`), then the derived
  `\\.\pipe\dsh-win-jobd-v1-<owner-hash>-<profile-hash8>`.
- `src/transport.mjs` — the framed socket session, `hello` handshake, bounded reconnect.
- `src/client.mjs` — one typed call site per method, plus the `wait` health poll.
- `src/ring.mjs` — the bounded, offset-addressed output mirror.
- `src/registry.mjs` — `WinJobdRegistry extends JobRegistry`, the `ctx.jobs` implementation.
- `src/checkin.mjs` — check-in constants, notice texts (job id/kind/label/state,
  timers, health highlights and concrete `job_output` / `job_health` /
  `job_watch` / `job_kill` next actions) and the frozen local
  `createUserMessage` fallback (pure ESM, only `node:crypto`).
- `src/checkin-tool.mjs` — host-free factory for the `job_watch` / `job_health`
  model tools with teaching descriptions and parameter schemas; tests inject
  `defineTool: (def) => def` and a fake jobs provider.
- `src/tool.mjs` — thin Cordis plugin (`dsh-win-jobd/tool`) registering those
  two tools when the active `jobs` provider exposes `watch()` and `health()`.

## Composition

The registry replaces the default provider through the composition layer, not by
editing the default row: a row's `name` is an assertion, so the only supported
override is *disable the default by id, then insert this package*.

```yaml
- id: jobs
  disabled: true
- insert:
    - id: jobs-win-jobd
      name: dsh-win-jobd
      config:
        pipePath: '\\.\pipe\dsh-win-jobd-v1-<hash>'
        logDir: '<workspace>/.dsh/jobd-logs'
```

Leaving the `insert` out is a real configuration: the tree then holds no
`ctx.jobs` provider at all, and callers see the seam as unavailable.

The optional supervision tool row mounts beside the registry:

```yaml
- insert:
    - id: jobs-win-jobd-tool
      name: dsh-win-jobd/tool
```

The plugin (`inject = ['tools']`) resolves `jobs` with `ctx.inject` and registers
`job_watch` / `job_health` only while the active provider exposes `watch()` and
`health()`. Mounted beside the local jobs provider it stays inert; if the
provider changes later, both tools refuse at call time with a clear text error
naming the missing method. The plugin imports `defineTool` from
`@deepseek-ai/dsh-tools` (declared as an optional peer dependency), which the
host profile provides.

## Supervision delivery (wave 4)

Timers are owned by the adapter + sidecar stack, not by a host schedule
service. Evidence from the live TUI profile (`~/.dsh/profiles/dsh-tui`): its
bundles (`@deepseek-ai/dsh-base`, `@deepseek-harness-tui/dsh-tui`,
`dsh-flash-presets`, `dsh-working-activity`, `dsh-tui-team-board`) mount no
`schedule` or `tool-schedule` row. The wake interface the host does expose is
the one `@deepseek-ai/dsh-tool-jobs` already uses (installed `lib/index.js`):

- `ctx.get('agents')?.get(owner)` resolves the live owner agent;
- `agent.followup(message)` opens a turn on an idle owner;
  `agent.inject(message)` parks context for a busy owner's next step;
- the message is a frozen `{ id, role: 'user', content, source }` object with
  `content: [{ type: 'text', text }]` and
  `source: { kind: 'win-jobd-checkin', form: 'notice', summary }`.

The sidecar persists both timers (periodic `check_every_ms` and one-shot
`expected_max_ms`), emits due events through `attach_events`, and clears both
in the same transaction as any terminal state or removal. The adapter relays
each event through `_applyEvent`, queues a model notice while the event batch
is applied, and flushes after the batch (`_flushCheckinNotices`):

- repeated `checkin_due` events for one job in one batch coalesce into one
  notice whose `missed_periods` is the sum;
- notices for a job that is terminal in the mirror at flush time are dropped
  (the completion notice from `tool-jobs` owns it);
- `settled` / `removed` cancel the mirrored timers and any pending notices, so
  early completion fires nothing afterwards;
- delivery uses `record.owner`; a missing agent is logged with the substring
  `no live agent for owner` and dropped. An idle owner is woken with
  `followup` when `checkinDelivery: 'wakeup'`; a busy owner, `'quiet'` mode,
  or a spent wake budget gets `inject`.

Notices per event kind:

| kind | mirror update | notice content / suggested actions |
| --- | --- | --- |
| `checkin_due` | `next_checkDueAt`, `deadlineAt`, `checkEveryMs` | header names job id, kind, label, state; health highlights (`silent_windows`, `busy_no_output_windows`, `active_processes`, `grace_active`, `output_progress`, `contract_satisfied`, `wct_is_cycle`/`wct_cycle`, `wct_note`); next due time, cadence, `missed_periods`; concrete calls `job_output({ job_id })`, `job_health({ job_id, memory: true })`, `job_watch({ job_id, check_every_ms, expected_max_ms, progress_contract })`, `job_kill({ job_id })` if stuck |
| `checkin_deadline` | clears `deadlineAt` | estimated maximum duration reached; `expected_max_ms`, remaining periodic cadence, health highlights; `job_health({ job_id, memory: true })` to sample, `job_watch({ job_id, expected_max_ms })` to extend, `job_kill({ job_id })` to stop, or nothing if settled |
| `startup_no_progress` | health adopted, wire state `suspected_stall` | startup grace elapsed with zero output progress; grace/elapsed ms, health highlights, tail excerpt; inspect with `job_output` / `job_health`, change method/parameters, declare `progress_contract` via `job_watch`, or `job_kill`; the lease will not auto-renew until output returns |
| `no_output_hint` | health adopted, state unchanged | busy CPU/IO without output progress and no contract; `busy_no_output_windows`, `threshold`, health highlights, tail excerpt; hint only, no state change; inspect with `job_output` / `job_health`, declare `progress_contract` via `job_watch` |
| `watchdog_escalation` reason `suspected_spin` | existing escalation relay + reviewer | busy without output progress **with** a contract; inspect with `job_health({ job_id, memory: true })` / `job_output`, adjust `progress_contract` or `expected_max_ms` via `job_watch`, or `job_kill({ job_id })` |

`maxCheckinWakes` (default `12`, per owner) budgets idle `followup` wakes
caused by `checkin_due` and `no_output_hint` only; `checkin_deadline`,
`startup_no_progress` and `suspected_spin` always attempt a wake on an idle
owner in `wakeup` mode. `config.createUserMessage` (optional
`({ content, source }) => message`) overrides the local frozen builder for
tests or hosts.

Each notice header is `background job <id> (kind: <kind>, label: <label>) [state: <state>]`,
and the message source summary is `<title>: job <id> (kind: <kind>, label: <label>) [state: <state>]`
bounded to 120 characters. Every notice ends with concrete tool calls that carry the
job id, so the model can act without re-deriving which job fired.

## Recommended profile policy (wave 5)

Adapter defaults stay off: `checkEveryMs`, `expectedMaxMs` and `startupGraceMs`
default to `null`, so a row that configures none of them arms no timers; the model
can still arm them per job with `job_watch` (and sample with `job_health`). For a
profile that wants the supervision stack to work out of the box, this policy is the
recommended starting point:

```yaml
- id: jobs
  disabled: true
- insert:
    - id: jobs-win-jobd
      name: dsh-win-jobd
      config:
        pipePath: '\\.\pipe\dsh-win-jobd-v1-<owner-hash>-<profile-hash8>'
        logDir: '<workspace>/.dsh/jobd-logs'
        # Opt-in supervision policy (the adapter defaults stay off).
        checkEveryMs: 120000        # periodic check-in every 2 minutes
        expectedMaxMs: 1800000      # 30-minute deadline
        startupGraceMs: 300000      # 5-minute startup grace (matches the daemon default)
        checkinDelivery: wakeup     # wakeup (followup an idle owner) or quiet (always inject)
        maxCheckinWakes: 12         # idle-wake budget per owner for checkin_due / no_output_hint
        # Per-kind overrides: workflows get a longer run, short interactive terminals stay untimed.
        # Profile patch YAML supports !!js expressions; programmatic composition passes plain functions.
        checkinFor: !!js "(spec) => spec.kind === 'workflow' ? { checkEveryMs: 60000, expectedMaxMs: 3600000 } : (spec.kind === 'terminal' ? { checkEveryMs: 0, expectedMaxMs: 0 } : null)"
        # Known long CPU-heavy jobs declare what real progress looks like.
        progressContractFor: !!js "(spec) => (spec.kind === 'bash' && spec.label.toLowerCase().includes('build') ? { files: [], log_patterns: ['DONE', 'BUILD SUCCESS'] } : null)"
        # Optional host builder hook; null/omitted keeps the frozen local builder.
        createUserMessage: null
    - id: jobs-win-jobd-tool
      name: dsh-win-jobd/tool
```

What each setting does:

- `checkEveryMs: 120000` — default `check_every_ms` forwarded on every `start_job`.
  Each period emits a `checkin_due` event (coalesced per batch into one notice); two
  minutes keeps a long job's context fresh without burning turns on every step.
- `expectedMaxMs: 1800000` — default `expected_max_ms` forwarded on every `start_job`.
  One `checkin_deadline` fires at 30 minutes and the deadline timer disarms; the model
  can extend it with `job_watch({ job_id, expected_max_ms })` before or after expiry.
- `startupGraceMs: 300000` — startup grace forwarded as `startup_grace_ms`; 5 minutes
  equals the daemon default. At expiry a job with zero output progress gets one
  `startup_no_progress` notice, moves to `suspected_stall`, and its lease stops
  auto-renewing until output progress returns. `startupGraceMsFor(spec)` overrides it
  per job; `0` disables the grace window.
- `checkinFor(spec)` — per-job (usually per-kind) override
  `({ checkEveryMs?, expectedMaxMs?, progressContract? }) | null`. It wins over the
  config defaults per field, `0` disables a timer for that job, and a contract returned
  here wins over `progressContractFor`. The policy above gives `workflow` jobs a
  60 s cadence and 60 min deadline, and disables both timers for `terminal` jobs.
- `progressContractFor(spec)` — declares `{ files, log_patterns }` for known long
  jobs. A length/mtime change in a declared file or a literal match in new output
  counts as real progress, so busy CPU/IO without progress can escalate as
  `suspected_spin` instead of only a `no_output_hint`; return `null` (or an empty
  contract) when nothing is known.
- `checkinDelivery` — `'wakeup'` (default) opens a turn on an idle owner with
  `followup`; `'quiet'` always `inject`s into the active turn. A busy owner is always
  injected, never woken.
- `maxCheckinWakes: 12` — per-owner budget of idle wakes spent by `checkin_due` and
  `no_output_hint`; once spent those notices are injected instead. `checkin_deadline`,
  `startup_no_progress` and `suspected_spin` always attempt an idle wake in `wakeup`
  mode.
- `createUserMessage` — optional `({ content, source }) => message` hook for hosts or
  tests; `null` keeps the frozen local `{ id, role: 'user', content, source }` builder.
  The source kind stays `win-jobd-checkin` with form `notice` either way.
- `dsh-win-jobd/tool` — mount row beside the registry. The plugin declares
  `inject = ['tools']`, resolves `jobs` reactively and imports `defineTool` from
  `@deepseek-ai/dsh-tools` (declared as an optional peer dependency; the host profile
  provides the package). It registers `job_watch` and `job_health` only while the
  active `jobs` provider exposes `watch()` and `health()`, which `WinJobdRegistry`
  does; beside the local jobs provider it stays inert.

## RPC coverage

Each seam member names the protocol method it drives.

| `ctx.jobs` member | sidecar method | notes |
| --- | --- | --- |
| `start(spec)` | `start_job` | `command = spec.label` unless `config.commandFor` overrides it |
| `list(caller)` | `list_jobs` (via `refresh()`) | served from the mirror |
| `get(id, caller)` | — | served from the mirror |
| `read(id, caller)` | `read_output` (pump) | consumes the model cursor |
| `readAt(id, from, caller)` | `read_output` (pump) | `offset_bytes`/`next_offset` drive the resume cursor |
| `kill(id, caller, reason)` | `stop_job` | `force_user_stop: true` plus the fencing token |
| `wait(id, timeout, caller, signal)` | `query_health` (pump) | resolves on the terminal sample |
| `remove(id, caller)` | `remove_job` | settled records only |
| `attachController(name)` | `attach_events` | replays from the last applied `seq` |
| lease heartbeat | `renew_lease` | renews at half-life under the fencing CAS |
| handshake | `hello` | 32-byte hex token, `proto_version: 1` |
| `refresh()` / boot | `reconcile`, `list_jobs` | `reconcile()` exposed for the boot path |
| `diagnoseLock(path)` | `diagnose_lock` | extra member, outside the seam |
| `watch(jobId, { owner?, checkEveryMs?, expectedMaxMs?, clear?, progressContract? })` | `set_checkin` | serialized outbox + 3-attempt stale-token retry; returns the wire `SetCheckinResult` and updates the mirror |
| `unwatch(jobId, { owner? })` | `set_checkin` | `watch(jobId, { owner, clear: true })` |
| `health(jobId, { owner?, probes? })` | `query_health` | optional on-demand `probes: { memory?, files? }`; never sampled on the periodic path |
| mirror event relay | `attach_events` | also handles `checkin_due`, `checkin_deadline`, `startup_no_progress`, `no_output_hint` and delivers notices through `ctx.get('agents')` |

## Wire contract

A frame is `u32` little-endian length + UTF-8 JSON. The cap is 4 MiB and a
declared length above it is rejected before allocation. `hello` must be the
first request on every connection; its token is 64 lowercase hex characters
(32 bytes) and its `proto_version` must be `1`.

Error codes project onto the six `JobError` codes the seam publishes, and the
original code stays reachable as `error.cause`:

| wire | seam | wire | seam |
| --- | --- | --- | --- |
| -32001 `ERR_UNAUTHENTICATED` | `JOB_CONTROLLER_UNAVAILABLE` | -32006 `ERR_SPAWN_FAILED` | (record settles `failed`) |
| -32002 `ERR_UNSUPPORTED_PROTO` | `JOB_CONTROLLER_UNAVAILABLE` | -32007 `ERR_PIPE_FAILED` | `JOB_CONTROLLER_UNAVAILABLE` |
| -32003 `ERR_JOB_NOT_FOUND` | `JOB_NOT_FOUND` | -32008 `ERR_DB` | `JOB_CONTROLLER_UNAVAILABLE` |
| -32004 `ERR_INVALID_STATE` | (plain state error) | -32009 `ERR_STALE_FENCING_TOKEN` | `JOB_OWNER_NOT_LIVE` |
| -32005 `ERR_OUTPUT_QUOTA` | `JOB_LIMIT_REACHED` | -32010 `ERR_CWD_QUARANTINED` | `JOB_CONTROLLER_UNAVAILABLE` |

`-32005` is what `write_stdin` answers for a job whose log cap was hit (the sidecar has already
force-stopped it and recorded `failure_class = "quota"`), and `read_output` keeps serving the capped
log. A job that merely fills its cap exactly and exits normally is a completed job, not a quota hit.

`write_stdin` is ConPTY-only: pipe-mode jobs (the default) are spawned with their stdin closed, so
the call answers `ERR_INVALID_STATE` and the detail names the mode. Start a job with
`mode: "conpty"` when it has to answer a prompt.

Session scoping follows one rule across `list_jobs`, `read_output` and `attach_events`: a
`session_id` scopes the call to that session's jobs (foreign rows read as `ERR_JOB_NOT_FOUND`, a
foreign event log as an empty page) and omitting it keeps the unscoped operator view. The adapter
replays `attach_events` unscoped and filters by its own mirror, because one mirror can serve
several sessions.

Every job needs its own `logPath`: the sidecar refuses a path another row already owns
(`ERR_INVALID_REQUEST`), because `read_output` positions itself from the file length.

## Deviations from the seam, and why

1. **`spec.run` is not called.** The producer is the sidecar; calling `run`
   would spawn a second, unmanaged copy in the harness process. Supply the
   command line through `config.commandFor(spec)`; the default is
   `spec.label`, which the seam documents as the command for shell producers.
2. **Registration commits locally, `start_job` finishes afterwards.** A
   synchronous seam cannot both return an id and await a remote spawn, so a
   sidecar refusal settles the record `failed` with the symbolic code in
   `detail` instead of throwing from `start`.
3. **`read`/`readAt`/`list`/`get` are served from the mirror.** The pump keeps
   a bounded ring of decoded log bytes plus the current projections; the
   sidecar stays authoritative and `refresh()` rebuilds from `list_jobs`.
4. **`uncertain` is not terminal.** Contract §6 quarantines the row while a
   detached disposer keeps gating the remaining tree, so the mirror projects it
   as `stopping` with `job.quarantined === true` and keeps draining; the record
   settles only when the sidecar reports `completed`/`failed`/`cancelled`. A
   `wait()` therefore keeps waiting (or times out) instead of announcing a
   `failed` the sidecar has not reached, and the later real settlement is not
   dropped as a rewrite.

## Configuration

| key | default | meaning |
| --- | --- | --- |
| `transport` | — | inject any `{ call(method, params) }` (tests, or a custom carrier) |
| `createTransport` | — | factory used when `transport` is absent |
| `commandFor`,`cwdFor`,`logPathFor`,`doneConditionFor`,`envFor` | — | spec to `start_job` mapping hooks |
| `logDir` | `<tmp>/dsh-win-jobd` | where job logs are written |
| `mode` | `pipe` | `pipe` or `conpty` |
| `leaseMs` | `60000` | requested lease |
| `pollMs` | `150` | mirror drain cadence |
| `retainBytes` / `settledRetainBytes` | `262144` / `16384` | ring retention |
| `maxRecords` | `256` | settled records kept in the mirror; the oldest are evicted past it (`0` keeps every record, live work is never evicted) |
| `maxConcurrentJobs` | `10` | per-owner active ceiling, `0` disables |
| `clientName` | `dsh-win-jobd` | `hello` diagnostic name |
| `checkEveryMs` | `null` | default `check_every_ms` for `start_job`; `null` arms no periodic timer |
| `expectedMaxMs` | `null` | default `expected_max_ms` (deadline) for `start_job`; `null` arms none |
| `checkinFor(spec)` | `null` | per-job override `({ checkEveryMs?, expectedMaxMs?, progressContract? })` or `null`; `0` disables a timer |
| `progressContractFor(spec)` | `null` | per-job contract `{ files, log_patterns }`; empty contract = no contract |
| `startupGraceMs` | `null` | default `startup_grace_ms`; `null` lets the daemon default apply |
| `startupGraceMsFor(spec)` | `null` | per-job startup grace override; `0` disables it |
| `checkinDelivery` | `'wakeup'` | `'wakeup'` wakes an idle owner with `followup`; `'quiet'` always injects |
| `maxCheckinWakes` | `12` | per-owner idle-wake budget for `checkin_due` + `no_output_hint`; after it the notice is injected |
| `createUserMessage` | `null` | `({ content, source }) => message` hook; `null` uses the frozen local `{ id, role: 'user', content, source }` builder |

## Tests

```sh
npm test          # node --test test/*.test.mjs
```

Most suites use an in-memory duplex and a scripted sidecar, so no test opens a
named pipe or spawns a process; `test/checkin.test.mjs` is fully host-free
(fake agents, fake `defineTool`, fake jobs) and also accepts the recommended
profile policy example config above (with plain hook functions mirroring the `!!js`
expressions) and asserts the notice/tool key phrases. `test/event-stream.test.mjs` boots
a real `dsh-win-jobd --serve` child when a binary exists under `target/debug`,
`target/release` or `DSH_JOBD_EXE` and is skipped otherwise.
`test/cordis-override.test.mjs` imports the installed harness packages by
absolute `file:` URL: the root is taken from `DSH_INSTALL_ROOT`, else resolved from
`@deepseek-ai/dsh`, else found by walking up from the test directory. When no harness is
installed the harness-dependent suites report `skip` with that reason instead of failing, so
`npm test` stays green on a plain checkout.
