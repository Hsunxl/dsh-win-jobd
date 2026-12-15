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
- `src/checkin.mjs` — check-in constants, notice texts and the frozen local
  `createUserMessage` fallback (pure ESM, only `node:crypto`).
- `src/checkin-tool.mjs` — host-free factory for the `job_watch` / `job_health`
  model tools; tests inject `defineTool: (def) => def` and a fake jobs provider.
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
| `checkin_due` | `next_checkDueAt`, `deadlineAt`, `checkEveryMs` | job id/label/state, health highlights (`silent_windows`, `busy_no_output_windows`, `wct_note`), next due time, `missed_periods`; call `job_output` / `job_health` / `job_watch`, `job_kill` if stuck |
| `checkin_deadline` | clears `deadlineAt` | estimated maximum duration reached; check with `job_health`, extend with `job_watch`, stop with `job_kill`, or do nothing if settled |
| `startup_no_progress` | health adopted, wire state `suspected_stall` | startup grace elapsed with zero output progress; change method/parameters or `job_kill`; the lease will not auto-renew until output returns |
| `no_output_hint` | health adopted, state unchanged | busy CPU/IO without output progress and no contract; hint only, declare `progress_contract` via `job_watch` |
| `watchdog_escalation` reason `suspected_spin` | existing escalation relay + reviewer | busy without output progress **with** a contract; inspect with `job_health` / `job_output`, adjust `progress_contract`, or `job_kill` |

`maxCheckinWakes` (default `12`, per owner) budgets idle `followup` wakes
caused by `checkin_due` and `no_output_hint` only; `checkin_deadline`,
`startup_no_progress` and `suspected_spin` always attempt a wake on an idle
owner in `wakeup` mode. `config.createUserMessage` (optional
`({ content, source }) => message`) overrides the local frozen builder for
tests or hosts.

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
node --test test/
```

Most suites use an in-memory duplex and a scripted sidecar, so no test opens a
named pipe or spawns a process; `test/checkin.test.mjs` is fully host-free
(fake agents, fake `defineTool`, fake jobs). `test/event-stream.test.mjs` boots
a real `dsh-win-jobd --serve` child when a binary exists under `target/debug`,
`target/release` or `DSH_JOBD_EXE` and is skipped otherwise.
`test/cordis-override.test.mjs` imports the installed harness packages by
absolute `file:` URL; point `DSH_INSTALL_ROOT` at the `@deepseek-ai/dsh`
package directory when it is not in the default location.
