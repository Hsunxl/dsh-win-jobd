# dsh-sidecar-adapter

Cordis adapters that move Windows background-job execution out of the DeepSeek
Harness process and behind a named-pipe sidecar. Zero third-party dependencies,
plain ESM, no build step.

The only import outside `node:` builtins is the harness seam package
(`@deepseek-ai/dsh-jobs`), which the host profile already provides; because the
adapter must extend the *installed* `JobRegistry` class, that module is resolved
at load time and `DSH_JOBS_SEAM_URL` can point it at an absolute `file:` URL.

- `src/frame.mjs` — `u32` little-endian length prefix + UTF-8 payload, 4 MiB cap.
- `src/rpc.mjs` — JSON-RPC 2.0 envelopes, the eleven v1 methods, `hello` validation.
- `src/errors.mjs` — the fifteen wire error codes and their projection onto `ctx.jobs`.
- `src/pipe.mjs` — pipe discovery: `DSH_SIDECAR_PIPE`, then the sidecar lock file
  (`{ pid, process_seq, pipe, token_hex, proto_version }`), then the derived
  `\\.\pipe\dsh-win-sidecar-v1-<owner-hash>-<profile-hash8>`.
- `src/transport.mjs` — the framed socket session, `hello` handshake, bounded reconnect.
- `src/client.mjs` — one typed call site per method, plus the `wait` health poll.
- `src/ring.mjs` — the bounded, offset-addressed output mirror.
- `src/registry.mjs` — `SidecarJobRegistry extends JobRegistry`, the `ctx.jobs` implementation.

## Composition

The registry replaces the default provider through the composition layer, not by
editing the default row: a row's `name` is an assertion, so the only supported
override is *disable the default by id, then insert this package*.

```yaml
- id: jobs
  disabled: true
- insert:
    - id: jobs-sidecar
      name: dsh-sidecar-adapter
      config:
        pipePath: '\\.\pipe\dsh-win-sidecar-v1-<hash>'
        logDir: '<workspace>/.dsh/sidecar-logs'
```

Leaving the `insert` out is a real configuration: the tree then holds no
`ctx.jobs` provider at all, and callers see the seam as unavailable.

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
| `logDir` | `<tmp>/dsh-sidecar-adapter` | where job logs are written |
| `mode` | `pipe` | `pipe` or `conpty` |
| `leaseMs` | `60000` | requested lease |
| `pollMs` | `150` | mirror drain cadence |
| `retainBytes` / `settledRetainBytes` | `262144` / `16384` | ring retention |
| `maxConcurrentJobs` | `10` | per-owner active ceiling, `0` disables |
| `clientName` | `dsh-sidecar-adapter` | `hello` diagnostic name |

## Tests

```sh
node --test test/
```

The suites use an in-memory duplex and a scripted sidecar, so no test opens a
named pipe or spawns a process. `test/cordis-override.test.mjs` imports the
installed harness packages by absolute `file:` URL; point `DSH_INSTALL_ROOT` at
the `@deepseek-ai/dsh` package directory when it is not in the default location.