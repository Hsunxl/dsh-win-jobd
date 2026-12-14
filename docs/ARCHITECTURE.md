# Architecture

```
Agent host (DSH) ── ctx.jobs (seam) ── adapter plugin (packages/dsh-sidecar-adapter)
                                             │  u32 LE + JSON-RPC 2.0 over \\.\pipe\...
                                             ▼
                                   dsh-win-sidecar (server)
        ┌──────────────────┬───────────────┬──────────────┬────────────────┐
   registry (SQLite)   spawner        probes          log writer      disposer
   single writer       Job+JOB_LIST   class8/WCT      OVERLAPPED      uncertain
   fencing CAS         broker dup     TCP/echo        quota cap       quarantine
```

## Processes

- `dsh-win-sidecar --serve` owns the pipe, the registry, and every managed Job.
- `dsh-win-sidecar --broker-worker` is an optional handoff child: it duplicates the three stdio
  handles exactly once per job, creates the target with `PARENT_PROCESS` + `HANDLE_LIST`, and
  closes its duplicated sources immediately after `CreateProcessW` returns.
- Managed jobs never inherit a sidecar handle: `bInheritHandle = FALSE` everywhere except the
  three duplicated stdio handles passed by value in `HANDLE_LIST`.

## Data path

1. `start_job` writes the `jobs` row (`state = spawning`, `done_condition` already set), then spawns.
2. On success the row moves to `working` with the identity triple and the fencing token.
3. Child stdio goes through overlapped pipes; one writer thread appends to the job log and enforces
   `output_bytes_cap`; crossing the cap stops the job with `ERR_OUTPUT_QUOTA` + `failure_class=quota`.
4. `query_health` samples class-8 CPU/I/O deltas, handle count, listening ports, WCT cycles,
   echo-input state, and a template-novelty score.
5. `stop_job` runs signal -> IOCP `ACTIVE_PROCESS_ZERO` -> two-pass `Sweep-and-Gate`; a stop that
   exceeds its budget becomes `uncertain`, moves to the detached disposer, and quarantines `cwd_norm`.

## Why a sidecar

The host process must not own Job handles, overlapped pipes, or a 50MB log writer: a crash there
takes the agent down with the jobs. The sidecar keeps the control plane alive across host restarts
and makes cross-session `TaskStop` possible.
