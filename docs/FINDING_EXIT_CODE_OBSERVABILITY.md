# Finding: a fast child can lose its exit code

Status: confirmed on `main` (`6d98c71`), not fixed. Found while adding a broker RPC timeout; the
timeout change was reverted because it widened the window enough to make this visible, and the gate
then failed. The race exists without the timeout too — it is a scheduling coin flip.

## Symptom

Under a burst of 50 concurrent pipe jobs (`git status` in a tiny repo, the G1 shape), some jobs settle
`failed` with `exit_code: null` even though the child ran and exited 0. The row proves the child ran:
`root_pid` is set and `output_bytes_written` is non-zero (99 bytes of `git status` output).

## Where it happens

`crates/dsh-win-jobd/src/lifecycle.rs`, immediately after a successful spawn:

```rust
if let Ok(process) = win_ffi::process::open_process(PROCESS_QUERY_LIMITED_INFORMATION, root_pid) {
    runtime.set_process_handle(process);
}
```

When that `open_process` fails there is no handle to ask for an exit code, so `wait_for_exit_code`
polling can never succeed and `settle_from_exit` writes the only thing it knows:

```rust
None => (JobState::Failed, Some("exit_code_unknown".to_string())),
```

## Evidence

- Instrumented the `Err` arm with an `eprintln!` and reran the burst: **35 failures** in one run, all
  `ERROR_INVALID_PARAMETER (87)` — i.e. the pid was already invalid when the daemon opened it.
- The same burst, same machine:
  - unmodified `main` binary: 50/50 and 50/50 exit 0 (two runs);
  - a build with ~2 ms extra latency per broker round trip: 41/50, 40/50, 49/50, 28/50, 16/50.
- Gate G1 (`tools/run-gates.mjs`) uses exactly this shape, so it is *in principle* flaky: it only
  passes because the daemon usually wins the race. A slower machine, a slower broker, or a slower
  spawn path is enough to flip it.

## Root cause

The helper creates the child, hands the stdio handles back, and closes its own handle to the process
once the spawn reply is written. A child that exits within that window has its process object
destroyed before the daemon calls `OpenProcess`; the pid is then invalid and the exit code is
unobtainable — not late, gone.

The daemon cannot repair this after the fact: no handle and no process object mean no answer. Widening
`wait_for_exit_code` past 1.5 s would only make the lie slower.

## Recommended fix

Return a process handle with the spawn reply, the same way stdio handles already travel in the other
direction:

1. In `crates/win-broker/src/broker.rs`'s worker, after `CreateProcessW`, duplicate the process
   handle into the **owner** process with `PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE`
   (`DuplicateHandle` target = `ntdll::parent_pid()` / the pipe's client pid) and return the local
   value as a new optional field on the spawn reply. The reply is an additive change, so the wire
   version stays 1 and an old helper's absence of the field is not an error.
2. Carry it on `SpawnedChild` as `process: Option<OwnedHandle>` and set the runtime's process handle
   from it; keep the `open_process` fallback for helpers that do not send one.
3. Close it with the job, as the other runtime handles are.

## Acceptance

- Five consecutive 50-job bursts report `50/50 exit 0` with no stderr diagnostics.
- The same holds with the broker round trip deliberately slowed (add a test-only delay knob), because
  that is what exposed the race.
- G1 stays green, and the burst becomes insensitive to how fast the child exits: include at least a
  few jobs that exit immediately (`cmd /c exit 0`) so the race cannot hide behind `git status`'s
  runtime.
