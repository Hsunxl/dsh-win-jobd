# Finding: a fast child can lose its exit code

Status: **fixed**. Found on `main` (`6d98c71`) while adding a broker RPC timeout; that change was
reverted then because it widened the window enough to make the gate fail. The fix is the handoff
described under "Recommended fix" below, implemented as written.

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

## What was done

- `BrokerReply` gained `process_handle`; the helper duplicates the child into the owner's handle table
  (`hand_process_to_owner`: `PROCESS_DUP_HANDLE` + `DUPLICATE_SAME_ACCESS`) *before* its own handle is
  dropped, and returns the caller-side value.
- `BrokerClient::spawn_pipe` returns `PipeSpawned { reply, process }`, adopting that value as its own;
  `SpawnedProcess` and `SpawnedConpty` carry `process: OwnedHandle`, `SpawnedChild.process` carries it to
  the daemon.
- `lifecycle.rs` prefers the handed handle; `open_process(pid)` remains only as a fallback for a helper
  that predates the field. `DSH_JOBD_TEST_OPEN_DELAY_MS` delays *only* that fallback so a regression back
  to opening the pid fails deterministically instead of flaking.
- New regression test `a_child_that_exits_immediately_still_reports_its_exit_code` (40 rounds of
  `cmd.exe /c exit 0` through the real helper, code read off the handed handle) and new gate
  `G9_EXIT_CODE_CUSTODY` (2 x 60 immediate exits).

## Verification

- Rust unit/integration: 40/40 rounds read exit 0 from the handed handle; workspace 250 passed / 0 failed.
- 3 x 60 immediate-exit jobs through a real `--serve` daemon: **180/180 exit 0**, no stderr diagnostics.
- 2 x 50 concurrent `git status` jobs (the shape that failed before): **50/50 and 50/50 exit 0**.
- Negative control: with the handoff disabled and `DSH_JOBD_TEST_OPEN_DELAY_MS=120`, G9 lands **0/120**
  exit 0 and FAILs, which is the pre-fix failure reproduced on demand.
- Gates: 9/9 PASS; adapter: 104 pass.
