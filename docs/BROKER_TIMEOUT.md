# Broker timeout: end-to-end proof

This document records how the sidecar's helper broker (`--broker-worker`) is bounded, what the
upper bounds are, which tests prove them against real processes, and what is still unproven.

## 1. Mechanism

The helper protocol is one JSON line per request and one JSON line per reply over a control named
pipe (`crates/win-broker/src/broker.rs`). `BrokerClient::start` spawns the helper, connects to the
pipe and sends `{"op":"ping"}`; `BrokerClient::spawn_pipe` duplicates the Job and the three child
stdio handles into the helper and sends one spawn request.

`request_line` bounds the **whole round trip** with one deadline of `REPLY_BUDGET_MS` (5 000 ms):

1. **Write phase** (`write_line_within`). The control pipe is a synchronous byte pipe created with
   the default (zero) buffer, so `WriteFile` is a rendezvous: it blocks until the helper reads. A
   helper that accepted the pipe and then stopped reading would hold the caller forever, so the
   write runs on a short-lived thread holding its own non-inheritable duplicate of the pipe handle.
   The caller waits on a channel until the shared deadline. On expiry the request is reported as a
   timeout, the helper is stopped (closing the pipe releases the writer thread), and the writer is
   detached with its own handle. The duplicate matters: a straggling writer can never touch a
   handle the client has closed.
2. **Read phase** (`read_line_within`). The pipe is synchronous, so a plain read would block; the
   loop peeks (`PeekNamedPipe`) and reads only bytes that are already available, giving up at the
   same deadline. A closed pipe is an immediate error, not a timeout.
3. On any miss, `request_line` terminates the helper (`TerminateProcess`, exit code 1) and returns
   `BrokerError::InvalidRequest("the helper did not answer within the reply budget")`.

`BrokerClient::start` adds two more bounded stages:

- **Spawn + connect** (`connect_before_deadline`): retries `CreateFileW` until the helper publishes
  the pipe, bounded by `CONNECT_TIMEOUT_MS` (10 000 ms); it returns earlier if the child exits.
- **Ping**: a normal `request_line`, bounded by `REPLY_BUDGET_MS`.

`BrokerClient::drop` asks for `{"op":"shutdown"}` through the same bounded `request_line`, then
waits `SHUTDOWN_GRACE_MS` (2 000 ms), then stops the child outright and waits once more. When the
client is dropped after a missed budget the helper is already terminated, so the shutdown request
fails fast and the waits return immediately.

### Daemon layer

`crates/dsh-win-jobd/src/backend_win.rs` keeps one helper in a `Mutex<Option<BrokerClient>>`
(`with_broker`):

- before an action, a client whose child is no longer alive is dropped and a fresh helper is
  started on the next pipe-mode spawn;
- after an action returns `Err`, the client is dropped from the slot if `is_alive()` reports the
  child gone. Termination is asynchronous, so `is_alive()` can briefly still see the process; the
  pre-check at the top of the next `with_broker` call then drops it. Either way, the next
  `start_job` rebuilds the helper.
- a failed `spawn_pipe` becomes `Err(String)` from `spawn_pipe_through_broker`;
  `lifecycle::start_job` settles the pre-spawn row `failed` with `failure_class=spawn` and returns
  JSON-RPC `-32006 ERR_SPAWN_FAILED` with the detail in `error.data.detail`.

## 2. Upper bounds

| Stage | Bound | Notes |
| --- | --- | --- |
| `request_line` (ping / spawn / shutdown) | 5 000 ms + scheduling | shared write+read deadline; measured 5.00-5.18 s |
| `BrokerClient::start`, helper accepts pipe but never answers | 5 000 ms + teardown | write or read phase, whichever blocks |
| `BrokerClient::start`, helper never publishes the pipe | 10 000 ms | connect deadline, or earlier if the child exits |
| `BrokerClient::drop` after a missed budget | ms | helper already terminated; measured 0.5 ms |
| `BrokerClient::drop` in the worst case (live but silent helper) | <= 5 s + 2 s + 2 s | shutdown request, grace wait, hard stop |
| daemon `start_job` with a wedged helper | 5 000 ms + small fixed work | measured 5.005 s; returns `-32006` |
| daemon `start_job` after the helper was replaced | ms | measured 195.8 ms including fresh helper start |

## 3. Tests and evidence

All numbers below were measured on Windows 11 (`10.0.26300.10251`), `x86_64-pc-windows-gnu`, debug
test profile, with `RUST_TEST_THREADS=2`.

### Fixture: `crates/win-broker/src/bin/broker-wedged.rs`

An auto-discovered cargo bin target (no `Cargo.toml` change) that accepts `--control <pipe>` and
watches the parent process like the real helper (`arm_parent_watchdog`). `DSH_BROKER_WEDGE` selects:

- `never` (default): reads request lines and never answers (reply side wedged);
- `never-reads`: accepts the pipe and never reads a byte (write side wedged);
- `after-ping`: answers the first `{"op":"ping"}` and then stops reading and answering.

`DSH_BROKER_WEDGE_PID_FILE` makes the fixture write its own pid after the client connected, so the
tests can name the helper and prove it is gone afterwards.

### win-broker integration tests (`crates/win-broker/tests/broker_timeout.rs`)

Command: `cargo test -p win-broker --test broker_timeout --offline -- --nocapture`

| Test | Fixture mode | Result | Measured |
| --- | --- | --- | --- |
| `a_helper_that_never_answers_fails_start_within_the_reply_budget_and_is_stopped` | `never` | `start` returns `Err("did not answer within the reply budget")`; helper pid gone | 5.18 s |
| `a_helper_that_stops_reading_fails_start_within_the_reply_budget_and_is_stopped` | `never-reads` | `start` returns `Err` after the blocked request write expires; helper pid gone | 5.18 s |
| `a_helper_that_wedges_after_the_first_ping_fails_spawn_pipe_and_is_stopped` | `after-ping` | `start` answers the ping; `spawn_pipe` returns `Err`; helper stopped; `drop(client)` bounded | 5.00 s spawn, 0.5 ms drop |

The existing silent-peer unit test (`a_silent_peer_times_out_and_a_late_line_still_arrives`) still
passes and covers the read phase against a non-reading, non-closing pipe peer.

### Finding fixed by this work: the write phase was unbounded

The first fixture version (`never` = accept and never read) made `BrokerClient::start` block
indefinitely in `WriteFile`: the control pipe has no buffer, so a helper that stops reading makes
the request write block forever, and the old `request_line` only bounded the read. The fix is the
writer thread + shared deadline described in section 1. `never-reads` keeps that regression
covered, and `after-ping` covers a helper that answers then stops reading.

### Daemon-level test (`crates/dsh-win-jobd/tests/broker_timeout.rs`)

Command: `cargo test -p dsh-win-jobd --test broker_timeout --offline -- --nocapture`

One test boots a real `dsh-win-jobd --serve` on a unique pipe with a temp state dir and token:

1. before any pipe-mode spawn the daemon has no child process; `start_job` #1 (`cmd /c echo FIRST`)
   succeeds, settles `completed` and the daemon has exactly one direct child: the helper;
2. the test opens that helper process by pid and calls `NtSuspendProcess` on it, freezing all its
   threads (the helper is alive, connected, in a pending read, and cannot answer);
3. `start_job` #2 (`cmd /c echo NEVER`) returns after **5.005 s** with
   `{"error":{"code":-32006,"message":"ERR_SPAWN_FAILED","data":{"detail":"helper broker: invalid request: the helper did not answer within the reply budget"}}}`;
   the daemon itself terminates the frozen helper (its handle is signaled), its pid leaves the
   process table, and `list_jobs` shows the row settled `failed`;
4. `start_job` #3 (`cmd /c echo SECOND`) returns after **195.8 ms** in state `working`; the daemon
   has exactly one new helper child with a different pid, and the job settles `completed` with
   `SECOND` in its log.

### How the daemon helper is wedged without a production switch

`worker_spec()` starts the helper as `current_exe() --broker-worker --control <pipe>`, so a test
cannot point the daemon at the fixture binary. Instead the test freezes the real helper from
outside. `NtSuspendProcess` is resolved at run time from `ntdll.dll` loaded with
`LOAD_LIBRARY_SEARCH_SYSTEM32` through `win-ffi`'s existing `LoadLibraryExW` + `GetProcAddress`
bindings; the handle is opened with `PROCESS_SUSPEND_RESUME | PROCESS_TERMINATE | SYNCHRONIZE`.
No production code path and no CLI surface is changed for the test, and no `win-ffi` export is
added. The process is reaped by a drop guard if the test fails mid-flight, because a suspended
helper cannot run its parent watchdog.

`DSH_JOBD_TEST_OPEN_DELAY_MS` in `lifecycle.rs` is an existing test-only switch precedent, but a
helper-wedge switch would have to live in the helper's production loop; external freezing keeps the
production path unchanged.

## 4. Not proven / residual risks

- **Connect-timeout path**: a helper that stays alive but never publishes the control pipe would hit
  the 10 s connect deadline; this is not exercised by a real-process test (the fixtures all accept
  the pipe).
- **Trickle-reader / trickle-writer**: the read loop only checks the deadline when no bytes are
  available, by design (partial progress keeps the loop going). A helper that keeps sending bytes
  without a newline forever could outlive the budget. The real worker writes each reply with one
  `write_reply` call; the fixtures never trickle.
- **Writer thread after an expired write**: on timeout the helper is terminated and `CancelIoEx` is
  issued, which releases the writer thread. If a pathological handle state kept it blocked, the
  thread holds only a duplicate handle and the finite payload; it cannot touch a closed handle, but
  one thread/handle would linger until process exit. Closing the server end (helper termination)
  is what releases the blocked write on Windows; the `never-reads` test exercises that release
  only indirectly (the process exit would also end a detached writer).
- **Helper hung inside `CreateProcessW` after reading the request**: the reply read hits the budget
  and the helper is stopped; the daemon's `start_job` error path drops the Job (kill-on-close) and
  settles `failed`. This path is reasoned from the code, not separately forced by a test.
- **Concurrent pipe-mode spawns**: one process-wide mutex serialises broker requests, so a wedged
  helper blocks other pipe-mode spawns for up to the budget until the first caller replaces it. The
  daemon test drives requests serially; simultaneous `start_job` calls under a wedged helper were
  not stress-tested.
- **Termination visibility race**: `with_broker`'s post-error `is_alive()` can still see a
  terminating child as alive; the next call's pre-check drops and replaces it. The daemon test's
  next `start_job` succeeded, but the race window was not forced deterministically.
- **Method of wedging**: the daemon-level test freezes the helper externally rather than wedging it
  inside helper code; the win-broker fixture covers helper-level stalls (no read, no reply, wedge
  after ping) over the real control pipe. Release-profile timings were not measured.
- **ConPTY jobs** do not use the broker; this bound applies to pipe-mode spawns only.
- Tests run with `RUST_TEST_THREADS=2`; a heavily loaded machine adds scheduling jitter to the
  upper bounds (the tests allow 500 ms early / 2.5-5 s late slack).

## 5. Related text that may want a follow-up

`README.md` and `docs/HANDOVER.md` describe the bound as covering RPC reads. With the write phase
bounded as well, those two lines can be widened to "request/response round trip"; they were outside
this task's write scope and were left untouched.
