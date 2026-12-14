# Independent review checklist (wave 1)

Audited against `git diff`/`git log` and fresh command output, never against a summary.

## Redlines (grep-able)

| id | expectation | how to check |
| --- | --- | --- |
| R1 | `JOB_OBJECT_LIMIT_JOB_TIME` is never defined or set; leases are judged by a `SetWaitableTimer` UTC deadline | grep for the flag finds comments and the self-audit needle only (`JOB_OBJECT_MSG_JOB_TIME_LIMIT` may be declared but is never set); the lease watchdog thread must show timer calls |
| R2 | no `WaitForSingleObject` on a Job handle; IOCP `ACTIVE_PROCESS_ZERO` | `grep -rn "WaitForSingleObject" crates/` reviewed by hand; `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO` present |
| R3 | `KILL_ON_JOB_CLOSE`; no `BREAKAWAY_OK`/`SILENT_BREAKAWAY_OK`/`UIRestrictions`; `CPU_RATE_CONTROL_ENABLE|HARD_CAP` only under class 15 | `grep -rn "BREAKAWAY\|UIRestrictions" crates/` empty |
| R4 | no `CTRL_C_EVENT` to a non-zero pgid; pipe mode `CTRL_BREAK_EVENT`; ConPTY writes `0x03`, no `CREATE_NEW_PROCESS_GROUP`, dedicated-thread `ClosePseudoConsole` | grep + read the shutdown path |
| R5 | handles never inheritable; broker duplicates then closes; no broker Job handle recursion; `HANDLE_LIST` filters `0`/`-1`/dups | read `spawn_atomic` + broker loop |
| R6 | identity triple `(pid, process_seq(92), creation_time)` used everywhere a pid is trusted | grep `process_identity` call sites |
| R7/R8 | probes never kill; no kill on stdout silence alone | grep for `TerminateProcess` outside the stop path |

## Privacy

- `node scripts/privacy-audit.mjs` exits 0.
- `git log --format=%an%ae` shows the neutral local identity only.
- `git grep -n -E "Users\\\\|AppData\\\\" -- .` finds no absolute host paths.

## Evidence freshness

- `cargo test --workspace` output recorded with a timestamp.
- The four gates produce JSON with `status`, `duration_ms`, and measured values; a gate never passes on a missing field.
- Any claim of "concurrent" or "immediate" must show the concurrency count and the sleep duration (0 ms for G4).
