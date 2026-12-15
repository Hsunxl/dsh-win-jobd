# Toolchain probes (recorded)

Host: Windows 11 `10.0.26300.10251`, rustc `1.100.1`, host triple `x86_64-pc-windows-gnu`.

## T1 — raw-dylib linking

`#[link(name = "kernel32", kind = "raw-dylib")] extern "system" { fn GetCurrentProcessId() -> u32; }`
and `#[link(name = "winsqlite3", kind = "raw-dylib")] extern "C" { fn sqlite3_libversion() -> *const c_char; }`
built and ran with `.cargo/config.toml` rustflags `-C link-self-contained=yes`:
`pid=<n>` and `sqlite3_libversion="3.53.4"`.

Consequence: no MSVC toolchain and no WinSDK import libraries are required; the sidecar builds on a
GNU-host rustc, and SQLite comes from `%SystemRoot%\System32\winsqlite3.dll`.
## T2 — `ProcessSequenceNumber` (class 92) after the process exited

Handle opened with `PROCESS_QUERY_LIMITED_INFORMATION`, read once while the child was alive, then
the child exited (`cmd /c exit 7`, handle kept open):

```
CLASS92 before=0x2b8e4 after=Ok(178404)
```

So the post-exit query returns `STATUS_SUCCESS` (`0x00000000`) and the same sequence number; it does
not degrade to `0xC000010A` (`STATUS_INVALID_PARAMETER`). Pinned by
`crates/win-ffi/tests/class92_after_exit.rs`, which fails if a future build changes either the status
or the value.

## T3 — `PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE` value shape

`lpValue` must be `hPC as *mut c_void` with `cbSize = 8`. Passing `&hpc` made every ConPTY child
exit `0xC0000142` with an empty output pipe; with the value passed directly, plus
`STARTF_USESTDHANDLES` and three null handles, the child console works (echo captured, `0x03`
stops the tree). See `crates/win-broker/tests/conpty_live.rs`.

## T4 — `JobObjectBasicProcessIdList` is an array of `ULONG_PTR` on x64

`process_ids()` read the class-3 pid list with a 4-byte stride. On x64 the entries are 8 bytes wide, so
every second entry decoded as a spurious `0` pid and the tail of the list was dropped: a job with two
live members reported `[pid, 0]`. Fixed to a `usize` stride; pinned by
`crates/win-ffi/src/job.rs::tests::process_id_list_lists_every_member_without_padding_zeros`, which
fails if a member is missing, a zero appears, or a pid repeats.

## T5 — `GetThreadWaitChain` cost and cross-process flags

Measured on this build: one `GetThreadWaitChain` call costs ~15.5–16.7 ms, and the call is not
concurrency-safe (two threads calling it at once corrupt each other with `ERROR_INVALID_PARAMETER`), so
`win_ffi::wct` serialises every walk behind one gate and `win-probes` caps a window at 8 threads
(worst case ~130 ms). Without `WCT_OUT_OF_PROC_FLAG` a chain that leaves the job reports `cycle=false`;
with the flag the same cross-process cycle closes as `cycle=true`. Same-process chains are identical
under both flags. See `docs/WCT_WALK.md` and `crates/win-probes/tests/wct_walk.rs`.
