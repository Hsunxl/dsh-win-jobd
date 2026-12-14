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
