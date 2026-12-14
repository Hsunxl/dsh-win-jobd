# Toolchain probes (recorded)

Host: Windows 11 `10.0.26300.10251`, rustc `1.100.1`, host triple `x86_64-pc-windows-gnu`.

## T1 — raw-dylib linking

`#[link(name = "kernel32", kind = "raw-dylib")] extern "system" { fn GetCurrentProcessId() -> u32; }`
and `#[link(name = "winsqlite3", kind = "raw-dylib")] extern "C" { fn sqlite3_libversion() -> *const c_char; }`
built and ran with `.cargo/config.toml` rustflags `-C link-self-contained=yes`:
`pid=<n>` and `sqlite3_libversion="3.53.4"`.

Consequence: no MSVC toolchain and no WinSDK import libraries are required; the sidecar builds on a
GNU-host rustc, and SQLite comes from `%SystemRoot%\System32\winsqlite3.dll`.
