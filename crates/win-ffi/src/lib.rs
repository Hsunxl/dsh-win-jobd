//! Zero-dependency Win32 bindings for the sidecar (wave 0).
//!
//! Everything links through `#[link(kind = "raw-dylib")]` against system DLLs, so the crate
//! builds with `x86_64-pc-windows-gnu` and `-C link-self-contained=yes` only: no WinSDK import
//! libraries, no MSVC toolchain, no C compiler and no third-party crates.
//!
//! Layout:
//! - [`sys`]: handles, ABI structures, constants and the raw imports per DLL.
//! - [`errors`]: [`Win32Error`] plus `last_error()`.
//! - [`ntdll`]: process sequence numbers, parent pid, system handle table, object names.
//! - [`job`], [`process`], [`pipe`], [`iocp`], [`conpty`], [`wct`], [`rm`], [`tcp`], [`sqlite`], [`timer`]:
//!   safe wrappers used by the broker, the probes and the registry.
//!
//! Every non-obvious Win32 behaviour used here was measured, not assumed: the evidence lives in
//! `PROBES.md` next to this crate (`P1` winsqlite3 WAL, `P2` JOB_LIST/PARENT_PROCESS resolution).
//!
//! Privacy: this crate contains no user paths, host names or private channel names.

#![deny(unsafe_op_in_unsafe_fn)]

pub mod conpty;
pub mod errors;
pub mod iocp;
pub mod job;
pub mod ntdll;
pub mod pipe;
pub mod process;
pub mod psapi;
pub mod rm;
pub mod snapshot;
pub mod sqlite;
pub mod sys;
pub mod tcp;
pub mod timer;
pub mod token;
pub mod wct;

pub use errors::{last_error, Win32Error, Win32Result};
pub use sys::{Handle, OwnedHandle};
