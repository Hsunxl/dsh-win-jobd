//! Minimal safe wrapper over `winsqlite3.dll`, loaded at first use.
//!
//! One connection (`Db`) owns prepared statements (`Stmt`); both are RAII and both release exactly
//! once (`sqlite3_close_v2` / `sqlite3_finalize`). `Db` can be moved to a writer thread, but is not
//! `Sync`: all access stays on one thread at a time, matching the registry's single-writer design.
//!
//! Loading contract (DR4):
//! - the module is never import-linked; `LoadLibraryExW(L"winsqlite3.dll", NULL,
//!   LOAD_LIBRARY_SEARCH_SYSTEM32)` runs on first use, so a DLL planted next to the executable
//!   cannot win the search order;
//! - the 26 exports the wrapper calls are resolved by name; a missing export is a load *failure*
//!   that names the symbol, never a silent fallback and never a process-level load error;
//! - after the load, `GetModuleFileNameW` must report a path ending in
//!   `\System32\winsqlite3.dll` (case-insensitive) or the engine is refused;
//! - [`engine_info`] reports that path together with `sqlite3_libversion()`, which is what the
//!   sidecar boot line prints.
//!
//! No code path in this module panics on a load failure: the loader stores one `LoadError`, every
//! fallible call returns it as a [`SqliteError`], and the infallible accessors (column readers and
//! friends) return their zero value. Those accessors can only be reached through a `Db`/`Stmt`,
//! which cannot exist without a successful load.

use core::ffi::c_void;
use std::ffi::CString;
use std::sync::OnceLock;

use crate::errors::Win32Error;
use crate::sys::{self, sqlite3, sqlite3_stmt, winsqlite3 as ffi};

/// `SQLITE_OK`.
pub const SQLITE_OK: i32 = 0;
/// `SQLITE_ERROR`.
pub const SQLITE_ERROR: i32 = 1;
/// `SQLITE_BUSY`.
pub const SQLITE_BUSY: i32 = 5;
/// `SQLITE_LOCKED`.
pub const SQLITE_LOCKED: i32 = 6;
/// `SQLITE_NOMEM`.
pub const SQLITE_NOMEM: i32 = 7;
/// `SQLITE_READONLY`.
pub const SQLITE_READONLY: i32 = 8;
/// `SQLITE_IOERR`.
pub const SQLITE_IOERR: i32 = 10;
/// `SQLITE_CORRUPT`.
pub const SQLITE_CORRUPT: i32 = 11;
/// `SQLITE_FULL`.
pub const SQLITE_FULL: i32 = 13;
/// `SQLITE_CANTOPEN`.
pub const SQLITE_CANTOPEN: i32 = 14;
/// `SQLITE_CONSTRAINT`.
pub const SQLITE_CONSTRAINT: i32 = 19;
/// `SQLITE_MISUSE`.
pub const SQLITE_MISUSE: i32 = 21;
/// `SQLITE_NOTADB`.
pub const SQLITE_NOTADB: i32 = 26;
/// `SQLITE_ROW`.
pub const SQLITE_ROW: i32 = 100;
/// `SQLITE_DONE`.
pub const SQLITE_DONE: i32 = 101;

/// `SQLITE_INTEGER`.
pub const SQLITE_INTEGER: i32 = 1;
/// `SQLITE_FLOAT`.
pub const SQLITE_FLOAT: i32 = 2;
/// `SQLITE_TEXT`.
pub const SQLITE_TEXT: i32 = 3;
/// `SQLITE_BLOB`.
pub const SQLITE_BLOB: i32 = 4;
/// `SQLITE_NULL`.
pub const SQLITE_NULL: i32 = 5;

/// `SQLITE_OPEN_READONLY`.
pub const SQLITE_OPEN_READONLY: i32 = 0x0000_0001;
/// `SQLITE_OPEN_READWRITE`.
pub const SQLITE_OPEN_READWRITE: i32 = 0x0000_0002;
/// `SQLITE_OPEN_CREATE`.
pub const SQLITE_OPEN_CREATE: i32 = 0x0000_0004;
/// `SQLITE_OPEN_URI`.
pub const SQLITE_OPEN_URI: i32 = 0x0000_0040;
/// `SQLITE_OPEN_NOMUTEX`.
pub const SQLITE_OPEN_NOMUTEX: i32 = 0x0000_8000;
/// `SQLITE_OPEN_FULLMUTEX`.
pub const SQLITE_OPEN_FULLMUTEX: i32 = 0x0001_0000;

/// `SQLITE_TRANSIENT`: copy the bound bytes before returning.
pub const SQLITE_TRANSIENT: isize = -1;

/// Module name handed to `LoadLibraryExW`; a bare name is required for the search flags to apply.
const MODULE_NAME: &str = "winsqlite3.dll";

/// Required tail of the loaded module path, compared case-insensitively.
const MODULE_SUFFIX: &str = "\\system32\\winsqlite3.dll";

/// One SQLite error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqliteError {
    /// `SQLITE_*` result code, or the Win32 code of a failed load.
    pub code: i32,
    /// `sqlite3_errmsg` text, or the load failure detail.
    pub message: String,
}

impl SqliteError {
    /// Build from a code and a message.
    pub fn new(code: i32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    /// Read `sqlite3_errmsg` for the failing connection.
    pub fn from_db(db: *mut sqlite3, code: i32) -> Self {
        let message = if db.is_null() {
            String::from("sqlite3 connection is not available")
        } else {
            match loaded_api() {
                Some(api) => c_string(unsafe { (api.errmsg)(db) }),
                // Unreachable: a non-null connection implies a loaded engine.
                None => String::from("winsqlite3.dll is not loaded"),
            }
        };
        Self { code, message }
    }

    /// True for lock contention errors that a retry may resolve.
    pub fn is_busy(&self) -> bool {
        matches!(self.code, SQLITE_BUSY | SQLITE_LOCKED)
    }
}

impl std::fmt::Display for SqliteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "sqlite error {}: {}", self.code, self.message)
    }
}

impl std::error::Error for SqliteError {}

/// Result alias for SQLite calls.
pub type SqliteResult<T> = Result<T, SqliteError>;

/// Why the engine could not be loaded.
///
/// `error` keeps the Win32 code of the failing call (`LoadLibraryExW`, `GetProcAddress`,
/// `GetModuleFileNameW`); `detail` names the exact symbol or path involved, so a caller can log
/// "which symbol is missing" without a second lookup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadError {
    /// Win32 code of the failing call.
    pub error: Win32Error,
    /// Step description, naming the module, the export or the path.
    pub detail: String,
}

impl LoadError {
    fn new(error: Win32Error, detail: impl Into<String>) -> Self {
        Self {
            error,
            detail: detail.into(),
        }
    }

    /// Render as the wrapper's error type (`code` is the Win32 code).
    pub fn to_sqlite_error(&self) -> SqliteError {
        SqliteError::new(
            self.error.code() as i32,
            format!("winsqlite3 load failed: {} ({})", self.detail, self.error),
        )
    }
}

impl std::fmt::Display for LoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({})", self.detail, self.error)
    }
}

impl std::error::Error for LoadError {}

/// Where the engine came from and which version answered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineInfo {
    /// Full path reported by `GetModuleFileNameW`; always under `System32`.
    pub module_path: String,
    /// `sqlite3_libversion()` of that module.
    pub libversion: String,
}

/// The 26 resolved exports.
pub struct Api {
    /// `sqlite3_open_v2`.
    pub open_v2: ffi::FnOpenV2,
    /// `sqlite3_close_v2`.
    pub close_v2: ffi::FnCloseV2,
    /// `sqlite3_exec`.
    pub exec: ffi::FnExec,
    /// `sqlite3_prepare_v2`.
    pub prepare_v2: ffi::FnPrepareV2,
    /// `sqlite3_bind_int64`.
    pub bind_int64: ffi::FnBindInt64,
    /// `sqlite3_bind_int`.
    pub bind_int: ffi::FnBindInt,
    /// `sqlite3_bind_double`.
    pub bind_double: ffi::FnBindDouble,
    /// `sqlite3_bind_text`.
    pub bind_text: ffi::FnBindText,
    /// `sqlite3_bind_blob`.
    pub bind_blob: ffi::FnBindBlob,
    /// `sqlite3_bind_null`.
    pub bind_null: ffi::FnBindNull,
    /// `sqlite3_step`.
    pub step: ffi::FnStep,
    /// `sqlite3_reset`.
    pub reset: ffi::FnReset,
    /// `sqlite3_column_int64`.
    pub column_int64: ffi::FnColumnInt64,
    /// `sqlite3_column_double`.
    pub column_double: ffi::FnColumnDouble,
    /// `sqlite3_column_text`.
    pub column_text: ffi::FnColumnText,
    /// `sqlite3_column_blob`.
    pub column_blob: ffi::FnColumnBlob,
    /// `sqlite3_column_bytes`.
    pub column_bytes: ffi::FnColumnBytes,
    /// `sqlite3_column_type`.
    pub column_type: ffi::FnColumnType,
    /// `sqlite3_column_count`.
    pub column_count: ffi::FnColumnCount,
    /// `sqlite3_column_name`.
    pub column_name: ffi::FnColumnName,
    /// `sqlite3_finalize`.
    pub finalize: ffi::FnFinalize,
    /// `sqlite3_errmsg`.
    pub errmsg: ffi::FnErrmsg,
    /// `sqlite3_changes`.
    pub changes: ffi::FnChanges,
    /// `sqlite3_busy_timeout`.
    pub busy_timeout: ffi::FnBusyTimeout,
    /// `sqlite3_libversion`.
    pub libversion: ffi::FnLibversion,
    /// `sqlite3_free`.
    pub free: ffi::FnFree,
}

/// The one loaded engine.
struct Engine {
    /// Module handle. Never freed: the resolved function pointers stay valid for the process.
    #[allow(dead_code)]
    module: sys::Handle,
    module_path: String,
    libversion: String,
    api: Api,
}

/// Loaded once per process; the failure is cached too, so a broken machine is diagnosed once.
static ENGINE: OnceLock<Result<Engine, LoadError>> = OnceLock::new();

/// Path and version of the loaded engine; the first call performs the load.
pub fn engine_info() -> SqliteResult<EngineInfo> {
    let engine = engine()?;
    Ok(EngineInfo {
        module_path: engine.module_path.clone(),
        libversion: engine.libversion.clone(),
    })
}

/// Full path of the loaded engine, proven to end with `\\System32\\winsqlite3.dll`.
pub fn module_path() -> SqliteResult<String> {
    Ok(engine()?.module_path.clone())
}

/// `sqlite3_libversion()` of the loaded engine.
pub fn libversion() -> SqliteResult<String> {
    Ok(engine()?.libversion.clone())
}

/// The load failure, when there was one (diagnostics for the boot line).
pub fn load_error() -> Option<LoadError> {
    // Uses the same one-shot initializer as every other entry point, so asking for the failure
    // cannot load the engine twice or report it before the first attempt happened.
    match ENGINE.get_or_init(load_engine) {
        Ok(_) => None,
        Err(error) => Some(error.clone()),
    }
}

/// The loaded engine, loading it on first use.
fn engine() -> SqliteResult<&'static Engine> {
    match ENGINE.get_or_init(load_engine) {
        Ok(engine) => Ok(engine),
        Err(error) => Err(error.to_sqlite_error()),
    }
}

/// The vtable, or the load error as this module's error type.
fn api() -> SqliteResult<&'static Api> {
    Ok(&engine()?.api)
}

/// The vtable, or `None` while nothing is loaded.
///
/// Only the accessors with an infallible signature use this; they are reachable purely through a
/// `Db`/`Stmt`, which cannot exist before a successful load. Returning a zero value keeps the crate
/// panic-free on an impossible path instead of unwrapping.
fn loaded_api() -> Option<&'static Api> {
    ENGINE.get().and_then(|loaded| match loaded {
        Ok(engine) => Some(&engine.api),
        Err(_) => None,
    })
}

/// Load the module, resolve the exports and prove the module path.
fn load_engine() -> Result<Engine, LoadError> {
    let module = load_module()?;
    let resolved = resolve_engine(module);
    if resolved.is_err() {
        // The vtable is useless without its source module; drop the reference on every error path.
        unsafe {
            sys::kernel32::FreeLibrary(module);
        }
    }
    resolved
}

/// `LoadLibraryExW` with `LOAD_LIBRARY_SEARCH_SYSTEM32` only.
fn load_module() -> Result<sys::Handle, LoadError> {
    let mut wide: Vec<u16> = MODULE_NAME.encode_utf16().collect();
    wide.push(0);
    let module = unsafe {
        sys::kernel32::LoadLibraryExW(
            wide.as_ptr(),
            sys::Handle::NULL,
            sys::LOAD_LIBRARY_SEARCH_SYSTEM32,
        )
    };
    if !module.is_valid() {
        return Err(LoadError::new(
            Win32Error::last_error(),
            format!("LoadLibraryExW({MODULE_NAME}, LOAD_LIBRARY_SEARCH_SYSTEM32)"),
        ));
    }
    Ok(module)
}

fn resolve_engine(module: sys::Handle) -> Result<Engine, LoadError> {
    let api = resolve_api(module)?;
    let module_path = module_file_name(module)?;
    if !module_path.to_ascii_lowercase().ends_with(MODULE_SUFFIX) {
        return Err(LoadError::new(
            Win32Error::from_code(sys::ERROR_MOD_NOT_FOUND),
            format!("{MODULE_NAME} resolved to {module_path}, which is not the System32 copy"),
        ));
    }
    let libversion = c_string(unsafe { (api.libversion)() });
    if libversion.is_empty() {
        return Err(LoadError::new(
            Win32Error::from_code(sys::ERROR_PROC_NOT_FOUND),
            format!("{module_path} returned an empty sqlite3_libversion()"),
        ));
    }
    Ok(Engine {
        module,
        module_path,
        libversion,
        api,
    })
}

/// Resolve exactly the 26 exports the wrapper calls, in the order of [`Api`].
fn resolve_api(module: sys::Handle) -> Result<Api, LoadError> {
    Ok(Api {
        open_v2: resolve_symbol(module, "sqlite3_open_v2")?,
        close_v2: resolve_symbol(module, "sqlite3_close_v2")?,
        exec: resolve_symbol(module, "sqlite3_exec")?,
        prepare_v2: resolve_symbol(module, "sqlite3_prepare_v2")?,
        bind_int64: resolve_symbol(module, "sqlite3_bind_int64")?,
        bind_int: resolve_symbol(module, "sqlite3_bind_int")?,
        bind_double: resolve_symbol(module, "sqlite3_bind_double")?,
        bind_text: resolve_symbol(module, "sqlite3_bind_text")?,
        bind_blob: resolve_symbol(module, "sqlite3_bind_blob")?,
        bind_null: resolve_symbol(module, "sqlite3_bind_null")?,
        step: resolve_symbol(module, "sqlite3_step")?,
        reset: resolve_symbol(module, "sqlite3_reset")?,
        column_int64: resolve_symbol(module, "sqlite3_column_int64")?,
        column_double: resolve_symbol(module, "sqlite3_column_double")?,
        column_text: resolve_symbol(module, "sqlite3_column_text")?,
        column_blob: resolve_symbol(module, "sqlite3_column_blob")?,
        column_bytes: resolve_symbol(module, "sqlite3_column_bytes")?,
        column_type: resolve_symbol(module, "sqlite3_column_type")?,
        column_count: resolve_symbol(module, "sqlite3_column_count")?,
        column_name: resolve_symbol(module, "sqlite3_column_name")?,
        finalize: resolve_symbol(module, "sqlite3_finalize")?,
        errmsg: resolve_symbol(module, "sqlite3_errmsg")?,
        changes: resolve_symbol(module, "sqlite3_changes")?,
        busy_timeout: resolve_symbol(module, "sqlite3_busy_timeout")?,
        libversion: resolve_symbol(module, "sqlite3_libversion")?,
        free: resolve_symbol(module, "sqlite3_free")?,
    })
}

/// One `GetProcAddress` lookup; a missing export names itself in the returned failure.
fn resolve_symbol<T: Copy>(module: sys::Handle, name: &'static str) -> Result<T, LoadError> {
    debug_assert_eq!(
        core::mem::size_of::<T>(),
        core::mem::size_of::<*mut c_void>(),
        "every resolved export is a function pointer"
    );
    let mut ansi: Vec<u8> = Vec::with_capacity(name.len() + 1);
    ansi.extend_from_slice(name.as_bytes());
    ansi.push(0);
    let address = unsafe { sys::kernel32::GetProcAddress(module, ansi.as_ptr()) };
    if address.is_null() {
        return Err(LoadError::new(
            Win32Error::from_code(sys::ERROR_PROC_NOT_FOUND),
            format!("{MODULE_NAME} does not export {name}"),
        ));
    }
    // The pointer was produced by `GetProcAddress` for an export of this signature.
    Ok(unsafe { core::mem::transmute_copy(&address) })
}

/// Full path of the loaded module.
fn module_file_name(module: sys::Handle) -> Result<String, LoadError> {
    // `MAX_PATH` is not enough for a long path; the wide maximum is 32767 UTF-16 units.
    let mut buffer = vec![0u16; 32_768];
    let length = unsafe {
        sys::kernel32::GetModuleFileNameW(module, buffer.as_mut_ptr(), buffer.len() as u32)
    };
    if length == 0 {
        return Err(LoadError::new(
            Win32Error::last_error(),
            format!("GetModuleFileNameW({MODULE_NAME})"),
        ));
    }
    if length as usize >= buffer.len() {
        return Err(LoadError::new(
            Win32Error::from_code(sys::ERROR_MOD_NOT_FOUND),
            format!("{MODULE_NAME} path does not fit the buffer"),
        ));
    }
    Ok(String::from_utf16_lossy(&buffer[..length as usize]))
}

/// One step result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// A row is available.
    Row,
    /// The statement finished.
    Done,
}

fn c_string(pointer: *const i8) -> String {
    if pointer.is_null() {
        return String::new();
    }
    unsafe {
        std::ffi::CStr::from_ptr(pointer)
            .to_string_lossy()
            .into_owned()
    }
}

fn c_sql(sql: &str) -> SqliteResult<CString> {
    CString::new(sql).map_err(|_| SqliteError::new(SQLITE_MISUSE, "SQL contains a NUL byte"))
}

/// An open SQLite connection.
pub struct Db {
    raw: *mut sqlite3,
}

// The connection is only used from one thread at a time (single writer); moving it to that
// thread is safe, sharing it (`&Db` from two threads) is not offered.
unsafe impl Send for Db {}

impl Db {
    /// Open (or create) a database file with read/write/create flags.
    pub fn open(path: &str) -> SqliteResult<Self> {
        Self::open_with_flags(path, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE)
    }

    /// Open with explicit `SQLITE_OPEN_*` flags.
    pub fn open_with_flags(path: &str, flags: i32) -> SqliteResult<Self> {
        let api = api()?;
        let path = c_sql(path)?;
        let mut raw: *mut sqlite3 = core::ptr::null_mut();
        let code = unsafe { (api.open_v2)(path.as_ptr(), &mut raw, flags, core::ptr::null()) };
        if code != SQLITE_OK {
            let error = SqliteError::from_db(raw, code);
            if !raw.is_null() {
                unsafe {
                    (api.close_v2)(raw);
                }
            }
            return Err(error);
        }
        if raw.is_null() {
            return Err(SqliteError::new(code, "sqlite3_open_v2 returned a null handle"));
        }
        Ok(Self { raw })
    }

    /// Open a private in-memory database.
    pub fn open_in_memory() -> SqliteResult<Self> {
        Self::open(":memory:")
    }

    /// Raw connection pointer for FFI callers.
    pub fn handle(&self) -> *mut sqlite3 {
        self.raw
    }

    /// Execute one or more statements, discarding result rows.
    pub fn exec(&self, sql: &str) -> SqliteResult<()> {
        let api = api()?;
        let sql = c_sql(sql)?;
        let code = unsafe {
            (api.exec)(
                self.raw,
                sql.as_ptr(),
                core::ptr::null(),
                core::ptr::null_mut(),
                core::ptr::null_mut(),
            )
        };
        if code != SQLITE_OK {
            return Err(self.last_error_with(code));
        }
        Ok(())
    }

    /// Compile the first statement of `sql`.
    pub fn prepare<'db>(&'db self, sql: &str) -> SqliteResult<Stmt<'db>> {
        let api = api()?;
        let sql = c_sql(sql)?;
        let mut raw: *mut sqlite3_stmt = core::ptr::null_mut();
        let code = unsafe {
            (api.prepare_v2)(self.raw, sql.as_ptr(), -1, &mut raw, core::ptr::null_mut())
        };
        if code != SQLITE_OK {
            return Err(self.last_error_with(code));
        }
        if raw.is_null() {
            return Err(SqliteError::new(
                SQLITE_MISUSE,
                "SQL did not contain a statement",
            ));
        }
        Ok(Stmt { raw, db: self })
    }

    /// First column of the first row of a query.
    pub fn query_text(&self, sql: &str) -> SqliteResult<Option<String>> {
        let mut statement = self.prepare(sql)?;
        match statement.step()? {
            Step::Row => Ok(statement.column_text(0)),
            Step::Done => Ok(None),
        }
    }

    /// Current `journal_mode`.
    pub fn journal_mode(&self) -> SqliteResult<String> {
        self.query_text("PRAGMA journal_mode")?
            .ok_or_else(|| SqliteError::new(SQLITE_ERROR, "PRAGMA journal_mode returned no row"))
    }

    /// Set `journal_mode` and return the mode the engine actually adopted.
    pub fn set_journal_mode(&self, mode: &str) -> SqliteResult<String> {
        if !mode.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(SqliteError::new(SQLITE_MISUSE, "invalid journal mode"));
        }
        self.query_text(&format!("PRAGMA journal_mode={mode}"))?
            .ok_or_else(|| SqliteError::new(SQLITE_ERROR, "PRAGMA journal_mode returned no row"))
    }

    /// Set the busy timeout in milliseconds.
    pub fn busy_timeout(&self, milliseconds: u32) -> SqliteResult<()> {
        let api = api()?;
        let code = unsafe { (api.busy_timeout)(self.raw, milliseconds as i32) };
        if code != SQLITE_OK {
            return Err(self.last_error_with(code));
        }
        Ok(())
    }

    /// Rows changed by the most recent statement.
    pub fn changes(&self) -> i64 {
        match loaded_api() {
            Some(api) => unsafe { (api.changes)(self.raw) as i64 },
            None => 0,
        }
    }

    /// Last error for this connection.
    pub fn last_error(&self) -> SqliteError {
        SqliteError::from_db(self.raw, SQLITE_ERROR)
    }

    fn last_error_with(&self, code: i32) -> SqliteError {
        SqliteError::from_db(self.raw, code)
    }

    /// `winsqlite3.dll` version string, empty when the engine could not be loaded.
    ///
    /// Kept for callers that want one line of plain text; [`engine_info`] also reports the module
    /// path and the load failure.
    pub fn libversion() -> String {
        match engine() {
            Ok(engine) => engine.libversion.clone(),
            Err(_) => String::new(),
        }
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        if self.raw.is_null() {
            return;
        }
        if let Some(api) = loaded_api() {
            unsafe {
                (api.close_v2)(self.raw);
            }
        }
        self.raw = core::ptr::null_mut();
    }
}

impl core::fmt::Debug for Db {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Db")
            .field("version", &Self::libversion())
            .finish_non_exhaustive()
    }
}

/// A prepared statement bound to its connection.
pub struct Stmt<'db> {
    raw: *mut sqlite3_stmt,
    db: &'db Db,
}

impl<'db> Stmt<'db> {
    fn check(&self, code: i32) -> SqliteResult<()> {
        if code == SQLITE_OK {
            Ok(())
        } else {
            Err(SqliteError::from_db(self.db.raw, code))
        }
    }

    /// Bind a 64-bit integer.
    pub fn bind_int64(&mut self, index: i32, value: i64) -> SqliteResult<()> {
        let api = api()?;
        let code = unsafe { (api.bind_int64)(self.raw, index, value) };
        self.check(code)
    }

    /// Bind a 32-bit integer.
    pub fn bind_int(&mut self, index: i32, value: i32) -> SqliteResult<()> {
        let api = api()?;
        let code = unsafe { (api.bind_int)(self.raw, index, value) };
        self.check(code)
    }

    /// Bind a double.
    pub fn bind_double(&mut self, index: i32, value: f64) -> SqliteResult<()> {
        let api = api()?;
        let code = unsafe { (api.bind_double)(self.raw, index, value) };
        self.check(code)
    }

    /// Bind UTF-8 text (copied immediately via `SQLITE_TRANSIENT`).
    pub fn bind_text(&mut self, index: i32, value: &str) -> SqliteResult<()> {
        let api = api()?;
        let code = unsafe {
            (api.bind_text)(
                self.raw,
                index,
                value.as_ptr() as *const i8,
                value.len() as i32,
                SQLITE_TRANSIENT,
            )
        };
        self.check(code)
    }

    /// Bind a blob (copied immediately via `SQLITE_TRANSIENT`).
    pub fn bind_blob(&mut self, index: i32, value: &[u8]) -> SqliteResult<()> {
        let api = api()?;
        let code = unsafe {
            (api.bind_blob)(
                self.raw,
                index,
                value.as_ptr() as *const c_void,
                value.len() as i32,
                SQLITE_TRANSIENT,
            )
        };
        self.check(code)
    }

    /// Bind NULL.
    pub fn bind_null(&mut self, index: i32) -> SqliteResult<()> {
        let api = api()?;
        let code = unsafe { (api.bind_null)(self.raw, index) };
        self.check(code)
    }

    /// Advance the statement.
    pub fn step(&mut self) -> SqliteResult<Step> {
        let api = api()?;
        match unsafe { (api.step)(self.raw) } {
            SQLITE_ROW => Ok(Step::Row),
            SQLITE_DONE => Ok(Step::Done),
            code => Err(SqliteError::from_db(self.db.raw, code)),
        }
    }

    /// Reset the statement for another run (keeps the bindings).
    pub fn reset(&mut self) -> SqliteResult<()> {
        let api = api()?;
        let code = unsafe { (api.reset)(self.raw) };
        self.check(code)
    }

    /// Number of result columns.
    pub fn column_count(&self) -> i32 {
        match loaded_api() {
            Some(api) => unsafe { (api.column_count)(self.raw) },
            None => 0,
        }
    }

    /// Column name.
    pub fn column_name(&self, index: i32) -> String {
        match loaded_api() {
            Some(api) => c_string(unsafe { (api.column_name)(self.raw, index) }),
            None => String::new(),
        }
    }

    /// `SQLITE_*` storage class of a column.
    pub fn column_type(&self, index: i32) -> i32 {
        match loaded_api() {
            Some(api) => unsafe { (api.column_type)(self.raw, index) },
            None => SQLITE_NULL,
        }
    }

    /// Integer column value.
    pub fn column_int64(&self, index: i32) -> i64 {
        match loaded_api() {
            Some(api) => unsafe { (api.column_int64)(self.raw, index) },
            None => 0,
        }
    }

    /// Double column value.
    pub fn column_double(&self, index: i32) -> f64 {
        match loaded_api() {
            Some(api) => unsafe { (api.column_double)(self.raw, index) },
            None => 0.0,
        }
    }

    /// Text column value; `None` for NULL.
    pub fn column_text(&self, index: i32) -> Option<String> {
        let api = match loaded_api() {
            Some(api) => api,
            None => return None,
        };
        if unsafe { (api.column_type)(self.raw, index) } == SQLITE_NULL {
            return None;
        }
        let pointer = unsafe { (api.column_text)(self.raw, index) };
        if pointer.is_null() {
            return None;
        }
        let length = unsafe { (api.column_bytes)(self.raw, index) } as usize;
        let bytes = unsafe { core::slice::from_raw_parts(pointer as *const u8, length) };
        Some(String::from_utf8_lossy(bytes).into_owned())
    }

    /// Number of bytes in a text or blob column.
    pub fn column_bytes(&self, index: i32) -> i32 {
        match loaded_api() {
            Some(api) => unsafe { (api.column_bytes)(self.raw, index) },
            None => 0,
        }
    }

    /// Blob column value; `None` for NULL.
    pub fn column_blob(&self, index: i32) -> Option<Vec<u8>> {
        let api = match loaded_api() {
            Some(api) => api,
            None => return None,
        };
        if unsafe { (api.column_type)(self.raw, index) } == SQLITE_NULL {
            return None;
        }
        let pointer = unsafe { (api.column_blob)(self.raw, index) };
        let length = unsafe { (api.column_bytes)(self.raw, index) } as usize;
        if pointer.is_null() || length == 0 {
            return Some(Vec::new());
        }
        let bytes = unsafe { core::slice::from_raw_parts(pointer as *const u8, length) };
        Some(bytes.to_vec())
    }
}

impl Drop for Stmt<'_> {
    fn drop(&mut self) {
        if self.raw.is_null() {
            return;
        }
        if let Some(api) = loaded_api() {
            unsafe {
                (api.finalize)(self.raw);
            }
        }
        self.raw = core::ptr::null_mut();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn in_memory_crud_roundtrip() {
        let db = Db::open_in_memory().expect("open");
        db.busy_timeout(2_000).expect("busy timeout");
        db.exec("CREATE TABLE probe (id INTEGER PRIMARY KEY, name TEXT NOT NULL, score REAL, raw BLOB)")
            .expect("create");

        {
            let mut insert = db
                .prepare("INSERT INTO probe (id, name, score, raw) VALUES (?1, ?2, ?3, ?4)")
                .expect("prepare insert");
            insert.bind_int64(1, 7).expect("bind id");
            insert.bind_text(2, "hello").expect("bind text");
            insert.bind_double(3, 1.5).expect("bind double");
            insert.bind_blob(4, &[1, 2, 3]).expect("bind blob");
            assert_eq!(insert.step().expect("insert"), Step::Done);
        }
        assert_eq!(db.changes(), 1);

        let mut select = db
            .prepare("SELECT id, name, score, raw FROM probe WHERE id = ?1")
            .expect("prepare select");
        select.bind_int64(1, 7).expect("bind select");
        assert_eq!(select.step().expect("step"), Step::Row);
        assert_eq!(select.column_count(), 4);
        assert_eq!(select.column_name(1), "name");
        assert_eq!(select.column_int64(0), 7);
        assert_eq!(select.column_text(1).as_deref(), Some("hello"));
        assert!((select.column_double(2) - 1.5).abs() < f64::EPSILON);
        assert_eq!(select.column_blob(3).as_deref(), Some(&[1u8, 2, 3][..]));
        assert_eq!(select.step().expect("done"), Step::Done);

        assert_eq!(
            db.query_text("SELECT name FROM probe WHERE id = 7").expect("query"),
            Some("hello".to_string())
        );
    }

    #[test]
    fn invalid_sql_reports_the_engine_message() {
        let db = Db::open_in_memory().expect("open");
        let error = db.prepare("SELECT * FROM missing_table").err().expect("error");
        assert_eq!(error.code, SQLITE_ERROR);
        assert!(
            error.message.contains("missing_table"),
            "unexpected message: {}",
            error.message
        );
    }

    #[test]
    fn unique_constraint_violation_is_reported() {
        let db = Db::open_in_memory().expect("open");
        db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)").expect("create");
        db.exec("INSERT INTO t (id) VALUES (1)").expect("first");
        let error = db.exec("INSERT INTO t (id) VALUES (1)").err().expect("error");
        assert_eq!(error.code, SQLITE_CONSTRAINT);
    }

    #[test]
    fn libversion_is_reported() {
        let version = Db::libversion();
        assert!(!version.is_empty());
        assert!(version.chars().next().expect("digit").is_ascii_digit());
    }

    #[test]
    fn engine_info_is_stable_across_calls() {
        let first = engine_info().expect("engine");
        let second = engine_info().expect("engine");
        assert_eq!(first, second, "the engine is loaded exactly once");
        assert_eq!(Some(first.libversion.clone()), libversion().ok());
        assert_eq!(Some(first.module_path.clone()), module_path().ok());
        assert!(load_error().is_none());
    }
}
