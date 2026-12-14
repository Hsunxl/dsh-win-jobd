//! Minimal safe wrapper over `winsqlite3.dll`.
//!
//! One connection (`Db`) owns prepared statements (`Stmt`); both are RAII and both release exactly
//! once (`sqlite3_close_v2` / `sqlite3_finalize`). `Db` can be moved to a writer thread, but is not
//! `Sync`: all access stays on one thread at a time, matching the registry's single-writer design.

use core::ffi::c_void;
use std::ffi::CString;

use crate::sys::{self, sqlite3, sqlite3_stmt};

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

/// One SQLite error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqliteError {
    /// `SQLITE_*` result code.
    pub code: i32,
    /// `sqlite3_errmsg` text.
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
            c_string(unsafe { sys::winsqlite3::sqlite3_errmsg(db) })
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
        let path = c_sql(path)?;
        let mut raw: *mut sqlite3 = core::ptr::null_mut();
        let code = unsafe {
            sys::winsqlite3::sqlite3_open_v2(path.as_ptr(), &mut raw, flags, core::ptr::null())
        };
        if code != SQLITE_OK {
            let error = SqliteError::from_db(raw, code);
            if !raw.is_null() {
                unsafe {
                    sys::winsqlite3::sqlite3_close_v2(raw);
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
        let sql = c_sql(sql)?;
        let code = unsafe {
            sys::winsqlite3::sqlite3_exec(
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
        let sql = c_sql(sql)?;
        let mut raw: *mut sqlite3_stmt = core::ptr::null_mut();
        let code = unsafe {
            sys::winsqlite3::sqlite3_prepare_v2(
                self.raw,
                sql.as_ptr(),
                -1,
                &mut raw,
                core::ptr::null_mut(),
            )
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
        let code = unsafe {
            sys::winsqlite3::sqlite3_busy_timeout(self.raw, milliseconds as i32)
        };
        if code != SQLITE_OK {
            return Err(self.last_error_with(code));
        }
        Ok(())
    }

    /// Rows changed by the most recent statement.
    pub fn changes(&self) -> i64 {
        unsafe { sys::winsqlite3::sqlite3_changes(self.raw) as i64 }
    }

    /// Last error for this connection.
    pub fn last_error(&self) -> SqliteError {
        SqliteError::from_db(self.raw, SQLITE_ERROR)
    }

    fn last_error_with(&self, code: i32) -> SqliteError {
        SqliteError::from_db(self.raw, code)
    }

    /// `winsqlite3.dll` version string.
    pub fn libversion() -> String {
        c_string(unsafe { sys::winsqlite3::sqlite3_libversion() })
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        if !self.raw.is_null() {
            unsafe {
                sys::winsqlite3::sqlite3_close_v2(self.raw);
            }
            self.raw = core::ptr::null_mut();
        }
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
        let code = unsafe { sys::winsqlite3::sqlite3_bind_int64(self.raw, index, value) };
        self.check(code)
    }

    /// Bind a 32-bit integer.
    pub fn bind_int(&mut self, index: i32, value: i32) -> SqliteResult<()> {
        let code = unsafe { sys::winsqlite3::sqlite3_bind_int(self.raw, index, value) };
        self.check(code)
    }

    /// Bind a double.
    pub fn bind_double(&mut self, index: i32, value: f64) -> SqliteResult<()> {
        let code = unsafe { sys::winsqlite3::sqlite3_bind_double(self.raw, index, value) };
        self.check(code)
    }

    /// Bind UTF-8 text (copied immediately via `SQLITE_TRANSIENT`).
    pub fn bind_text(&mut self, index: i32, value: &str) -> SqliteResult<()> {
        let code = unsafe {
            sys::winsqlite3::sqlite3_bind_text(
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
        let code = unsafe {
            sys::winsqlite3::sqlite3_bind_blob(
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
        let code = unsafe { sys::winsqlite3::sqlite3_bind_null(self.raw, index) };
        self.check(code)
    }

    /// Advance the statement.
    pub fn step(&mut self) -> SqliteResult<Step> {
        match unsafe { sys::winsqlite3::sqlite3_step(self.raw) } {
            SQLITE_ROW => Ok(Step::Row),
            SQLITE_DONE => Ok(Step::Done),
            code => Err(SqliteError::from_db(self.db.raw, code)),
        }
    }

    /// Reset the statement for another run (keeps the bindings).
    pub fn reset(&mut self) -> SqliteResult<()> {
        let code = unsafe {
            sys::winsqlite3::sqlite3_reset(self.raw)
        };
        self.check(code)
    }

    /// Number of result columns.
    pub fn column_count(&self) -> i32 {
        unsafe { sys::winsqlite3::sqlite3_column_count(self.raw) }
    }

    /// Column name.
    pub fn column_name(&self, index: i32) -> String {
        c_string(unsafe { sys::winsqlite3::sqlite3_column_name(self.raw, index) })
    }

    /// `SQLITE_*` storage class of a column.
    pub fn column_type(&self, index: i32) -> i32 {
        unsafe { sys::winsqlite3::sqlite3_column_type(self.raw, index) }
    }

    /// Integer column value.
    pub fn column_int64(&self, index: i32) -> i64 {
        unsafe { sys::winsqlite3::sqlite3_column_int64(self.raw, index) }
    }

    /// Double column value.
    pub fn column_double(&self, index: i32) -> f64 {
        unsafe { sys::winsqlite3::sqlite3_column_double(self.raw, index) }
    }

    /// Text column value; `None` for NULL.
    pub fn column_text(&self, index: i32) -> Option<String> {
        if self.column_type(index) == SQLITE_NULL {
            return None;
        }
        let pointer = unsafe { sys::winsqlite3::sqlite3_column_text(self.raw, index) };
        if pointer.is_null() {
            return None;
        }
        let length = unsafe { sys::winsqlite3::sqlite3_column_bytes(self.raw, index) } as usize;
        let bytes = unsafe { core::slice::from_raw_parts(pointer as *const u8, length) };
        Some(String::from_utf8_lossy(bytes).into_owned())
    }

    /// Number of bytes in a text or blob column.
    pub fn column_bytes(&self, index: i32) -> i32 {
        unsafe { sys::winsqlite3::sqlite3_column_bytes(self.raw, index) }
    }

    /// Blob column value; `None` for NULL.
    pub fn column_blob(&self, index: i32) -> Option<Vec<u8>> {
        if self.column_type(index) == SQLITE_NULL {
            return None;
        }
        let pointer = unsafe { sys::winsqlite3::sqlite3_column_blob(self.raw, index) };
        let length = unsafe { sys::winsqlite3::sqlite3_column_bytes(self.raw, index) } as usize;
        if pointer.is_null() || length == 0 {
            return Some(Vec::new());
        }
        let bytes = unsafe { core::slice::from_raw_parts(pointer as *const u8, length) };
        Some(bytes.to_vec())
    }
}

impl Drop for Stmt<'_> {
    fn drop(&mut self) {
        if !self.raw.is_null() {
            unsafe {
                sys::winsqlite3::sqlite3_finalize(self.raw);
            }
            self.raw = core::ptr::null_mut();
        }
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
}