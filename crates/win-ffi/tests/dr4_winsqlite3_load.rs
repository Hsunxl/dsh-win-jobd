//! DR4: `winsqlite3.dll` must be loaded from `System32`, at first use, by name.
//!
//! Three properties are asserted here, all of them observable from a normal process:
//!
//! 1. the module that answered reports a path ending in `System32\winsqlite3.dll`,
//! 2. `sqlite3_libversion()` is non-empty (the resolved vtable really points at the engine),
//! 3. the crate carries no import-linked `winsqlite3` block, because a static import resolves the
//!    module during process start, before the `System32` rule can be checked.

use std::path::Path;

use win_ffi::sqlite::{self, Db, Step};

/// Tail of the loaded module path, compared case-insensitively.
const SYSTEM32_SUFFIX: &str = "\\system32\\winsqlite3.dll";

#[test]
fn the_loaded_module_is_the_system32_copy() {
    let info = sqlite::engine_info().expect("winsqlite3 must load");
    println!("DR4 winsqlite3 module = {}", info.module_path);
    assert!(
        info.module_path.to_ascii_lowercase().ends_with(SYSTEM32_SUFFIX),
        "engine did not come from System32: {}",
        info.module_path
    );

    // The reported path must be a real file whose parent directory is `System32`.
    let path = Path::new(&info.module_path);
    assert!(path.is_file(), "reported module path is not a file");
    let parent = path
        .parent()
        .and_then(|directory| directory.file_name())
        .and_then(|name| name.to_str())
        .expect("module parent directory");
    assert_eq!(parent.to_ascii_lowercase(), "system32");
    assert!(sqlite::load_error().is_none(), "unexpected load failure");
}

#[test]
fn the_reported_version_is_non_empty_and_stable() {
    let info = sqlite::engine_info().expect("winsqlite3 must load");
    println!("DR4 winsqlite3 libversion = {}", info.libversion);
    assert!(!info.libversion.is_empty(), "sqlite3_libversion() was empty");
    assert!(
        info.libversion.chars().next().expect("digit").is_ascii_digit(),
        "unexpected libversion: {}",
        info.libversion
    );
    assert_eq!(sqlite::libversion().expect("version"), info.libversion);
    assert_eq!(sqlite::module_path().expect("path"), info.module_path);
    assert_eq!(Db::libversion(), info.libversion, "Db::libversion is the same accessor");
    // Loaded once: a second read cannot produce a different module.
    assert_eq!(sqlite::engine_info().expect("engine"), info);
}

#[test]
fn the_resolved_vtable_is_usable() {
    // A load that resolved the pointers but pointed at the wrong ABI would fail here.
    let db = Db::open_in_memory().expect("open in memory");
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, payload TEXT)")
        .expect("create");
    {
        let mut insert = db
            .prepare("INSERT INTO t (id, payload) VALUES (?1, ?2)")
            .expect("prepare");
        insert.bind_int64(1, 1).expect("bind id");
        insert.bind_text(2, "dr4").expect("bind text");
        assert_eq!(insert.step().expect("insert"), Step::Done);
    }
    assert_eq!(db.changes(), 1);
    assert_eq!(
        db.query_text("SELECT payload FROM t WHERE id = 1").expect("query"),
        Some("dr4".to_string())
    );
}

#[test]
fn the_crate_has_no_import_linked_sqlite_block() {
    // Source-level guarantee: the wrapper resolves its own exports, with the System32 flag.
    let sys = include_str!("../src/sys.rs");
    let sqlite = include_str!("../src/sqlite.rs");
    let (_, abi_module) = sys
        .split_once("pub mod winsqlite3")
        .expect("the winsqlite3 ABI module must exist");
    assert!(
        !abi_module.contains("link("),
        "the winsqlite3 ABI module must not import-link anything"
    );
    assert!(
        sqlite.contains("LOAD_LIBRARY_SEARCH_SYSTEM32"),
        "the loader must pass the System32 search flag"
    );
    assert!(
        sqlite.contains("GetModuleFileNameW"),
        "the loader must prove where the module came from"
    );
    assert!(
        sqlite.contains("GetProcAddress"),
        "the exports must be resolved by name"
    );
}
