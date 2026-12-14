//! P1 micro-probe: `winsqlite3.dll` must support WAL plus prepared statements.
//!
//! Real experiment (no shim): a temporary on-disk database, `journal_mode=WAL`,
//! `synchronous=NORMAL`, a table, a prepared insert, a prepared select, then a reopen to prove the
//! WAL mode persisted in the database header.

use win_ffi::sqlite::{Db, Step};

#[test]
fn p1_winsqlite3_wal_prepared_roundtrip() {
    let directory = std::env::temp_dir().join(format!("win-ffi-p1-{}", std::process::id()));
    std::fs::create_dir_all(&directory).expect("temp directory");
    let path = directory.join("probe.db");
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(directory.join("probe.db-wal"));
    let _ = std::fs::remove_file(directory.join("probe.db-shm"));
    let path_text = path.to_str().expect("utf-8 path");

    let version = Db::libversion();
    println!("P1 winsqlite3 libversion = {version}");
    assert!(!version.is_empty());

    let db = Db::open(path_text).expect("open database");
    db.busy_timeout(5_000).expect("busy timeout");

    // The literal probe sequence: WAL first, then synchronous=NORMAL.
    let switched = db.set_journal_mode("wal").expect("set WAL");
    assert_eq!(switched, "wal", "journal_mode=WAL was not adopted");
    db.exec("PRAGMA journal_mode=WAL;").expect("pragma WAL");
    db.exec("PRAGMA synchronous=NORMAL;").expect("pragma synchronous");

    db.exec("CREATE TABLE probe (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
        .expect("create table");

    {
        let mut insert = db
            .prepare("INSERT INTO probe (id, payload) VALUES (?1, ?2)")
            .expect("prepare insert");
        insert.bind_int64(1, 1).expect("bind id");
        insert.bind_text(2, "wal-ok").expect("bind payload");
        assert_eq!(insert.step().expect("step insert"), Step::Done);
    }
    assert_eq!(db.changes(), 1);

    let readback = {
        let mut select = db
            .prepare("SELECT payload FROM probe WHERE id = ?1")
            .expect("prepare select");
        select.bind_int64(1, 1).expect("bind select id");
        assert_eq!(select.step().expect("step select"), Step::Row);
        let value = select.column_text(0).expect("payload text");
        assert_eq!(select.step().expect("step end"), Step::Done);
        value
    };
    assert_eq!(readback, "wal-ok");

    let mode = db.journal_mode().expect("read journal mode");
    assert_eq!(mode, "wal");
    let synchronous = db
        .query_text("PRAGMA synchronous")
        .expect("read synchronous")
        .expect("synchronous value");
    assert_eq!(synchronous, "1", "synchronous=NORMAL is 1");
    drop(db);

    // Reopen: WAL is persistent in the database header, not a per-connection setting.
    let reopened = Db::open(path_text).expect("reopen database");
    assert_eq!(reopened.journal_mode().expect("journal mode after reopen"), "wal");
    let count = reopened
        .query_text("SELECT payload FROM probe WHERE id = 1")
        .expect("read after reopen");
    assert_eq!(count.as_deref(), Some("wal-ok"));
    drop(reopened);

    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(directory.join("probe.db-wal"));
    let _ = std::fs::remove_file(directory.join("probe.db-shm"));
    let _ = std::fs::remove_dir(&directory);
    println!("P1: journal_mode=wal, synchronous=NORMAL, prepared insert/select OK, libversion={version}");
}