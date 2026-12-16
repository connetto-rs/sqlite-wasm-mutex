//! Dedicated workers sharing this module and its memory, driving SQLite concurrently.

#[path = "support/scenarios.rs"]
mod scenarios;
#[path = "support/workers.rs"]
mod workers;

use scenarios::{init, Connection};
use sqlite_wasm_mutex::memvfs::{DbTransfer, MemVfsError, MemVfsUtil, VfsFilesManager};
use sqlite_wasm_rs::{
    sqlite3_close, sqlite3_mutex_alloc, sqlite3_mutex_enter, sqlite3_mutex_leave,
    sqlite3_mutex_try, sqlite3_open_v2, sqlite3_threadsafe, sqlite3_vfs_find, SQLITE_BUSY,
    SQLITE_CANTOPEN, SQLITE_MUTEX_STATIC_APP1, SQLITE_OK, SQLITE_OPEN_READWRITE,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};

wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn spin_until(flag: &AtomicBool) {
    while !flag.load(Ordering::Acquire) {
        std::hint::spin_loop();
    }
}

#[wasm_bindgen_test]
fn sqlite_is_threadsafe() {
    // SAFETY: querying the compile-time threading mode has no precondition.
    assert_eq!(unsafe { sqlite3_threadsafe() }, 1);
}

/// Also fails under SQLite's no-op mutex, which lets the try succeed.
#[wasm_bindgen_test]
async fn mutex_excludes_other_workers_and_recurses() {
    #[derive(Default)]
    struct Flags {
        held: AtomicBool,
        probed: AtomicBool,
        released: AtomicBool,
    }

    init();
    let flags = Arc::new(Flags::default());
    let holder = {
        let flags = flags.clone();
        move || {
            // SAFETY: static mutexes are allocated by SQLite for the whole process lifetime.
            let mutex = unsafe { sqlite3_mutex_alloc(SQLITE_MUTEX_STATIC_APP1) };
            // SAFETY: `mutex` is a valid static mutex, entered twice and left twice on this worker.
            unsafe {
                sqlite3_mutex_enter(mutex);
                sqlite3_mutex_enter(mutex);
            }
            flags.held.store(true, Ordering::Release);
            spin_until(&flags.probed);
            // SAFETY: this worker entered the mutex twice above.
            unsafe { sqlite3_mutex_leave(mutex) };
            // One level is still held, so the prober must keep waiting through this pause.
            std::thread::sleep(Duration::from_millis(50));
            flags.released.store(true, Ordering::Release);
            // SAFETY: this worker still holds the second level.
            unsafe { sqlite3_mutex_leave(mutex) };
        }
    };
    let prober = {
        let flags = flags.clone();
        move || {
            // SAFETY: static mutexes are allocated by SQLite for the whole process lifetime.
            let mutex = unsafe { sqlite3_mutex_alloc(SQLITE_MUTEX_STATIC_APP1) };
            spin_until(&flags.held);
            // SAFETY: `mutex` is valid, and a failed try leaves nothing to release.
            assert_eq!(unsafe { sqlite3_mutex_try(mutex) }, SQLITE_BUSY);
            flags.probed.store(true, Ordering::Release);
            // SAFETY: `mutex` is valid, entered once here and left once below on this worker.
            unsafe { sqlite3_mutex_enter(mutex) };
            assert!(
                flags.released.load(Ordering::Acquire),
                "entered while another worker held the mutex"
            );
            // SAFETY: entered above on this worker.
            unsafe { sqlite3_mutex_leave(mutex) };
            // SAFETY: the mutex is free again, so a try succeeds and is balanced by a leave.
            assert_eq!(unsafe { sqlite3_mutex_try(mutex) }, SQLITE_OK);
            // SAFETY: entered by the successful try above.
            unsafe { sqlite3_mutex_leave(mutex) };
        }
    };
    workers::spawn(vec![workers::task(holder), workers::task(prober)])
        .await
        .unwrap();
}

#[wasm_bindgen_test]
async fn concurrent_increments_lose_no_update() {
    init();
    scenarios::concurrent_increments(|| Connection::open("workers-increments.db"), 8, 100).await;
}

#[wasm_bindgen_test]
async fn readers_see_only_committed_states() {
    init();
    scenarios::readers_see_only_committed_states(
        || Connection::open("workers-snapshots.db"),
        4,
        4,
        100,
    )
    .await;
}

#[wasm_bindgen_test]
async fn workers_share_one_serialized_connection() {
    const WORKERS: usize = 4;
    const UPDATES: usize = 100;

    init();
    // `:memory:` keeps the database off the VFS's files, so only SQLite's own mutexes are exercised.
    let shared = Arc::new(Connection::open(":memory:"));
    scenarios::create_counter(&shared);
    let workers_shared = shared.clone();
    scenarios::run_together(WORKERS, move |_, start| {
        start.wait();
        for _ in 0..UPDATES {
            // One statement runs atomically under the connection mutex.
            workers_shared.exec("UPDATE counter SET n = n + 1");
        }
    })
    .await;
    scenarios::assert_counter(&shared, WORKERS * UPDATES);
}

#[wasm_bindgen_test]
fn open_reader_blocks_a_writer_until_it_commits() {
    init();
    scenarios::open_reader_blocks_a_writer(|| Connection::open("locks.db"));
}

#[wasm_bindgen_test]
async fn a_file_exported_on_one_worker_imports_for_another() {
    init();
    let source = Connection::open("transfer-source.db");
    source.exec("CREATE TABLE t(v INTEGER); INSERT INTO t VALUES (7);");
    workers::spawn(vec![workers::task(|| {
        // SAFETY: `init` registered threadsafe-memvfs, and no thread registers a VFS now.
        let util = unsafe { MemVfsUtil::get() }.unwrap();
        let bytes = util.export_db("transfer-source.db").unwrap();
        util.import_db("transfer-copy.db", &bytes).unwrap();
    })])
    .await
    .unwrap();

    // SAFETY: as on the worker.
    let util = unsafe { MemVfsUtil::get() }.unwrap();
    assert!(util.contains("transfer-copy.db").unwrap());
    assert!(util
        .names()
        .unwrap()
        .iter()
        .any(|name| name == "transfer-copy.db"));
    assert!(!util.is_empty().unwrap());
    let copy = Connection::open("transfer-copy.db");
    assert_eq!(copy.query_row("SELECT v FROM t"), [7]);
    drop(copy);
    assert!(util.remove("transfer-copy.db").unwrap());
    assert!(!util.remove("transfer-copy.db").unwrap());
}

#[wasm_bindgen_test]
fn transfers_refuse_bad_names_and_bytes() {
    init();
    // SAFETY: `init` registered threadsafe-memvfs, and no thread registers a VFS now.
    let util = unsafe { MemVfsUtil::get() }.unwrap();
    assert!(matches!(
        util.export_db("transfer-missing.db"),
        Err(MemVfsError::NotFound(_))
    ));
    let existing = Connection::open("transfer-existing.db");
    existing.exec("CREATE TABLE t(v INTEGER);");
    let bytes = util.export_db("transfer-existing.db").unwrap();
    assert!(matches!(
        util.import_db("", &bytes),
        Err(MemVfsError::InvalidFilename)
    ));
    assert!(matches!(
        util.import_db("transfer-existing.db", &bytes),
        Err(MemVfsError::AlreadyExists(_))
    ));
    assert!(matches!(
        util.import_db("transfer-garbage.db", &[1; 4096]),
        Err(MemVfsError::Transfer(_))
    ));
    assert!(!util.contains("transfer-garbage.db").unwrap());
}

#[wasm_bindgen_test]
fn opening_a_missing_file_without_create_fails() {
    init();
    let mut db = std::ptr::null_mut();
    // SAFETY: both strings are NUL-terminated, and `db` is a valid out pointer.
    let rc = unsafe {
        sqlite3_open_v2(
            c"never-created.db".as_ptr(),
            &mut db,
            SQLITE_OPEN_READWRITE,
            c"threadsafe-memvfs".as_ptr(),
        )
    };
    // SAFETY: SQLite returns a handle to close even when the open fails.
    unsafe { sqlite3_close(db) };
    assert_eq!(rc, SQLITE_CANTOPEN);
}

#[wasm_bindgen_test]
fn sql_time_reads_the_javascript_clock() {
    init();
    let connection = Connection::open("clock.db");
    let before = js_sys::Date::now();
    let [in_window] = connection.query_row(&format!(
        "SELECT unixepoch('subsec') * 1000 BETWEEN {before} AND {}",
        before + 60_000.0
    ));
    assert_eq!(in_window, 1);
}

#[wasm_bindgen_test]
fn randomness_fills_requests_beyond_one_web_crypto_call() {
    const BYTES: usize = 70_000;

    init();
    // SAFETY: `init` registered threadsafe-memvfs, which stays registered.
    let vfs = unsafe { sqlite3_vfs_find(c"threadsafe-memvfs".as_ptr()) };
    let mut bytes = vec![0_u8; BYTES];
    let requested = i32::try_from(BYTES).unwrap();
    // SAFETY: `vfs` is live, and `bytes` holds `requested` writable bytes.
    let written = unsafe { (*vfs).xRandomness.unwrap()(vfs, requested, bytes.as_mut_ptr().cast()) };
    assert_eq!(written, requested);
    // Web Crypto serves at most 65,536 bytes a call, so both calls must have filled their part.
    assert!(bytes[..65_536].iter().any(|&byte| byte != 0));
    assert!(bytes[65_536..].iter().any(|&byte| byte != 0));
}

#[wasm_bindgen_test]
fn a_worker_sleeps_at_least_the_requested_time() {
    init();
    // SAFETY: `init` registered threadsafe-memvfs, which stays registered.
    let vfs = unsafe { sqlite3_vfs_find(c"threadsafe-memvfs".as_ptr()) };
    let before = js_sys::Date::now();
    // SAFETY: `vfs` is live.
    let slept = unsafe { (*vfs).xSleep.unwrap()(vfs, 20_000) };
    assert_eq!(slept, 20_000);
    // `Date.now()` truncates to whole milliseconds, so the reading may fall short by one.
    assert!(js_sys::Date::now() - before >= 19.0);
}

#[cfg(feature = "sqlite3mc")]
#[wasm_bindgen_test]
async fn encrypted_increments_lose_no_update() {
    init();
    // SAFETY: no connection uses SQLite3MC's VFS list while the wrapper is created.
    let rc = unsafe { sqlite_wasm_rs::sqlite3mc_vfs_create(c"threadsafe-memvfs".as_ptr(), 0) };
    assert_eq!(rc, SQLITE_OK);
    scenarios::concurrent_increments(
        || {
            // The URI routes through SQLite3MC's cipher wrapper, which holds the key.
            let connection =
                Connection::open("file:workers-encrypted.db?vfs=multipleciphers-threadsafe-memvfs");
            connection.exec("PRAGMA key = 'threadsafe passphrase';");
            connection
        },
        8,
        100,
    )
    .await;

    // Without the key the file is unreadable, so the workers wrote through the cipher.
    let plain = Connection::open("workers-encrypted.db");
    assert_eq!(
        plain.try_query_row::<1>("SELECT n FROM counter"),
        Err(sqlite_wasm_rs::SQLITE_NOTADB)
    );
}
