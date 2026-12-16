//! The browser main thread may not block, so SQLite's mutexes must spin there instead of waiting.

#[path = "support/workers.rs"]
mod workers;

use sqlite_wasm_rs::{
    sqlite3_mutex_alloc, sqlite3_mutex_enter, sqlite3_mutex_leave, sqlite3_vfs_find,
    SQLITE_MUTEX_STATIC_APP2,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Once};
use std::time::Duration;
use wasm_bindgen::prelude::wasm_bindgen;
use wasm_bindgen_futures::JsFuture;
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};

wasm_bindgen_test_configure!(run_in_browser);

#[wasm_bindgen(
    inline_js = "export function delay(ms) { return new Promise((resolve) => setTimeout(resolve, ms)); }"
)]
extern "C" {
    fn delay(ms: u32) -> js_sys::Promise;
}

fn init() {
    static INIT: Once = Once::new();
    // SAFETY: tests start workers only after this returns.
    INIT.call_once(|| unsafe { sqlite_wasm_mutex::install() }.unwrap());
}

#[wasm_bindgen_test]
fn main_thread_sleeps_by_spinning() {
    init();
    // SAFETY: `init` registered threadsafe-memvfs, which stays registered.
    let vfs = unsafe { sqlite3_vfs_find(c"threadsafe-memvfs".as_ptr()) };
    let before = js_sys::Date::now();
    // SAFETY: `vfs` is live. Blocking here would throw, so the call returning proves the spin.
    let slept = unsafe { (*vfs).xSleep.unwrap()(vfs, 20_000) };
    assert_eq!(slept, 20_000);
    assert!(js_sys::Date::now() - before >= 20.0);
}

#[wasm_bindgen_test]
async fn main_thread_spins_for_a_mutex_held_by_a_worker() {
    #[derive(Default)]
    struct Flags {
        held: AtomicBool,
        released: AtomicBool,
    }

    init();
    let flags = Arc::new(Flags::default());
    let holder = {
        let flags = flags.clone();
        move || {
            // SAFETY: static mutexes are allocated by SQLite for the whole process lifetime.
            let mutex = unsafe { sqlite3_mutex_alloc(SQLITE_MUTEX_STATIC_APP2) };
            // SAFETY: `mutex` is valid, entered here and left below on this worker.
            unsafe { sqlite3_mutex_enter(mutex) };
            flags.held.store(true, Ordering::Release);
            std::thread::sleep(Duration::from_millis(100));
            flags.released.store(true, Ordering::Release);
            // SAFETY: entered above on this worker.
            unsafe { sqlite3_mutex_leave(mutex) };
        }
    };
    let done = workers::spawn(vec![workers::task(holder)]);
    while !flags.held.load(Ordering::Acquire) {
        JsFuture::from(delay(1)).await.unwrap();
    }
    // SAFETY: static mutexes are allocated by SQLite for the whole process lifetime.
    let mutex = unsafe { sqlite3_mutex_alloc(SQLITE_MUTEX_STATIC_APP2) };
    // SAFETY: `mutex` is valid, entered here and left below on the main thread.
    unsafe { sqlite3_mutex_enter(mutex) };
    assert!(
        flags.released.load(Ordering::Acquire),
        "entered while the worker held the mutex"
    );
    // SAFETY: entered above on this thread.
    unsafe { sqlite3_mutex_leave(mutex) };
    done.await.unwrap();
}
