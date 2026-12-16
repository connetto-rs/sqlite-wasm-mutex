# sqlite-wasm-mutex

[![CI](https://github.com/connetto-rs/sqlite-wasm-mutex/actions/workflows/ci.yml/badge.svg)](https://github.com/connetto-rs/sqlite-wasm-mutex/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/connetto-rs/sqlite-wasm-mutex/graph/badge.svg)](https://codecov.io/gh/connetto-rs/sqlite-wasm-mutex)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/connetto-rs/sqlite-wasm-mutex/blob/main/LICENSE)
[![crates.io](https://img.shields.io/crates/v/sqlite-wasm-mutex.svg)](https://crates.io/crates/sqlite-wasm-mutex)
[![docs.rs](https://docs.rs/sqlite-wasm-mutex/badge.svg)](https://docs.rs/sqlite-wasm-mutex)

A recursive SQLite mutex on Wasm atomics, for workers that share one `wasm32-unknown-unknown` module and its memory. Contended mutexes spin, then sleep on threads that may block. The browser main thread never blocks, so it only spins.

The crate declares the SQLite functions it calls and links against whichever SQLite the application builds with `SQLITE_THREADSAFE=1`, such as [`sqlite-wasm-rs`](https://crates.io/crates/sqlite-wasm-rs) built with `SQLITE_WASM_RS_FLAGS="-USQLITE_THREADSAFE -DSQLITE_THREADSAFE=1"`. Call `install()` on one thread before any other SQLite call, because the first call that initializes SQLite, such as `sqlite3_open_v2`, fixes the mutex SQLite uses.

```rust
use sqlite_wasm_rs as _;

// SAFETY: no other worker uses SQLite yet.
unsafe { sqlite_wasm_mutex::install() }.unwrap();
```

`install()` also registers `threadsafe-memvfs`, an in-memory VFS that workers can share. It is never the default, so connections name it through the `zVfs` argument of `sqlite3_open_v2` or a `vfs=threadsafe-memvfs` URI parameter. `memvfs::MemVfsUtil` lists, removes, imports and exports its files.

Workers need a nightly shared-memory build:

```sh
CFLAGS_wasm32_unknown_unknown="-matomics -mbulk-memory" \
RUSTFLAGS="-Ctarget-feature=+atomics -Clink-args=--shared-memory -Clink-args=--import-memory \
  -Clink-args=--max-memory=1073741824 -Clink-args=--export=__wasm_init_tls -Clink-args=--export=__tls_size \
  -Clink-args=--export=__tls_align -Clink-args=--export=__tls_base -Clink-args=--export=__heap_base" \
cargo +nightly build --target wasm32-unknown-unknown -Z build-std=panic_abort,std
```

A worker terminated inside a SQLite call leaves its mutexes locked.
