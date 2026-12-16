//! `threadsafe-memvfs`, an in-memory VFS that workers sharing the module's memory may use together.
//!
//! [`crate::install`] registers it, never as the default VFS, so a connection names it with
//! `sqlite3_open_v2`'s `zVfs` or a `vfs=threadsafe-memvfs` URI parameter. Files are volatile and
//! carry real lock levels, so several connections may share one database.

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::cell::UnsafeCell;
use core::convert::Infallible;
use core::ffi::{c_int, CStr};
use core::sync::atomic::{AtomicPtr, Ordering};
use core::time::Duration;
use rsqlite_vfs::ffi::{sqlite3_vfs, sqlite3_vfs_find};
use rsqlite_vfs::transfer::{ExportSource, ImportTarget, TransferError};
use rsqlite_vfs::{
    AccessMode, FileKind, LockLevel, MemChunksFile, OpenAccess, OpenOptions, OpenRequest,
    OpenedFile, OsCallback, RegisterVfsError, SQLiteIoMethods, SQLiteVfs, SyncOptions, VfsAppData,
    VfsError, VfsErrorCode, VfsFile, VfsResult, VfsStore,
};
use wasm_bindgen::prelude::wasm_bindgen;
use wasm_bindgen::JsValue;

pub use rsqlite_vfs::transfer::DbTransfer;
pub use rsqlite_vfs::VfsFilesManager;

use crate::{thread, Mutex};

const VFS_NAME: &CStr = c"threadsafe-memvfs";
const MAX_PATH_SIZE: i32 = 1024;
// SQLite may append '-' followed by up to 11 characters (e.g. super-journals).
const MAX_DB_FILENAME_SIZE: usize = 1024 - 12;

/// The registration [`register`] made, so a same-name VFS is never cast to [`MemAppData`].
static MEM_VFS: AtomicPtr<sqlite3_vfs> = AtomicPtr::new(core::ptr::null_mut());

/// The last error of the calling thread, which SQLite reads back on the thread that failed.
#[cfg_attr(target_feature = "atomics", thread_local)]
static LAST_ERROR: Locked<Option<VfsError>> = Locked::new(None);

type Result<T, E = MemVfsError> = core::result::Result<T, E>;

fn validate_db_filename(name: &str) -> Result<()> {
    if name.is_empty() || name.as_bytes().contains(&0) || name.len() > MAX_DB_FILENAME_SIZE {
        return Err(MemVfsError::InvalidFilename);
    }
    Ok(())
}

/// A value reachable only while the crate's mutex is held.
struct Locked<T> {
    mutex: Mutex,
    value: UnsafeCell<T>,
}

// SAFETY: `value` is only reachable inside `with`, which holds `mutex`, so sharing or moving a
// `Locked<T>` hands the value between threads, which `T: Send` permits.
unsafe impl<T: Send> Send for Locked<T> {}
// SAFETY: as for `Send`, `mutex` serializes every access to `value`.
unsafe impl<T: Send> Sync for Locked<T> {}

impl<T> Locked<T> {
    const fn new(value: T) -> Self {
        Self {
            mutex: Mutex::new(),
            value: UnsafeCell::new(value),
        }
    }

    /// Runs `f` on the value with the mutex held.
    ///
    /// # Panics
    ///
    /// When this thread already holds the mutex, since the recursive mutex would hand out a second
    /// `&mut` to the value.
    fn with<R>(&self, f: impl FnOnce(&mut T) -> R) -> R {
        assert!(!self.mutex.held(), "memvfs lock re-entered");
        self.mutex.enter();
        // SAFETY: the mutex is held and was not held before, so this is the only reference.
        let result = f(unsafe { &mut *self.value.get() });
        self.mutex.leave();
        result
    }
}

type FileRef = Arc<Locked<MemFile>>;
type FileMap = BTreeMap<String, FileRef>;

/// File bytes and the lock levels of every connection to it.
struct MemFile {
    data: MemChunksFile,
    locks: LockTable,
}

impl MemFile {
    fn shared(data: MemChunksFile) -> FileRef {
        Arc::new(Locked::new(MemFile {
            data,
            locks: LockTable::default(),
        }))
    }
}

/// Lock levels across all connections to one file, following SQLite's unix VFS.
#[derive(Default)]
struct LockTable {
    /// Connections holding `Shared` or stronger.
    readers: usize,
    /// Whether a connection holds `Reserved` or stronger.
    writer: bool,
    /// Whether a connection holds `Pending` or `Exclusive`, which turns new readers away.
    pending: bool,
}

impl LockTable {
    fn busy() -> VfsError {
        VfsError::new(VfsErrorCode::Busy, "database is locked".into())
    }

    fn lock(&mut self, held: &mut LockLevel, level: LockLevel) -> VfsResult<()> {
        if level <= *held {
            return Ok(());
        }
        if *held == LockLevel::None {
            if level != LockLevel::Shared {
                // SQLite always takes a shared lock before any stronger one.
                return Err(VfsError::new(
                    VfsErrorCode::IoLock,
                    "lock upgrade without a shared lock".into(),
                ));
            }
            if self.pending {
                return Err(Self::busy());
            }
            self.readers += 1;
            *held = LockLevel::Shared;
            return Ok(());
        }
        if *held == LockLevel::Shared {
            if self.writer {
                return Err(Self::busy());
            }
            self.writer = true;
            *held = LockLevel::Reserved;
        }
        if level >= LockLevel::Pending && *held == LockLevel::Reserved {
            self.pending = true;
            *held = LockLevel::Pending;
        }
        if level == LockLevel::Exclusive {
            // Readers already inside drain while `pending` keeps new ones out.
            if self.readers > 1 {
                return Err(Self::busy());
            }
            *held = LockLevel::Exclusive;
        }
        Ok(())
    }

    fn unlock(&mut self, held: &mut LockLevel, level: LockLevel) {
        if level >= *held {
            return;
        }
        if *held >= LockLevel::Pending && level < LockLevel::Pending {
            self.pending = false;
        }
        if *held >= LockLevel::Reserved && level < LockLevel::Reserved {
            self.writer = false;
        }
        if level == LockLevel::None {
            // `held` is at least `Shared` here, so this connection is counted in `readers`.
            self.readers -= 1;
        }
        *held = level;
    }
}

#[derive(Clone)]
struct MemAppData {
    files: Arc<Locked<FileMap>>,
}

impl MemAppData {
    fn new() -> Self {
        Self {
            files: Arc::new(Locked::new(FileMap::new())),
        }
    }
}

/// An independent open instance sharing only the underlying file data.
struct MemFileHandle {
    file: FileRef,
    read_only: bool,
    level: LockLevel,
}

impl MemFileHandle {
    fn new(file: FileRef, read_only: bool) -> Self {
        Self {
            file,
            read_only,
            level: LockLevel::None,
        }
    }

    fn check_writable(&self) -> VfsResult<()> {
        if self.read_only {
            return Err(VfsError::new(
                VfsErrorCode::ReadOnly,
                "file is read-only".into(),
            ));
        }
        Ok(())
    }
}

impl VfsFile for MemFileHandle {
    fn read(&mut self, buf: &mut [u8], offset: u64) -> VfsResult<usize> {
        self.file.with(|file| file.data.read(buf, offset))
    }

    fn write(&mut self, buf: &[u8], offset: u64) -> VfsResult<()> {
        self.check_writable()?;
        self.file.with(|file| file.data.write(buf, offset))
    }

    fn truncate(&mut self, size: u64) -> VfsResult<()> {
        self.check_writable()?;
        self.file.with(|file| file.data.truncate(size))
    }

    fn sync(&mut self, options: SyncOptions) -> VfsResult<()> {
        self.file.with(|file| file.data.sync(options))
    }

    fn lock(&mut self, level: LockLevel) -> VfsResult<()> {
        let held = &mut self.level;
        self.file.with(|file| file.locks.lock(held, level))
    }

    fn unlock(&mut self, level: LockLevel) -> VfsResult<()> {
        let held = &mut self.level;
        self.file.with(|file| file.locks.unlock(held, level));
        Ok(())
    }

    fn check_reserved_lock(&self) -> VfsResult<bool> {
        Ok(self.file.with(|file| file.locks.writer))
    }

    fn size(&self) -> VfsResult<u64> {
        self.file.with(|file| file.data.size())
    }
}

#[derive(Copy, Clone, Default)]
struct MemStore;

impl VfsStore for MemStore {
    type File = MemFileHandle;
    type AppData = MemAppData;

    fn record_error(_data: &MemAppData, error: VfsError) {
        LAST_ERROR.with(|last| *last = Some(error));
    }

    fn last_error(_data: &MemAppData) -> Option<VfsError> {
        // `xGetLastError` must not consume the error, so the caller gets a snapshot.
        LAST_ERROR.with(|last| last.clone())
    }

    fn open_file(
        app_data: &MemAppData,
        request: OpenRequest<'_>,
    ) -> VfsResult<OpenedFile<MemFileHandle>> {
        let options = request.options;
        let read_only = options.access() == OpenAccess::ReadOnly;
        let Some(filename) = request.filename else {
            return Ok(OpenedFile {
                file: MemFileHandle::new(MemFile::shared(MemChunksFile::default()), read_only),
                access: options.access(),
            });
        };
        let name = filename.path();
        if options.kind() == Some(FileKind::MainDb) {
            validate_db_filename(name)
                .map_err(|err| VfsError::new(VfsErrorCode::CantOpen, format!("{err}").into()))?;
        }
        let file = app_data.files.with(|files| match files.get(name) {
            Some(_) if options.exclusive() => Err(VfsError::new(
                VfsErrorCode::CantOpen,
                format!("file already exists: {name:?}").into(),
            )),
            Some(file) => Ok(Arc::clone(file)),
            None if options.create() => {
                let data = if options.kind() == Some(FileKind::MainDb) {
                    MemChunksFile::waiting_for_write()
                } else {
                    MemChunksFile::default()
                };
                let file = MemFile::shared(data);
                files.insert(name.into(), Arc::clone(&file));
                Ok(file)
            }
            None => Err(VfsError::new(
                VfsErrorCode::CantOpen,
                format!("file not found: {name:?}").into(),
            )),
        })?;
        Ok(OpenedFile {
            file: MemFileHandle::new(file, read_only),
            access: options.access(),
        })
    }

    fn close_file(
        app_data: &MemAppData,
        name: Option<&str>,
        mut file: MemFileHandle,
        options: OpenOptions,
    ) -> VfsResult<()> {
        // SQLite may close a file while it still holds a lock.
        file.unlock(LockLevel::None)?;
        let Some(name) = name else {
            return Ok(());
        };
        if options.delete_on_close() {
            app_data.files.with(|files| {
                // Do not delete a replacement created under the same name.
                if files
                    .get(name)
                    .is_some_and(|current| Arc::ptr_eq(current, &file.file))
                {
                    files.remove(name);
                }
            });
        }
        Ok(())
    }

    fn access(app_data: &MemAppData, file: &str, _mode: AccessMode) -> VfsResult<bool> {
        // Every file in this flat memory namespace is readable and writable.
        Ok(app_data.files.with(|files| files.contains_key(file)))
    }

    fn full_pathname(_data: &MemAppData, name: &str) -> VfsResult<String> {
        validate_db_filename(name)
            .map_err(|err| VfsError::new(VfsErrorCode::CantOpen, format!("{err}").into()))?;
        Ok(name.into())
    }

    fn delete_file(app_data: &MemAppData, file: &str, _sync_dir: bool) -> VfsResult<()> {
        if app_data.files.with(|files| files.remove(file)).is_none() {
            return Err(VfsError::new(
                VfsErrorCode::IoDelete,
                format!("file not found: {file:?}").into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Default)]
struct MemIoMethods;

impl SQLiteIoMethods for MemIoMethods {
    type Store = MemStore;
}

#[derive(Clone, Copy, Default)]
struct MemVfs;

impl SQLiteVfs<MemIoMethods> for MemVfs {
    type Os = WasmOs;

    fn os(_data: &MemAppData) -> &WasmOs {
        &WasmOs
    }

    const MAX_PATH_SIZE: c_int = MAX_PATH_SIZE;
}

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_namespace = ["globalThis", "crypto"], js_name = getRandomValues, catch)]
    fn get_random_values(buf: &js_sys::Uint8Array) -> core::result::Result<(), JsValue>;
}

/// Host services from the browser, shared by every worker.
struct WasmOs;

impl OsCallback for WasmOs {
    fn sleep(&self, duration: Duration) {
        // SQLite's busy handler asks for a backoff of this length, so time is the subject here.
        if thread::can_block() {
            thread::sleep(duration);
            return;
        }
        // A thread that may not block only spins, as the mutex does.
        let deadline = js_sys::Date::now() + duration.as_secs_f64() * 1000.0;
        while js_sys::Date::now() < deadline {
            core::hint::spin_loop();
        }
    }

    fn random(&self, buf: &mut [u8]) -> usize {
        // Web Crypto limits each request to 65,536 bytes and refuses views of shared memory, so
        // every chunk goes through an unshared JavaScript buffer.
        for chunk in buf.chunks_mut(65_536) {
            let array = js_sys::Uint8Array::new_with_length(
                u32::try_from(chunk.len()).expect("chunks hold at most 65,536 bytes"),
            );
            if get_random_values(&array).is_err() {
                return 0;
            }
            array.copy_to(chunk);
        }
        buf.len()
    }

    fn epoch_timestamp_in_ms(&self) -> VfsResult<i64> {
        let milliseconds = js_sys::Date::now();
        if !milliseconds.is_finite() {
            return Err(VfsError::new(
                VfsErrorCode::Io,
                "the JavaScript clock is unavailable".into(),
            ));
        }
        #[expect(
            clippy::cast_possible_truncation,
            reason = "Date.now() is an integral millisecond count far inside i64"
        )]
        Ok(milliseconds as i64)
    }
}

/// Registers `threadsafe-memvfs`, never as the default VFS.
///
/// # Safety
///
/// SQLite is initialized and no other thread uses SQLite until this returns.
pub(crate) unsafe fn register() -> core::result::Result<(), c_int> {
    // SAFETY: the caller serializes registration, and `MemVfs` and `MemIoMethods` share the
    // default file layout that `register_vfs` allocates.
    let registration = unsafe {
        rsqlite_vfs::register_vfs::<MemIoMethods, MemVfs>(
            VFS_NAME.to_str().expect("the VFS name is ASCII"),
            MemAppData::new(),
            false,
        )
    }
    .map_err(|error| match error {
        RegisterVfsError::RegisterVfs(code) => code.as_raw(),
        _ => rsqlite_vfs::ffi::SQLITE_MISUSE,
    })?;
    MEM_VFS.store(registration.into_raw(), Ordering::Release);
    Ok(())
}

/// Memory VFS management errors. Match variants rather than display text.
#[derive(thiserror::Error, Debug)]
pub enum MemVfsError {
    /// [`crate::install`] has not registered `threadsafe-memvfs`.
    #[error("threadsafe-memvfs is not installed")]
    NotInstalled,
    /// Another VFS took the name `threadsafe-memvfs`.
    #[error(transparent)]
    Registration(#[from] RegisterVfsError),
    /// The name is empty, holds a NUL or exceeds 1012 UTF-8 bytes.
    #[error("filename must be nonempty, NUL-free and at most 1012 UTF-8 bytes")]
    InvalidFilename,
    /// An import targets a name already taken.
    #[error("file already exists: {0:?}")]
    AlreadyExists(String),
    /// No file has this name.
    #[error("file not found: {0:?}")]
    NotFound(String),
    /// The file data failed.
    #[error(transparent)]
    Io(#[from] VfsError),
    /// A transfer failed.
    #[error(transparent)]
    Transfer(#[from] TransferError),
}

/// A management handle on the files of `threadsafe-memvfs`, usable from any worker.
///
/// Import [`VfsFilesManager`] for file management and [`DbTransfer`] for transfers.
pub struct MemVfsUtil(MemAppData);

impl MemVfsUtil {
    /// Gets the registered `threadsafe-memvfs`.
    ///
    /// # Errors
    ///
    /// [`MemVfsError::NotInstalled`] before [`crate::install`], and
    /// [`MemVfsError::Registration`] when another VFS holds the name.
    ///
    /// # Safety
    ///
    /// No thread registers or unregisters VFSes during the call.
    pub unsafe fn get() -> Result<Self> {
        // SAFETY: the name is NUL-terminated, and the caller keeps the VFS list stable.
        let vfs = unsafe { sqlite3_vfs_find(VFS_NAME.as_ptr()) };
        if vfs.is_null() {
            return Err(MemVfsError::NotInstalled);
        }
        if vfs != MEM_VFS.load(Ordering::Acquire) {
            return Err(RegisterVfsError::NameConflict("threadsafe-memvfs".into()).into());
        }
        // SAFETY: `register` built this VFS around a `VfsAppData<MemAppData>` it never frees.
        let data = unsafe { VfsAppData::<MemAppData>::get(vfs) };
        Ok(Self(MemAppData::clone(data)))
    }
}

impl VfsFilesManager for MemVfsUtil {
    type Error = Infallible;

    fn remove(&self, filename: &str) -> Result<bool, Self::Error> {
        Ok(self.0.files.with(|files| files.remove(filename)).is_some())
    }

    fn clear(&self) -> Result<(), Self::Error> {
        // Dropping the files outside the lock keeps their release off the critical section.
        drop(self.0.files.with(core::mem::take));
        Ok(())
    }

    fn contains(&self, filename: &str) -> Result<bool, Self::Error> {
        Ok(self.0.files.with(|files| files.contains_key(filename)))
    }

    fn names(&self) -> Result<Vec<String>, Self::Error> {
        Ok(self.0.files.with(|files| files.keys().cloned().collect()))
    }

    fn len(&self) -> Result<usize, Self::Error> {
        Ok(self.0.files.with(|files| files.len()))
    }
}

/// Imports use 4 KiB memory chunks independently of SQLite's page size.
/// New names must be nonempty, NUL-free and at most 1012 UTF-8 bytes.
impl DbTransfer for MemVfsUtil {
    type Error = MemVfsError;
    type Target<'a> = MemImportTarget<'a>;
    type Source<'a> = MemExportSource;

    fn create_import(&self, name: &str, size: u64) -> Result<Self::Target<'_>> {
        validate_db_filename(name)?;
        if self.0.files.with(|files| files.contains_key(name)) {
            return Err(MemVfsError::AlreadyExists(name.into()));
        }
        usize::try_from(size).map_err(|_| {
            VfsError::new(VfsErrorCode::Full, "file size exceeds address space".into())
        })?;
        Ok(MemImportTarget {
            util: self,
            filename: name.into(),
            file: MemChunksFile::new(4096),
        })
    }

    fn open_export(&self, name: &str) -> Result<Self::Source<'_>> {
        let file = self
            .0
            .files
            .with(|files| files.get(name).map(Arc::clone))
            .ok_or_else(|| MemVfsError::NotFound(name.into()))?;
        let size = file.with(|file| file.data.size())?;
        Ok(MemExportSource { file, size })
    }
}

#[doc(hidden)]
pub struct MemImportTarget<'a> {
    util: &'a MemVfsUtil,
    filename: String,
    file: MemChunksFile,
}

impl ImportTarget for MemImportTarget<'_> {
    type Error = MemVfsError;

    fn write_at(&mut self, offset: u64, bytes: &[u8]) -> Result<()> {
        self.file.write(bytes, offset)?;
        Ok(())
    }

    fn commit(self) -> Result<()> {
        let file = MemFile::shared(self.file);
        let filename = self.filename;
        self.util.0.files.with(|files| {
            if files.contains_key(&filename) {
                return Err(MemVfsError::AlreadyExists(filename));
            }
            files.insert(filename, file);
            Ok(())
        })
    }

    fn abort(self) -> Result<()> {
        Ok(())
    }

    fn abort_with_error(self, error: MemVfsError) -> MemVfsError {
        error
    }
}

/// Reads a byte snapshot per call. A writer's uncommitted pages may be visible,
/// so export only while no transaction writes.
#[doc(hidden)]
pub struct MemExportSource {
    file: FileRef,
    size: u64,
}

impl ExportSource for MemExportSource {
    type Error = MemVfsError;

    fn size(&self) -> u64 {
        self.size
    }

    fn read_at(&mut self, offset: u64, buf: &mut [u8]) -> Result<usize> {
        Ok(self.file.with(|file| file.data.read(buf, offset))?)
    }
}

#[cfg(test)]
mod tests {
    use super::{MemAppData, MemStore};
    use rsqlite_vfs::test_suite::test_vfs_store;
    use rsqlite_vfs::VfsAppData;
    use wasm_bindgen_test::wasm_bindgen_test;

    #[wasm_bindgen_test]
    fn store_passes_the_vfs_store_suite() {
        test_vfs_store::<MemStore>(VfsAppData::new(MemAppData::new())).unwrap();
    }
}
