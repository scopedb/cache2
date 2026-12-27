// Copyright 2026 ScopeDB, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Positioned reads and writes, owned cache files, and durability operations.
//!
//! Persistence points are carried through the trait so tests can fail an exact
//! record, superblock, or barrier operation without changing the cache
//! algorithm.

use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::path::Path;
use std::slice;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use crate::config::runtime::IoMode;
use crate::snapshot::CacheIoPathSnapshot;

#[cfg(unix)]
#[path = "unix.rs"]
mod platform;

#[cfg(windows)]
#[path = "windows.rs"]
mod platform;

pub use self::platform::install_file;
pub use self::platform::is_lock_contention;
pub use self::platform::is_read_resource_exhaustion;

pub const DIRECT_IO_ALIGNMENT: usize = 4096;
pub const DIRECT_IO_QUANTUM: usize = 512 * 1024;
pub const MAX_INTERRUPTED_RETRIES: usize = 4;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FileIoPath {
    Buffered,
    Direct,
}

impl FileIoPath {
    // Both drivers advance the original request after a short transfer. Keep
    // only one direct segment outstanding per request, leaving the buffered
    // path (including unaligned remainders) to the kernel's page cache.
    pub fn submission_len(self, remaining: usize) -> usize {
        match self {
            Self::Direct => remaining.min(DIRECT_IO_QUANTUM),
            Self::Buffered => remaining,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FileIoDirection {
    Read,
    Write,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct FileIoDirectionStats {
    pub buffered: CacheIoPathSnapshot,
    pub direct: CacheIoPathSnapshot,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct FileIoStats {
    pub direct_active: bool,
    pub read: FileIoDirectionStats,
    pub write: FileIoDirectionStats,
}

#[derive(Clone)]
pub struct FileIoStatsHandle {
    inner: Arc<FileIoCounters>,
}

struct FileIoCounters {
    direct_active: bool,
    activity_counters_enabled: AtomicBool,
    read: FileIoDirectionCounters,
    write: FileIoDirectionCounters,
}

struct FileIoDirectionCounters {
    buffered: FileIoPathCounters,
    direct: FileIoPathCounters,
}

struct FileIoPathCounters {
    operations: AtomicU64,
    bytes: AtomicU64,
}

impl FileIoPathCounters {
    fn new() -> Self {
        Self {
            operations: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        }
    }

    fn snapshot(&self) -> CacheIoPathSnapshot {
        CacheIoPathSnapshot {
            operations: self.operations.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
        }
    }
}

impl FileIoDirectionCounters {
    fn new() -> Self {
        Self {
            buffered: FileIoPathCounters::new(),
            direct: FileIoPathCounters::new(),
        }
    }

    fn snapshot(&self) -> FileIoDirectionStats {
        FileIoDirectionStats {
            buffered: self.buffered.snapshot(),
            direct: self.direct.snapshot(),
        }
    }
}

impl FileIoStatsHandle {
    pub fn new(direct_active: bool) -> Self {
        Self {
            inner: Arc::new(FileIoCounters {
                direct_active,
                activity_counters_enabled: AtomicBool::new(true),
                read: FileIoDirectionCounters::new(),
                write: FileIoDirectionCounters::new(),
            }),
        }
    }

    fn record(&self, direction: FileIoDirection, path: FileIoPath, length: usize) {
        if !self.inner.activity_counters_enabled.load(Ordering::Relaxed) {
            return;
        }
        let bytes = u64::try_from(length).unwrap_or(u64::MAX);
        let direction = match direction {
            FileIoDirection::Read => &self.inner.read,
            FileIoDirection::Write => &self.inner.write,
        };
        let path = match path {
            FileIoPath::Buffered => &direction.buffered,
            FileIoPath::Direct => &direction.direct,
        };
        path.operations.fetch_add(1, Ordering::Relaxed);
        path.bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn set_activity_counters_enabled(&self, enabled: bool) {
        self.inner
            .activity_counters_enabled
            .store(enabled, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> FileIoStats {
        FileIoStats {
            direct_active: self.inner.direct_active,
            read: self.inner.read.snapshot(),
            write: self.inner.write.snapshot(),
        }
    }
}

/// Engine-owned descriptors for one cache file. Each open retains the
/// exclusive cache lock until dropped, while runtime reads and writes use
/// independent non-serialized data handles across pools and workers.
pub struct DataFileHandles {
    buffered: platform::DataFile,
    direct: Option<platform::DataFile>,
    stats: FileIoStatsHandle,
}

impl DataFileHandles {
    #[cfg(test)]
    pub fn new(buffered: File, direct: Option<File>) -> Self {
        let direct_active = direct.is_some();
        Self {
            buffered: platform::DataFile::from_file(buffered)
                .expect("test buffered file must reopen for data I/O"),
            direct: direct.map(|file| {
                platform::DataFile::from_file(file)
                    .expect("test direct file must reopen for data I/O")
            }),
            stats: FileIoStatsHandle::new(direct_active),
        }
    }

    fn from_cache_file(buffered: &File, direct: Option<&File>) -> io::Result<Self> {
        let direct_active = direct.is_some();
        Ok(Self {
            buffered: platform::DataFile::from_locked_file(buffered)?,
            direct: direct
                .map(platform::DataFile::from_locked_file)
                .transpose()?,
            stats: FileIoStatsHandle::new(direct_active),
        })
    }

    pub fn select_path(
        &self,
        buffer: *const u8,
        length: usize,
        offset: u64,
        allow_direct: bool,
    ) -> FileIoPath {
        if !allow_direct || self.direct.is_none() {
            return FileIoPath::Buffered;
        }
        // Never issue malformed O_DIRECT. Unaligned record fragments and an
        // unaligned remainder after a positive short completion use the
        // buffered compatibility path. Direct mode requires the direct
        // descriptor but does not make 32-byte-aligned records unreadable.
        if direct_io_aligned(buffer, length, offset) {
            FileIoPath::Direct
        } else {
            FileIoPath::Buffered
        }
    }

    pub fn record(&self, direction: FileIoDirection, path: FileIoPath, length: usize) {
        self.stats.record(direction, path, length);
    }

    pub fn stats_handle(&self) -> FileIoStatsHandle {
        self.stats.clone()
    }

    pub fn try_clone(&self) -> io::Result<Self> {
        Ok(Self {
            buffered: self.buffered.try_clone()?,
            direct: self
                .direct
                .as_ref()
                .map(platform::DataFile::try_clone)
                .transpose()?,
            stats: self.stats.clone(),
        })
    }

    fn data_file_for(&self, path: FileIoPath) -> &platform::DataFile {
        match path {
            FileIoPath::Buffered => &self.buffered,
            FileIoPath::Direct => self
                .direct
                .as_ref()
                .expect("direct path requires a direct descriptor"),
        }
    }

    cfg_io_uring! {
        pub fn file_for(&self, path: FileIoPath) -> &File {
            self.data_file_for(path).as_file()
        }
    }
}

fn direct_io_aligned(buffer: *const u8, length: usize, offset: u64) -> bool {
    !buffer.is_null()
        && (buffer as usize).is_multiple_of(DIRECT_IO_ALIGNMENT)
        && length != 0
        && length.is_multiple_of(DIRECT_IO_ALIGNMENT)
        && offset.is_multiple_of(DIRECT_IO_ALIGNMENT as u64)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WritePoint {
    Record,
    DataSuperblock,
    State,
    RecoveryImageHeader,
    RecoveryImageIndex,
    RecoveryImageMetadata,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SyncPoint {
    FormatTruncate,
    FormatData,
    StateReset,
    RunningState,
    WarmData,
    RecoveryImage,
    CleanState,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SyncMode {
    Data,
    All,
}

/// Synchronous reads and writes at explicit byte offsets.
pub trait PositionedIo: Send + Sync {
    fn read_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<usize>;
    /// Reads into storage that may not yet be initialized.
    ///
    /// # Safety
    ///
    /// `buffer` must be valid for writes of `length` bytes and remain live for
    /// the duration of the call. On success, the first returned byte count must
    /// have been initialized by the implementation.
    unsafe fn read_at_uninit(
        &self,
        buffer: *mut u8,
        length: usize,
        offset: u64,
    ) -> io::Result<usize> {
        // Slice-based implementations require initialized storage. Data-file
        // handles override this method to let the kernel initialize it directly.
        // SAFETY: upheld by the caller; zeroing establishes initialized bytes
        // before constructing the mutable slice required by `read_at`.
        unsafe {
            buffer.write_bytes(0, length);
            self.read_at(slice::from_raw_parts_mut(buffer, length), offset)
        }
    }

    fn write_at(&self, point: WritePoint, buffer: &[u8], offset: u64) -> io::Result<usize>;
}

/// File ownership, extent management, and durability for cache persistence.
///
/// Recovery reads through [`PositionedIo`], synchronizes through this interface,
/// and clones the same validated descriptor for an immutable private mapping. File identity is
/// intentionally descriptor-based so callers never need to reopen a path between validation and
/// recovery image loading.
pub trait StorageFile: PositionedIo {
    fn len(&self) -> io::Result<u64>;
    fn set_len(&self, len: u64) -> io::Result<()>;
    fn preallocate(&self, len: u64) -> io::Result<()> {
        self.set_len(len)
    }
    fn verify_supported_attributes(&self) -> io::Result<()> {
        Ok(())
    }
    fn verify_preallocated(&self, _len: u64) -> io::Result<()> {
        Ok(())
    }

    fn sync(&self, point: SyncPoint, mode: SyncMode) -> io::Result<()>;
    fn try_lock_exclusive(&self) -> io::Result<()>;
    fn unlock(&self) -> io::Result<()>;

    fn try_clone_mapping_file(&self) -> io::Result<File>;

    fn try_clone_data_handles(&self) -> io::Result<DataFileHandles>;

    fn identity(&self) -> io::Result<FileIdentity>;

    fn is_same_file(&self, other: &dyn StorageFile) -> io::Result<bool> {
        Ok(self.identity()? == other.identity()?)
    }
}

/// Stable identity of one open regular file within the running system.
///
/// The fields remain opaque: recovery code only needs equality to reject
/// aliased data, state, and image descriptors.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FileIdentity {
    device: u64,
    inode: u128,
}

impl FileIdentity {
    const fn new(device: u64, inode: u128) -> Self {
        Self { device, inode }
    }
}

pub struct CacheFile {
    /// Buffered control descriptor and exclusive lock owner.
    file: File,
    /// Separate Linux `O_DIRECT` descriptor for aligned runtime data I/O.
    direct: Option<File>,
}

impl CacheFile {
    #[cfg(test)]
    pub fn open(path: &Path) -> io::Result<Self> {
        Self::open_with_mode(path, IoMode::Buffered, true)
    }

    /// Atomically creates a new cache file without following a symbolic link
    /// or opening a target that appeared during inspection.
    pub fn create_new(path: &Path, mode: IoMode) -> io::Result<Self> {
        let file = platform::open_regular(
            OpenOptions::new().read(true).write(true).create_new(true),
            path,
        )?;
        Self::from_buffered(file, path, mode)
    }

    pub fn open_with_mode(path: &Path, mode: IoMode, create: bool) -> io::Result<Self> {
        let file = platform::open_regular(
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(create)
                .truncate(false),
            path,
        )?;
        Self::from_buffered(file, path, mode)
    }

    fn from_buffered(file: File, path: &Path, mode: IoMode) -> io::Result<Self> {
        if mode == IoMode::Buffered {
            return Ok(Self { file, direct: None });
        }

        let direct = platform::open_direct(path, &file)?;
        Ok(Self {
            file,
            direct: Some(direct),
        })
    }
}

impl StorageFile for CacheFile {
    fn try_clone_data_handles(&self) -> io::Result<DataFileHandles> {
        DataFileHandles::from_cache_file(&self.file, self.direct.as_ref())
    }

    fn len(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }

    fn preallocate(&self, len: u64) -> io::Result<()> {
        platform::preallocate(&self.file, len)
    }

    fn verify_supported_attributes(&self) -> io::Result<()> {
        platform::verify_supported_attributes(&self.file)
    }

    fn verify_preallocated(&self, len: u64) -> io::Result<()> {
        platform::verify_preallocated(&self.file, len)
    }

    fn sync(&self, _point: SyncPoint, mode: SyncMode) -> io::Result<()> {
        match mode {
            SyncMode::Data => self.file.sync_data(),
            SyncMode::All => self.file.sync_all(),
        }
    }

    fn try_lock_exclusive(&self) -> io::Result<()> {
        platform::lock_file_exclusive(&self.file)
    }

    fn unlock(&self) -> io::Result<()> {
        platform::unlock_file(&self.file)
    }

    fn try_clone_mapping_file(&self) -> io::Result<File> {
        self.file.try_clone()
    }

    fn identity(&self) -> io::Result<FileIdentity> {
        platform::file_identity(&self.file)
    }
}

impl PositionedIo for CacheFile {
    fn read_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
        platform::read_file_at(&self.file, buffer, offset)
    }

    fn write_at(&self, _point: WritePoint, buffer: &[u8], offset: u64) -> io::Result<usize> {
        platform::write_file_at(&self.file, buffer, offset)
    }
}

impl PositionedIo for DataFileHandles {
    fn read_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
        let path = self.select_path(buffer.as_ptr(), buffer.len(), offset, true);
        let length = path.submission_len(buffer.len());
        let result =
            platform::read_data_file_at(self.data_file_for(path), &mut buffer[..length], offset);
        if let Ok(bytes) = result
            && bytes != 0
        {
            self.record(FileIoDirection::Read, path, bytes);
        }
        result
    }

    unsafe fn read_at_uninit(
        &self,
        buffer: *mut u8,
        length: usize,
        offset: u64,
    ) -> io::Result<usize> {
        let path = self.select_path(buffer.cast_const(), length, offset, true);
        // SAFETY: the caller supplies a writable destination for `length`
        // bytes; the selected descriptor is held by `self` for this call.
        let result = unsafe {
            platform::read_data_file_at_uninit(
                self.data_file_for(path),
                buffer,
                path.submission_len(length),
                offset,
            )
        };
        if let Ok(bytes) = result
            && bytes != 0
        {
            self.record(FileIoDirection::Read, path, bytes);
        }
        result
    }

    fn write_at(&self, point: WritePoint, buffer: &[u8], offset: u64) -> io::Result<usize> {
        let path = self.select_path(
            buffer.as_ptr(),
            buffer.len(),
            offset,
            point == WritePoint::Record,
        );
        let length = path.submission_len(buffer.len());
        let result =
            platform::write_data_file_at(self.data_file_for(path), &buffer[..length], offset);
        if let Ok(bytes) = result
            && bytes != 0
        {
            self.record(FileIoDirection::Write, path, bytes);
        }
        result
    }
}

pub fn sync_parent_dir(directory: &Path) -> io::Result<()> {
    platform::sync_parent_dir(directory)
}

pub fn read_exact_at(io: &dyn PositionedIo, buffer: &mut [u8], offset: u64) -> io::Result<()> {
    read_exact_at_with_progress(io, buffer, offset).0
}

pub fn read_at_bounded(io: &dyn PositionedIo, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    retry_interrupted(|| io.read_at(buffer, offset))
}

fn transfer_exact(
    length: usize,
    offset: u64,
    zero_kind: io::ErrorKind,
    zero_message: &'static str,
    exceeds_message: &'static str,
    cancelled: impl Fn() -> bool,
    mut step: impl FnMut(usize, usize, u64) -> io::Result<usize>,
) -> (io::Result<()>, usize) {
    let mut transferred = 0_usize;
    let mut cursor = offset;
    while transferred < length {
        let remaining = length - transferred;
        // Check before each submission, including retries of an interrupted
        // syscall. Keep cancellation outside the EINTR retry budget.
        let done = match retry_interrupted(|| {
            if cancelled() {
                return Ok(None);
            }
            step(transferred, remaining, cursor).map(Some)
        }) {
            Err(error) => return (Err(error), transferred),
            Ok(None) => return (Err(io::ErrorKind::Interrupted.into()), transferred),
            Ok(Some(done)) => done,
        };
        if done == 0 {
            return (Err(io::Error::new(zero_kind, zero_message)), transferred);
        }
        if done > remaining {
            return (
                Err(io::Error::new(io::ErrorKind::InvalidData, exceeds_message)),
                transferred,
            );
        }
        transferred += done;
        cursor = match cursor.checked_add(done as u64) {
            Some(next) => next,
            None => {
                return (
                    Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "offset overflow",
                    )),
                    transferred,
                );
            }
        };
    }
    (Ok(()), transferred)
}

fn read_exact_at_with_progress(
    io: &dyn PositionedIo,
    buffer: &mut [u8],
    offset: u64,
) -> (io::Result<()>, usize) {
    transfer_exact(
        buffer.len(),
        offset,
        io::ErrorKind::UnexpectedEof,
        "short positioned read",
        "positioned read exceeds the supplied buffer",
        || false,
        |transferred, _, cursor| io.read_at(&mut buffer[transferred..], cursor),
    )
}

pub fn read_exact_at_uninit_with_progress(
    io: &dyn PositionedIo,
    buffer: *mut u8,
    length: usize,
    offset: u64,
    cancelled: impl Fn() -> bool,
) -> (io::Result<()>, usize) {
    transfer_exact(
        length,
        offset,
        io::ErrorKind::UnexpectedEof,
        "short positioned read",
        "positioned read exceeds the supplied buffer",
        cancelled,
        |transferred, remaining, cursor| {
            // SAFETY: the caller owns a destination valid for `length` bytes,
            // and the unchanged suffix bounds remain valid across retries.
            unsafe { io.read_at_uninit(buffer.add(transferred), remaining, cursor) }
        },
    )
}

#[cfg(any(not(any(target_os = "linux", target_os = "macos")), test))]
pub fn read_exact_file_at(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<()> {
    transfer_exact(
        buffer.len(),
        offset,
        io::ErrorKind::UnexpectedEof,
        "short positioned read",
        "positioned read exceeds the supplied buffer",
        || false,
        |transferred, _, cursor| platform::read_file_at(file, &mut buffer[transferred..], cursor),
    )
    .0
}

#[cfg(test)]
pub fn write_all_file_at(file: &File, buffer: &[u8], offset: u64) -> io::Result<()> {
    transfer_exact(
        buffer.len(),
        offset,
        io::ErrorKind::WriteZero,
        "short positioned write",
        "positioned write exceeds the supplied buffer",
        || false,
        |transferred, _, cursor| platform::write_file_at(file, &buffer[transferred..], cursor),
    )
    .0
}

pub fn write_all_at(
    io: &dyn PositionedIo,
    point: WritePoint,
    buffer: &[u8],
    offset: u64,
) -> io::Result<()> {
    write_all_at_with_progress(io, point, buffer, offset).0
}

pub fn write_all_at_with_progress(
    io: &dyn PositionedIo,
    point: WritePoint,
    buffer: &[u8],
    offset: u64,
) -> (io::Result<()>, usize) {
    transfer_exact(
        buffer.len(),
        offset,
        io::ErrorKind::WriteZero,
        "short positioned write",
        "positioned write exceeds the supplied buffer",
        || false,
        |transferred, _, cursor| io.write_at(point, &buffer[transferred..], cursor),
    )
}

pub fn retry_interrupted<T>(mut operation: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    let mut retries = 0_usize;
    loop {
        match operation() {
            Err(error)
                if error.kind() == io::ErrorKind::Interrupted
                    && retries < MAX_INTERRUPTED_RETRIES =>
            {
                retries += 1;
            }
            result => return result,
        }
    }
}

#[cfg(test)]
pub mod testing {
    use std::sync::Arc;
    use std::sync::Mutex;

    use super::*;

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum FaultEvent {
        Read,
        CloneDataHandles,
        Write(WritePoint),
        Sync(SyncPoint),
        Lock,
        Unlock,
        RemoveImage,
        Rename,
        SyncParent,
    }

    #[derive(Clone, Copy, Debug)]
    pub enum FaultAction {
        Short(usize),
        FlipBit(usize),
        Timeout,
        Torn {
            bytes: usize,
            raw_os_error: i32,
        },
        Error(i32),
        ErrorAlways(i32),
        #[cfg(unix)]
        KillAfter,
    }

    #[derive(Clone, Copy, Debug)]
    struct FaultSpec {
        event: FaultEvent,
        occurrence: usize,
        seen: usize,
        action: FaultAction,
    }

    #[derive(Default)]
    struct FaultState {
        specs: Vec<FaultSpec>,
        events: Vec<FaultEvent>,
    }

    #[derive(Clone, Default)]
    pub struct FaultHandle {
        state: Arc<Mutex<FaultState>>,
    }

    impl FaultHandle {
        pub fn arm(&self, event: FaultEvent, occurrence: usize, action: FaultAction) {
            self.arm_many([(event, occurrence, action)]);
        }

        /// Occurrences count from the start of this schedule, independently
        /// for each event across all files and path operations.
        pub fn arm_many(&self, rules: impl IntoIterator<Item = (FaultEvent, usize, FaultAction)>) {
            let mut specs: Vec<FaultSpec> = Vec::new();
            for (event, occurrence, action) in rules {
                assert!(occurrence > 0, "fault occurrence is one-based");
                if let Some(previous) = specs.iter().rfind(|spec| spec.event == event) {
                    assert!(
                        previous.occurrence < occurrence,
                        "order {event:?} rules by occurrence"
                    );
                    assert!(
                        !matches!(previous.action, FaultAction::ErrorAlways(_)),
                        "unreachable {event:?} rule"
                    );
                }
                specs.push(FaultSpec {
                    event,
                    occurrence,
                    seen: 0,
                    action,
                });
            }
            let mut state = self.state.lock().unwrap();
            state.events.clear();
            state.specs = specs;
        }

        pub fn events(&self) -> Vec<FaultEvent> {
            self.state.lock().unwrap().events.clone()
        }

        #[track_caller]
        pub fn assert_triggered(&self) {
            let state = self.state.lock().unwrap();
            for spec in &state.specs {
                assert!(
                    spec.seen >= spec.occurrence,
                    "missed {spec:?} in {:?}",
                    state.events
                );
            }
        }

        fn action(&self, event: FaultEvent) -> Option<FaultAction> {
            let mut state = self.state.lock().unwrap();
            state.events.push(event);
            let mut action = None;
            for spec in &mut state.specs {
                if spec.event != event {
                    continue;
                }
                spec.seen += 1;
                if spec.seen == spec.occurrence
                    || (spec.seen > spec.occurrence
                        && matches!(spec.action, FaultAction::ErrorAlways(_)))
                {
                    action = Some(spec.action);
                }
            }
            action
        }

        pub fn inject<T>(
            &self,
            event: FaultEvent,
            operation: impl FnOnce() -> io::Result<T>,
        ) -> io::Result<T> {
            apply(self.action(event), operation)
        }
    }

    fn apply<T>(
        action: Option<FaultAction>,
        operation: impl FnOnce() -> io::Result<T>,
    ) -> io::Result<T> {
        match action {
            Some(FaultAction::Error(code) | FaultAction::ErrorAlways(code)) => {
                Err(io::Error::from_raw_os_error(code))
            }
            Some(FaultAction::Timeout) => Err(io::ErrorKind::TimedOut.into()),
            #[cfg(unix)]
            Some(FaultAction::KillAfter) => kill_after(operation()),
            None => operation(),
            Some(action) => panic!("incompatible I/O fault {action:?}"),
        }
    }

    pub struct FaultFile {
        inner: CacheFile,
        handle: FaultHandle,
    }

    impl FaultFile {
        pub fn with_handle(file: CacheFile, handle: FaultHandle) -> Self {
            Self {
                inner: file,
                handle,
            }
        }

        pub fn open(path: &Path) -> io::Result<(Self, FaultHandle)> {
            let handle = FaultHandle::default();
            let io = Self::open_with_handle(path, handle.clone())?;
            Ok((io, handle))
        }

        /// Opens another control file governed by the same fault schedule.
        pub fn open_with_handle(path: &Path, handle: FaultHandle) -> io::Result<Self> {
            Ok(Self {
                inner: CacheFile::open(path)?,
                handle,
            })
        }

        /// Atomically creates a new control file governed by an existing fault
        /// schedule. This is used for unpublished recovery-image temporaries.
        pub fn create_new_buffered_with_handle(
            path: &Path,
            handle: FaultHandle,
        ) -> io::Result<Self> {
            Ok(Self {
                inner: CacheFile::create_new(path, IoMode::Buffered)?,
                handle,
            })
        }
    }

    impl PositionedIo for FaultFile {
        fn read_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
            match self.handle.action(FaultEvent::Read) {
                Some(FaultAction::Short(bytes)) => {
                    let limit = bytes.min(buffer.len());
                    self.inner.read_at(&mut buffer[..limit], offset)
                }
                Some(FaultAction::FlipBit(index)) => {
                    let count = self.inner.read_at(buffer, offset)?;
                    buffer[..count][index] ^= 1;
                    Ok(count)
                }
                action => apply(action, || self.inner.read_at(buffer, offset)),
            }
        }

        fn write_at(&self, point: WritePoint, buffer: &[u8], offset: u64) -> io::Result<usize> {
            match self.handle.action(FaultEvent::Write(point)) {
                Some(FaultAction::Short(bytes)) => {
                    self.inner
                        .write_at(point, &buffer[..bytes.min(buffer.len())], offset)
                }
                Some(FaultAction::Torn {
                    bytes,
                    raw_os_error,
                }) => {
                    let limit = bytes.min(buffer.len());
                    if limit != 0 {
                        let _ = self.inner.write_at(point, &buffer[..limit], offset)?;
                    }
                    Err(io::Error::from_raw_os_error(raw_os_error))
                }
                action => apply(action, || self.inner.write_at(point, buffer, offset)),
            }
        }
    }

    impl StorageFile for FaultFile {
        fn try_clone_data_handles(&self) -> io::Result<DataFileHandles> {
            self.handle.inject(FaultEvent::CloneDataHandles, || {
                self.inner.try_clone_data_handles()
            })
        }

        fn len(&self) -> io::Result<u64> {
            self.inner.len()
        }

        fn set_len(&self, len: u64) -> io::Result<()> {
            self.inner.set_len(len)
        }

        fn verify_supported_attributes(&self) -> io::Result<()> {
            self.inner.verify_supported_attributes()
        }

        fn verify_preallocated(&self, len: u64) -> io::Result<()> {
            self.inner.verify_preallocated(len)
        }

        fn sync(&self, point: SyncPoint, mode: SyncMode) -> io::Result<()> {
            self.handle
                .inject(FaultEvent::Sync(point), || self.inner.sync(point, mode))
        }

        fn try_lock_exclusive(&self) -> io::Result<()> {
            self.handle
                .inject(FaultEvent::Lock, || self.inner.try_lock_exclusive())
        }

        fn unlock(&self) -> io::Result<()> {
            self.handle
                .inject(FaultEvent::Unlock, || self.inner.unlock())
        }

        fn try_clone_mapping_file(&self) -> io::Result<File> {
            StorageFile::try_clone_mapping_file(&self.inner)
        }

        fn identity(&self) -> io::Result<FileIdentity> {
            self.inner.identity()
        }
    }

    #[cfg(unix)]
    fn kill_after<T>(result: io::Result<T>) -> io::Result<T> {
        match result {
            Ok(_) => kill_process(),
            Err(error) => Err(error),
        }
    }

    #[cfg(unix)]
    pub fn kill_process() -> ! {
        platform::kill_process()
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::mem::MaybeUninit;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use super::*;
    use crate::fixtures::TestFile;
    use crate::io::file::testing::FaultAction;
    use crate::io::file::testing::FaultEvent;
    use crate::io::file::testing::FaultFile;
    use crate::io::file::testing::FaultHandle;

    #[repr(align(4096))]
    struct AlignedBytes([u8; 2 * DIRECT_IO_ALIGNMENT]);

    #[derive(Default)]
    struct InterruptedIo {
        calls: AtomicUsize,
    }

    impl PositionedIo for InterruptedIo {
        fn read_at(&self, _buffer: &mut [u8], _offset: u64) -> io::Result<usize> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "interrupted read",
            ))
        }

        fn write_at(&self, _point: WritePoint, _buffer: &[u8], _offset: u64) -> io::Result<usize> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "interrupted write",
            ))
        }
    }

    #[test]
    fn cancelled_read_skips_interrupted_syscall_retry() {
        let mut byte = MaybeUninit::<u8>::uninit();
        let io = InterruptedIo::default();
        let (result, transferred) =
            read_exact_at_uninit_with_progress(&io, byte.as_mut_ptr(), 1, 0, || {
                io.calls.load(Ordering::Relaxed) != 0
            });
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Interrupted);
        assert_eq!(transferred, 0);
        assert_eq!(io.calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn exact_io_stops_after_the_interrupted_retry_budget() {
        let mut initialized = [0_u8; 1];
        let io = InterruptedIo::default();
        let (result, transferred) = read_exact_at_with_progress(&io, &mut initialized, 0);
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Interrupted);
        assert_eq!(transferred, 0);
        assert_eq!(
            io.calls.load(Ordering::Relaxed),
            MAX_INTERRUPTED_RETRIES + 1
        );

        let mut uninitialized = MaybeUninit::<u8>::uninit();
        let io = InterruptedIo::default();
        let (result, transferred) =
            read_exact_at_uninit_with_progress(&io, uninitialized.as_mut_ptr(), 1, 0, || false);
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Interrupted);
        assert_eq!(transferred, 0);
        assert_eq!(
            io.calls.load(Ordering::Relaxed),
            MAX_INTERRUPTED_RETRIES + 1
        );

        let io = InterruptedIo::default();
        let (result, transferred) = write_all_at_with_progress(&io, WritePoint::Record, &[1], 0);
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Interrupted);
        assert_eq!(transferred, 0);
        assert_eq!(
            io.calls.load(Ordering::Relaxed),
            MAX_INTERRUPTED_RETRIES + 1
        );
    }

    #[test]
    fn direct_alignment_requires_pointer_length_and_offset() {
        let bytes = AlignedBytes([0; 2 * DIRECT_IO_ALIGNMENT]);
        let pointer = bytes.0.as_ptr();
        assert!(direct_io_aligned(pointer, DIRECT_IO_ALIGNMENT, 0));
        assert!(direct_io_aligned(
            pointer,
            2 * DIRECT_IO_ALIGNMENT,
            DIRECT_IO_ALIGNMENT as u64
        ));
        assert!(!direct_io_aligned(
            pointer.wrapping_add(1),
            DIRECT_IO_ALIGNMENT,
            0
        ));
        assert!(!direct_io_aligned(pointer, DIRECT_IO_ALIGNMENT - 1, 0));
        assert!(!direct_io_aligned(pointer, DIRECT_IO_ALIGNMENT, 1));
        assert!(!direct_io_aligned(pointer, 0, 0));
    }

    #[test]
    fn data_handles_route_only_fully_aligned_data_to_direct() {
        let buffered = TestFile::new("buffered-route");
        let direct = TestFile::new("direct-route");
        let files = DataFileHandles::new(buffered.open(), Some(direct.open()));
        let bytes = AlignedBytes([0; 2 * DIRECT_IO_ALIGNMENT]);
        let pointer = bytes.0.as_ptr();

        assert_eq!(
            files.select_path(pointer, DIRECT_IO_ALIGNMENT, 0, true),
            FileIoPath::Direct
        );
        assert_eq!(
            files.select_path(pointer, DIRECT_IO_ALIGNMENT, 0, false),
            FileIoPath::Buffered
        );
        assert_eq!(
            files.select_path(pointer, DIRECT_IO_ALIGNMENT - 1, 0, true),
            FileIoPath::Buffered
        );

        let buffered_only = DataFileHandles::new(buffered.open(), None);
        assert_eq!(
            buffered_only.select_path(pointer, DIRECT_IO_ALIGNMENT, 0, true),
            FileIoPath::Buffered
        );

        let required = DataFileHandles::new(buffered.open(), Some(direct.open()));
        assert_eq!(
            required.select_path(pointer, DIRECT_IO_ALIGNMENT - 1, 0, true),
            FileIoPath::Buffered,
            "required mode must preserve the buffered unaligned-I/O path"
        );
        assert_eq!(
            required.select_path(pointer, DIRECT_IO_ALIGNMENT - 1, 0, false),
            FileIoPath::Buffered,
            "metadata remains on the buffered control descriptor"
        );
    }

    #[test]
    fn file_io_statistics_are_shared_and_can_be_disabled() {
        let buffered = TestFile::new("buffered-stats");
        let direct = TestFile::new("direct-stats");
        let files = DataFileHandles::new(buffered.open(), Some(direct.open()));
        let cloned = files.try_clone().unwrap();

        cloned.record(
            FileIoDirection::Read,
            FileIoPath::Direct,
            DIRECT_IO_ALIGNMENT,
        );
        cloned.record(FileIoDirection::Write, FileIoPath::Buffered, 32);
        let stats = files.stats_handle().snapshot();
        assert_eq!(stats.read.direct.operations, 1);
        assert_eq!(stats.read.direct.bytes, DIRECT_IO_ALIGNMENT as u64);
        assert_eq!(stats.write.buffered.operations, 1);
        assert_eq!(stats.write.buffered.bytes, 32);

        cloned.stats_handle().set_activity_counters_enabled(false);
        files.record(
            FileIoDirection::Read,
            FileIoPath::Direct,
            DIRECT_IO_ALIGNMENT,
        );
        files.record(FileIoDirection::Write, FileIoPath::Buffered, 32);
        assert_eq!(files.stats_handle().snapshot(), stats);
    }

    #[test]
    fn data_handles_route_record_data_and_reports_bytes() {
        let buffered = TestFile::new("posix-buffered-data");
        let direct = TestFile::new("posix-direct-data");
        let buffered_file = buffered.open();
        let direct_file = direct.open();
        buffered_file
            .set_len(2 * DIRECT_IO_ALIGNMENT as u64)
            .unwrap();
        direct_file.set_len(2 * DIRECT_IO_ALIGNMENT as u64).unwrap();
        let io = DataFileHandles::new(
            buffered_file.try_clone().unwrap(),
            Some(direct_file.try_clone().unwrap()),
        );
        let record = AlignedBytes([0x5a; 2 * DIRECT_IO_ALIGNMENT]);

        assert_eq!(
            io.write_at(WritePoint::Record, &record.0[..DIRECT_IO_ALIGNMENT], 0)
                .unwrap(),
            DIRECT_IO_ALIGNMENT
        );
        assert_eq!(
            io.write_at(
                WritePoint::DataSuperblock,
                &record.0[..DIRECT_IO_ALIGNMENT],
                DIRECT_IO_ALIGNMENT as u64,
            )
            .unwrap(),
            DIRECT_IO_ALIGNMENT
        );

        let mut observed = vec![0_u8; DIRECT_IO_ALIGNMENT];
        read_exact_file_at(&direct_file, &mut observed, 0).unwrap();
        assert!(observed.iter().all(|byte| *byte == 0x5a));
        observed.fill(0);
        read_exact_file_at(&buffered_file, &mut observed, DIRECT_IO_ALIGNMENT as u64).unwrap();
        assert!(observed.iter().all(|byte| *byte == 0x5a));

        assert_eq!(io.read_at(&mut [], 0).unwrap(), 0);
        assert_eq!(io.write_at(WritePoint::Record, &[], 0).unwrap(), 0);

        assert_eq!(
            io.stats_handle().snapshot(),
            FileIoStats {
                direct_active: true,
                write: FileIoDirectionStats {
                    buffered: CacheIoPathSnapshot {
                        operations: 1,
                        bytes: DIRECT_IO_ALIGNMENT as u64,
                    },
                    direct: CacheIoPathSnapshot {
                        operations: 1,
                        bytes: DIRECT_IO_ALIGNMENT as u64,
                    },
                },
                ..FileIoStats::default()
            }
        );
    }

    #[test]
    fn preallocate_matches_platform_extent_contract() {
        let file = TestFile::new("preallocate");
        let io = CacheFile::open(file.path()).unwrap();
        let len = 2 * DIRECT_IO_ALIGNMENT as u64;
        if platform::SUPPORTS_PHYSICAL_PREALLOCATE {
            io.preallocate(len).unwrap();
            assert_eq!(io.len().unwrap(), len);
            platform::assert_physical_allocation(&io.file, len);
        } else {
            let error = io.preallocate(len).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::Unsupported);
            assert_eq!(io.len().unwrap(), 0);
        }
    }

    #[test]
    fn storage_file_clones_exact_file_and_detects_aliases() {
        let primary = TestFile::new("control-primary");
        let alias = TestFile::new("control-alias");
        let other = TestFile::new("control-other");
        drop(primary.open());
        fs::hard_link(primary.path(), alias.path()).unwrap();

        let primary = CacheFile::open(primary.path()).unwrap();
        let alias = CacheFile::open(alias.path()).unwrap();
        let other = CacheFile::open(other.path()).unwrap();
        let cloned = StorageFile::try_clone_mapping_file(&primary).unwrap();

        primary
            .write_at(WritePoint::RecoveryImageHeader, b"image-ok", 0)
            .unwrap();
        let mut observed = [0_u8; 8];
        read_exact_file_at(&cloned, &mut observed, 0).unwrap();
        assert_eq!(&observed, b"image-ok");
        assert!(StorageFile::is_same_file(&primary, &alias).unwrap());
        assert!(!StorageFile::is_same_file(&primary, &other).unwrap());
    }

    #[test]
    fn recovery_temp_creation_never_reopens_an_existing_target() {
        let image = TestFile::new("recovery-create-new");
        let io = CacheFile::create_new(image.path(), IoMode::Buffered).unwrap();
        io.write_at(WritePoint::RecoveryImageMetadata, b"metadata", 0)
            .unwrap();

        let error = CacheFile::create_new(image.path(), IoMode::Buffered)
            .err()
            .expect("create_new must reject an existing recovery target");
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    }

    #[test]
    fn one_fault_handle_controls_multiple_recovery_files() {
        let state = TestFile::new("shared-fault-state");
        let image = TestFile::new("shared-fault-image");
        let temp = TestFile::new("shared-fault-temp");
        let faults = FaultHandle::default();
        let state = FaultFile::open_with_handle(state.path(), faults.clone()).unwrap();
        let image = FaultFile::open_with_handle(image.path(), faults.clone()).unwrap();
        let temp = FaultFile::create_new_buffered_with_handle(temp.path(), faults.clone()).unwrap();

        faults.arm(
            FaultEvent::Write(WritePoint::State),
            2,
            FaultAction::Error(5),
        );
        assert_eq!(state.write_at(WritePoint::State, b"running", 0).unwrap(), 7);
        assert_eq!(
            image
                .write_at(WritePoint::State, b"clean", 0)
                .unwrap_err()
                .raw_os_error(),
            Some(5)
        );

        for (point, offset) in [
            (WritePoint::RecoveryImageIndex, 0),
            (WritePoint::RecoveryImageMetadata, 8),
        ] {
            temp.write_at(point, b"12345678", offset).unwrap();
        }
        for point in [
            SyncPoint::StateReset,
            SyncPoint::RunningState,
            SyncPoint::WarmData,
            SyncPoint::RecoveryImage,
            SyncPoint::CleanState,
        ] {
            temp.sync(point, SyncMode::Data).unwrap();
        }
    }

    #[test]
    fn cache_open_rejects_symbolic_links() {
        let target = TestFile::new("symlink-target");
        let link = TestFile::new("symlink-link");
        drop(target.open());
        if !platform::create_test_symlink(target.path(), link.path()).unwrap() {
            return;
        }

        assert!(CacheFile::open(link.path()).is_err());
    }
}
