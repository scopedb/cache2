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

//! Public cache API and configuration.
//!
//! Storage layout defines disk identity; runtime options are chosen
//! per open. `close_warm` publishes recoverable state.

use std::fmt;
use std::future::Future;
use std::io;
use std::ops::Deref;
use std::path;
use std::path::Path;
use std::path::PathBuf;
use std::process;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use tokio::runtime::Handle;
use tokio::task::JoinError;

use crate::CacheStatsSnapshot;
use crate::LatencyMode;
use crate::RequestOperation;
use crate::RequestOutcome;
use crate::cache::runtime::CacheRead;
use crate::cache::runtime::CacheRuntime;
use crate::cache::session::CacheSession;
use crate::config::CacheConfig;
use crate::config::storage::KEY_HASH_SEED;
use crate::error::Error;
use crate::error::ErrorOperation;
use crate::error::from_io;
use crate::region::index::storage::ANONYMOUS_INDEX_BACKING_NAME;
use crate::region::index::storage::INDEX_COPY_ON_WRITE;
use crate::region::index::storage::WARM_INDEX_BACKING_NAME;
use crate::region::persistence::RegionPaths;
use crate::region::recovery::DataSuperblock;
use crate::region::recovery::PersistentId;
use crate::region::recovery::RECOVERY_IMAGE_INDEX_OFFSET;
use crate::region::recovery::recovery_image_index_len;
use crate::snapshot::CacheSnapshot;
use crate::snapshot::DetailedCacheSnapshot;
use crate::snapshot::IoPressureSnapshot;
use crate::snapshot::StartupMode;

pub mod runtime;
pub mod session;

/// Storage tier that served a lookup.
///
/// An L2 hit (from a lock-free volatile MemTable or a validated Region read)
/// that is promoted to L1 before return still reports [`CacheTier::L2`],
/// matching the hit counters.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum CacheTier {
    /// Process-local in-memory storage.
    L1,
    /// A validated Region or lock-free volatile MemTable lookup, including a
    /// value promoted to L1.
    L2,
}

/// Owned cache value returned by [`Cache::get`].
///
/// The value dereferences to its bytes and keeps its L1 or transient L2
/// backing alive until it is dropped.
pub struct Value {
    inner: CacheRead,
}

impl Deref for Value {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.inner.value()
    }
}

impl AsRef<[u8]> for Value {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl fmt::Debug for Value {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Value")
            .field("tier", &self.tier())
            .field("len", &self.len())
            .finish()
    }
}

impl Value {
    /// Returns the storage tier that served this lookup.
    ///
    /// An L2 hit (from a volatile MemTable or Region) successfully promoted
    /// before return still reports [`CacheTier::L2`], matching the hit
    /// counters.
    pub const fn tier(&self) -> CacheTier {
        if self.inner.is_l1() {
            CacheTier::L1
        } else {
            CacheTier::L2
        }
    }
}

/// An open cache bound to one Tokio runtime.
///
/// Prefer [`Self::close_fast`] or [`Self::close_warm`] for async shutdown.
/// Either close method can be called through a shared [`Arc`] and immediately
/// makes every surviving handle inert; unique ownership is not required.
/// Dropping an open cache is a synchronous fast close and may block the thread
/// performing the drop while accepted work is fenced.
pub struct Cache {
    // Keep public reads off the write-mutated admission counter's cache line.
    closed: AtomicBool,
    read_recording: bool,
    mutation_recording: bool,
    runtime: CacheRuntime,
    session: Arc<Mutex<CacheSession>>,
    startup: StartupMode,
    path: PathBuf,
    tokio_handle: Handle,
}

impl fmt::Debug for Cache {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Cache")
            .field("startup", &self.startup_mode())
            .finish_non_exhaustive()
    }
}

impl Cache {
    /// Opens a configured cache using the current Tokio runtime at first poll.
    ///
    /// The runtime must have time enabled and outlive the cache. File setup and
    /// recovery run on its blocking pool. Relative paths are resolved at first
    /// poll and stay bound to that directory until close.
    ///
    /// Reserve the data path and the paths formed by appending `.state`,
    /// `.image`, and `.image.next` for this cache. Keep the files in a
    /// dedicated directory and leave them untouched while the cache is open.
    ///
    /// A compatible clean image remains available for retry if index mapping
    /// or runtime resource preparation fails. A failure while publishing the
    /// new session state can still lead to a cold start.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorOperation::Open`] for file locking, recovery, allocation,
    /// device support, runtime binding, or worker startup failures. Unrecognized
    /// nonzero files and planned budgets that cannot hold a saved clean layout
    /// return [`ErrorKind::InvalidInput`](crate::ErrorKind::InvalidInput).
    /// A competing file owner returns [`ErrorKind::Busy`](crate::ErrorKind::Busy).
    pub async fn open(path: impl AsRef<Path>, config: CacheConfig) -> Result<Self, Error> {
        let handle = Handle::try_current().map_err(|error| {
            from_io(
                ErrorOperation::Open,
                io::Error::new(io::ErrorKind::InvalidInput, error.to_string()),
            )
        })?;
        Self::open_with_handle(path, config, handle).await
    }

    /// Opens a configured cache on an explicit Tokio runtime.
    ///
    /// Usable from callers without an active runtime. The selected runtime must
    /// have time enabled and outlive the cache. Each open independently locks
    /// files and acquires resources. Relative paths are resolved at first poll
    /// and stay bound to that directory until close.
    ///
    /// # Errors
    ///
    /// Uses the same [`ErrorOperation::Open`] failures as [`Self::open`].
    pub async fn open_with_handle(
        path: impl AsRef<Path>,
        config: CacheConfig,
        tokio_handle: Handle,
    ) -> Result<Self, Error> {
        let path = path::absolute(path).map_err(|error| from_io(ErrorOperation::Open, error))?;
        let cache_handle = tokio_handle.clone();
        let started = Instant::now();
        let result = tokio_handle
            .spawn_blocking(move || Self::open_blocking(path, config, cache_handle, started))
            .await
            .map_err(|error| {
                from_io(
                    ErrorOperation::Open,
                    blocking_task_error("cache open", error),
                )
            })?;
        public_result(ErrorOperation::Open, result)
    }

    fn open_blocking(
        path: PathBuf,
        config: CacheConfig,
        tokio_handle: Handle,
        started: Instant,
    ) -> io::Result<Cache> {
        let index_slots = config.storage().index_slots();
        let capacity_bytes = config.storage().capacity_bytes();
        let result = Self::open_blocking_inner(path.clone(), config, tokio_handle);
        match &result {
            Ok(cache) => {
                let startup = cache.startup_mode();
                let storage = cache.config().storage();
                let index_slots = storage.index_slots();
                let index_bytes = u64::try_from(index_slots)
                    .ok()
                    .and_then(recovery_image_index_len)
                    .unwrap_or(0);
                log::info!(
                    target: "cache2::lifecycle",
                    event = "cache_opened",
                    path:% = path.display(),
                    startup = startup_name(startup),
                    index_backing = index_backing_name(startup),
                    index_validation = index_validation_name(startup),
                    index_copy_on_write = matches!(startup, StartupMode::Warm) && INDEX_COPY_ON_WRITE,
                    capacity_bytes = storage.capacity_bytes(),
                    index_slots,
                    index_mapping_bytes = index_mapping_bytes(startup, index_bytes),
                    elapsed_us = elapsed_micros(started.elapsed());
                    "cache opened"
                );
            }
            Err(error) => log::error!(
                target: "cache2::lifecycle",
                event = "cache_open_failed",
                path:% = path.display(),
                capacity_bytes,
                index_slots,
                elapsed_us = elapsed_micros(started.elapsed()),
                error:% = error;
                "cache open failed"
            ),
        }
        result
    }

    fn open_blocking_inner(
        path: PathBuf,
        config: CacheConfig,
        tokio_handle: Handle,
    ) -> io::Result<Cache> {
        let format_data = DataSuperblock {
            generation: 1,
            cache_uuid: next_persistent_id(),
            data_identity: next_persistent_id(),
            geometry: config.storage().geometry(),
            hash_seed: KEY_HASH_SEED,
            storage_fingerprint: config.storage().fingerprint(),
        };
        let paths = RegionPaths::new(
            &path,
            sidecar_path(&path, ".state"),
            sidecar_path(&path, ".image"),
        );
        let session = CacheSession::open(paths, format_data, config)?;
        let startup = session.startup();
        let runtime = session.runtime()?.clone();
        let stats = runtime.config().runtime().stats;
        let read_recording = stats.request_counters
            || stats.l1_latency != LatencyMode::Off
            || stats.l2_latency != LatencyMode::Off;
        let mutation_recording =
            stats.request_counters || stats.mutation_latency != LatencyMode::Off;
        Ok(Cache {
            closed: AtomicBool::new(false),
            read_recording,
            mutation_recording,
            runtime,
            session: Arc::new(Mutex::new(session)),
            startup,
            path,
            tokio_handle,
        })
    }

    /// Returns the layout and runtime settings selected for this open.
    ///
    /// When [`CacheConfig::plan`] reuses a clean image, these can differ from
    /// the configuration computed for a new cache.
    pub fn config(&self) -> &CacheConfig {
        self.runtime.config()
    }

    /// Reports whether this open started empty or accepted a clean recovery image.
    pub const fn startup_mode(&self) -> StartupMode {
        self.startup
    }

    /// Stores a value and returns its monotonic mutation sequence.
    ///
    /// Stages the value for L2 and attempts L1 admission. Reads can hit a
    /// staged value before [`Self::drain`], even with L1 disabled. A staged
    /// hit requires no disk I/O and reports [`CacheTier::L2`].
    ///
    /// A later lookup can still miss or return an older value. Use versioned
    /// keys when freshness matters.
    ///
    /// Keys are limited to 4 KiB. The complete encoded record must fit in one
    /// Region; the Region fit determines the value limit.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidInput`](crate::ErrorKind::InvalidInput) for an oversized key or
    /// record and [`ErrorKind::Overloaded`](crate::ErrorKind::Overloaded) when bounded mutation
    /// admission is busy. Returns [`ErrorKind::Unavailable`](crate::ErrorKind::Unavailable) after
    /// close starts or a background worker fails. Runtime and device failures use their
    /// corresponding structured classifications.
    pub fn put(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<u64, Error> {
        self.mutate(ErrorOperation::Put, RequestOperation::Put, || {
            self.runtime.put(key.as_ref(), value.as_ref())
        })
    }

    /// Stages a value directly for L2 and returns its monotonic mutation
    /// sequence.
    ///
    /// Skips L1 admission for this write and removes an older L1 value on a
    /// best-effort basis. A later [`Self::get`] can hit the staged value before
    /// [`Self::drain`] and promote it to L1. Use the same key and record limits
    /// and freshness precautions as for [`Self::put`].
    ///
    /// # Errors
    ///
    /// Uses the same input, overload, runtime, and device classifications as
    /// [`Self::put`], including [`ErrorKind::Unavailable`](crate::ErrorKind::Unavailable)
    /// after close starts or a background worker fails, with [`ErrorOperation::PutL2`] as its
    /// context.
    pub fn put_l2(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<u64, Error> {
        self.mutate(ErrorOperation::PutL2, RequestOperation::PutL2, || {
            self.runtime.put_l2(key.as_ref(), value.as_ref())
        })
    }

    /// Deletes a key and returns its monotonic mutation sequence.
    ///
    /// This removes the L2 mapping and cleans L1 on a best-effort basis using bounded in-memory
    /// work. Keys are limited to 4 KiB.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidInput`](crate::ErrorKind::InvalidInput) for an oversized key and
    /// [`ErrorKind::Overloaded`](crate::ErrorKind::Overloaded) when bounded mutation admission is
    /// busy. Returns [`ErrorKind::Unavailable`](crate::ErrorKind::Unavailable) after close starts
    /// or a background worker fails. Runtime and device failures remain explicit.
    pub fn delete(&self, key: impl AsRef<[u8]>) -> Result<u64, Error> {
        self.mutate(ErrorOperation::Delete, RequestOperation::Delete, || {
            self.runtime.delete(key.as_ref())
        })
    }

    /// Looks up a value in L1 and then L2.
    ///
    /// [`CachePolicy::LowLatency`](crate::CachePolicy::LowLatency) allows at
    /// most one on-disk record read. With
    /// [`CachePolicy::HighHitRate`](crate::CachePolicy::HighHitRate), a
    /// rejected candidate from a recycled Region can trigger one more read
    /// without queueing. Every candidate must pass validation.
    ///
    /// [`ReadAdmission::Immediate`](crate::ReadAdmission::Immediate) treats
    /// read-buffer or execution pressure as a miss. With
    /// [`ReadAdmission::Wait`](crate::ReadAdmission::Wait), a full queue,
    /// unavailable buffer or expired admission deadline returns an overload
    /// error. Only execution slots have a wait queue. A key longer than 4 KiB
    /// is always a miss.
    ///
    /// Once close starts, every lookup returns a miss.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Overloaded`](crate::ErrorKind::Overloaded) for explicit read pressure
    /// when waiting is enabled. Cache data and device failures that can safely fail
    /// open transition reads to misses instead of surfacing an application
    /// error.
    pub async fn get(&self, key: impl AsRef<[u8]> + Send) -> Result<Option<Value>, Error> {
        // Keep the disabled arm identical to the uninstrumented read path: no
        // recorder access, guard, clock, TLS or terminal-result classification.
        if !self.read_recording {
            if self.is_closed() {
                return Ok(None);
            }
            return public_result(
                ErrorOperation::Get,
                self.runtime
                    .get_async(key.as_ref(), &self.tokio_handle, None)
                    .await,
            )
            .map(|value| value.map(|inner| Value { inner }));
        }
        let mut guard = self.runtime.stats_recorder().begin(RequestOperation::Get);
        let result = if self.is_closed() {
            Ok(None)
        } else {
            public_result(
                ErrorOperation::Get,
                self.runtime
                    .get_async(key.as_ref(), &self.tokio_handle, Some(&mut guard))
                    .await,
            )
            .map(|value| value.map(|inner| Value { inner }))
        };
        let outcome = match &result {
            Ok(Some(value)) if value.inner.is_l1() => RequestOutcome::L1Hit,
            Ok(Some(_)) => RequestOutcome::L2Hit,
            _ => RequestOutcome::Miss,
        };
        guard.finish(&result, outcome);
        result
    }

    /// Waits until all accepted mutations have flushed to storage and published
    /// their L2 index mappings.
    ///
    /// Staged writes are visible to lookups before this call. Draining keeps
    /// the cache open and does not provide crash durability. Use
    /// [`Self::close_warm`] to publish a recovery image.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Overloaded`](crate::ErrorKind::Overloaded) if another drain is active,
    /// or [`ErrorKind::Unavailable`](crate::ErrorKind::Unavailable) after close starts.
    /// Accepted work that cannot complete returns a structured runtime/device failure.
    pub async fn drain(&self) -> Result<(), Error> {
        self.ensure_open(ErrorOperation::Drain)?;
        public_result(ErrorOperation::Drain, self.runtime.drain_async().await)
    }

    /// Samples logical pool occupancy and waiting reads without scanning cache metadata.
    ///
    /// Callers can sample this before admitting a batch. The result does not reserve
    /// slots or guarantee that the next read can acquire one.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unavailable`](crate::ErrorKind::Unavailable) with
    /// [`ErrorOperation::Snapshot`] after close starts.
    pub fn io_pressure(&self) -> Result<IoPressureSnapshot, Error> {
        self.ensure_open(ErrorOperation::Snapshot)?;
        Ok(self.runtime.io_pressure())
    }

    /// Returns a point-in-time operational snapshot.
    ///
    /// Activity and I/O counters are cumulative for this open and are populated
    /// only when `RuntimeOptions::stats.activity_counters` is enabled; health
    /// and resource gauges are always available.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unavailable`](crate::ErrorKind::Unavailable) after close starts, or a
    /// structured runtime failure if the snapshot cannot be read.
    pub fn snapshot(&self) -> Result<CacheSnapshot, Error> {
        self.ensure_open(ErrorOperation::Snapshot)?;
        Ok(self.runtime.snapshot())
    }

    /// Returns cumulative activity counters, complete optional request outcomes,
    /// and optional request/I/O latency histograms without scanning metadata.
    ///
    /// Repeated or concurrent readers do not reset counts. Duration populations
    /// and enablement are explicit in [`CacheStatsSnapshot`](crate::CacheStatsSnapshot). Snapshot
    /// allocations are bounded by the configured stripes and fixed series set.
    ///
    /// # Errors
    ///
    /// Uses the same availability and runtime failures as [`Self::snapshot`].
    pub fn stats_snapshot(&self) -> Result<CacheStatsSnapshot, Error> {
        Ok(self.runtime.stats_recorder().snapshot(self.snapshot()?))
    }

    /// Samples L1, index, write-buffer rejection, I/O, and Region state in
    /// addition to the regular cache summary.
    ///
    /// This periodic diagnostic briefly reads every configured L1 shard and
    /// index partition and scans Region metadata. Sampling is limited to
    /// metadata.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unavailable`](crate::ErrorKind::Unavailable) after close starts, or a
    /// structured runtime failure if any diagnostic partition cannot be
    /// sampled.
    pub fn detailed_snapshot(&self) -> Result<DetailedCacheSnapshot, Error> {
        self.ensure_open(ErrorOperation::DetailedSnapshot)?;
        public_result(
            ErrorOperation::DetailedSnapshot,
            self.runtime.detailed_snapshot(),
        )
    }

    /// Stops on Tokio's blocking pool and makes the next open a cold start.
    ///
    /// Calling this method immediately rejects new operations through every
    /// shared handle; unique [`Arc`] ownership is not required. The first close
    /// call wins and continues even if the returned future is dropped.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unavailable`](crate::ErrorKind::Unavailable) if close already started,
    /// or a structured runtime, worker, or filesystem failure with
    /// [`ErrorOperation::CloseFast`].
    pub fn close_fast(&self) -> impl Future<Output = Result<(), Error>> + Send + 'static {
        self.close(false)
    }

    /// Publishes a clean recovery image on Tokio's blocking pool.
    ///
    /// Calling this method immediately rejects new operations through every
    /// shared handle; unique [`Arc`] ownership is not required. Accepted
    /// mutations and their submitted writes are fenced before the image is
    /// frozen. The first close call wins and continues even if the returned
    /// future is dropped.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unavailable`](crate::ErrorKind::Unavailable) if close already started,
    /// or a structured runtime, worker, filesystem, or device failure with
    /// [`ErrorOperation::CloseWarm`]. If another file occupies a reserved
    /// image path, publication fails with [`ErrorKind::Busy`](crate::ErrorKind::Busy).
    /// If the final state write or sync fails, the cache attempts to discard
    /// the image. A cleanup or unlock failure can leave a usable image.
    /// Check [`Self::startup_mode`] on the next open.
    pub fn close_warm(&self) -> impl Future<Output = Result<(), Error>> + Send + 'static {
        self.close(true)
    }

    #[inline]
    fn mutate(
        &self,
        operation: ErrorOperation,
        stats_operation: RequestOperation,
        mutation: impl FnOnce() -> io::Result<u64>,
    ) -> Result<u64, Error> {
        let guard = self
            .mutation_recording
            .then(|| self.runtime.stats_recorder().begin(stats_operation));
        let result = self
            .ensure_open(operation)
            .and_then(|()| public_result(operation, mutation()));
        if let Some(guard) = guard {
            guard.finish(&result, RequestOutcome::Accepted);
        }
        result
    }

    #[inline(always)]
    fn ensure_open(&self, operation: ErrorOperation) -> Result<(), Error> {
        if self.is_closed() {
            return public_result(operation, Err(cache_closed_error()));
        }
        Ok(())
    }

    #[inline(always)]
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn close(&self, warm: bool) -> impl Future<Output = Result<(), Error>> + Send + 'static {
        let (operation, mode) = if warm {
            (ErrorOperation::CloseWarm, "warm")
        } else {
            (ErrorOperation::CloseFast, "fast")
        };
        let tokio_handle = self.tokio_handle.clone();
        let close = (!self.closed.swap(true, Ordering::AcqRel)).then(|| {
            self.runtime.start_close();
            let session = Arc::clone(&self.session);
            let path = self.path.clone();
            let started = Instant::now();
            tokio_handle.spawn_blocking(move || {
                let result = session
                    .lock()
                    .map_err(|_| cache_lifecycle_poisoned())
                    .and_then(|mut session| {
                        if warm {
                            session.close_warm()
                        } else {
                            session.close_fast()
                        }
                    });
                log_cache_close(&path, mode, started.elapsed(), &result);
                result
            })
        });
        async move {
            let result = match close {
                Some(close) => close
                    .await
                    .unwrap_or_else(|error| Err(blocking_task_error("cache close", error))),
                None => Err(cache_closed_error()),
            };
            public_result(operation, result)
        }
    }
}

fn cache_closed_error() -> io::Error {
    io::Error::new(io::ErrorKind::NotConnected, "cache is closing or closed")
}

fn cache_lifecycle_poisoned() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "cache lifecycle synchronization is poisoned",
    )
}

fn startup_name(startup: StartupMode) -> &'static str {
    match startup {
        StartupMode::Cold => "cold",
        StartupMode::Warm => "warm",
    }
}

fn index_backing_name(startup: StartupMode) -> &'static str {
    match startup {
        StartupMode::Cold => ANONYMOUS_INDEX_BACKING_NAME,
        StartupMode::Warm => WARM_INDEX_BACKING_NAME,
    }
}

fn index_validation_name(startup: StartupMode) -> &'static str {
    match startup {
        StartupMode::Cold => "not_required",
        StartupMode::Warm => "lazy_crc32c",
    }
}

fn index_mapping_bytes(startup: StartupMode, index_bytes: u64) -> u64 {
    match startup {
        StartupMode::Cold => index_bytes,
        StartupMode::Warm if INDEX_COPY_ON_WRITE => {
            RECOVERY_IMAGE_INDEX_OFFSET.saturating_add(index_bytes)
        }
        StartupMode::Warm => index_bytes,
    }
}

fn elapsed_micros(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX)
}

fn log_cache_close(path: &Path, mode: &'static str, elapsed: Duration, result: &io::Result<()>) {
    match result {
        Ok(()) => log::info!(
            target: "cache2::lifecycle",
            event = "cache_closed",
            path:% = path.display(),
            mode,
            elapsed_us = elapsed_micros(elapsed);
            "cache closed"
        ),
        Err(error) => log::error!(
            target: "cache2::lifecycle",
            event = "cache_close_failed",
            path:% = path.display(),
            mode,
            elapsed_us = elapsed_micros(elapsed),
            error:% = error;
            "cache close failed"
        ),
    }
}

fn blocking_task_error(operation: &'static str, error: JoinError) -> io::Error {
    io::Error::other(format!("{operation} task failed: {error}"))
}

fn sidecar_path(path: &Path, suffix: &str) -> PathBuf {
    let mut value = path.as_os_str().to_owned();
    value.push(suffix);
    PathBuf::from(value)
}

fn public_result<T>(operation: ErrorOperation, result: io::Result<T>) -> Result<T, Error> {
    result.map_err(|error| from_io(operation, error))
}

fn next_persistent_id() -> PersistentId {
    static NEXT_ID: AtomicU64 = AtomicU64::new(1);
    let counter = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let mut bytes = now.to_le_bytes();
    let mix = counter ^ u64::from(process::id()).rotate_left(32);
    for (target, source) in bytes[8..].iter_mut().zip(mix.to_le_bytes()) {
        *target ^= source;
    }
    PersistentId::from_bytes(bytes).unwrap_or_else(|| {
        PersistentId::from_bytes(counter.max(1).to_le_bytes().repeat(2).try_into().unwrap())
            .expect("non-zero counter produces a cache identity")
    })
}
