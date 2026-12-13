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
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use logforth_core::Logger;
use logforth_core::kv;
use tokio::task::JoinError;

use crate::LatencyMode;
use crate::RequestOperation;
use crate::cache::runtime::CacheRead;
use crate::cache::runtime::CacheRuntime;
use crate::cache::session::CacheSession;
use crate::config::CacheConfig;
use crate::config::storage::KEY_HASH_SEED;
use crate::config::storage_fingerprint;
use crate::config::storage_geometry;
use crate::error::Error;
use crate::error::ErrorOperation;
use crate::error::from_io;
use crate::region::persistence::RegionPaths;
use crate::region::recovery::DataSuperblock;
use crate::region::recovery::PersistentId;
use crate::region::recovery::RECOVERY_IMAGE_INDEX_OFFSET;
use crate::region::recovery::recovery_image_index_len;
use crate::snapshot::CacheSnapshot;
use crate::snapshot::DetailedCacheSnapshot;
use crate::snapshot::StartupMode;

pub mod runtime;
pub mod session;

/// Storage tier that served a lookup.
///
/// An L2 value promoted before return still reports L2, even though its owned
/// bytes are backed by L1. This agrees with the hit counters.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CacheTier {
    /// Process-local in-memory storage.
    L1,
    /// A validated Region lookup, including a value promoted to L1.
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

impl Value {
    /// Returns the storage tier that served this lookup.
    ///
    /// A Region hit successfully promoted before return still reports
    /// [`CacheTier::L2`], matching the hit counters.
    pub const fn tier(&self) -> CacheTier {
        if self.inner.is_l1() {
            CacheTier::L1
        } else {
            CacheTier::L2
        }
    }
}

/// Runtime dependencies injected when opening a [`Cache`].
///
/// Start with [`Self::default`] and assign fields before opening a cache.
/// When unset, [`Self::tokio_handle`] defaults to the current Tokio runtime
/// at first poll and [`Self::logger`] defaults to a no-op
/// [`Logger`](logforth_core::Logger).
#[non_exhaustive]
#[derive(Clone, Debug, Default)]
pub struct CacheDependencies {
    /// Explicit Tokio runtime handle for file setup, recovery, and async shutdown.
    pub tokio_handle: Option<tokio::runtime::Handle>,
    /// Logger receiving structured cache lifecycle, recovery, health, and reclaim events.
    pub logger: Logger,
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
    logical_disk_peak_bytes: u64,
    tokio_handle: tokio::runtime::Handle,
    logger: Logger,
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
    /// The runtime must have time enabled and outlive the cache. File setup and
    /// recovery run on its blocking pool.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorOperation::Open`] for file locking, recovery, allocation,
    /// device support, runtime binding, or worker startup failures. Configuration
    /// has already been checked by [`CacheConfig::new`].
    pub async fn open(path: impl AsRef<Path>, config: CacheConfig) -> Result<Self, Error> {
        Self::open_with_dependencies(path, config, CacheDependencies::default()).await
    }

    /// Opens a cache with the supplied runtime dependencies.
    /// An explicit Tokio handle lets callers open a cache without an active
    /// runtime. The selected runtime must have time enabled and outlive the cache.
    ///
    /// # Errors
    ///
    /// Uses the same [`ErrorOperation::Open`] failures as [`Self::open`].
    pub async fn open_with_dependencies(
        path: impl AsRef<Path>,
        config: CacheConfig,
        dependencies: CacheDependencies,
    ) -> Result<Self, Error> {
        let tokio_handle = match dependencies.tokio_handle {
            Some(handle) => handle,
            None => tokio::runtime::Handle::try_current().map_err(|error| {
                from_io(
                    ErrorOperation::Open,
                    io::Error::new(io::ErrorKind::InvalidInput, error.to_string()),
                )
            })?,
        };
        let path = path.as_ref().to_path_buf();
        let cache_handle = tokio_handle.clone();
        let started = Instant::now();
        let result = tokio_handle
            .spawn_blocking(move || {
                Self::open_blocking(path, config, cache_handle, dependencies.logger, started)
            })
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
        tokio_handle: tokio::runtime::Handle,
        logger: Logger,
        started: Instant,
    ) -> io::Result<Cache> {
        let index_slots = config.storage().index_slots();
        let capacity_bytes = config.storage().capacity_bytes();
        let index_bytes = u64::try_from(index_slots)
            .ok()
            .and_then(recovery_image_index_len)
            .unwrap_or(0);
        let result = Self::open_blocking_inner(path.clone(), config, tokio_handle, logger.clone());
        match &result {
            Ok(cache) => {
                let startup = cache.startup_mode();
                logforth_core::info!(
                    logger,
                    [
                        "category" = "lifecycle",
                        "event" = "cache_opened",
                        "path" = kv::display(path.display()),
                        "startup" = startup_name(startup),
                        "index_backing" = index_backing_name(startup),
                        "index_validation" = index_validation_name(startup),
                        "index_copy_on_write" = matches!(startup, StartupMode::Warm),
                        "capacity_bytes" = capacity_bytes,
                        "index_slots" = index_slots,
                        "index_mapping_bytes" = index_mapping_bytes(startup, index_bytes),
                        "elapsed_us" = elapsed_micros(started.elapsed()),
                    ],
                    "cache opened"
                );
            }
            Err(error) => logforth_core::error!(
                logger,
                [
                    "category" = "lifecycle",
                    "event" = "cache_open_failed",
                    "path" = kv::display(path.display()),
                    "capacity_bytes" = capacity_bytes,
                    "index_slots" = index_slots,
                    "elapsed_us" = elapsed_micros(started.elapsed()),
                    "error" = kv::display(&error),
                ],
                "cache open failed"
            ),
        }
        result
    }

    fn open_blocking_inner(
        path: PathBuf,
        config: CacheConfig,
        tokio_handle: tokio::runtime::Handle,
        logger: Logger,
    ) -> io::Result<Cache> {
        let format_data = DataSuperblock {
            generation: 1,
            cache_uuid: next_persistent_id(),
            data_identity: next_persistent_id(),
            geometry: storage_geometry(config.storage()),
            hash_seed: KEY_HASH_SEED,
            storage_fingerprint: storage_fingerprint(config.storage()),
        };
        let paths = RegionPaths::new(
            &path,
            sidecar_path(&path, ".state"),
            sidecar_path(&path, ".image"),
        );
        let logical_disk_peak_bytes = config.storage().peak_disk_bytes();
        let stats = config.runtime().stats;
        let read_recording = stats.request_counters
            || stats.l1_latency != LatencyMode::Off
            || stats.l2_latency != LatencyMode::Off;
        let mutation_recording =
            stats.request_counters || stats.mutation_latency != LatencyMode::Off;
        let session = CacheSession::open(paths, format_data, config, logger.clone())?;
        let startup = session.startup();
        let runtime = session.runtime()?.clone();
        Ok(Cache {
            closed: AtomicBool::new(false),
            read_recording,
            mutation_recording,
            runtime,
            session: Arc::new(Mutex::new(session)),
            startup,
            path,
            logical_disk_peak_bytes,
            tokio_handle,
            logger,
        })
    }
    /// Reports whether this open started empty or mapped a clean recovery image.
    pub const fn startup_mode(&self) -> StartupMode {
        self.startup
    }

    /// Stores a value and returns its monotonic mutation sequence.
    ///
    /// Keys are limited to 4 KiB. The complete encoded record must fit in one
    /// Region; the Region fit determines the value limit.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidInput`](crate::ErrorKind::InvalidInput) for an oversized key or
    /// record and [`ErrorKind::Overloaded`](crate::ErrorKind::Overloaded) when bounded mutation
    /// admission is busy. Returns [`ErrorKind::Unavailable`](crate::ErrorKind::Unavailable) after
    /// close starts. Runtime and device failures use their corresponding structured
    /// classifications.
    pub fn put(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<u64, Error> {
        self.mutate(ErrorOperation::Put, RequestOperation::Put, || {
            self.runtime.put(key.as_ref(), value.as_ref())
        })
    }

    /// Stages a value directly for L2 and returns its monotonic mutation
    /// sequence.
    ///
    /// An older L1 value is removed with the best effort. Success means the value entered
    /// bounded staging; use [`Self::drain`] to wait for L2 publication. Keys are
    /// limited to 4 KiB, and the encoded record must fit one Region.
    ///
    /// # Errors
    ///
    /// Uses the same input, overload, runtime, and device classifications as
    /// [`Self::put`], including unavailable after close starts, with
    /// [`ErrorOperation::PutL2`](ErrorOperation::PutL2) as its context.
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
    /// busy. Returns [`ErrorKind::Unavailable`](crate::ErrorKind::Unavailable) after close starts.
    /// Runtime and device failures remain explicit.
    pub fn delete(&self, key: impl AsRef<[u8]>) -> Result<u64, Error> {
        self.mutate(ErrorOperation::Delete, RequestOperation::Delete, || {
            self.runtime.delete(key.as_ref())
        })
    }

    /// Looks up a value in L1 and then L2.
    ///
    /// An L2 candidate performs at most one bounded, locally validated record
    /// read. By default, memory or I/O pressure is a miss. With read waiting
    /// enabled, queue, memory, or timeout pressure is an overload error. A key
    /// longer than 4 KiB is also a miss.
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
            Ok(Some(value)) if value.inner.is_l1() => crate::RequestOutcome::L1Hit,
            Ok(Some(_)) => crate::RequestOutcome::L2Hit,
            _ => crate::RequestOutcome::Miss,
        };
        guard.finish(&result, outcome);
        result
    }

    /// Waits until all accepted mutations have completed their Region writes
    /// and index publication. Use [`Self::close_warm`] to publish a recoverable
    /// image.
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

    /// Returns an operational snapshot using atomics. Activity and I/O counters are
    /// cumulative for this open and are populated only when
    /// `RuntimeOptions::stats.activity_counters` is enabled; health and resource gauges are
    /// always available.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unavailable`](crate::ErrorKind::Unavailable) after close starts, or a
    /// structured runtime failure if the snapshot cannot be read.
    pub fn snapshot(&self) -> Result<CacheSnapshot, Error> {
        self.ensure_open(ErrorOperation::Snapshot)?;
        let mut snapshot = public_result(ErrorOperation::Snapshot, self.runtime.snapshot())?;
        snapshot.logical_disk_peak_bytes = self.logical_disk_peak_bytes;
        Ok(snapshot)
    }

    /// Returns cumulative activity counters, complete optional request outcomes,
    /// and optional request/I/O latency histograms without scanning metadata.
    ///
    /// Repeated or concurrent readers do not reset counts. Duration populations
    /// and enablement are explicit in [`crate::CacheStatsSnapshot`]. Snapshot
    /// allocations are bounded by the configured stripes and fixed series set.
    ///
    /// # Errors
    ///
    /// Uses the same availability and runtime failures as [`Self::snapshot`].
    pub fn stats_snapshot(&self) -> Result<crate::CacheStatsSnapshot, Error> {
        Ok(self.runtime.stats_recorder().snapshot(self.snapshot()?))
    }

    /// Samples L1, index, write-buffer rejection, I/O, and Region state in
    /// addition to the regular cache summary. This periodic diagnostic briefly
    /// reads every configured L1 shard and index partition and scans Region
    /// metadata. Sampling is limited to metadata.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unavailable`](crate::ErrorKind::Unavailable) after close starts, or a
    /// structured runtime failure if any diagnostic partition cannot be
    /// sampled.
    pub fn detailed_snapshot(&self) -> Result<DetailedCacheSnapshot, Error> {
        self.ensure_open(ErrorOperation::DetailedSnapshot)?;
        let mut snapshot = public_result(
            ErrorOperation::DetailedSnapshot,
            self.runtime.detailed_snapshot(),
        )?;
        snapshot.summary.logical_disk_peak_bytes = self.logical_disk_peak_bytes;
        Ok(snapshot)
    }

    /// Stops on Tokio's blocking pool and makes the next open a cold start.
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

    /// Publishes a clean recovery image on Tokio's blocking pool. Calling this
    /// method immediately rejects new operations through every shared handle;
    /// unique [`Arc`] ownership is not required. Accepted mutations and their
    /// submitted writes are fenced before the image is frozen. The first close
    /// call wins and continues even if the returned future is dropped.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unavailable`](crate::ErrorKind::Unavailable) if close already started,
    /// or a structured runtime, worker, filesystem, or device failure with
    /// [`ErrorOperation::CloseWarm`](ErrorOperation::CloseWarm). A failed warm close does
    /// not publish a recoverable image.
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
            guard.finish(&result, crate::RequestOutcome::Accepted);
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
            let logger = self.logger.clone();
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
                log_cache_close(&logger, &path, mode, started.elapsed(), &result);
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
        StartupMode::Cold => anonymous_index_backing_name(),
        StartupMode::Warm => "file_private_mmap",
    }
}

const fn anonymous_index_backing_name() -> &'static str {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        "anonymous_mmap"
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        "heap"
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
        StartupMode::Warm => RECOVERY_IMAGE_INDEX_OFFSET.saturating_add(index_bytes),
    }
}

fn elapsed_micros(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX)
}

fn log_cache_close(
    logger: &Logger,
    path: &Path,
    mode: &'static str,
    elapsed: Duration,
    result: &io::Result<()>,
) {
    match result {
        Ok(()) => logforth_core::info!(
            logger,
            [
                "category" = "lifecycle",
                "event" = "cache_closed",
                "path" = kv::display(path.display()),
                "mode" = mode,
                "elapsed_us" = elapsed_micros(elapsed),
            ],
            "cache closed"
        ),
        Err(error) => logforth_core::error!(
            logger,
            [
                "category" = "lifecycle",
                "event" = "cache_close_failed",
                "path" = kv::display(path.display()),
                "mode" = mode,
                "elapsed_us" = elapsed_micros(elapsed),
                "error" = kv::display(&error),
            ],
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
    let mix = counter ^ u64::from(std::process::id()).rotate_left(32);
    for (target, source) in bytes[8..].iter_mut().zip(mix.to_le_bytes()) {
        *target ^= source;
    }
    PersistentId::from_bytes(bytes).unwrap_or_else(|| {
        PersistentId::from_bytes(counter.max(1).to_le_bytes().repeat(2).try_into().unwrap())
            .expect("non-zero counter produces a cache identity")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_send_sync<T: Send + Sync>() {}

    #[test]
    fn public_cache_and_values_are_send_and_sync() {
        assert_send_sync::<Cache>();
        assert_send_sync::<Value>();
    }
}
