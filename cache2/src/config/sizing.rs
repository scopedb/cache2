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

//! Pure deterministic configuration sizing from explicit resource budgets.

use std::io;
use std::time::Duration;

use crate::StatsOptions;
use crate::config::CacheConfig;
use crate::config::StorageLayout;
use crate::config::invalid_config;
use crate::config::runtime::CachePolicy;
use crate::config::runtime::IoEngineOptions;
use crate::config::runtime::IoMode;
use crate::config::runtime::MAX_WRITE_FLUSH_THRESHOLD_BYTES;
use crate::config::runtime::PosixIoOptions;
use crate::config::runtime::ReadAdmission;
use crate::config::runtime::RuntimeOptions;
use crate::config::storage::DEFAULT_AVG_KEY_BYTES;
use crate::config::storage::DEFAULT_AVG_VALUE_BYTES;
use crate::config::storage::DEFAULT_REGION_SIZE;
use crate::config::storage::MIN_INDEX_SLOTS;
use crate::config::storage::estimate_region_entries;
use crate::config::storage::format_v2_record_stride;
use crate::error::Error;
use crate::error::ErrorOperation;
use crate::error::from_io;
use crate::io::file::DIRECT_IO_ALIGNMENT;
use crate::managed_memory::BUFFER_ALIGNMENT;
use crate::memory::DEFAULT_L1_ENTRY_LIMIT;
use crate::memory::HIGH_HIT_RATE_L1_ENTRY_LIMIT;
use crate::memory::MEMORY_ENTRY_OVERHEAD_BYTES;
use crate::region::index::packed::MAX_PACKED_REGION_COUNT;
use crate::region::index::packed::MAX_PACKED_REGION_SIZE;
use crate::region::index::packed::record_size_class;
use crate::region::index::packed::record_size_class_upper_bound;
use crate::region::record::MAX_KEY_SIZE;
use crate::region::record::PAGE_ALIGN_RECORD_THRESHOLD;
use crate::region::record::RECORD_ALIGNMENT;
use crate::region::record::codec::required_record_bytes;
use crate::stats::recording::Recorder;

const MIB: usize = 1024 * 1024;
const TIB: u64 = 1024 * 1024 * 1024 * 1024;
const DEFAULT_CONCURRENCY: usize = 16;
const TIGHT_MEMORY_THRESHOLD_BYTES: usize = 128 * MIB;
const REGION_BUDGET_DIVISOR: usize = 8;
const MULTI_RECLAIM_CAPACITY_THRESHOLD_BYTES: u64 = 3 * TIB;
const MAX_L1_MEMORY_PERCENT: u8 = 80;
const DEFAULT_L1_MEMORY_PERCENT: u8 = 25;
const MAX_PLANNED_L1_SHARDS: usize = 64;
const TARGET_L1_SHARD_BYTES: usize = 8 * MIB;
const MIN_AUTO_L1_ENTRIES: usize = 16;
const PLANNED_READ_WAIT_TIMEOUT: Duration = Duration::from_millis(2);
const PLANNED_READ_MAX_WAITERS: usize = 16;

const MIN_PLANNED_REGION_SIZE: u64 = DEFAULT_REGION_SIZE / 16;
const REGION_SIZE_LADDER: [u64; 5] = [
    DEFAULT_REGION_SIZE,
    DEFAULT_REGION_SIZE / 2,
    DEFAULT_REGION_SIZE / 4,
    DEFAULT_REGION_SIZE / 8,
    MIN_PLANNED_REGION_SIZE,
];

/// Explicit resource budgets and workload parameters for [`CacheConfig::plan`].
///
/// Sizing is purely deterministic from these inputs and never inspects host
/// hardware, `/proc`, cgroups, or the filesystem. Start with [`Self::new`] and
/// customize with chainable setters or public fields. Each setter returns a
/// new copy. Pass the result to [`CacheConfig::plan`].
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SizingOptions {
    /// Maximum total cache-owned disk usage in bytes, covering the data file,
    /// state file, and both recovery images
    /// ([`StorageLayout::peak_disk_bytes`]).
    pub disk_budget_bytes: u64,
    /// Maximum cache-managed memory limit in bytes
    /// ([`RuntimeOptions::managed_memory_limit_bytes`]).
    pub memory_budget_bytes: usize,
    /// Expected average key size in bytes (at most 4 KiB). Defaults to 32.
    pub avg_key_bytes: usize,
    /// Expected average value size in bytes, used to estimate index density.
    /// Defaults to 16 KiB. Larger records must still fit in one Region.
    pub avg_value_bytes: usize,
    /// Largest value that must fit with any valid key. Defaults to `None`.
    /// This sizes Regions without imposing a write limit. The planner caps
    /// the estimated average at this size when it is smaller.
    pub max_value_bytes: Option<usize>,
    /// Expected peak concurrent L2 operations. Defaults to 16. The planner
    /// budgets read buffers using average record sizes up to this concurrency
    /// and the selected read pool's capacity. Larger or retained values can
    /// still exhaust the managed-memory budget.
    pub concurrency: usize,
    /// Record I/O mode. Defaults to [`IoMode::Direct`] on Linux and
    /// [`IoMode::Buffered`] on other platforms.
    pub io_mode: IoMode,
    /// Statistics charged to the managed-memory budget. Disabled by default.
    pub stats: StatsOptions,
    /// Optional target percentage of [`Self::memory_budget_bytes`] allocated to
    /// L1 retained bytes (`0..=80`). `Some(0)` disables L1; `None` selects an
    /// automatic share and disables L1 under tight memory or oversized entries.
    /// Even when a nonzero percentage is requested, L1 falls back to `0` if the
    /// expected entry charge exceeds the 1 MiB L1 limit or if `>= 256 KiB`
    /// entries cannot fit at least 16 entries in L1.
    pub l1_memory_percent: Option<u8>,
}

impl SizingOptions {
    /// Creates sizing inputs with explicit disk and managed-memory budgets.
    pub const fn new(disk_budget_bytes: u64, memory_budget_bytes: usize) -> Self {
        Self {
            disk_budget_bytes,
            memory_budget_bytes,
            avg_key_bytes: DEFAULT_AVG_KEY_BYTES,
            avg_value_bytes: DEFAULT_AVG_VALUE_BYTES,
            max_value_bytes: None,
            concurrency: DEFAULT_CONCURRENCY,
            io_mode: default_sizing_io_mode(),
            stats: StatsOptions::DEFAULT,
            l1_memory_percent: None,
        }
    }

    /// Sets the expected average key size in bytes (at most 4 KiB).
    pub const fn avg_key_bytes(mut self, bytes: usize) -> Self {
        self.avg_key_bytes = bytes;
        self
    }

    /// Sets the expected average value size in bytes.
    pub const fn avg_value_bytes(mut self, bytes: usize) -> Self {
        self.avg_value_bytes = bytes;
        self
    }

    /// Reserves room for a value of this size and a maximum-length key.
    ///
    /// Use this for occasional large values while keeping the average size
    /// representative of the records that occupy index slots.
    pub const fn max_value_bytes(mut self, bytes: usize) -> Self {
        self.max_value_bytes = Some(bytes);
        self
    }

    /// Sets the expected peak concurrent L2 operations.
    pub const fn concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency;
        self
    }

    /// Selects buffered or direct record I/O.
    pub const fn io_mode(mut self, io_mode: IoMode) -> Self {
        self.io_mode = io_mode;
        self
    }

    /// Configures statistics for new caches and clean restarts.
    pub const fn stats(mut self, stats: StatsOptions) -> Self {
        self.stats = stats;
        self
    }

    /// Disables L1 so that all hits come from L2.
    ///
    /// L2 can still serve buffered writes without disk I/O.
    pub const fn without_l1(mut self) -> Self {
        self.l1_memory_percent = Some(0);
        self
    }

    /// Sets the target percentage of [`Self::memory_budget_bytes`] reserved for
    /// L1 retained bytes (`0..=80`). Falls back to `0` when the expected entry
    /// charge exceeds the 1 MiB L1 cap or when `>= 256 KiB` entries have less
    /// than `16` average entries of L1 budget.
    pub const fn l1_memory_percent(mut self, percent: u8) -> Self {
        self.l1_memory_percent = Some(percent);
        self
    }

    fn max_record_bytes(self) -> io::Result<u64> {
        let Some(bytes) = self.max_value_bytes else {
            return Ok(0);
        };
        required_record_bytes(MAX_KEY_SIZE, bytes)
            .map(u64::from)
            .map_err(|_| invalid_config("maximum value and key exceed the 32 MiB Region limit"))
    }
}

const fn default_sizing_io_mode() -> IoMode {
    if cfg!(target_os = "linux") {
        IoMode::Direct
    } else {
        IoMode::Buffered
    }
}

impl CacheConfig {
    /// Computes a validated configuration purely from explicit disk, memory,
    /// and workload inputs without inspecting host hardware or opening files.
    ///
    /// Every returned configuration satisfies both:
    /// - `config.storage().peak_disk_bytes() <= sizing.disk_budget_bytes`
    /// - `config.minimum_memory_bytes() <= config.runtime().managed_memory_limit_bytes <=
    ///   sizing.memory_budget_bytes`
    ///
    /// New caches prefer 32 MiB Regions and step down for smaller budgets.
    /// Within a layout, the planner fits buffers for average-sized L2 reads
    /// before adding append shards, extra reclaim workers, and L1 capacity.
    /// It can select [`ReadAdmission::Wait`] when memory permits and
    /// [`CachePolicy::HighHitRate`] for large L1 entries. Check
    /// [`Self::runtime`] for the selected policies.
    ///
    /// On a clean restart, [`Cache::open`](crate::Cache::open) keeps the saved
    /// layout and fits runtime resources to the new budgets. If the saved
    /// layout cannot fit, open fails without discarding the clean image.
    /// Use [`Self::new`] to require an exact layout.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorOperation::BuildConfig`] with
    /// [`ErrorKind::InvalidInput`](crate::ErrorKind::InvalidInput) when the inputs are invalid
    /// or the budgets fall below the physical minimum, or
    /// [`ErrorKind::Unsupported`](crate::ErrorKind::Unsupported) when [`IoMode::Direct`] is
    /// requested on a non-Linux platform.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn example() -> Result<(), cache2::Error> {
    /// use cache2::Cache;
    /// use cache2::CacheConfig;
    /// use cache2::SizingOptions;
    ///
    /// let sizing = SizingOptions::new(500 * 1024 * 1024 * 1024, 1024 * 1024 * 1024);
    /// let config = CacheConfig::plan(sizing)?;
    /// let cache = Cache::open("cache.data", config).await?;
    /// # cache.close_fast().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn plan(mut sizing: SizingOptions) -> Result<Self, Error> {
        if let Some(max) = sizing.max_value_bytes {
            sizing.avg_value_bytes = sizing.avg_value_bytes.min(max);
        }
        let mut config =
            plan_inner(sizing).map_err(|error| from_io(ErrorOperation::BuildConfig, error))?;
        config.sizing = Some(sizing);
        Ok(config)
    }

    pub(crate) fn fit_existing(
        &self,
        storage: &StorageLayout,
        available_shards: u32,
    ) -> io::Result<Self> {
        let Some(sizing) = self.sizing else {
            return Ok(self.clone());
        };
        if self.storage() == storage && self.runtime.append_shards <= available_shards {
            return Ok(self.clone());
        }
        let mut config = fit_runtime(sizing, storage, available_shards)?;
        config.sizing = Some(sizing);
        Ok(config)
    }
}

fn fit_runtime(
    sizing: SizingOptions,
    storage: &StorageLayout,
    available_shards: u32,
) -> io::Result<CacheConfig> {
    if storage.peak_disk_bytes() > sizing.disk_budget_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "existing cache requires {} peak disk bytes, configured {} bytes",
                storage.peak_disk_bytes(),
                sizing.disk_budget_bytes
            ),
        ));
    }
    let (record_bytes, _) = format_v2_record_stride(sizing.avg_key_bytes, sizing.avg_value_bytes)?;
    let required_bytes = record_bytes.max(sizing.max_record_bytes()?);
    let region_size = storage.region_size_bytes();
    if required_bytes > region_size {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "encoded record requires {required_bytes} bytes, existing Region size is {region_size} bytes"
            ),
        ));
    }
    for tight in [false, true] {
        if !tight && sizing.memory_budget_bytes <= TIGHT_MEMORY_THRESHOLD_BYTES {
            continue;
        }
        let workers = WorkerTargets::new(sizing.concurrency, tight);
        let runtime = workers.runtime(sizing, region_size);
        let Ok(base) = CacheConfig::new(storage.clone(), runtime) else {
            continue;
        };
        let headroom = workers.read_headroom(sizing, region_size, record_bytes);
        if sizing.memory_budget_bytes - base.minimum_memory_bytes() < headroom {
            continue;
        }
        return Ok(workers.fit(sizing, base, available_shards, record_bytes, headroom, 0));
    }

    // The memory floor already reserves one full Region for a foreground read.
    let mut workers = WorkerTargets::new(sizing.concurrency, true);
    workers.posix.read_workers = 1;
    CacheConfig::new(storage.clone(), workers.runtime(sizing, region_size))
        .map_err(Error::into_io_error)
}

fn plan_inner(sizing: SizingOptions) -> io::Result<CacheConfig> {
    if sizing.disk_budget_bytes == 0 {
        return Err(invalid_config("disk budget must be non-zero"));
    }
    if sizing.memory_budget_bytes == 0 {
        return Err(invalid_config("memory budget must be non-zero"));
    }
    if sizing.concurrency == 0 {
        return Err(invalid_config("concurrency must be non-zero"));
    }
    // Report invalid recorder settings before the layout search treats
    // rejected candidates as a shortage of memory.
    Recorder::allocation_bytes(sizing.stats)?;
    if let Some(percent) = sizing.l1_memory_percent
        && percent > MAX_L1_MEMORY_PERCENT
    {
        return Err(invalid_config("L1 memory percent must be in 0..=80"));
    }
    if sizing.io_mode == IoMode::Direct && cfg!(not(target_os = "linux")) {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "direct I/O is unavailable on this platform",
        ));
    }

    let (record_bytes, data_stride) =
        format_v2_record_stride(sizing.avg_key_bytes, sizing.avg_value_bytes)?;
    if record_bytes > MAX_PACKED_REGION_SIZE {
        return Err(invalid_config(
            "average encoded record exceeds the 32 MiB maximum Region size",
        ));
    }

    let min_region = sizing
        .max_record_bytes()?
        .next_multiple_of(BUFFER_ALIGNMENT as u64)
        .max(MIN_PLANNED_REGION_SIZE);
    let preferred_min_region = if data_stride.saturating_mul(2) <= MAX_PACKED_REGION_SIZE {
        data_stride.saturating_mul(2)
    } else {
        record_bytes
    };
    let smallest_preferred_region = REGION_SIZE_LADDER
        .into_iter()
        .rev()
        .find(|&size| size >= preferred_min_region)
        .unwrap_or(MAX_PACKED_REGION_SIZE)
        .max(min_region);
    let search = |compact: bool, memory: usize| {
        let max_region = ((memory as u64).min(sizing.disk_budget_bytes)
            / REGION_BUDGET_DIVISOR as u64)
            .max(smallest_preferred_region);
        search_candidates(
            sizing,
            record_bytes,
            data_stride,
            min_region,
            max_region,
            compact,
            memory,
        )
    };
    let memory = sizing.memory_budget_bytes;
    if memory > TIGHT_MEMORY_THRESHOLD_BYTES
        && let Some(standard) = search(false, memory)
    {
        // Keep a viable low-memory layout until the larger pools can support
        // it. Cap this comparison at the transition so extra memory can grow
        // the pools instead of perpetually favoring fewer workers.
        let transition = TIGHT_MEMORY_THRESHOLD_BYTES
            .max(REGION_BUDGET_DIVISOR * smallest_preferred_region as usize);
        // A smaller Region can fill the same disk but hold fewer large
        // values. Full-density slot counts capture that difference.
        let compact_region_limit = (transition / REGION_BUDGET_DIVISOR) as u64;
        if (!disk_full(sizing, standard.storage())
            || standard.storage().region_size_bytes() < compact_region_limit)
            && let Some(compact) = search(true, memory.min(transition))
            && compact.storage().index_slots() > standard.storage().index_slots()
        {
            return Ok(compact);
        }
        return Ok(standard);
    }
    search(true, memory).ok_or_else(|| {
        invalid_config("disk and memory budgets are below the minimum viable cache footprint")
    })
}

fn disk_full(sizing: SizingOptions, storage: &StorageLayout) -> bool {
    sizing.disk_budget_bytes - storage.peak_disk_bytes() < storage.region_size_bytes()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct WorkerTargets {
    posix: PosixIoOptions,
    append_shards: u32,
    read_admission: ReadAdmission,
    tight: bool,
}

impl WorkerTargets {
    fn new(concurrency: usize, tight: bool) -> Self {
        let (read_workers, write_workers, append_shards, read_admission) = if tight {
            (2, 1, 4, ReadAdmission::Immediate)
        } else {
            (
                concurrency.clamp(4, 32),
                (concurrency / 4).clamp(2, 8),
                (concurrency / 4).clamp(1, 8) as u32,
                ReadAdmission::Wait {
                    timeout: PLANNED_READ_WAIT_TIMEOUT,
                    max_waiters: Some(PLANNED_READ_MAX_WAITERS),
                },
            )
        };
        Self {
            posix: PosixIoOptions {
                read_workers,
                write_workers,
                reclaim_workers: 1,
            },
            append_shards,
            read_admission,
            tight,
        }
    }

    fn runtime(self, sizing: SizingOptions, region_size: u64) -> RuntimeOptions {
        RuntimeOptions {
            io_engine: IoEngineOptions::Posix(self.posix),
            io_mode: sizing.io_mode,
            stats: sizing.stats,
            read_admission: self.read_admission,
            cache_policy: CachePolicy::LowLatency,
            append_shards: 1,
            l1_capacity_bytes: 0,
            l1_shards: 1,
            managed_memory_limit_bytes: sizing.memory_budget_bytes,
            write_flush_threshold_bytes: ((region_size as usize) / 2)
                .clamp(BUFFER_ALIGNMENT, MAX_WRITE_FLUSH_THRESHOLD_BYTES),
            ..RuntimeOptions::default()
        }
    }

    fn read_headroom(self, sizing: SizingOptions, region_size: u64, record_bytes: u64) -> usize {
        required_dynamic_read_headroom(
            sizing.memory_budget_bytes,
            region_size,
            record_bytes,
            self.posix.read_workers,
            self.read_admission,
        )
    }

    /// Keep the read batch that already fits with one writer and one reclaimer.
    /// The capped allowance used to select storage must not let additional
    /// MemTables or L1 displace buffers once the layout is known.
    fn fit(
        self,
        sizing: SizingOptions,
        base: CacheConfig,
        available_shards: u32,
        record_bytes: u64,
        read_headroom: usize,
        worker_cushion: usize,
    ) -> CacheConfig {
        let region = base.storage().region_size_bytes() as usize;
        let buffer = read_buffer_bytes(record_bytes as u32, sizing.io_mode).min(region);
        let available = sizing.memory_budget_bytes - base.minimum_memory_bytes() + region;
        let target = self.posix.read_workers.min(sizing.concurrency);
        let batch = target.min(available / buffer) * buffer;
        // One Region of read space is already part of the memory floor.
        let read_headroom = read_headroom.max(batch.saturating_sub(region));
        let config = fit_workers(
            base,
            self,
            available_shards,
            read_headroom.max(worker_cushion),
        );
        let mut config = attach_l1(sizing, config, read_headroom, self.tight);
        // Optional write buffer reuse must leave the planned read batch intact.
        config.planned_read_headroom = read_headroom;
        config
    }
}

fn read_buffer_bytes(record_bytes: u32, io_mode: IoMode) -> usize {
    let upper = record_size_class(record_bytes)
        .and_then(record_size_class_upper_bound)
        .expect("validated average record fits a Region") as usize;
    // Small records can start anywhere on a 32-byte boundary. A Direct
    // read includes the prefix back to the start of the first page.
    let prefix = if io_mode == IoMode::Direct && record_bytes < PAGE_ALIGN_RECORD_THRESHOLD {
        DIRECT_IO_ALIGNMENT - RECORD_ALIGNMENT as usize
    } else {
        0
    };
    (upper + prefix).next_multiple_of(BUFFER_ALIGNMENT)
}

fn search_candidates(
    sizing: SizingOptions,
    record_bytes: u64,
    data_stride: u64,
    min_region_size: u64,
    max_region_size: u64,
    tight_topology: bool,
    storage_memory: usize,
) -> Option<CacheConfig> {
    let workers = WorkerTargets::new(sizing.concurrency, tight_topology);
    let build = |region_size| {
        let entries_per_region = estimate_region_entries(region_size, record_bytes, data_stride);
        try_build_candidate(
            sizing,
            region_size,
            entries_per_region,
            record_bytes,
            workers,
            storage_memory,
        )
    };
    let mut best: Option<CacheConfig> = None;
    // A value just over a power of two including its key and header should
    // not force the next power of two's worth of staging buffers.
    for region_size in REGION_SIZE_LADDER
        .into_iter()
        .take_while(|&size| size > min_region_size)
        .chain([min_region_size])
    {
        if region_size < record_bytes || region_size > max_region_size {
            continue;
        }
        let Some(config) = build(region_size) else {
            continue;
        };
        let storage = config.storage();
        // Prefer large Regions on ties.
        if best
            .as_ref()
            .is_some_and(|current| storage.capacity_bytes() <= current.storage().capacity_bytes())
        {
            continue;
        }
        if !disk_full(sizing, storage) {
            best = Some(config);
            continue;
        }

        // A disk-limited 8 MiB Region would reject an 8 MiB chunk. Use tail
        // space for the key and header if we can keep every Region and shard.
        let memory_cap = (storage_memory / REGION_BUDGET_DIVISOR) as u64;
        if sizing.max_value_bytes.is_none()
            && sizing.disk_budget_bytes < storage_memory as u64
            && let Ok((_, padded)) = format_v2_record_stride(MAX_KEY_SIZE, region_size as usize)
            && padded <= memory_cap.min(MAX_PACKED_REGION_SIZE)
            && let Some(larger) = build(padded)
            && larger.storage().region_count() == storage.region_count()
            && larger.runtime().append_shards >= config.runtime().append_shards
        {
            return Some(larger);
        }
        return Some(config);
    }
    best
}

const fn shard_candidates(target: u32) -> [u32; 4] {
    let s1 = target;
    let s2 = if target > 4 {
        4
    } else if target > 2 {
        2
    } else if target > 1 {
        1
    } else {
        0
    };
    let s3 = if s2 > 2 {
        2
    } else if s2 > 1 {
        1
    } else {
        0
    };
    let s4 = if s3 > 1 { 1 } else { 0 };
    [s1, s2, s3, s4]
}

fn try_build_candidate(
    sizing: SizingOptions,
    region_size: u64,
    entries_per_region: u64,
    record_bytes: u64,
    workers: WorkerTargets,
    storage_memory: usize,
) -> Option<CacheConfig> {
    // One append shard and one reclaimer give the capacity ceiling at
    // this read depth. Additional workers must fit the same storage.
    let min_regions = 2;
    let max_regions = u32::try_from(
        (sizing.disk_budget_bytes / region_size).min(u64::from(MAX_PACKED_REGION_COUNT)),
    )
    .ok()?;
    if max_regions < min_regions {
        return None;
    }

    let base_runtime = workers.runtime(sizing, region_size);
    let required_read_headroom = workers.read_headroom(sizing, region_size, record_bytes);
    // Grow the optional tight-budget cushion from genuinely spare memory.
    // Applying it all at once as soon as a layout fits creates a capacity cliff.
    let cushion = if storage_memory <= TIGHT_MEMORY_THRESHOLD_BYTES && entries_per_region > 1 {
        let minimum = build_storage_for_regions(region_size, min_regions, entries_per_region)?;
        let floor = CacheConfig::new(minimum, base_runtime.clone())
            .ok()?
            .minimum_memory_bytes();
        (storage_memory.checked_sub(floor)? / 8).min(4 * MIB)
    } else {
        0
    };
    let base = max_feasible_storage(
        sizing.disk_budget_bytes,
        storage_memory,
        region_size,
        min_regions,
        max_regions,
        entries_per_region,
        &base_runtime,
        required_read_headroom.max(cushion),
    )?;

    Some(workers.fit(
        sizing,
        base,
        u32::MAX,
        record_bytes,
        required_read_headroom,
        cushion,
    ))
}

/// Tries the preferred worker counts without shrinking the chosen layout.
fn fit_workers(
    base: CacheConfig,
    workers: WorkerTargets,
    available_shards: u32,
    required_spare: usize,
) -> CacheConfig {
    let storage = base.storage();
    let max_reclaim = if !workers.tight
        && available_shards >= 2
        && storage.capacity_bytes() >= MULTI_RECLAIM_CAPACITY_THRESHOLD_BYTES
    {
        2
    } else {
        1
    };
    for reclaim_workers in (1..=max_reclaim).rev() {
        let min_shards = reclaim_workers as u32;
        let target_shards = workers.append_shards.max(min_shards).min(available_shards);
        for append_shards in shard_candidates(target_shards) {
            if append_shards <= 1 {
                break;
            }
            let runtime = RuntimeOptions {
                io_engine: IoEngineOptions::Posix(PosixIoOptions {
                    reclaim_workers,
                    ..workers.posix
                }),
                append_shards,
                ..base.runtime().clone()
            };
            if let Ok(config) = CacheConfig::new(storage.clone(), runtime)
                && config.runtime().managed_memory_limit_bytes - config.minimum_memory_bytes()
                    >= required_spare
            {
                return config;
            }
        }
    }
    base
}

fn required_dynamic_read_headroom(
    memory_budget_bytes: usize,
    region_size: u64,
    record_bytes: u64,
    read_workers: usize,
    read_admission: ReadAdmission,
) -> usize {
    let per_read_buf = usize::try_from(record_bytes)
        .unwrap_or(usize::MAX)
        .max(BUFFER_ALIGNMENT)
        .next_multiple_of(BUFFER_ALIGNMENT);
    // Bound the extra allowance while searching for a viable layout.
    // WorkerTargets::fit protects the batch that fits the chosen layout.
    let extra_read_buffers = read_workers
        .saturating_mul(per_read_buf)
        .saturating_sub(region_size as usize)
        .min(memory_budget_bytes / 4);
    match read_admission {
        ReadAdmission::Immediate => extra_read_buffers,
        ReadAdmission::Wait { .. } => {
            let wait_cushion = per_read_buf
                .saturating_mul(read_workers.min(4))
                .min(memory_budget_bytes / 8)
                .max(BUFFER_ALIGNMENT);
            extra_read_buffers.max(wait_cushion)
        }
    }
}

/// Finds the largest `region_count` in `min_regions..=max_regions` that keeps
/// full Format v2 index density while satisfying both the disk budget and the
/// managed-memory budget (including dynamic read headroom).
#[expect(
    clippy::too_many_arguments,
    reason = "internal pure binary-search helper keeps budget invariants explicit"
)]
fn max_feasible_storage(
    disk_budget_bytes: u64,
    memory_budget_bytes: usize,
    region_size: u64,
    min_regions: u32,
    max_regions: u32,
    entries_per_region: u64,
    base_runtime: &RuntimeOptions,
    required_spare_bytes: usize,
) -> Option<CacheConfig> {
    let mut lo = min_regions;
    let mut hi = max_regions;
    let mut best = None;

    while lo <= hi {
        let mid = lo + (hi - lo) / 2;
        let feasible = build_storage_for_regions(region_size, mid, entries_per_region)
            .filter(|layout| layout.peak_disk_bytes() <= disk_budget_bytes)
            .and_then(|layout| {
                let config = CacheConfig::new(layout, base_runtime.clone()).ok()?;
                let spare = memory_budget_bytes.checked_sub(config.minimum_memory_bytes())?;
                (spare >= required_spare_bytes).then_some(config)
            });
        if let Some(config) = feasible {
            best = Some(config);
            if mid == u32::MAX {
                break;
            }
            lo = mid + 1;
        } else {
            if mid == 0 {
                break;
            }
            hi = mid - 1;
        }
    }
    best
}

fn build_storage_for_regions(
    region_size: u64,
    region_count: u32,
    entries_per_region: u64,
) -> Option<StorageLayout> {
    let capacity_bytes = region_size.checked_mul(u64::from(region_count))?;
    let expected_entries = u64::from(region_count).checked_mul(entries_per_region)?;
    let index_slots = usize::try_from(expected_entries.checked_mul(2)?)
        .ok()?
        .max(MIN_INDEX_SLOTS);
    StorageLayout::new(capacity_bytes, region_size, index_slots).ok()
}

fn attach_l1(
    sizing: SizingOptions,
    base_config: CacheConfig,
    required_read_headroom: usize,
    tight_topology: bool,
) -> CacheConfig {
    let storage = base_config.storage();
    let spare_memory = sizing
        .memory_budget_bytes
        .saturating_sub(base_config.minimum_memory_bytes());
    let expected_l1_entry_bytes = sizing
        .avg_key_bytes
        .saturating_add(sizing.avg_value_bytes)
        .saturating_add(MEMORY_ENTRY_OVERHEAD_BYTES);

    // Entries above the 1 MiB HighHitRate cap always bypass L1; never allocate
    // an unusable L1 tier even when a nonzero percentage is requested.
    if expected_l1_entry_bytes > HIGH_HIT_RATE_L1_ENTRY_LIMIT {
        return base_config;
    }

    let need_high_hit_rate = sizing.avg_value_bytes >= DEFAULT_L1_ENTRY_LIMIT
        || expected_l1_entry_bytes > DEFAULT_L1_ENTRY_LIMIT;

    let dynamic_headroom = (spare_memory / 5).max(required_read_headroom);

    let l1_storage_cap = usize::try_from(storage.capacity_bytes()).unwrap_or(usize::MAX);
    let (target_l1, min_l1_floor) = match sizing.l1_memory_percent {
        Some(0) => return base_config,
        Some(percent) => {
            let requested = (u128::from(sizing.memory_budget_bytes as u64) * u128::from(percent)
                / 100) as usize;
            let cap = spare_memory
                .saturating_sub(required_read_headroom)
                .min(l1_storage_cap);
            let floor = if need_high_hit_rate {
                expected_l1_entry_bytes.saturating_mul(MIN_AUTO_L1_ENTRIES)
            } else {
                expected_l1_entry_bytes
            };
            (requested.min(cap), floor)
        }
        None => {
            if tight_topology {
                return base_config;
            }
            let min_admissible = expected_l1_entry_bytes.saturating_mul(MIN_AUTO_L1_ENTRIES);
            let desired = (u128::from(sizing.memory_budget_bytes as u64)
                * u128::from(DEFAULT_L1_MEMORY_PERCENT)
                / 100) as usize;
            let available = spare_memory
                .saturating_sub(dynamic_headroom)
                .min(l1_storage_cap);
            (desired.min(available), min_admissible)
        }
    };

    let mut l1_bytes = align_down(target_l1, BUFFER_ALIGNMENT);
    if l1_bytes < min_l1_floor {
        return base_config;
    }

    for _ in 0..8 {
        if l1_bytes < min_l1_floor {
            return base_config;
        }
        let l1_shards = choose_l1_shards(l1_bytes, expected_l1_entry_bytes, need_high_hit_rate);
        let runtime = RuntimeOptions {
            l1_capacity_bytes: l1_bytes,
            l1_shards,
            cache_policy: if need_high_hit_rate {
                CachePolicy::HighHitRate
            } else {
                CachePolicy::LowLatency
            },
            ..base_config.runtime().clone()
        };

        if let Ok(config) = CacheConfig::new(storage.clone(), runtime)
            && sizing
                .memory_budget_bytes
                .saturating_sub(config.minimum_memory_bytes())
                >= required_read_headroom
        {
            return config;
        }
        // Account for L1 slot/policy metadata while preserving dynamic read headroom.
        let step = (l1_bytes / 10).max(BUFFER_ALIGNMENT);
        l1_bytes = align_down(l1_bytes.saturating_sub(step), BUFFER_ALIGNMENT);
    }

    base_config
}

fn choose_l1_shards(
    l1_bytes: usize,
    expected_l1_entry_bytes: usize,
    need_high_hit_rate: bool,
) -> usize {
    let desired = (l1_bytes / TARGET_L1_SHARD_BYTES).clamp(1, MAX_PLANNED_L1_SHARDS);
    let max_by_entry = if need_high_hit_rate {
        let entry_target =
            expected_l1_entry_bytes.clamp(DEFAULT_L1_ENTRY_LIMIT, HIGH_HIT_RATE_L1_ENTRY_LIMIT);
        let min_shard_bytes = entry_target.saturating_mul(16).max(1);
        (l1_bytes / min_shard_bytes).max(1)
    } else {
        let min_shard_bytes = expected_l1_entry_bytes.max(BUFFER_ALIGNMENT);
        (l1_bytes / min_shard_bytes).max(1)
    };
    prev_power_of_two(desired.min(max_by_entry).clamp(1, MAX_PLANNED_L1_SHARDS))
}

const fn align_down(value: usize, align: usize) -> usize {
    (value / align) * align
}

const fn prev_power_of_two(value: usize) -> usize {
    if value <= 1 {
        1
    } else {
        1_usize << (usize::BITS - 1 - value.leading_zeros())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ErrorKind;
    use crate::region::record::RECORD_HEADER_SIZE;

    const GIB: u64 = 1024 * 1024 * 1024;
    const GIB_USIZE: usize = 1024 * 1024 * 1024;

    fn assert_invariants(sizing: SizingOptions, config: &CacheConfig) {
        assert!(
            config.storage().peak_disk_bytes() <= sizing.disk_budget_bytes,
            "peak_disk_bytes {} exceeded disk_budget_bytes {}",
            config.storage().peak_disk_bytes(),
            sizing.disk_budget_bytes
        );
        assert!(
            config.runtime().managed_memory_limit_bytes <= sizing.memory_budget_bytes,
            "managed_memory_limit_bytes {} exceeded memory_budget_bytes {}",
            config.runtime().managed_memory_limit_bytes,
            sizing.memory_budget_bytes
        );
        assert!(
            config.minimum_memory_bytes() <= config.runtime().managed_memory_limit_bytes,
            "minimum_memory_bytes {} exceeded limit {}",
            config.minimum_memory_bytes(),
            config.runtime().managed_memory_limit_bytes
        );
        assert_eq!(config.runtime().io_mode, sizing.io_mode);
        let (record_bytes, data_stride) =
            format_v2_record_stride(sizing.avg_key_bytes, sizing.avg_value_bytes).unwrap();
        let per_region = estimate_region_entries(
            config.storage().region_size_bytes(),
            record_bytes,
            data_stride,
        );
        let expected_slots = usize::try_from(
            u64::from(config.storage().region_count())
                .checked_mul(per_region)
                .unwrap()
                .checked_mul(2)
                .unwrap(),
        )
        .unwrap()
        .max(MIN_INDEX_SLOTS);
        assert_eq!(
            config.storage().index_slots(),
            expected_slots,
            "planned config must keep full Format v2 index density without empty shell files"
        );
        if matches!(config.runtime().read_admission, ReadAdmission::Wait { .. }) {
            let spare = config
                .runtime()
                .managed_memory_limit_bytes
                .saturating_sub(config.minimum_memory_bytes());
            assert!(
                spare >= BUFFER_ALIGNMENT,
                "ReadAdmission::Wait must retain dynamic read headroom, got {spare} bytes"
            );
        }
    }

    #[test]
    fn saved_layout_fits_at_the_one_reader_memory_floor() {
        let stats = StatsOptions {
            io_latency: true,
            request_counters: true,
            ..StatsOptions::default()
        };
        let sizing = SizingOptions::new(GIB, 512 * MIB)
            .io_mode(IoMode::Buffered)
            .stats(stats);
        let original = CacheConfig::plan(sizing).unwrap();
        let storage = original.storage();
        assert_eq!(storage.region_size_bytes(), DEFAULT_REGION_SIZE);
        let minimum = RuntimeOptions {
            io_engine: IoEngineOptions::Posix(PosixIoOptions {
                read_workers: 1,
                write_workers: 1,
                reclaim_workers: 1,
            }),
            append_shards: 1,
            l1_capacity_bytes: 0,
            l1_shards: 1,
            stats,
            ..RuntimeOptions::default()
        };
        let floor = CacheConfig::new(storage.clone(), minimum)
            .unwrap()
            .minimum_memory_bytes();
        let reopen = |memory_budget_bytes| {
            let config = CacheConfig::plan(SizingOptions {
                memory_budget_bytes,
                ..sizing
            })
            .unwrap();
            config.fit_existing(storage, 1)
        };
        let fitted = reopen(floor).unwrap();
        assert_eq!(fitted.storage(), storage);
        assert_eq!(fitted.runtime().stats, stats);
        assert_eq!(fitted.minimum_memory_bytes(), floor);
        assert_eq!(fitted.runtime().l1_capacity_bytes, 0);
        assert_eq!(
            reopen(floor - 1).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn tight_container_budgets_step_down_cleanly() {
        for (disk, mem) in [
            (512 * 1024 * 1024_u64, 32 * MIB),
            (10 * GIB, 32 * MIB),
            (2 * GIB, 64 * MIB),
            (10 * GIB, 128 * MIB),
        ] {
            let sizing = SizingOptions::new(disk, mem).io_mode(IoMode::Buffered);
            let config = CacheConfig::plan(sizing).unwrap();
            assert_invariants(sizing, &config);
            assert_eq!(config.runtime().l1_capacity_bytes, 0);
            assert!(config.storage().region_size_bytes() <= 16 * 1024 * 1024);
            assert!(config.runtime().append_shards <= 4);
            assert_eq!(
                config.runtime().io_engine,
                IoEngineOptions::Posix(PosixIoOptions {
                    read_workers: 2,
                    write_workers: 1,
                    reclaim_workers: 1,
                })
            );
        }
    }

    #[test]
    fn increasing_memory_preserves_capacity_up_to_whole_region_rounding() {
        for (disk, value, concurrency) in [
            (500 * GIB, 64 * 1024, 16),
            (TIB, 16 * 1024, 32),
            (4 * TIB, 256 * 1024, 16),
            (4 * TIB, 4 * MIB, 16),
            (4 * TIB, 16 * MIB, 16),
        ] {
            let mut previous = 0;
            for memory_mib in [
                112, 128, 129, 144, 152, 160, 176, 192, 224, 255, 256, 304, 320, 384, 512,
            ] {
                let sizing = SizingOptions::new(disk, memory_mib * MIB)
                    .avg_value_bytes(value)
                    .concurrency(concurrency)
                    .io_mode(IoMode::Buffered);
                let config = CacheConfig::plan(sizing).unwrap();
                assert_invariants(sizing, &config);
                let storage = config.storage();
                let capacity = storage.capacity_bytes();
                // Disk rounding can account for less than one Region.
                if capacity < previous {
                    assert!(
                        previous - capacity < storage.region_size_bytes()
                            && disk - storage.peak_disk_bytes() < storage.region_size_bytes(),
                        "{memory_mib} MiB, value={value}: capacity fell from {previous} to {capacity}"
                    );
                }
                previous = capacity;
            }
        }
    }

    #[test]
    fn tight_budget_growth_preserves_the_estimated_working_set() {
        for (disk, value, concurrency, before, after) in [
            (500 * GIB, 64 * 1024, 16, 14, 15),
            (4 * TIB, 16 * MIB, 16, 106, 107),
            (TIB, 8 * MIB, 16, 128, 129),
            (TIB, 2 * MIB, 32, 128, 129),
        ] {
            let plan = |memory_mib| {
                let sizing = SizingOptions::new(disk, memory_mib * MIB)
                    .avg_value_bytes(value)
                    .concurrency(concurrency)
                    .io_mode(IoMode::Buffered);
                let config = CacheConfig::plan(sizing).unwrap();
                assert_invariants(sizing, &config);
                config
            };
            let smaller = plan(before);
            let larger = plan(after);
            // Smaller Regions can consume more disk while holding fewer
            // values. Compare the full-density entry counts as well.
            assert!(larger.storage().index_slots() >= smaller.storage().index_slots());
        }
    }

    #[test]
    fn increasing_disk_budget_never_breaks_planning_or_headroom() {
        let cases = [
            (32 * MIB, 16, 16 * 1024, [10 * GIB, 4 * TIB, u64::MAX]),
            (64 * MIB, 16, 16 * 1024, [10 * GIB, 4 * TIB, u64::MAX]),
            (256 * MIB, 16, 16 * 1024, [500 * GIB, 32 * TIB, u64::MAX]),
            (256 * MIB, 4, 16 * 1024, [3 * TIB, 4 * TIB, u64::MAX]),
            (520 * MIB, 16, 256 * 1024, [3584 * GIB, 4 * TIB, u64::MAX]),
            (GIB_USIZE, 16, 16 * 1024, [500 * GIB, 4 * TIB, u64::MAX]),
        ];
        for (mem, concurrency, avg_val, disks) in cases {
            let mut prev_capacity = 0_u64;
            for disk in disks {
                let sizing = SizingOptions::new(disk, mem)
                    .avg_value_bytes(avg_val)
                    .concurrency(concurrency)
                    .io_mode(IoMode::Buffered);
                let config = CacheConfig::plan(sizing).unwrap_or_else(|error| {
                    panic!("({disk}, {mem}, c={concurrency}, v={avg_val}) failed: {error}")
                });
                assert_invariants(sizing, &config);
                assert!(
                    config.storage().capacity_bytes() >= prev_capacity,
                    "capacity shrank when disk budget grew for mem={mem}, c={concurrency}, v={avg_val}, disk={disk}: {} < {prev_capacity}",
                    config.storage().capacity_bytes()
                );
                prev_capacity = config.storage().capacity_bytes();
            }
        }
    }

    #[test]
    fn standard_and_multi_tb_matrix_satisfies_both_hard_bounds() {
        let cases = [
            (
                "500GiB_16KiB_1GiB",
                SizingOptions::new(500 * GIB, GIB_USIZE).avg_value_bytes(16 * 1024),
            ),
            (
                "1TiB_64KiB_2GiB",
                SizingOptions::new(TIB, 2 * GIB_USIZE).avg_value_bytes(64 * 1024),
            ),
            (
                "4TiB_256KiB_4GiB_no_l1",
                SizingOptions::new(4 * TIB, 4 * GIB_USIZE)
                    .avg_value_bytes(256 * 1024)
                    .without_l1(),
            ),
            (
                "4TiB_256KiB_8GiB_with_l1",
                SizingOptions::new(4 * TIB, 8 * GIB_USIZE).avg_value_bytes(256 * 1024),
            ),
            (
                "4TiB_4MiB_4GiB",
                SizingOptions::new(4 * TIB, 4 * GIB_USIZE).avg_value_bytes(4 * 1024 * 1024),
            ),
            (
                "10TiB_64KiB_8GiB",
                SizingOptions::new(10 * TIB, 8 * GIB_USIZE)
                    .avg_value_bytes(64 * 1024)
                    .concurrency(32),
            ),
            (
                "10TiB_64KiB_2GiB_memory_capped_disk",
                SizingOptions::new(10 * TIB, 2 * GIB_USIZE).avg_value_bytes(64 * 1024),
            ),
            (
                "4GiB_10MiB_64MiB_single_record_region_fallback",
                SizingOptions::new(4 * GIB, 64 * MIB).avg_value_bytes(10 * 1024 * 1024),
            ),
        ];

        for (name, sizing) in cases {
            let sizing = sizing.io_mode(IoMode::Buffered);
            let config = CacheConfig::plan(sizing)
                .unwrap_or_else(|error| panic!("case {name} failed: {error}"));
            assert_invariants(sizing, &config);
            assert_eq!(config, CacheConfig::plan(sizing).unwrap(), "{name}");
        }
    }

    #[test]
    fn four_tb_256k_l1_and_without_l1_modes_behave_as_designed() {
        let no_l1 = SizingOptions::new(4 * TIB, 4 * GIB_USIZE)
            .avg_value_bytes(256 * 1024)
            .io_mode(IoMode::Buffered)
            .without_l1();
        let cfg_no_l1 = CacheConfig::plan(no_l1).unwrap();
        assert_invariants(no_l1, &cfg_no_l1);
        assert_eq!(cfg_no_l1.runtime().l1_capacity_bytes, 0);
        assert_eq!(
            cfg_no_l1.runtime().io_engine,
            IoEngineOptions::Posix(PosixIoOptions {
                read_workers: 16,
                write_workers: 4,
                reclaim_workers: 2,
            })
        );
        assert_eq!(
            cfg_no_l1.runtime().read_admission,
            ReadAdmission::Wait {
                timeout: Duration::from_millis(2),
                max_waiters: Some(16),
            }
        );

        let with_l1 = SizingOptions::new(4 * TIB, 8 * GIB_USIZE)
            .avg_value_bytes(256 * 1024)
            .io_mode(IoMode::Buffered);
        let cfg_with_l1 = CacheConfig::plan(with_l1).unwrap();
        assert_invariants(with_l1, &cfg_with_l1);
        assert!(cfg_with_l1.runtime().l1_capacity_bytes > 0);
        assert_eq!(cfg_with_l1.runtime().cache_policy, CachePolicy::HighHitRate);
        let shard_bytes = cfg_with_l1.runtime().l1_capacity_bytes / cfg_with_l1.runtime().l1_shards;
        assert!(shard_bytes / 16 >= 256 * 1024 + 32 + MEMORY_ENTRY_OVERHEAD_BYTES);

        // Oversized (> 1 MiB) average chunks automatically disable L1.
        let huge_chunks = SizingOptions::new(4 * TIB, 8 * GIB_USIZE)
            .avg_value_bytes(4 * 1024 * 1024)
            .io_mode(IoMode::Buffered);
        let cfg_huge = CacheConfig::plan(huge_chunks).unwrap();
        assert_invariants(huge_chunks, &cfg_huge);
        assert_eq!(cfg_huge.runtime().l1_capacity_bytes, 0);
    }

    #[test]
    fn explicit_l1_percent_enforces_entry_cap_and_admissible_floor() {
        // 2 MiB values exceed the 1 MiB HighHitRate L1 entry cap, so even an
        // explicit 50% L1 request must degrade to L1 = 0.
        let oversized = SizingOptions::new(100 * GIB, 4 * GIB_USIZE)
            .avg_value_bytes(2 * 1024 * 1024)
            .l1_memory_percent(50)
            .io_mode(IoMode::Buffered);
        let cfg_oversized = CacheConfig::plan(oversized).unwrap();
        assert_invariants(oversized, &cfg_oversized);
        assert_eq!(cfg_oversized.runtime().l1_capacity_bytes, 0);

        // 5% of 64 MiB is ~3.2 MiB, which is below 16 * (256 KiB + 32 + 64), so
        // 256 KiB values would 100% bypass L1; must degrade to L1 = 0.
        let undersized = SizingOptions::new(10 * GIB, 64 * MIB)
            .avg_value_bytes(256 * 1024)
            .l1_memory_percent(5)
            .io_mode(IoMode::Buffered);
        let cfg_undersized = CacheConfig::plan(undersized).unwrap();
        assert_invariants(undersized, &cfg_undersized);
        assert_eq!(cfg_undersized.runtime().l1_capacity_bytes, 0);
    }

    #[test]
    fn automatic_l1_disables_when_below_minimum_admissible_floor() {
        let sizing = SizingOptions::new(200 * GIB, 200 * MIB)
            .avg_value_bytes(512 * 1024)
            .io_mode(IoMode::Buffered);
        let config = CacheConfig::plan(sizing).unwrap();
        assert_invariants(sizing, &config);
        if config.runtime().l1_capacity_bytes > 0 {
            let entry_bytes = 512 * 1024 + 32 + MEMORY_ENTRY_OVERHEAD_BYTES;
            let shard_bytes = config.runtime().l1_capacity_bytes / config.runtime().l1_shards;
            assert!(shard_bytes / 16 >= entry_bytes);
        }
    }

    #[test]
    fn maximum_value_accounts_for_the_key_and_caps_the_default_average() {
        let sizing = SizingOptions::new(GIB, 512 * MIB).io_mode(IoMode::Buffered);
        let largest = MAX_PACKED_REGION_SIZE as usize - MAX_KEY_SIZE - RECORD_HEADER_SIZE;
        let config = CacheConfig::plan(sizing.max_value_bytes(largest)).unwrap();
        assert_eq!(config.storage().region_size_bytes(), MAX_PACKED_REGION_SIZE);
        for too_large in [largest + 1, usize::MAX] {
            let error = CacheConfig::plan(sizing.max_value_bytes(too_large)).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidInput);
            assert_eq!(error.operation(), ErrorOperation::BuildConfig);
        }

        let small = sizing.max_value_bytes(4096);
        let implicit = CacheConfig::plan(small).unwrap();
        let explicit = CacheConfig::plan(small.avg_value_bytes(4096)).unwrap();
        assert_eq!(implicit.storage(), explicit.storage());
    }

    #[test]
    fn budgets_below_physical_floor_return_invalid_input() {
        let invalid_cases = [
            SizingOptions::new(0, 64 * MIB),
            SizingOptions::new(512 * 1024 * 1024, 0),
            SizingOptions::new(512 * 1024 * 1024, 8 * MIB),
            SizingOptions::new(512 * 1024 * 1024, 11 * MIB),
            SizingOptions::new(1024 * 1024, 64 * MIB),
            SizingOptions::new(512 * 1024 * 1024, 64 * MIB).concurrency(0),
            SizingOptions::new(512 * 1024 * 1024, 64 * MIB).avg_key_bytes(4097),
            SizingOptions::new(512 * 1024 * 1024, 64 * MIB).avg_value_bytes(32 * 1024 * 1024),
            SizingOptions::new(16 * 1024 * 1024, 64 * MIB).max_value_bytes(8 * MIB),
            SizingOptions::new(512 * 1024 * 1024, 64 * MIB).l1_memory_percent(81),
        ];
        for sizing in invalid_cases {
            let error = CacheConfig::plan(sizing.io_mode(IoMode::Buffered)).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidInput, "{sizing:?}");
            assert_eq!(error.operation(), ErrorOperation::BuildConfig, "{sizing:?}");
        }
    }

    #[test]
    fn unbounded_cgroup_memory_caps_planned_l1_to_storage_capacity() {
        for sizing in [
            SizingOptions::new(10 * GIB, usize::MAX).io_mode(IoMode::Buffered),
            SizingOptions::new(10 * GIB, usize::MAX)
                .l1_memory_percent(25)
                .io_mode(IoMode::Buffered),
        ] {
            let config = CacheConfig::plan(sizing).unwrap();
            assert_invariants(sizing, &config);
            assert!(
                (config.runtime().l1_capacity_bytes as u64) <= config.storage().capacity_bytes(),
                "planned L1 capacity {} must not exceed storage capacity {}",
                config.runtime().l1_capacity_bytes,
                config.storage().capacity_bytes()
            );
        }
    }
}
