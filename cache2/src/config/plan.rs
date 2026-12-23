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

//! Hardware- and workload-aware scale-sizing configuration planner.

use std::fmt;
use std::io;
use std::time::Duration;

use crate::config::CacheConfig;
use crate::config::StorageLayout;
use crate::config::hardware::HostResources;
use crate::config::invalid_config;
use crate::config::runtime::CachePolicy;
use crate::config::runtime::CheckpointOptions;
use crate::config::runtime::FillControlOptions;
use crate::config::runtime::FillLimits;
use crate::config::runtime::IoEngineOptions;
use crate::config::runtime::IoMode;
use crate::config::runtime::IoPoolTopology;
use crate::config::runtime::IoUringOptions;
use crate::config::runtime::IoUringPoolOptions;
use crate::config::runtime::PosixIoOptions;
use crate::config::runtime::ReadAdmission;
use crate::config::runtime::RuntimeOptions;
use crate::config::runtime::runtime_topology_memory_bytes;
use crate::config::storage::StorageOptions;
use crate::error::Error;
use crate::error::ErrorOperation;
use crate::error::from_io;
use crate::io::fill_control::FillController;
use crate::managed_memory::BUFFER_ALIGNMENT;
use crate::memory::MemoryStore;
use crate::region::index::packed::MAX_PACKED_REGION_COUNT;
use crate::region::index::packed::MAX_PACKED_REGION_SIZE;
use crate::region::runtime_fixed_memory_breakdown;
use crate::region::staging::AppendStaging;
use crate::stats::recording::Recorder;

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const GIB: u64 = 1024 * MIB;
const TIB: u64 = 1024 * GIB;

const MIN_AUTO_L1_BYTES: u64 = 4 * MIB;
const MAX_AUTO_L1_BYTES: u64 = 16 * GIB;
const MAX_AUTO_L1_WITHOUT_RAM_BYTES: u64 = 256 * MIB;
const MAX_AUTO_READ_HEADROOM_BYTES: u64 = GIB;

const NVME_FILL_BYTES_PER_SEC: u64 = GIB;
const CLOUD_BLOCK_FILL_BYTES_PER_SEC: u64 = 256 * MIB;
const NVME_CHECKPOINT_BYTES_PER_SEC: u64 = 256 * MIB;
const CLOUD_CHECKPOINT_BYTES_PER_SEC: u64 = 128 * MIB;

/// Expected average encoded entry size profile used to size the fixed L2 index.
///
/// Explicitly selecting a workload profile avoids silently assuming 16 KiB per
/// entry on larger columnar chunks (which over-allocates index memory and
/// recovery images by 4x at 64 KiB) or under-sizing the index for small objects.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum WorkloadProfile {
    /// Small objects averaging 16 KiB per live entry.
    SmallObjects16KiB,
    /// Columnar chunks or medium pages averaging 64 KiB per live entry.
    Columnar64KiB,
    /// Large blobs or row groups averaging 256 KiB per live entry.
    LargeBlobs256KiB,
    /// Explicit average live entry size in bytes.
    Custom {
        /// Expected average bytes per live entry on L2.
        ///
        /// Must be positive and no larger than the 32 MiB maximum Region size.
        avg_entry_bytes: u64,
    },
}

impl WorkloadProfile {
    /// Returns the average live entry size in bytes represented by this profile.
    pub const fn avg_entry_bytes(self) -> u64 {
        match self {
            Self::SmallObjects16KiB => 16 * KIB,
            Self::Columnar64KiB => 64 * KIB,
            Self::LargeBlobs256KiB => 256 * KIB,
            Self::Custom { avg_entry_bytes } => avg_entry_bytes,
        }
    }
}

/// Backing storage class used to select I/O mode, timeouts, concurrency, and
/// fill-control defaults.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum StorageMedia {
    /// Local NVMe SSD: `IoMode::Direct` on Linux (`IoMode::Buffered`
    /// elsewhere), high read/write parallelism, 500 ms lookaside read timeout,
    /// `FillControlOptions::Adaptive` rate limits, and background checkpoints
    /// enabled.
    LocalNvme,
    /// Network-attached cloud block volume (e.g. EBS/Hyperdisk):
    /// `IoMode::Direct` on Linux (`IoMode::Buffered` elsewhere), moderate
    /// concurrency and fill caps, 1 s read timeout, and background checkpoints
    /// enabled.
    CloudBlockVolume,
    /// General buffered filesystem: `IoMode::Buffered`, conservative
    /// concurrency, 2 s read timeout, and background checkpoints enabled.
    BufferedFs,
}

/// Preferred I/O execution backend for planned configurations.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub enum IoBackendPreference {
    /// Portable worker-backed positioned I/O ([`IoEngineOptions::Posix`]).
    #[default]
    Posix,
    /// Experimental Linux `io_uring` backend ([`IoEngineOptions::IoUring`]).
    ///
    /// Planning with this backend fails with
    /// [`ErrorKind::Unsupported`](crate::ErrorKind::Unsupported) unless the
    /// `io-uring` crate feature is enabled on a supported Linux architecture.
    IoUring,
}

/// High-level sizing inputs for [`CacheConfig::plan`].
///
/// Start with [`Self::new`] and assign optional override fields before calling
/// [`CacheConfig::plan`]. Planning performs no file access and requires no
/// Tokio runtime.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CachePlanSpec {
    /// Target persistent L2 Region capacity in bytes.
    ///
    /// Rounded down to a multiple of the selected Region size when not already
    /// aligned.
    pub capacity_bytes: u64,
    /// Expected average live entry size profile for sizing the L2 index.
    pub workload: WorkloadProfile,
    /// Target backing storage class for I/O mode, timeouts, and concurrency.
    pub media: StorageMedia,
    /// Optional hard managed-memory budget in bytes.
    ///
    /// When `None`, the planner derives a conservative budget from detected
    /// host/cgroup memory (up to 25% of RAM, capped proportionally to disk
    /// capacity) or from the minimum floor plus healthy L1 and read headroom
    /// when total memory is unavailable.
    pub memory_budget_bytes: Option<u64>,
    /// Optional CPU core override.
    ///
    /// When `None`, uses [`Self::host_resources`] or [`HostResources::detect`].
    pub cpu_cores: Option<usize>,
    /// Optional explicit L1 retained-byte capacity override.
    ///
    /// Set to `Some(0)` to disable L1. When `None`, L1 is sized to fit inside
    /// the memory budget after fixed requirements and read headroom, shrinking
    /// gracefully down to `0` on tight budgets.
    pub l1_capacity_bytes: Option<u64>,
    /// Lookup-latency versus hit-rate policy. Defaults to
    /// [`CachePolicy::LowLatency`].
    pub policy: CachePolicy,
    /// Preferred I/O execution backend. Defaults to
    /// [`IoBackendPreference::Posix`].
    pub io_backend: IoBackendPreference,
    /// Optional explicit [`IoMode`] override.
    ///
    /// When `None`, selects [`IoMode::Direct`] on Linux for
    /// [`StorageMedia::LocalNvme`] and [`StorageMedia::CloudBlockVolume`]
    /// ([`IoMode::Buffered`] on other platforms) and [`IoMode::Buffered`] for
    /// [`StorageMedia::BufferedFs`].
    pub io_mode: Option<IoMode>,
    /// Optional explicit [`HostResources`] snapshot for deterministic planning
    /// or tests without probing the local machine.
    pub host_resources: Option<HostResources>,
}

impl CachePlanSpec {
    /// Creates a sizing specification with explicit disk capacity, workload
    /// profile, and backing storage class.
    pub const fn new(capacity_bytes: u64, workload: WorkloadProfile, media: StorageMedia) -> Self {
        Self {
            capacity_bytes,
            workload,
            media,
            memory_budget_bytes: None,
            cpu_cores: None,
            l1_capacity_bytes: None,
            policy: CachePolicy::LowLatency,
            io_backend: IoBackendPreference::Posix,
            io_mode: None,
            host_resources: None,
        }
    }
}

/// Validated configuration and exact resource accounting returned by
/// [`CacheConfig::plan`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CachePlan {
    /// Validated configuration ready to pass directly to
    /// [`Cache::open`](crate::Cache::open).
    pub config: CacheConfig,
    /// Exact memory, disk, and concurrency accounting for [`Self::config`].
    pub breakdown: CacheResourceBreakdown,
}

impl fmt::Display for CachePlan {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.breakdown, formatter)
    }
}

/// Exact byte-level memory, disk, and concurrency accounting for a
/// [`CachePlan`].
///
/// The fixed and L1 memory components sum exactly to
/// [`Self::minimum_memory_bytes`], and adding [`Self::read_headroom_bytes`]
/// yields [`Self::managed_memory_limit_bytes`].
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CacheResourceBreakdown {
    /// Expected simultaneously live entries (`effective_capacity / avg_entry_bytes`).
    pub expected_entries: u64,
    /// Physical slots reserved in the fixed L2 index (`~2x expected_entries`).
    pub index_slots: usize,
    /// Persisted and in-memory self-checking L2 index image size in bytes.
    pub index_image_bytes: u64,
    /// Volatile two-bit-per-slot heat bitmap memory in bytes.
    pub slot_heat_bytes: u64,
    /// Region tracking, index page-state, and recovery scratch memory in bytes.
    pub region_metadata_bytes: u64,
    /// Fixed L1 directory, slot, and eviction-policy metadata memory in bytes.
    pub l1_metadata_bytes: u64,
    /// Cache thread stacks, I/O queues, control structures, and fill-control memory in bytes.
    pub runtime_overhead_bytes: u64,
    /// Double-buffered append staging reservation across all append shards in bytes.
    pub append_staging_bytes: u64,
    /// Fixed reclaim scan buffers plus one Region-sized foreground read allowance in bytes.
    pub reclaim_and_read_reserve_bytes: u64,
    /// Configured L1 retained-value capacity in bytes.
    pub l1_capacity_bytes: u64,
    /// Dynamic managed-memory headroom above [`Self::minimum_memory_bytes`] for
    /// concurrent L2 reads and caller-retained values.
    pub read_headroom_bytes: u64,
    /// Exact managed-memory floor matching [`CacheConfig::minimum_memory_bytes`].
    pub minimum_memory_bytes: u64,
    /// Exact managed-memory limit matching `RuntimeOptions::managed_memory_limit_bytes`.
    pub managed_memory_limit_bytes: u64,
    /// Size of the persistent Region data file (including superblock) in bytes.
    pub data_file_bytes: u64,
    /// Worst-case cache-owned logical disk footprint in bytes (data file, state
    /// file, two A/B recovery images, and two bounded lifecycle journals).
    pub peak_disk_bytes: u64,
    /// Selected Region size in bytes.
    pub region_size_bytes: u64,
    /// Number of Regions in the persistent layout.
    pub region_count: u32,
    /// Read I/O concurrency (POSIX worker count or io_uring aggregate read depth).
    pub read_workers: usize,
    /// Write I/O concurrency (POSIX worker count or io_uring aggregate write depth).
    pub write_workers: usize,
    /// Reclaim I/O concurrency (POSIX worker count or io_uring aggregate reclaim depth).
    pub reclaim_workers: usize,
    /// Number of hash-routed append shards.
    pub append_shards: usize,
    /// Number of L1 shards.
    pub l1_shards: usize,
    /// Effective CPU core count used for planning.
    pub cpu_cores: usize,
    /// Detected or supplied host/cgroup RAM in bytes, if available.
    pub host_memory_bytes: Option<u64>,
}

impl fmt::Display for CacheResourceBreakdown {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let host_ram = match self.host_memory_bytes {
            Some(bytes) => format_bytes(bytes),
            None => "unknown".to_owned(),
        };
        writeln!(formatter, "C² Cache Sizing Plan")?;
        writeln!(
            formatter,
            "  Host resources           : {} CPU cores, {} RAM",
            self.cpu_cores, host_ram
        )?;
        writeln!(
            formatter,
            "  Storage geometry         : {} ({} x {} Regions)",
            format_bytes(
                self.region_size_bytes
                    .saturating_mul(u64::from(self.region_count))
            ),
            self.region_count,
            format_bytes(self.region_size_bytes)
        )?;
        writeln!(
            formatter,
            "  L2 index sizing          : {} expected entries -> {} physical slots",
            self.expected_entries, self.index_slots
        )?;
        writeln!(formatter, "  Memory breakdown:")?;
        writeln!(
            formatter,
            "    L2 index image         : {:>12}",
            format_bytes(self.index_image_bytes)
        )?;
        writeln!(
            formatter,
            "    Slot heat bitmap       : {:>12}",
            format_bytes(self.slot_heat_bytes)
        )?;
        writeln!(
            formatter,
            "    Region meta & scratch  : {:>12}",
            format_bytes(self.region_metadata_bytes)
        )?;
        writeln!(
            formatter,
            "    Append staging ({} sh)  : {:>12}",
            self.append_shards,
            format_bytes(self.append_staging_bytes)
        )?;
        writeln!(
            formatter,
            "    Reclaim + read reserve : {:>12}",
            format_bytes(self.reclaim_and_read_reserve_bytes)
        )?;
        writeln!(
            formatter,
            "    L1 capacity ({} sh)    : {:>12}",
            self.l1_shards,
            format_bytes(self.l1_capacity_bytes)
        )?;
        writeln!(
            formatter,
            "    L1 metadata            : {:>12}",
            format_bytes(self.l1_metadata_bytes)
        )?;
        writeln!(
            formatter,
            "    Runtime overhead       : {:>12}",
            format_bytes(self.runtime_overhead_bytes)
        )?;
        writeln!(formatter, "    -------------------------------------")?;
        writeln!(
            formatter,
            "    Minimum memory floor   : {:>12}",
            format_bytes(self.minimum_memory_bytes)
        )?;
        writeln!(
            formatter,
            "    Dynamic read headroom  : {:>12}",
            format_bytes(self.read_headroom_bytes)
        )?;
        writeln!(
            formatter,
            "    Managed memory limit   : {:>12}",
            format_bytes(self.managed_memory_limit_bytes)
        )?;
        writeln!(formatter, "  Disk footprint:")?;
        writeln!(
            formatter,
            "    Data file              : {:>12}",
            format_bytes(self.data_file_bytes)
        )?;
        writeln!(
            formatter,
            "    Peak disk (2x A/B+jnl) : {:>12} (+{} sidecars)",
            format_bytes(self.peak_disk_bytes),
            format_bytes(self.peak_disk_bytes.saturating_sub(self.data_file_bytes))
        )?;
        write!(
            formatter,
            "  Concurrency              : read={}, write={}, reclaim={}, append_shards={}",
            self.read_workers, self.write_workers, self.reclaim_workers, self.append_shards
        )
    }
}

impl CacheConfig {
    /// Plans a validated configuration and exact resource breakdown from a
    /// high-level capacity, workload, media, and host specification.
    ///
    /// The returned [`CachePlan::config`] is constructed through
    /// [`CacheConfig::new`] and is ready to pass directly to
    /// [`Cache::open`](crate::Cache::open). Planning performs no file access
    /// and requires no Tokio runtime.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorOperation::BuildConfig`] or [`ErrorOperation::BuildStorage`]
    /// with [`ErrorKind::InvalidInput`](crate::ErrorKind::InvalidInput) if inputs
    /// are invalid, the storage layout cannot be represented, or the memory budget
    /// cannot hold the cache's fixed memory requirements, or
    /// [`ErrorKind::Unsupported`](crate::ErrorKind::Unsupported) if the requested
    /// I/O backend or mode is unavailable on this build or target.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn example() -> Result<(), cache2::Error> {
    /// use cache2::Cache;
    /// use cache2::CacheConfig;
    /// use cache2::CachePlanSpec;
    /// use cache2::StorageMedia;
    /// use cache2::WorkloadProfile;
    ///
    /// let spec = CachePlanSpec::new(
    ///     474 * 1024 * 1024 * 1024,
    ///     WorkloadProfile::Columnar64KiB,
    ///     StorageMedia::LocalNvme,
    /// );
    /// let plan = CacheConfig::plan(spec)?;
    /// println!("{plan}");
    /// let cache = Cache::open("cache.data", plan.config).await?;
    /// # cache.close_fast().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn plan(spec: CachePlanSpec) -> Result<CachePlan, Error> {
        plan_inner(spec)
    }
}

fn plan_inner(spec: CachePlanSpec) -> Result<CachePlan, Error> {
    let avg_entry_bytes = spec.workload.avg_entry_bytes();
    if avg_entry_bytes == 0 || avg_entry_bytes > MAX_PACKED_REGION_SIZE {
        return Err(from_io(
            ErrorOperation::BuildConfig,
            invalid_config("average entry size must be between 1 byte and 32 MiB"),
        ));
    }
    if spec.capacity_bytes < 2 * BUFFER_ALIGNMENT as u64 {
        return Err(from_io(
            ErrorOperation::BuildConfig,
            invalid_config("capacity must hold at least two 4 KiB Regions"),
        ));
    }
    if spec.cpu_cores == Some(0) {
        return Err(from_io(
            ErrorOperation::BuildConfig,
            invalid_config("cpu_cores override must be at least 1"),
        ));
    }
    if spec.memory_budget_bytes == Some(0) {
        return Err(from_io(
            ErrorOperation::BuildConfig,
            invalid_config("memory_budget_bytes must be non-zero"),
        ));
    }

    let host = spec.host_resources.unwrap_or_else(HostResources::detect);
    let cpu_cores = spec.cpu_cores.unwrap_or_else(|| host.cpu_cores()).max(1);
    let host_memory_bytes = host.total_memory_bytes();

    // Estimate a conservative budget ceiling for sizing Region size and append
    // shard staging buffers so small pods do not over-allocate fixed buffers.
    let sizing_budget_cap = spec
        .memory_budget_bytes
        .or_else(|| host_memory_bytes.map(|ram| ram / 4));

    let region_size_bytes =
        select_region_size(spec.capacity_bytes, avg_entry_bytes, sizing_budget_cap)
            .map_err(|error| from_io(ErrorOperation::BuildConfig, error))?;
    let effective_capacity = (spec.capacity_bytes / region_size_bytes) * region_size_bytes;
    let region_count = u32::try_from(effective_capacity / region_size_bytes).map_err(|_| {
        from_io(
            ErrorOperation::BuildConfig,
            invalid_config("cache Region count is not representable"),
        )
    })?;
    if !(2..=MAX_PACKED_REGION_COUNT).contains(&region_count) {
        return Err(from_io(
            ErrorOperation::BuildConfig,
            invalid_config("cache Region count must be between 2 and 1,048,576"),
        ));
    }

    let expected_entries_u64 = (effective_capacity / avg_entry_bytes).max(1);
    let expected_entries = usize::try_from(expected_entries_u64).map_err(|_| {
        from_io(
            ErrorOperation::BuildConfig,
            invalid_config("expected entry count does not fit usize"),
        )
    })?;

    let mut storage_opts = StorageOptions::new(effective_capacity);
    storage_opts.region_size_bytes = region_size_bytes;
    storage_opts.expected_entries = Some(expected_entries);
    let storage = storage_opts.build()?;

    let mut append_shards = select_append_shards(
        cpu_cores,
        spec.media,
        region_size_bytes,
        region_count,
        sizing_budget_cap,
    );
    let mut reclaim_workers = select_reclaim_workers(spec.media, effective_capacity, append_shards);

    // If a tight budget cannot accommodate a second reclaimer or extra append
    // shards (including any caller-requested L1), shrink them gracefully down
    // to 1 before rejecting the budget.
    if let Some(budget) = spec.memory_budget_bytes {
        let target_l1 = spec.l1_capacity_bytes.unwrap_or(0);
        let target_l1_usize = usize::try_from(target_l1).map_err(|_| {
            from_io(
                ErrorOperation::BuildConfig,
                invalid_config("L1 capacity does not fit usize"),
            )
        })?;
        let target_l1_shards = select_l1_shards(cpu_cores, target_l1);
        let check_min = |reclaim: usize, shards: usize| -> Result<u64, Error> {
            let probe = build_runtime_options(
                &spec,
                cpu_cores,
                avg_entry_bytes,
                region_size_bytes,
                shards,
                reclaim,
                target_l1_usize,
                target_l1_shards,
                usize::MAX,
            );
            compute_memory_accounting(&storage, &probe)
                .map(|acc| acc.minimum_memory_bytes as u64)
                .map_err(|error| from_io(ErrorOperation::BuildConfig, error))
        };
        while reclaim_workers > 1 && check_min(reclaim_workers, append_shards)? > budget {
            reclaim_workers = 1;
        }
        while append_shards > 1 && check_min(reclaim_workers, append_shards)? > budget {
            append_shards -= 1;
            reclaim_workers = reclaim_workers.min(append_shards);
        }
    }

    let base_runtime = build_runtime_options(
        &spec,
        cpu_cores,
        avg_entry_bytes,
        region_size_bytes,
        append_shards,
        reclaim_workers,
        0,
        1,
        usize::MAX,
    );

    let base_accounting = compute_memory_accounting(&storage, &base_runtime)
        .map_err(|error| from_io(ErrorOperation::BuildConfig, error))?;
    let base_minimum = base_accounting.minimum_memory_bytes as u64;

    let read_in_flight = IoPoolTopology::read(base_runtime.io_engine).max_in_flight();
    let desired_read_headroom =
        compute_desired_read_headroom(read_in_flight, avg_entry_bytes, region_size_bytes);

    if let Some(budget) = spec.memory_budget_bytes
        && budget < base_minimum
    {
        return Err(from_io(
            ErrorOperation::BuildConfig,
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "memory budget ({} bytes / {}) is smaller than the minimum required cache memory ({} bytes / {}); increase memory_budget_bytes, use a larger avg_entry_bytes, or reduce capacity_bytes",
                    budget,
                    format_bytes(budget),
                    base_minimum,
                    format_bytes(base_minimum)
                ),
            ),
        ));
    }

    if spec.memory_budget_bytes.is_none()
        && let Some(ram) = host_memory_bytes
    {
        let hard_host_ceiling = (ram / 4).saturating_mul(3);
        if base_minimum > hard_host_ceiling {
            return Err(from_io(
                ErrorOperation::BuildConfig,
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "minimum required cache memory ({} bytes / {}) exceeds 75% of detected host/cgroup RAM ({} bytes / {}); pass an explicit memory_budget_bytes, use a larger avg_entry_bytes, or reduce capacity_bytes",
                        base_minimum,
                        format_bytes(base_minimum),
                        ram,
                        format_bytes(ram)
                    ),
                ),
            ));
        }
    }

    let (l1_capacity_bytes, l1_shards, managed_memory_limit_bytes) = select_l1_and_memory_limit(
        &spec,
        &storage,
        &base_runtime,
        base_minimum,
        cpu_cores,
        host_memory_bytes,
        effective_capacity,
        desired_read_headroom,
    )
    .map_err(|error| from_io(ErrorOperation::BuildConfig, error))?;

    let managed_limit_usize = usize::try_from(managed_memory_limit_bytes).map_err(|_| {
        from_io(
            ErrorOperation::BuildConfig,
            invalid_config("managed memory limit does not fit usize"),
        )
    })?;
    let l1_capacity_usize = usize::try_from(l1_capacity_bytes).map_err(|_| {
        from_io(
            ErrorOperation::BuildConfig,
            invalid_config("L1 capacity does not fit usize"),
        )
    })?;

    let runtime = build_runtime_options(
        &spec,
        cpu_cores,
        avg_entry_bytes,
        region_size_bytes,
        append_shards,
        reclaim_workers,
        l1_capacity_usize,
        l1_shards,
        managed_limit_usize,
    );

    let config = CacheConfig::new(storage.clone(), runtime)?;
    let accounting = compute_memory_accounting(&storage, config.runtime())
        .map_err(|error| from_io(ErrorOperation::BuildConfig, error))?;

    debug_assert_eq!(
        accounting.minimum_memory_bytes,
        config.minimum_memory_bytes()
    );
    let minimum_memory_bytes = config.minimum_memory_bytes() as u64;
    let managed_memory_limit_bytes = config.runtime().managed_memory_limit_bytes as u64;
    let read_headroom_bytes = managed_memory_limit_bytes.saturating_sub(minimum_memory_bytes);

    let read_workers = IoPoolTopology::read(config.runtime().io_engine).max_in_flight();
    let write_workers = IoPoolTopology::write(config.runtime().io_engine).max_in_flight();
    let reclaim_workers_resolved =
        IoPoolTopology::reclaim(config.runtime().io_engine).max_in_flight();

    let breakdown = CacheResourceBreakdown {
        expected_entries: expected_entries_u64,
        index_slots: storage.index_slots(),
        index_image_bytes: accounting.index_image_bytes as u64,
        slot_heat_bytes: accounting.slot_heat_bytes as u64,
        region_metadata_bytes: accounting.region_metadata_bytes as u64,
        l1_metadata_bytes: accounting.l1_metadata_bytes as u64,
        runtime_overhead_bytes: accounting.runtime_overhead_bytes as u64,
        append_staging_bytes: accounting.append_staging_bytes as u64,
        reclaim_and_read_reserve_bytes: accounting.reclaim_and_read_reserve_bytes as u64,
        l1_capacity_bytes: config.runtime().l1_capacity_bytes as u64,
        read_headroom_bytes,
        minimum_memory_bytes,
        managed_memory_limit_bytes,
        data_file_bytes: storage.geometry().data_file_len,
        peak_disk_bytes: storage.peak_disk_bytes(),
        region_size_bytes: storage.region_size_bytes(),
        region_count: storage.region_count(),
        read_workers,
        write_workers,
        reclaim_workers: reclaim_workers_resolved,
        append_shards: config.runtime().append_shards as usize,
        l1_shards: config.runtime().l1_shards,
        cpu_cores,
        host_memory_bytes,
    };

    Ok(CachePlan { config, breakdown })
}

fn select_region_size(
    capacity_bytes: u64,
    avg_entry_bytes: u64,
    budget_cap: Option<u64>,
) -> io::Result<u64> {
    let align = BUFFER_ALIGNMENT as u64;
    let min_for_count = capacity_bytes
        .div_ceil(u64::from(MAX_PACKED_REGION_COUNT))
        .next_multiple_of(align)
        .max(align);
    if min_for_count > MAX_PACKED_REGION_SIZE {
        return Err(invalid_config(
            "capacity exceeds maximum representable 32 TiB Region layout",
        ));
    }

    // Keep Regions at least 4x the average entry size so typical records pack
    // cleanly without excessive fragmentation.
    let min_for_entry = avg_entry_bytes
        .saturating_mul(4)
        .next_multiple_of(align)
        .clamp(align, MAX_PACKED_REGION_SIZE);

    let preferred = if capacity_bytes >= 8 * GIB {
        32 * MIB
    } else if capacity_bytes >= 2 * GIB {
        16 * MIB
    } else if capacity_bytes >= 256 * MIB {
        8 * MIB
    } else if capacity_bytes >= 64 * MIB {
        4 * MIB
    } else if capacity_bytes >= 4 * MIB {
        MIB
    } else {
        // Tiny test/embedded caches: pick a 4 KiB-aligned size leaving >= 4 Regions.
        ((capacity_bytes / 4) & !(align - 1)).max(align)
    };

    let min_required = min_for_count.max(min_for_entry);
    let mut region_size = preferred.max(min_required).min(MAX_PACKED_REGION_SIZE);

    // Ensure at least 2 Regions fit inside capacity_bytes.
    let min_entry_aligned = avg_entry_bytes.next_multiple_of(align);
    while capacity_bytes / region_size < 2 && region_size > min_for_count {
        let next = (region_size / 2) & !(align - 1);
        if next < min_for_count || next < min_entry_aligned {
            break;
        }
        region_size = next;
    }
    if capacity_bytes / region_size < 2 {
        let candidate = ((capacity_bytes / 2) & !(align - 1)).min(MAX_PACKED_REGION_SIZE);
        if candidate >= min_for_count.max(min_entry_aligned) {
            region_size = candidate;
        }
    }

    // On very tight memory budgets, shrink Region size so minimum fixed buffers
    // (2 staging + 1 reclaim + 1 read reserve = 4 Regions) stay <= 50% of budget.
    if let Some(budget) = budget_cap {
        while region_size > min_required && region_size.saturating_mul(4) > budget / 2 {
            let next = (region_size / 2) & !(align - 1);
            if next < min_required || next < align {
                break;
            }
            region_size = next;
        }
    }

    if capacity_bytes / region_size < 2 {
        return Err(invalid_config(
            "capacity cannot hold at least two Regions for the requested average entry size",
        ));
    }
    Ok(region_size)
}

fn select_append_shards(
    cpu_cores: usize,
    media: StorageMedia,
    region_size_bytes: u64,
    region_count: u32,
    budget_cap: Option<u64>,
) -> usize {
    let max_by_media = match media {
        StorageMedia::LocalNvme => 8,
        StorageMedia::CloudBlockVolume | StorageMedia::BufferedFs => 4,
    };
    let mut shards = (cpu_cores / 4).clamp(1, max_by_media);
    let max_by_regions = (region_count.saturating_sub(1) as usize).max(1);
    shards = shards.min(max_by_regions);

    if let Some(budget) = budget_cap {
        let staging_per_shard = region_size_bytes.saturating_mul(2).max(1);
        let max_by_budget = usize::try_from((budget / 4) / staging_per_shard)
            .unwrap_or(usize::MAX)
            .max(1);
        shards = shards.min(max_by_budget);
    }
    shards.max(1)
}

fn select_reclaim_workers(
    media: StorageMedia,
    effective_capacity: u64,
    append_shards: usize,
) -> usize {
    let target = match media {
        StorageMedia::LocalNvme if effective_capacity >= 4 * TIB && append_shards >= 4 => 2,
        StorageMedia::LocalNvme | StorageMedia::CloudBlockVolume | StorageMedia::BufferedFs => 1,
    };
    target.min(append_shards).max(1)
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal helper assembling RuntimeOptions from resolved planner parameters"
)]
fn build_runtime_options(
    spec: &CachePlanSpec,
    cpu_cores: usize,
    avg_entry_bytes: u64,
    region_size_bytes: u64,
    append_shards: usize,
    reclaim_workers: usize,
    l1_capacity_bytes: usize,
    l1_shards: usize,
    managed_memory_limit_bytes: usize,
) -> RuntimeOptions {
    let io_mode = spec.io_mode.unwrap_or(match spec.media {
        StorageMedia::LocalNvme | StorageMedia::CloudBlockVolume => {
            if cfg!(target_os = "linux") {
                IoMode::Direct
            } else {
                IoMode::Buffered
            }
        }
        StorageMedia::BufferedFs => IoMode::Buffered,
    });

    let (read_io_timeout, fill_control, checkpoint) = match spec.media {
        StorageMedia::LocalNvme => {
            let max_records = compute_fill_records_per_sec(
                NVME_FILL_BYTES_PER_SEC,
                avg_entry_bytes,
                1_000,
                500_000,
            );
            let checkpoint = CheckpointOptions {
                max_bytes_per_second: NVME_CHECKPOINT_BYTES_PER_SEC,
                ..CheckpointOptions::default()
            };
            (
                Duration::from_millis(500),
                FillControlOptions::Adaptive(FillLimits::new(NVME_FILL_BYTES_PER_SEC, max_records)),
                checkpoint,
            )
        }
        StorageMedia::CloudBlockVolume => {
            let max_records = compute_fill_records_per_sec(
                CLOUD_BLOCK_FILL_BYTES_PER_SEC,
                avg_entry_bytes,
                1_000,
                32_000,
            );
            let checkpoint = CheckpointOptions {
                max_bytes_per_second: CLOUD_CHECKPOINT_BYTES_PER_SEC,
                ..CheckpointOptions::default()
            };
            (
                Duration::from_secs(1),
                FillControlOptions::Adaptive(FillLimits::new(
                    CLOUD_BLOCK_FILL_BYTES_PER_SEC,
                    max_records,
                )),
                checkpoint,
            )
        }
        StorageMedia::BufferedFs => {
            let checkpoint = CheckpointOptions {
                max_bytes_per_second: CLOUD_CHECKPOINT_BYTES_PER_SEC,
                ..CheckpointOptions::default()
            };
            (
                Duration::from_secs(2),
                FillControlOptions::Disabled,
                checkpoint,
            )
        }
    };

    let io_engine = match spec.io_backend {
        IoBackendPreference::Posix => {
            let read_workers = match spec.media {
                StorageMedia::LocalNvme => cpu_cores.clamp(4, 32),
                StorageMedia::CloudBlockVolume | StorageMedia::BufferedFs => {
                    (cpu_cores / 2).clamp(2, 16)
                }
            };
            let write_workers = match spec.media {
                StorageMedia::LocalNvme => append_shards.clamp(2, 8),
                StorageMedia::CloudBlockVolume | StorageMedia::BufferedFs => {
                    append_shards.clamp(2, 4)
                }
            };
            IoEngineOptions::Posix(PosixIoOptions {
                read_workers,
                write_workers,
                reclaim_workers,
            })
        }
        IoBackendPreference::IoUring => IoEngineOptions::IoUring(IoUringOptions {
            read: IoUringPoolOptions {
                rings: 1,
                max_in_flight: match spec.media {
                    StorageMedia::LocalNvme => cpu_cores.saturating_mul(2).clamp(16, 128),
                    StorageMedia::CloudBlockVolume | StorageMedia::BufferedFs => {
                        cpu_cores.clamp(8, 64)
                    }
                },
                ..IoUringPoolOptions::default()
            },
            write: IoUringPoolOptions {
                rings: 1,
                max_in_flight: match spec.media {
                    StorageMedia::LocalNvme => 64,
                    StorageMedia::CloudBlockVolume | StorageMedia::BufferedFs => 32,
                },
                ..IoUringPoolOptions::default()
            },
            reclaim: IoUringPoolOptions {
                rings: 1,
                max_in_flight: reclaim_workers,
                ..IoUringPoolOptions::default()
            },
        }),
    };

    let read_in_flight = IoPoolTopology::read(io_engine).max_in_flight();
    let read_admission = match spec.policy {
        CachePolicy::LowLatency => ReadAdmission::Immediate,
        CachePolicy::HighHitRate => ReadAdmission::Wait {
            timeout: Duration::from_millis(2),
            max_waiters: Some(read_in_flight.clamp(4, 32)),
        },
    };

    let write_flush_threshold_bytes = usize::try_from(region_size_bytes)
        .unwrap_or(crate::config::runtime::MAX_WRITE_FLUSH_THRESHOLD_BYTES)
        .min(crate::config::runtime::MAX_WRITE_FLUSH_THRESHOLD_BYTES);

    RuntimeOptions {
        io_engine,
        io_mode,
        read_admission,
        read_io_timeout,
        cache_policy: spec.policy,
        fill_control,
        append_shards: append_shards as u32,
        l1_capacity_bytes,
        l1_shards,
        managed_memory_limit_bytes,
        write_flush_threshold_bytes,
        checkpoint,
        ..RuntimeOptions::default()
    }
}

fn compute_fill_records_per_sec(
    max_bytes_per_sec: u64,
    avg_entry_bytes: u64,
    min_records: u32,
    max_records: u32,
) -> u32 {
    // Allow 2x headroom on record rate relative to nominal average entry size
    // so slightly smaller records do not throttle before the byte ceiling.
    let basis = avg_entry_bytes.clamp(1024, 64 * KIB);
    let nominal = (max_bytes_per_sec / basis).saturating_mul(2);
    u32::try_from(nominal)
        .unwrap_or(max_records)
        .clamp(min_records, max_records)
}

fn compute_desired_read_headroom(
    read_in_flight: usize,
    avg_entry_bytes: u64,
    region_size_bytes: u64,
) -> u64 {
    let per_read = avg_entry_bytes
        .next_multiple_of(BUFFER_ALIGNMENT as u64)
        .max(64 * KIB);
    let concurrent_allowance = (read_in_flight as u64)
        .saturating_mul(per_read)
        .saturating_mul(64);
    concurrent_allowance
        .max(region_size_bytes.saturating_mul(2))
        .min(MAX_AUTO_READ_HEADROOM_BYTES)
}

fn select_l1_shards(cpu_cores: usize, l1_capacity_bytes: u64) -> usize {
    if l1_capacity_bytes == 0 {
        return 1;
    }
    let cpu_target = cpu_cores
        .min(32)
        .saturating_mul(2)
        .next_power_of_two()
        .clamp(4, 64);
    let size_target = usize::try_from((l1_capacity_bytes / (2 * MIB)).clamp(1, 64))
        .unwrap_or(64)
        .next_power_of_two()
        .clamp(1, 64);
    cpu_target.min(size_target).max(1)
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal helper coordinating explicit budgets, detected RAM, and L1 fit"
)]
fn select_l1_and_memory_limit(
    spec: &CachePlanSpec,
    storage: &StorageLayout,
    base_runtime: &RuntimeOptions,
    base_minimum: u64,
    cpu_cores: usize,
    host_memory_bytes: Option<u64>,
    effective_capacity: u64,
    desired_read_headroom: u64,
) -> io::Result<(u64, usize, u64)> {
    if let Some(requested_l1) = spec.l1_capacity_bytes {
        let l1_shards = select_l1_shards(cpu_cores, requested_l1);
        let candidate_min =
            minimum_memory_for_l1(storage, base_runtime, requested_l1, l1_shards)? as u64;
        if let Some(budget) = spec.memory_budget_bytes {
            if candidate_min > budget {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "memory budget ({} bytes / {}) cannot hold the requested L1 capacity ({}) plus fixed requirements (total {} bytes / {})",
                        budget,
                        format_bytes(budget),
                        format_bytes(requested_l1),
                        candidate_min,
                        format_bytes(candidate_min)
                    ),
                ));
            }
            return Ok((requested_l1, l1_shards, budget));
        }
        let managed_limit = candidate_min
            .checked_add(desired_read_headroom)
            .ok_or_else(|| invalid_config("managed memory limit overflow"))?;
        return Ok((requested_l1, l1_shards, managed_limit));
    }

    let available_budget = match (spec.memory_budget_bytes, host_memory_bytes) {
        (Some(budget), _) => budget,
        (None, Some(ram)) => {
            let conservative_share = ram / 4;
            if base_minimum <= conservative_share {
                conservative_share
            } else {
                let hard_host_ceiling = (ram / 4).saturating_mul(3);
                base_minimum
                    .saturating_add(desired_read_headroom)
                    .min(hard_host_ceiling)
            }
        }
        (None, None) => {
            let default_l1 = (effective_capacity / 16)
                .clamp(16 * MIB, MAX_AUTO_L1_WITHOUT_RAM_BYTES)
                .min(effective_capacity);
            base_minimum
                .saturating_add(default_l1)
                .saturating_add(default_l1 / 8)
                .saturating_add(desired_read_headroom)
        }
    };

    let slack = available_budget.saturating_sub(base_minimum);
    let reserved_headroom = desired_read_headroom.min(slack);
    let mut max_l1_candidate = slack
        .saturating_sub(reserved_headroom)
        .min(effective_capacity);
    if spec.memory_budget_bytes.is_none() {
        let proportional_cap = if host_memory_bytes.is_some() {
            (effective_capacity / 16).clamp(16 * MIB, MAX_AUTO_L1_BYTES)
        } else {
            (effective_capacity / 16).clamp(16 * MIB, MAX_AUTO_L1_WITHOUT_RAM_BYTES)
        };
        max_l1_candidate = max_l1_candidate.min(proportional_cap);
    }

    let (l1_capacity_bytes, l1_shards, final_minimum) = if max_l1_candidate < MIN_AUTO_L1_BYTES {
        (0_u64, 1_usize, base_minimum)
    } else {
        // Binary search in 1 MiB steps so L1 + L1 metadata + read headroom fits
        // cleanly inside available_budget without overshooting.
        let target_min_ceiling = available_budget.saturating_sub(reserved_headroom);
        let mut lo_mib = 0_u64;
        let mut hi_mib = max_l1_candidate / MIB;
        let mut best = (0_u64, 1_usize, base_minimum);
        while lo_mib <= hi_mib {
            let mid_mib = lo_mib + (hi_mib - lo_mib) / 2;
            let cand_l1 = mid_mib * MIB;
            let cand_shards = select_l1_shards(cpu_cores, cand_l1);
            match minimum_memory_for_l1(storage, base_runtime, cand_l1, cand_shards) {
                Ok(min_bytes) if (min_bytes as u64) <= target_min_ceiling => {
                    best = (cand_l1, cand_shards, min_bytes as u64);
                    lo_mib = mid_mib + 1;
                }
                _ => {
                    if mid_mib == 0 {
                        break;
                    }
                    hi_mib = mid_mib - 1;
                }
            }
        }
        best
    };

    let managed_memory_limit_bytes = if let Some(budget) = spec.memory_budget_bytes {
        budget
    } else {
        let limit = final_minimum
            .checked_add(reserved_headroom)
            .ok_or_else(|| invalid_config("managed memory limit overflow"))?;
        limit.min(available_budget).max(final_minimum)
    };

    Ok((l1_capacity_bytes, l1_shards, managed_memory_limit_bytes))
}

fn minimum_memory_for_l1(
    storage: &StorageLayout,
    base_runtime: &RuntimeOptions,
    l1_capacity_bytes: u64,
    l1_shards: usize,
) -> io::Result<usize> {
    let mut candidate = base_runtime.clone();
    candidate.l1_capacity_bytes = usize::try_from(l1_capacity_bytes)
        .map_err(|_| invalid_config("L1 capacity does not fit usize"))?;
    candidate.l1_shards = l1_shards;
    Ok(compute_memory_accounting(storage, &candidate)?.minimum_memory_bytes)
}

#[derive(Clone, Copy, Debug)]
struct MemoryAccounting {
    index_image_bytes: usize,
    slot_heat_bytes: usize,
    region_metadata_bytes: usize,
    l1_metadata_bytes: usize,
    runtime_overhead_bytes: usize,
    append_staging_bytes: usize,
    reclaim_and_read_reserve_bytes: usize,
    minimum_memory_bytes: usize,
}

fn compute_memory_accounting(
    storage: &StorageLayout,
    runtime: &RuntimeOptions,
) -> io::Result<MemoryAccounting> {
    let geometry = storage.geometry();
    let index_slots = storage.index_slots();

    let region_fixed = runtime_fixed_memory_breakdown(index_slots, geometry.region_count)?;
    let region_metadata_bytes = region_fixed
        .metadata_and_scratch_bytes()
        .ok_or_else(|| invalid_config("region metadata memory overflow"))?;

    let l1_entry_capacity = runtime.l1_entry_capacity(geometry, index_slots)?;
    let l1_metadata_bytes = MemoryStore::allocation_bytes(
        runtime.l1_capacity_bytes,
        l1_entry_capacity,
        runtime.l1_shards,
        runtime.l1_eviction_policy,
    )?;

    let stats_bytes = Recorder::allocation_bytes(runtime.stats)?;
    let reclaim_concurrency = IoPoolTopology::reclaim(runtime.io_engine).max_in_flight();
    let fill_bytes = FillController::allocation_bytes(
        runtime.fill_control,
        runtime.append_shards as usize + reclaim_concurrency,
    )?;
    let topology_bytes = runtime_topology_memory_bytes(runtime)
        .ok_or_else(|| invalid_config("runtime topology memory requirements overflow"))?;
    let runtime_overhead_bytes = topology_bytes
        .checked_add(stats_bytes)
        .and_then(|bytes| bytes.checked_add(fill_bytes))
        .ok_or_else(|| invalid_config("runtime overhead memory overflow"))?;

    let region_bytes = usize::try_from(geometry.region_size)
        .map_err(|_| invalid_config("Region size does not fit memory requirements"))?;
    let append_staging_bytes =
        AppendStaging::reservation_bytes(runtime.append_shards as usize, region_bytes)
            .ok_or_else(|| invalid_config("write buffer memory requirements overflow"))?;
    let reclaim_and_read_reserve_bytes = region_bytes
        .checked_mul(
            reclaim_concurrency
                .checked_add(1)
                .ok_or_else(|| invalid_config("reclaim concurrency overflow"))?,
        )
        .ok_or_else(|| invalid_config("reclaim and read reserve memory overflow"))?;

    let minimum_memory_bytes = region_fixed
        .index_image_bytes
        .checked_add(region_fixed.slot_heat_bytes)
        .and_then(|bytes| bytes.checked_add(region_metadata_bytes))
        .and_then(|bytes| bytes.checked_add(l1_metadata_bytes))
        .and_then(|bytes| bytes.checked_add(runtime_overhead_bytes))
        .and_then(|bytes| bytes.checked_add(append_staging_bytes))
        .and_then(|bytes| bytes.checked_add(reclaim_and_read_reserve_bytes))
        .and_then(|bytes| bytes.checked_add(runtime.l1_capacity_bytes))
        .ok_or_else(|| invalid_config("minimum memory requirements overflow"))?;

    Ok(MemoryAccounting {
        index_image_bytes: region_fixed.index_image_bytes,
        slot_heat_bytes: region_fixed.slot_heat_bytes,
        region_metadata_bytes,
        l1_metadata_bytes,
        runtime_overhead_bytes,
        append_staging_bytes,
        reclaim_and_read_reserve_bytes,
        minimum_memory_bytes,
    })
}

fn format_bytes(bytes: u64) -> String {
    if bytes >= TIB {
        format!("{:.2} TiB", bytes as f64 / TIB as f64)
    } else if bytes >= GIB {
        format!("{:.2} GiB", bytes as f64 / GIB as f64)
    } else if bytes >= MIB {
        format!("{:.2} MiB", bytes as f64 / MIB as f64)
    } else if bytes >= KIB {
        format!("{:.2} KiB", bytes as f64 / KIB as f64)
    } else {
        format!("{bytes} B")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ErrorKind;

    fn assert_breakdown_invariants(plan: &CachePlan) {
        let b = &plan.breakdown;
        let sum_min = b.index_image_bytes
            + b.slot_heat_bytes
            + b.region_metadata_bytes
            + b.l1_metadata_bytes
            + b.runtime_overhead_bytes
            + b.append_staging_bytes
            + b.reclaim_and_read_reserve_bytes
            + b.l1_capacity_bytes;
        assert_eq!(sum_min, b.minimum_memory_bytes);
        assert_eq!(
            b.minimum_memory_bytes,
            plan.config.minimum_memory_bytes() as u64
        );
        assert_eq!(
            b.minimum_memory_bytes + b.read_headroom_bytes,
            b.managed_memory_limit_bytes
        );
        assert_eq!(
            b.managed_memory_limit_bytes,
            plan.config.runtime().managed_memory_limit_bytes as u64
        );
        assert_eq!(b.peak_disk_bytes, plan.config.storage().peak_disk_bytes());
        // Re-validating through CacheConfig::new must succeed identically.
        let rebuilt =
            CacheConfig::new(plan.config.storage().clone(), plan.config.runtime().clone())
                .expect("planned config must pass CacheConfig::new");
        assert_eq!(rebuilt, plan.config);
    }

    #[test]
    fn scale_1_tiny_container_2vcpu_512mib_1gib() {
        let mut spec = CachePlanSpec::new(
            GIB,
            WorkloadProfile::SmallObjects16KiB,
            StorageMedia::BufferedFs,
        );
        spec.host_resources = Some(HostResources::new(2, Some(512 * MIB)));

        let plan = CacheConfig::plan(spec).unwrap();
        assert_breakdown_invariants(&plan);
        assert_eq!(plan.breakdown.expected_entries, 65_536);
        assert_eq!(plan.breakdown.index_slots, 131_072);
        assert_eq!(plan.config.runtime().io_mode, IoMode::Buffered);
        assert_eq!(
            plan.config.runtime().read_io_timeout,
            Duration::from_secs(2)
        );
        assert_eq!(plan.breakdown.append_shards, 1);
        assert_eq!(plan.breakdown.read_workers, 2);
        assert!(plan.breakdown.managed_memory_limit_bytes <= 128 * MIB);
        assert!(plan.breakdown.read_headroom_bytes > 0);
    }

    #[test]
    fn scale_2_medium_analytics_node_8vcpu_32gib_474gib_nvme() {
        let mut spec = CachePlanSpec::new(
            474 * GIB,
            WorkloadProfile::Columnar64KiB,
            StorageMedia::LocalNvme,
        );
        spec.host_resources = Some(HostResources::new(8, Some(32 * GIB)));

        let plan = CacheConfig::plan(spec).unwrap();
        assert_breakdown_invariants(&plan);
        assert_eq!(plan.breakdown.expected_entries, 7_766_016);
        assert_eq!(plan.breakdown.read_workers, 8);
        assert_eq!(plan.breakdown.append_shards, 2);
        assert_eq!(
            plan.config.runtime().read_io_timeout,
            Duration::from_millis(500)
        );
        assert!(matches!(
            plan.config.runtime().fill_control,
            FillControlOptions::Adaptive(_)
        ));
        assert!(plan.config.runtime().checkpoint.enabled);
        #[cfg(target_os = "linux")]
        assert_eq!(plan.config.runtime().io_mode, IoMode::Direct);
        assert!(plan.breakdown.managed_memory_limit_bytes <= 8 * GIB);
    }

    #[test]
    fn scale_3_large_10tib_scopedb_node_64vcpu_256gib_nvme() {
        let mut spec = CachePlanSpec::new(
            10 * TIB,
            WorkloadProfile::Columnar64KiB,
            StorageMedia::LocalNvme,
        );
        spec.host_resources = Some(HostResources::new(64, Some(256 * GIB)));

        let plan = CacheConfig::plan(spec).unwrap();
        assert_breakdown_invariants(&plan);
        assert_eq!(plan.breakdown.expected_entries, 167_772_160);
        assert_eq!(plan.breakdown.index_slots, 335_544_320);
        // ~2.54 GiB index image (NOT 10.16 GiB from silent 16 KiB default!)
        assert!(
            plan.breakdown.index_image_bytes > 2500 * MIB
                && plan.breakdown.index_image_bytes < 2700 * MIB,
            "unexpected index_image_bytes: {}",
            plan.breakdown.index_image_bytes
        );
        assert_eq!(plan.breakdown.read_workers, 32);
        assert_eq!(plan.breakdown.append_shards, 8);
        assert_eq!(plan.breakdown.write_workers, 8);
        assert_eq!(plan.breakdown.reclaim_workers, 2);
        assert_eq!(plan.breakdown.region_size_bytes, 32 * MIB);
        assert_eq!(plan.breakdown.region_count, 327_680);
        assert_eq!(
            plan.config.runtime().read_io_timeout,
            Duration::from_millis(500)
        );
        #[cfg(target_os = "linux")]
        assert_eq!(plan.config.runtime().io_mode, IoMode::Direct);
        assert!(plan.breakdown.peak_disk_bytes > 10 * TIB);
        assert!(plan.breakdown.peak_disk_bytes < 10 * TIB + 10 * GIB);

        let table = plan.to_string();
        assert!(table.contains("C² Cache Sizing Plan"));
        assert!(table.contains("167772160 expected entries"));
        assert!(table.contains("read=32"));
    }

    #[test]
    fn scale_4_tight_budget_returns_actionable_invalid_input() {
        let mut spec = CachePlanSpec::new(
            10 * TIB,
            WorkloadProfile::Columnar64KiB,
            StorageMedia::LocalNvme,
        );
        spec.host_resources = Some(HostResources::new(64, Some(256 * GIB)));
        spec.memory_budget_bytes = Some(GIB);

        let err = CacheConfig::plan(spec).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
        assert_eq!(err.operation(), ErrorOperation::BuildConfig);
        let msg = err.to_string();
        assert!(msg.contains("memory budget"), "unexpected error: {msg}");
        assert!(msg.contains("minimum required"), "unexpected error: {msg}");
    }

    #[test]
    fn scale_5_cloud_block_high_hit_rate_and_large_server_32tib() {
        let mut cloud = CachePlanSpec::new(
            2 * TIB,
            WorkloadProfile::LargeBlobs256KiB,
            StorageMedia::CloudBlockVolume,
        );
        cloud.host_resources = Some(HostResources::new(16, Some(64 * GIB)));
        cloud.policy = CachePolicy::HighHitRate;

        let cloud_plan = CacheConfig::plan(cloud).unwrap();
        assert_breakdown_invariants(&cloud_plan);
        assert_eq!(cloud_plan.breakdown.expected_entries, 8_388_608);
        assert_eq!(cloud_plan.breakdown.read_workers, 8);
        assert_eq!(
            cloud_plan.config.runtime().read_io_timeout,
            Duration::from_secs(1)
        );
        assert_eq!(
            cloud_plan.config.runtime().cache_policy,
            CachePolicy::HighHitRate
        );
        assert!(matches!(
            cloud_plan.config.runtime().read_admission,
            ReadAdmission::Wait { .. }
        ));
        #[cfg(target_os = "linux")]
        assert_eq!(cloud_plan.config.runtime().io_mode, IoMode::Direct);

        // Scales all the way up to 32 TiB / 192 vCPU / 1 TiB RAM cleanly!
        let mut huge = CachePlanSpec::new(
            32 * TIB,
            WorkloadProfile::Custom {
                avg_entry_bytes: 128 * KIB,
            },
            StorageMedia::LocalNvme,
        );
        huge.host_resources = Some(HostResources::new(192, Some(TIB)));
        let huge_plan = CacheConfig::plan(huge).unwrap();
        assert_breakdown_invariants(&huge_plan);
        assert_eq!(huge_plan.breakdown.region_count, MAX_PACKED_REGION_COUNT);
        assert_eq!(huge_plan.breakdown.read_workers, 32);
    }

    #[test]
    fn tight_but_feasible_budget_gracefully_shrinks_l1_to_zero() {
        let mut spec = CachePlanSpec::new(
            10 * TIB,
            WorkloadProfile::Columnar64KiB,
            StorageMedia::LocalNvme,
        );
        spec.host_resources = Some(HostResources::new(64, Some(256 * GIB)));
        // Just enough for fixed index + minimal staging/reclaim, leaving no
        // room for L1 after read headroom.
        spec.memory_budget_bytes = Some(3 * GIB + 128 * MIB);

        let plan = CacheConfig::plan(spec).unwrap();
        assert_breakdown_invariants(&plan);
        assert_eq!(plan.breakdown.l1_capacity_bytes, 0);
        assert_eq!(
            plan.breakdown.managed_memory_limit_bytes,
            3 * GIB + 128 * MIB
        );
        assert!(plan.breakdown.read_headroom_bytes > 0);
    }

    #[test]
    fn unknown_host_memory_and_explicit_overrides_work_cleanly() {
        let mut spec = CachePlanSpec::new(
            4 * GIB,
            WorkloadProfile::Columnar64KiB,
            StorageMedia::BufferedFs,
        );
        spec.host_resources = Some(HostResources::new(8, None));
        spec.cpu_cores = Some(12);
        spec.l1_capacity_bytes = Some(64 * MIB);

        let plan = CacheConfig::plan(spec).unwrap();
        assert_breakdown_invariants(&plan);
        assert_eq!(plan.breakdown.cpu_cores, 12);
        assert_eq!(plan.breakdown.host_memory_bytes, None);
        assert_eq!(plan.breakdown.l1_capacity_bytes, 64 * MIB);
        assert_eq!(plan.breakdown.read_workers, 6);
    }

    #[test]
    fn io_uring_backend_plan_matches_feature_availability() {
        let mut spec = CachePlanSpec::new(
            64 * GIB,
            WorkloadProfile::Columnar64KiB,
            StorageMedia::LocalNvme,
        );
        spec.host_resources = Some(HostResources::new(16, Some(64 * GIB)));
        spec.io_backend = IoBackendPreference::IoUring;

        let result = CacheConfig::plan(spec);
        if crate::config::runtime::io_uring_unavailability().is_none() {
            let plan = result.expect("io_uring plan should succeed when supported");
            assert_breakdown_invariants(&plan);
            assert!(matches!(
                plan.config.runtime().io_engine,
                IoEngineOptions::IoUring(_)
            ));
            assert_eq!(plan.breakdown.read_workers, 32);
        } else {
            let err = result.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unsupported);
        }
    }

    #[test]
    fn extreme_cpu_cores_never_overflows_posix_or_io_uring_planning() {
        let mut posix = CachePlanSpec::new(
            64 * GIB,
            WorkloadProfile::Columnar64KiB,
            StorageMedia::LocalNvme,
        );
        posix.host_resources = Some(HostResources::new(usize::MAX, Some(256 * GIB)));
        posix.cpu_cores = Some(usize::MAX);

        let posix_plan = CacheConfig::plan(posix).unwrap();
        assert_breakdown_invariants(&posix_plan);
        assert_eq!(posix_plan.breakdown.read_workers, 32);
        assert_eq!(posix_plan.breakdown.l1_shards, 64);

        let mut uring = CachePlanSpec::new(
            64 * GIB,
            WorkloadProfile::Columnar64KiB,
            StorageMedia::LocalNvme,
        );
        uring.host_resources = Some(HostResources::new(usize::MAX, Some(256 * GIB)));
        uring.cpu_cores = Some(usize::MAX);
        uring.io_backend = IoBackendPreference::IoUring;

        let result = CacheConfig::plan(uring);
        if crate::config::runtime::io_uring_unavailability().is_none() {
            let plan = result.expect("io_uring plan should saturate without overflowing");
            assert_breakdown_invariants(&plan);
            assert_eq!(plan.breakdown.read_workers, 128);
            assert_eq!(plan.breakdown.l1_shards, 64);
        } else {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::Unsupported);
        }
    }

    #[test]
    fn non_power_of_two_region_size_fits_two_regions_for_large_entries() {
        let mut spec = CachePlanSpec::new(
            48 * MIB,
            WorkloadProfile::Custom {
                avg_entry_bytes: 20 * MIB,
            },
            StorageMedia::BufferedFs,
        );
        spec.host_resources = Some(HostResources::new(4, Some(4 * GIB)));

        let plan = CacheConfig::plan(spec).unwrap();
        assert_breakdown_invariants(&plan);
        assert_eq!(plan.breakdown.region_size_bytes, 24 * MIB);
        assert_eq!(plan.breakdown.region_count, 2);
    }

    #[test]
    fn tight_budget_with_explicit_l1_shrinks_append_shards_to_fit() {
        // 8 GiB / 64 KiB on 32 vCPU / LocalNvme initially picks 32 MiB Regions
        // and 2 append shards (budget/4 = 128 MiB -> 2 * 64 MiB = 128 MiB).
        // Adding explicit 320 MiB L1 exceeds 512 MiB with 2 shards (~540 MiB),
        // so the shrink loop reduces append_shards down to 1 to fit cleanly.
        let mut spec = CachePlanSpec::new(
            8 * GIB,
            WorkloadProfile::Columnar64KiB,
            StorageMedia::LocalNvme,
        );
        spec.host_resources = Some(HostResources::new(32, Some(64 * GIB)));
        spec.memory_budget_bytes = Some(512 * MIB);
        spec.l1_capacity_bytes = Some(320 * MIB);

        let plan = CacheConfig::plan(spec).unwrap();
        assert_breakdown_invariants(&plan);
        assert_eq!(plan.breakdown.append_shards, 1);
        assert_eq!(plan.breakdown.l1_capacity_bytes, 320 * MIB);
        assert_eq!(plan.breakdown.managed_memory_limit_bytes, 512 * MIB);
    }
}
