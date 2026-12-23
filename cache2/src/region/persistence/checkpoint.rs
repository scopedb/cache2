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

//! Write-ahead Region lifecycle journal and non-blocking fuzzy checkpoint coordinator.

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use crate::config::runtime::IoMode;
use crate::io::file::StorageFile;
use crate::io::file::SyncMode;
use crate::io::file::SyncPoint;
use crate::io::file::WritePoint;
use crate::io::file::write_all_at;
use crate::io::fs::FileSystem;
use crate::region::RegionStore;
use crate::region::guarded_index_result;
use crate::region::index::storage::IndexPhysicalStats;
use crate::region::index::storage::WARM_IMAGE_WRITE_BATCH_BYTES;
use crate::region::index::storage::page_format::INDEX_IMAGE_PAGE_SIZE;
use crate::region::partition_metadata_from_stats;
use crate::region::persistence::RegionPaths;
use crate::region::persistence::derive_image_identity;
use crate::region::persistence::index_image_binding;
use crate::region::persistence::write_state_page;
use crate::region::recovery::DataSuperblock;
use crate::region::recovery::ImageBinding;
use crate::region::recovery::RECOVERY_IMAGE_INDEX_OFFSET;
use crate::region::recovery::RecoveryImageHeader;
use crate::region::recovery::SelectedState;
use crate::region::recovery::SessionState;
use crate::region::recovery::StateBinding;
use crate::region::recovery::journal::JOURNAL_RECORD_SIZE;
use crate::region::recovery::journal::JournalOp;
use crate::region::recovery::journal::JournalRecord;
use crate::region::recovery::journal::SEQNO_LEASE_STRIDE;
use crate::region::recovery::metadata::region_metadata_encoded_len;
use crate::region::recovery::prepare_next_state;
use crate::region::recovery::recovery_image_index_len;
use crate::region::region_metadata_io_error;

const BATCH_PAGES: usize = WARM_IMAGE_WRITE_BATCH_BYTES / INDEX_IMAGE_PAGE_SIZE;

/// Object-safe filesystem adapter so `JournalCoordinator` can run across both
/// `OsFileSystem` and test fault-injection filesystems.
pub trait DynFileSystem: Send + Sync {
    fn open(&self, path: &Path, create: bool, mode: IoMode) -> io::Result<Box<dyn StorageFile>>;

    fn create_new(&self, path: &Path) -> io::Result<Box<dyn StorageFile>>;

    fn remove_file(&self, path: &Path) -> io::Result<()>;

    fn rename(&self, source: &Path, destination: &Path) -> io::Result<()>;

    fn sync_parent(&self, path: &Path) -> io::Result<()>;
}

pub struct FileSystemAdapter<F: FileSystem>(pub F);

impl<F: FileSystem> DynFileSystem for FileSystemAdapter<F> {
    fn open(&self, path: &Path, create: bool, mode: IoMode) -> io::Result<Box<dyn StorageFile>> {
        self.0
            .open(path, create, mode)
            .map(|file| Box::new(file) as Box<dyn StorageFile>)
    }

    fn create_new(&self, path: &Path) -> io::Result<Box<dyn StorageFile>> {
        self.0
            .create_new(path)
            .map(|file| Box::new(file) as Box<dyn StorageFile>)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.0.remove_file(path)
    }

    fn rename(&self, source: &Path, destination: &Path) -> io::Result<()> {
        self.0.rename(source, destination)
    }

    fn sync_parent(&self, path: &Path) -> io::Result<()> {
        self.0.sync_parent(path)
    }
}

/// Interruptible stop flag shared between shutdown and background checkpointing.
pub struct CheckpointStop {
    stopped: AtomicBool,
    lock: Mutex<bool>,
    condvar: Condvar,
}

impl CheckpointStop {
    pub fn new() -> Self {
        Self {
            stopped: AtomicBool::new(false),
            lock: Mutex::new(false),
            condvar: Condvar::new(),
        }
    }

    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    pub fn signal(&self) {
        self.stopped.store(true, Ordering::Release);
        let mut stopped = self
            .lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *stopped = true;
        self.condvar.notify_all();
    }

    pub fn wait_interruptible(&self, duration: Duration) -> bool {
        if duration.is_zero() {
            return self.is_stopped();
        }
        let Some(deadline) = Instant::now().checked_add(duration) else {
            return self.is_stopped();
        };
        let mut stopped = self
            .lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while !*stopped {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            let (next, timeout) = self
                .condvar
                .wait_timeout(stopped, remaining)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            stopped = next;
            if timeout.timed_out() {
                return *stopped;
            }
        }
        true
    }
}

struct TaintBitmap {
    words: Box<[u64]>,
    region_count: u32,
}

impl TaintBitmap {
    fn new(region_count: u32) -> Self {
        let word_count = (region_count as usize).div_ceil(u64::BITS as usize);
        Self {
            words: vec![0_u64; word_count].into_boxed_slice(),
            region_count,
        }
    }

    fn contains(&self, region_id: u32) -> bool {
        if region_id >= self.region_count {
            return false;
        }
        let word = (region_id as usize) / (u64::BITS as usize);
        let bit = (region_id as usize) % (u64::BITS as usize);
        (self.words[word] & (1_u64 << bit)) != 0
    }

    fn insert(&mut self, region_id: u32) {
        if region_id >= self.region_count {
            return;
        }
        let word = (region_id as usize) / (u64::BITS as usize);
        let bit = (region_id as usize) % (u64::BITS as usize);
        self.words[word] |= 1_u64 << bit;
    }

    fn reset_from(&mut self, regions: &[u32]) {
        self.words.fill(0);
        for &region_id in regions {
            self.insert(region_id);
        }
    }
}

struct CoordinatorState {
    current_state: Option<SelectedState>,
    active_image: Option<ImageBinding>,
    next_image_generation: u64,
    journal_epoch: u64,
    journal_file: Option<Box<dyn StorageFile>>,
    journal_offset: u64,
    durable_seqno_high_water: u64,
    journal_tainted: TaintBitmap,
    checkpoint_in_progress: bool,
    window_tainted: Vec<u32>,
}

/// Coordinates write-ahead Region lifecycle fencing, monotonic seqno leases,
/// A/B checkpoint image and paired A/B journal rotation, and `.state` updates
/// while the cache runs.
pub struct JournalCoordinator {
    paths: RegionPaths,
    data: DataSuperblock,
    data_file: Arc<dyn StorageFile>,
    state_file: Arc<dyn StorageFile>,
    fs: Arc<dyn DynFileSystem>,
    state: Mutex<CoordinatorState>,
}

struct CheckpointWindowGuard<'a> {
    coordinator: &'a JournalCoordinator,
    committed: bool,
}

impl Drop for CheckpointWindowGuard<'_> {
    fn drop(&mut self) {
        if !self.committed {
            let mut state = self
                .coordinator
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.checkpoint_in_progress = false;
            state.window_tainted.clear();
        }
    }
}

pub struct JournalCoordinatorConfig {
    pub paths: RegionPaths,
    pub data: DataSuperblock,
    pub data_file: Arc<dyn StorageFile>,
    pub state_file: Arc<dyn StorageFile>,
    pub fs: Arc<dyn DynFileSystem>,
    pub current_state: Option<SelectedState>,
    pub active_image: Option<ImageBinding>,
    pub journal_file: Option<(Box<dyn StorageFile>, u64)>,
    pub durable_seqno_high_water: u64,
    pub initial_journal_tainted: Vec<u32>,
}

impl JournalCoordinator {
    pub fn new(config: JournalCoordinatorConfig) -> Self {
        let (journal_file, journal_offset) = match config.journal_file {
            Some((file, offset)) => (Some(file), offset),
            None => (None, 0),
        };
        let state_gen = config.current_state.map_or(0, |s| s.record.generation);
        let image_gen = config.active_image.map_or(0, |img| img.generation);
        let next_image_generation = state_gen.max(image_gen).saturating_add(1);
        let mut journal_tainted = TaintBitmap::new(config.data.geometry.region_count);
        journal_tainted.reset_from(&config.initial_journal_tainted);
        Self {
            paths: config.paths,
            data: config.data,
            data_file: config.data_file,
            state_file: config.state_file,
            fs: config.fs,
            state: Mutex::new(CoordinatorState {
                current_state: config.current_state,
                active_image: config.active_image,
                next_image_generation,
                journal_epoch: 0,
                journal_file,
                journal_offset,
                durable_seqno_high_water: config.durable_seqno_high_water,
                journal_tainted,
                checkpoint_in_progress: false,
                window_tainted: Vec::new(),
            }),
        }
    }

    pub fn current_state(&self) -> Option<SelectedState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .current_state
    }

    pub fn active_image(&self) -> Option<ImageBinding> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .active_image
    }

    /// Allocates the next strictly monotonic image generation so a failed
    /// checkpoint or warm close can never reuse an `(image_identity, generation)`.
    pub fn allocate_image_generation(&self) -> io::Result<u64> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("journal coordinator is poisoned"))?;
        let floor = state
            .current_state
            .map_or(0, |s| s.record.generation)
            .max(state.active_image.map_or(0, |img| img.generation))
            .checked_add(1)
            .ok_or_else(|| io::Error::other("image generation exhausted"))?;
        let generation = state.next_image_generation.max(floor);
        state.next_image_generation = generation
            .checked_add(1)
            .ok_or_else(|| io::Error::other("image generation exhausted"))?;
        Ok(generation)
    }

    pub fn close_journal_file(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.journal_file = None;
        state.journal_offset = 0;
    }

    #[cfg(test)]
    pub fn journal_offset(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .journal_offset
    }

    #[cfg(test)]
    pub fn reset_epoch_for_test(&self, epoch: u64) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.journal_epoch = epoch;
        state.journal_tainted.reset_from(&[]);
    }

    #[cfg(test)]
    pub fn set_durable_seqno_high_water_for_test(&self, high_water: u64) {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .durable_seqno_high_water = high_water;
    }

    /// Appends `Activate(region_id)` (and extends the seqno lease if needed)
    /// to `.journal.{slot}` with `fdatasync` before the Region becomes Active.
    ///
    /// Returns `(fenced_epoch, durable_seqno_high_water)` so the caller can
    /// verify epoch match under `RegionManager`'s lock and advance its cached
    /// lease without spinning.
    pub fn fence_activate(
        &self,
        region_id: u32,
        current_next_seqno: u64,
    ) -> io::Result<(u64, u64)> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("journal coordinator is poisoned"))?;
        if state.checkpoint_in_progress {
            state.window_tainted.push(region_id);
        }
        let Some(active_image) = state.active_image else {
            return Ok((state.journal_epoch, state.durable_seqno_high_water));
        };
        let needs_lease = current_next_seqno > state.durable_seqno_high_water;
        let already_tainted = state.journal_tainted.contains(region_id);
        if already_tainted && !needs_lease {
            return Ok((state.journal_epoch, state.durable_seqno_high_water));
        }
        let candidate_hw = if needs_lease {
            current_next_seqno
                .saturating_add(SEQNO_LEASE_STRIDE)
                .min(u64::MAX - 1)
        } else {
            state.durable_seqno_high_water
        };
        let record = JournalRecord {
            checkpoint_generation: active_image.generation,
            seqno_high_water: candidate_hw,
            region_id,
            op: JournalOp::Activate,
        };
        append_and_sync_journal(&mut state, record)?;
        // Only publish the extended high-water and taint bit AFTER fsync succeeds.
        state.durable_seqno_high_water = candidate_hw;
        state.journal_tainted.insert(region_id);
        Ok((state.journal_epoch, state.durable_seqno_high_water))
    }

    /// Appends `BeginReclaim(region_id)` to `.journal.{slot}` with `fdatasync`
    /// before reclamation scans or removes index mappings for the Region.
    ///
    /// Returns `fenced_epoch` so the caller can detect preemption across a
    /// checkpoint journal switch and re-fence cleanly.
    pub fn fence_begin_reclaim(&self, region_id: u32) -> io::Result<u64> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("journal coordinator is poisoned"))?;
        if state.checkpoint_in_progress {
            state.window_tainted.push(region_id);
        }
        let Some(active_image) = state.active_image else {
            return Ok(state.journal_epoch);
        };
        if state.journal_tainted.contains(region_id) {
            return Ok(state.journal_epoch);
        }
        let record = JournalRecord {
            checkpoint_generation: active_image.generation,
            seqno_high_water: state.durable_seqno_high_water,
            region_id,
            op: JournalOp::BeginReclaim,
        };
        append_and_sync_journal(&mut state, record)?;
        state.journal_tainted.insert(region_id);
        Ok(state.journal_epoch)
    }

    /// Extends the durable monotonic seqno lease in `.journal.{slot}` before
    /// `RegionManager` allocates past `durable_seqno_high_water`.
    pub fn extend_seqno_lease(&self, current_next_seqno: u64) -> io::Result<u64> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("journal coordinator is poisoned"))?;
        if current_next_seqno <= state.durable_seqno_high_water {
            return Ok(state.durable_seqno_high_water);
        }
        let next_hw = current_next_seqno
            .saturating_add(SEQNO_LEASE_STRIDE)
            .min(u64::MAX - 1);
        if let Some(active_image) = state.active_image {
            let record = JournalRecord {
                checkpoint_generation: active_image.generation,
                seqno_high_water: next_hw,
                region_id: 0,
                op: JournalOp::SeqnoLease,
            };
            append_and_sync_journal(&mut state, record)?;
        }
        state.durable_seqno_high_water = next_hw;
        Ok(next_hw)
    }

    /// Executes one non-blocking fuzzy checkpoint into the inactive A/B image
    /// and paired A/B journal slot, then publishes a single `RUNNING` state
    /// page.
    ///
    /// Returns `Ok(true)` when the checkpoint commits and `Ok(false)` when
    /// interrupted by shutdown or an unhealthy Region store.
    pub fn run_fuzzy_checkpoint(
        &self,
        regions: &RegionStore,
        max_bytes_per_second: u64,
        stop: &CheckpointStop,
    ) -> io::Result<bool> {
        if stop.is_stopped() || !regions.is_healthy() {
            return Ok(false);
        }

        // Step 1: Acquire coordinator lock FIRST (strict lock order:
        // coordinator.state -> manager), arm window tracking, and snapshot
        // initial active/reclaiming Regions atomically with zero gap.
        let (target_slot, old_slot, new_image_generation, image_identity) = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| io::Error::other("journal coordinator is poisoned"))?;
            let (target_slot, old_slot) = match state.active_image {
                Some(image) => (1 - image.slot, Some(image.slot)),
                None => (0, None),
            };
            let current_gen = state.current_state.map_or(0, |s| s.record.generation);
            let image_gen = state.active_image.map_or(0, |img| img.generation);
            let floor = current_gen
                .max(image_gen)
                .checked_add(1)
                .ok_or_else(|| io::Error::other("checkpoint generation exhausted"))?;
            let new_image_generation = state.next_image_generation.max(floor);
            state.next_image_generation = new_image_generation
                .checked_add(1)
                .ok_or_else(|| io::Error::other("checkpoint generation exhausted"))?;
            let image_identity =
                derive_image_identity(self.data.data_identity, new_image_generation);

            let (a0, r0) = regions.active_and_reclaiming_regions()?;
            state.checkpoint_in_progress = true;
            state.window_tainted.clear();
            state.window_tainted.extend_from_slice(&a0);
            state.window_tainted.extend_from_slice(&r0);
            (target_slot, old_slot, new_image_generation, image_identity)
        };
        let mut window_guard = CheckpointWindowGuard {
            coordinator: self,
            committed: false,
        };

        let storage = regions.index.storage();
        let index_slots = u64::try_from(storage.slot_count()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "index capacity is too large")
        })?;
        let index_len = recovery_image_index_len(index_slots).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "invalid index image length")
        })?;
        let partition_ranges = storage.partition_ranges();
        let partition_count = u32::try_from(partition_ranges.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "too many partitions"))?;
        let metadata_len =
            region_metadata_encoded_len(self.data.geometry.region_count, partition_count)
                .ok_or_else(|| io::Error::other("Region metadata length overflow"))?;
        let region_table_offset = RECOVERY_IMAGE_INDEX_OFFSET
            .checked_add(index_len)
            .ok_or_else(|| io::Error::other("checkpoint image offset overflow"))?;
        let image_file_len = region_table_offset
            .checked_add(metadata_len)
            .ok_or_else(|| io::Error::other("checkpoint image length overflow"))?;

        let header = RecoveryImageHeader {
            cache_uuid: self.data.cache_uuid,
            data_identity: self.data.data_identity,
            data_superblock_generation: self.data.generation,
            hash_seed: self.data.hash_seed,
            storage_fingerprint: self.data.storage_fingerprint,
            image_identity,
            image_generation: new_image_generation,
            image_file_len,
            image_slot: target_slot,
            index_slots,
            index_offset: RECOVERY_IMAGE_INDEX_OFFSET,
            index_len,
            region_table_offset,
            region_table_len: metadata_len,
        };
        let binding = index_image_binding(header);
        let temp_path = self.paths.image_temp_path(target_slot);
        let target_path = self.paths.image_slot_path(target_slot);
        let target_journal_path = self.paths.journal_slot_path(target_slot);

        // Enforce `<= 2 * image_len` peak disk budget by removing any stale
        // unreferenced image in the inactive slot before creating `.next`.
        let _ = self.fs.remove_file(&temp_path);
        if target_path.exists() {
            let _ = self.fs.remove_file(&target_path);
        }

        let mut renamed_target = false;
        let mut wrote_target_journal = false;
        let mut step7_attempted = false;

        let write_result: io::Result<bool> = (|| {
            let image_file = self.fs.create_new(&temp_path)?;
            image_file.set_len(image_file_len)?;

            let max_partition_bytes = partition_ranges
                .iter()
                .map(|range| range.page_count * INDEX_IMAGE_PAGE_SIZE)
                .max()
                .unwrap_or(0);
            let mut partition_buf = Vec::new();
            partition_buf
                .try_reserve_exact(max_partition_bytes)
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "cannot allocate checkpoint partition buffer",
                    )
                })?;
            partition_buf.resize(max_partition_bytes, 0);

            let mut emitted_stats = Vec::new();
            emitted_stats
                .try_reserve_exact(partition_ranges.len())
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "cannot allocate checkpoint partition stats",
                    )
                })?;

            // Step 2: Atomic whole-partition copy under one shared read guard
            // per partition (eliminates torn intra-partition cuckoo relocations
            // on >4 GiB indexes), followed by lock-free 1 MiB batched CRC + write.
            for range in partition_ranges {
                if stop.is_stopped() || !regions.is_healthy() {
                    return Ok(false);
                }
                // Pre-validate untouched pages outside any partition lock.
                let mut validated = 0_usize;
                while validated < range.page_count {
                    if stop.is_stopped() || !regions.is_healthy() {
                        return Ok(false);
                    }
                    let chunk = (range.page_count - validated).min(BATCH_PAGES);
                    guarded_index_result(
                        &regions.health,
                        storage.ensure_page_range_valid(range.first_page + validated, chunk),
                    )?;
                    validated += chunk;
                }

                let partition_bytes = range.page_count * INDEX_IMAGE_PAGE_SIZE;
                guarded_index_result(
                    &regions.health,
                    storage.copy_full_partition_raw(
                        range.partition_id,
                        &mut partition_buf[..partition_bytes],
                    ),
                )?;

                let mut partition_values = 0_u64;
                let mut local_start = 0_usize;
                while local_start < range.page_count {
                    if stop.is_stopped() || !regions.is_healthy() {
                        return Ok(false);
                    }
                    let chunk_pages = (range.page_count - local_start).min(BATCH_PAGES);
                    let chunk_byte_start = local_start * INDEX_IMAGE_PAGE_SIZE;
                    let chunk_bytes = chunk_pages * INDEX_IMAGE_PAGE_SIZE;
                    let global_first = range.first_page + local_start;
                    let started = Instant::now();

                    let chunk_slice =
                        &mut partition_buf[chunk_byte_start..chunk_byte_start + chunk_bytes];
                    let chunk_values = guarded_index_result(
                        &regions.health,
                        storage.encode_raw_pages_for_image(global_first, chunk_slice, binding),
                    )?;
                    partition_values = partition_values.saturating_add(chunk_values);

                    let write_offset = RECOVERY_IMAGE_INDEX_OFFSET
                        .checked_add((global_first as u64) * (INDEX_IMAGE_PAGE_SIZE as u64))
                        .ok_or_else(|| io::Error::other("checkpoint write offset overflow"))?;
                    write_all_at(
                        image_file.as_ref(),
                        WritePoint::RecoveryImageIndex,
                        chunk_slice,
                        write_offset,
                    )?;

                    if max_bytes_per_second > 0 {
                        let target_ns = (chunk_bytes as u128)
                            .saturating_mul(1_000_000_000)
                            .div_ceil(u128::from(max_bytes_per_second));
                        let target =
                            Duration::from_nanos(u64::try_from(target_ns).unwrap_or(u64::MAX));
                        if let Some(remaining) = target.checked_sub(started.elapsed())
                            && stop.wait_interruptible(remaining)
                        {
                            return Ok(false);
                        }
                    }

                    local_start += chunk_pages;
                }
                emitted_stats.push(IndexPhysicalStats {
                    value: partition_values,
                });
            }

            if stop.is_stopped() || !regions.is_healthy() {
                return Ok(false);
            }

            // Step 3: Briefly lock RegionManager (~1 ms, zero I/O) to snapshot RegionMetadata.
            let partitions_meta = partition_metadata_from_stats(partition_ranges, &emitted_stats)?;
            let (mut metadata, a1, r1) = regions.snapshot_fuzzy_metadata(partitions_meta)?;
            metadata.root.image_identity = image_identity;
            metadata.root.image_generation = new_image_generation;
            let metadata_bytes = metadata.encode().map_err(region_metadata_io_error)?;
            if metadata_bytes.len() as u64 != metadata_len {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "checkpoint metadata length mismatch",
                ));
            }
            let header_page = header.encode().map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "invalid checkpoint header")
            })?;

            // Step 4: fdatasync(.data) so all Sealed Regions in snapshot are durable.
            self.data_file.sync(SyncPoint::WarmData, SyncMode::Data)?;

            // Step 5: Write RecoveryImageHeader + RegionMetadata + fdatasync + rename.
            write_all_at(
                image_file.as_ref(),
                WritePoint::RecoveryImageMetadata,
                &metadata_bytes,
                region_table_offset,
            )?;
            write_all_at(
                image_file.as_ref(),
                WritePoint::RecoveryImageHeader,
                &header_page,
                0,
            )?;
            image_file.sync(SyncPoint::RecoveryImage, SyncMode::Data)?;
            drop(image_file);

            if stop.is_stopped() || !regions.is_healthy() {
                return Ok(false);
            }
            self.fs.rename(&temp_path, &target_path)?;
            renamed_target = true;
            self.fs.sync_parent(&target_path)?;

            // Step 6 & Step 7: Under coordinator lock (linearized with journal fencing),
            // advance `journal_epoch`, write paired `.journal.{target_slot}` WITHOUT
            // touching `.journal.{old_slot}`, then publish ONE 4 KiB `RUNNING` state page.
            let mut state = self
                .state
                .lock()
                .map_err(|_| io::Error::other("journal coordinator is poisoned"))?;
            if stop.is_stopped() || !regions.is_healthy() {
                return Ok(false);
            }

            let next_epoch = state.journal_epoch.wrapping_add(1);
            let had_active_image = state.active_image.is_some();
            let (a2, r2, cur_next_seqno) =
                regions.snapshot_active_seqno_and_advance_epoch(next_epoch)?;
            state.journal_epoch = next_epoch;

            let new_hw = if had_active_image {
                state
                    .durable_seqno_high_water
                    .max(cur_next_seqno.saturating_add(SEQNO_LEASE_STRIDE))
                    .min(u64::MAX - 1)
            } else {
                cur_next_seqno
                    .saturating_add(SEQNO_LEASE_STRIDE)
                    .min(u64::MAX - 1)
            };

            // For the very first checkpoint (transitioning from `u64::MAX - 1`),
            // clamp `RegionManager`'s high-water down to `new_hw` so no foreground
            // allocation can race past `new_hw` before Step 7 commits; restore to
            // `u64::MAX - 1` if Step 6 aborts before Step 7. Never raise
            // `durable_seqno_high_water` before Step 7 fsync succeeds!
            if !had_active_image {
                regions.set_durable_seqno_high_water(new_hw)?;
            }

            let mut t_window = Vec::with_capacity(
                state.window_tainted.len() + a1.len() + r1.len() + a2.len() + r2.len(),
            );
            t_window.extend_from_slice(&state.window_tainted);
            t_window.extend_from_slice(&a1);
            t_window.extend_from_slice(&r1);
            t_window.extend_from_slice(&a2);
            t_window.extend_from_slice(&r2);
            t_window.sort_unstable();
            t_window.dedup();

            // Step 6: Atomic `.journal.{target_slot}.next -> rename -> .journal.{target_slot}`.
            // `.journal.{old_slot}` remains completely untouched!
            let (new_journal_file, new_journal_offset) = match write_compacted_journal(
                self.fs.as_ref(),
                &self.paths,
                target_slot,
                new_image_generation,
                new_hw,
                &t_window,
                &[],
            ) {
                Ok(opened) => {
                    wrote_target_journal = true;
                    opened
                }
                Err(error) => {
                    if !had_active_image {
                        let _ = regions.set_durable_seqno_high_water(u64::MAX - 1);
                    }
                    return Err(error);
                }
            };

            // Step 7: Write ONE 4 KiB `RUNNING` state page to opposite `.state` slot + fdatasync.
            // On ANY failure here, fail closed (`enter_miss_only`) because `.state` may
            // already be partially/visibly updated on disk.
            let binding = StateBinding::from_data(self.data, Some(header.image_binding()));
            let next_state =
                prepare_next_state(state.current_state, SessionState::Running, binding).map_err(
                    |_| io::Error::other("checkpoint RUNNING state generation exhausted"),
                )?;
            step7_attempted = true;
            let state_publish = write_state_page(
                self.state_file.as_ref(),
                &next_state.page,
                next_state.offset(),
            )
            .and_then(|()| {
                self.state_file
                    .sync(SyncPoint::RunningState, SyncMode::Data)
            });
            if let Err(error) = state_publish {
                regions.enter_miss_only_with_error("checkpoint_state_publish_failed", &error);
                return Err(error);
            }

            // ONLY after Step 7 fsync succeeds: advance durable seqno high-water
            // in RegionManager and switch active journal & image handles.
            regions.set_durable_seqno_high_water(new_hw)?;
            state.current_state = Some(SelectedState {
                slot: next_state.slot,
                record: next_state.record,
            });
            state.active_image = Some(header.image_binding());
            state.journal_file = Some(new_journal_file);
            state.journal_offset = new_journal_offset;
            state.durable_seqno_high_water = new_hw;
            state.journal_tainted.reset_from(&t_window);
            state.checkpoint_in_progress = false;
            state.window_tainted.clear();
            window_guard.committed = true;
            drop(state);

            // Stop any running background warmer before unlinking the old image
            // so Windows never sees an open handle on `.image.{old_slot}`.
            regions.stop_background_warmer();
            if let Some(old_slot) = old_slot
                && old_slot != target_slot
            {
                let _ = self.fs.remove_file(&self.paths.image_slot_path(old_slot));
                let _ = self.fs.remove_file(&self.paths.journal_slot_path(old_slot));
            }
            Ok(true)
        })();

        if !matches!(write_result, Ok(true)) {
            let _ = self.fs.remove_file(&temp_path);
            if !step7_attempted {
                if renamed_target {
                    let _ = self.fs.remove_file(&target_path);
                }
                if wrote_target_journal {
                    let _ = self.fs.remove_file(&target_journal_path);
                }
            }
        }
        write_result
    }
}

fn append_and_sync_journal(state: &mut CoordinatorState, record: JournalRecord) -> io::Result<()> {
    let encoded = record.encode();
    let offset = state.journal_offset;
    let file = state
        .journal_file
        .as_deref()
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "journal file is not open"))?;
    write_all_at(file, WritePoint::Journal, &encoded, offset)?;
    file.sync(SyncPoint::Journal, SyncMode::Data)?;
    state.journal_offset = offset
        .checked_add(JOURNAL_RECORD_SIZE as u64)
        .ok_or_else(|| io::Error::other("journal file offset overflow"))?;
    Ok(())
}

/// Atomically writes a fresh compacted `.journal.{slot}.next`, syncs it,
/// renames it over `.journal.{slot}`, syncs the parent directory, and reopens
/// `.journal.{slot}` ready for subsequent appends.
pub fn write_compacted_journal(
    fs: &dyn DynFileSystem,
    paths: &RegionPaths,
    slot: u8,
    checkpoint_generation: u64,
    seqno_high_water: u64,
    tainted_carryover: &[u32],
    activated_regions: &[u32],
) -> io::Result<(Box<dyn StorageFile>, u64)> {
    debug_assert!(tainted_carryover.is_sorted());
    let target = paths.journal_slot_path(slot);
    let temp = paths.journal_temp_path(slot);
    let _ = fs.remove_file(&temp);

    let mut payload = Vec::with_capacity(
        (1 + tainted_carryover.len() + activated_regions.len()) * JOURNAL_RECORD_SIZE,
    );
    payload.extend_from_slice(
        &JournalRecord {
            checkpoint_generation,
            seqno_high_water,
            region_id: 0,
            op: JournalOp::SeqnoLease,
        }
        .encode(),
    );
    for &region_id in tainted_carryover {
        payload.extend_from_slice(
            &JournalRecord {
                checkpoint_generation,
                seqno_high_water,
                region_id,
                op: JournalOp::TaintedCarryover,
            }
            .encode(),
        );
    }
    for &region_id in activated_regions {
        if tainted_carryover.binary_search(&region_id).is_ok() {
            continue;
        }
        payload.extend_from_slice(
            &JournalRecord {
                checkpoint_generation,
                seqno_high_water,
                region_id,
                op: JournalOp::Activate,
            }
            .encode(),
        );
    }

    let persisted = (|| -> io::Result<()> {
        let file = fs.create_new(&temp)?;
        write_all_at(file.as_ref(), WritePoint::Journal, &payload, 0)?;
        file.sync(SyncPoint::Journal, SyncMode::Data)?;
        drop(file);
        fs.rename(&temp, &target)?;
        fs.sync_parent(&target)?;
        Ok(())
    })();
    if persisted.is_err() {
        let _ = fs.remove_file(&temp);
    }
    persisted?;

    let journal_file = fs.open(&target, false, IoMode::Buffered)?;
    Ok((journal_file, payload.len() as u64))
}
