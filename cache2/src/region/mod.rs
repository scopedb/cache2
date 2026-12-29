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

//! Steady-state Region authority and bounded request-path operations.

use std::fmt;
use std::hint::spin_loop;
use std::io;
use std::ops::Range;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::TryLockError;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use crate::checksum::crc32c;
use crate::config::runtime::CachePolicy;
use crate::hashing::route_hash;
use crate::io::background::BackgroundIoAttempt;
use crate::io::engine::IoEngine;
use crate::io::engine::ReadSlot;
use crate::io::file::DIRECT_IO_ALIGNMENT;
use crate::io::file::is_read_resource_exhaustion;
use crate::managed_memory::BufferLease;
use crate::region::appender::WriteCompletion;
use crate::region::appender::submit_write_segment;
use crate::region::footer::FOOTER_ENTRY_SIZE;
use crate::region::footer::FooterEntry;
use crate::region::index::ReclaimIndexAction;
use crate::region::index::RegionIndex;
use crate::region::index::heat_memory_bytes;
use crate::region::index::packed::IndexEntry;
use crate::region::index::packed::PackedLocation;
use crate::region::index::storage::IndexPartitionRange;
use crate::region::index::storage::IndexPhysicalStats;
use crate::region::index::storage::IndexStorageError;
use crate::region::index::storage::PartitionedIndexStorage;
use crate::region::index::storage::WARM_IMAGE_WRITE_BATCH_BYTES;
use crate::region::index::storage::canonical_index_partition_ranges;
use crate::region::index::storage::page_format::INDEX_IMAGE_PAGE_SIZE;
use crate::region::manager::RegionManager;
use crate::region::manager::RegionMutationError;
use crate::region::manager::RegionReclaimReceipt;
use crate::region::manager::RegionWriteSpan;
use crate::region::manager::ReinsertBudget;
use crate::region::reader::PendingRead;
use crate::region::reader::ReadCandidate;
use crate::region::reader::ReadCompletion;
use crate::region::reader::ReadDesc;
#[cfg(test)]
use crate::region::reader::describe_read;
use crate::region::reader::submit_read;
use crate::region::record::RECORD_ALIGNMENT;
use crate::region::record::RECORD_HEADER_SIZE;
use crate::region::record::RecordHeader;
use crate::region::record::codec::RecordEncodeError;
use crate::region::record::codec::RecordPayload;
use crate::region::record::codec::encode_reinsert_into_hashed;
use crate::region::record::codec::encode_value_into_hashed;
#[cfg(test)]
use crate::region::record::codec::hash_key;
use crate::region::recovery::DataGeometry;
use crate::region::recovery::metadata::PartitionMetadataRecord;
use crate::region::recovery::metadata::RegionMetadata;
use crate::region::recovery::metadata::RegionMetadataError;
use crate::region::recovery::metadata::region_metadata_encoded_len;
use crate::region::recovery::recovery_image_index_len;
use crate::region::staging::AppendStaging;
use crate::region::staging::FlushKind;
use crate::region::staging::FooterlessSinglePublish;
use crate::region::staging::IoWriteSegment;
use crate::region::staging::MemTableBuffer;
use crate::region::staging::ReinsertOverride;
use crate::region::staging::StageAppend;
use crate::region::staging::StagedFlush;
use crate::region::staging::StagingEncodeError;
use crate::region::staging::StagingError;
use crate::region::staging::TombstoneAppend;
use crate::snapshot::CacheIndexSnapshot;
use crate::snapshot::RegionSnapshot;

pub mod appender;
pub mod footer;
pub mod index;
pub mod manager;
pub mod persistence;
pub mod reader;
pub mod record;
pub mod recovery;
pub mod staging;

const REGION_HEALTHY: u8 = 0;
const REGION_MISS_ONLY: u8 = 1;
/// One-way health fence shared by the live, frozen, and prepared-clean owners.
/// Once a lazy index fault rejects the recovery image, no later phase may
/// publish CLEAN from the partially trusted authority.
#[derive(Clone)]
pub struct RegionHealthLatch {
    state: Arc<AtomicU8>,
}

impl RegionHealthLatch {
    fn healthy() -> Self {
        Self {
            state: Arc::new(AtomicU8::new(REGION_HEALTHY)),
        }
    }

    pub fn is_healthy(&self) -> bool {
        self.state.load(Ordering::Acquire) == REGION_HEALTHY
    }

    pub fn enter_miss_only(&self) {
        if self.transition_to_miss_only() {
            log::warn!(
                target: "cache2::health",
                event = "cache_miss_only",
                reason = "internal_failure";
                "cache entered miss-only mode"
            );
        }
    }

    fn enter_miss_only_with_error(&self, reason: &'static str, error: &impl fmt::Display) {
        if self.transition_to_miss_only() {
            log::warn!(
                target: "cache2::health",
                event = "cache_miss_only",
                reason,
                error:% = error;
                "cache entered miss-only mode"
            );
        }
    }

    fn transition_to_miss_only(&self) -> bool {
        self.state
            .compare_exchange(
                REGION_HEALTHY,
                REGION_MISS_ONLY,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    fn require_healthy(&self) -> io::Result<()> {
        self.is_healthy().then_some(()).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "Region store is miss-only and cannot publish CLEAN",
            )
        })
    }
}

/// The steady-state owner of Region allocation, FIFO rotation, and write-span
/// accounting. Index publication is deliberately independent; reads validate
/// the physical record locally and may observe an older valid completion.
struct RegionManagerLock {
    state: Mutex<RegionManager>,
    health: RegionHealthLatch,
}

impl RegionManagerLock {
    fn new(manager: RegionManager, health: RegionHealthLatch) -> Self {
        Self {
            state: Mutex::new(manager),
            health,
        }
    }

    fn lock(&self) -> io::Result<MutexGuard<'_, RegionManager>> {
        self.health.require_healthy()?;
        match self.state.lock() {
            Ok(guard) if self.health.is_healthy() => Ok(guard),
            Ok(_) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Region store became miss-only while acquiring Region authority",
            )),
            Err(_) => {
                self.health.enter_miss_only();
                Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Region manager is poisoned",
                ))
            }
        }
    }

    fn try_lock(&self) -> io::Result<Option<MutexGuard<'_, RegionManager>>> {
        self.health.require_healthy()?;
        match self.state.try_lock() {
            Ok(guard) if self.health.is_healthy() => Ok(Some(guard)),
            Ok(_) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Region store became miss-only while acquiring Region authority",
            )),
            Err(TryLockError::WouldBlock) => Ok(None),
            Err(TryLockError::Poisoned(_)) => {
                self.health.enter_miss_only();
                Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Region manager is poisoned",
                ))
            }
        }
    }
}

pub struct FrozenRegionStore {
    regions: Arc<RegionStore>,
    metadata: RegionMetadata,
}

/// Live L2 index, Region allocation, and append/read/reclaim coordination.
pub struct RegionStore {
    index: RegionIndex,
    geometry: DataGeometry,
    manager: RegionManagerLock,
    append_gates: Box<[Mutex<()>]>,
    region_generations: Box<[AtomicU64]>,
    health: RegionHealthLatch,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RegionReclaimStats {
    pub records_scanned: u64,
    pub records_removed: u64,
    pub bytes_read: u64,
    pub reinsert_records: u64,
    pub reinsert_bytes: u64,
    pub reinsert_skipped: u64,
    pub reinsert_budget_skipped: u64,
    pub reinsert_budget_filtered: u64,
}

pub struct RegionReinsertRecord<'a> {
    pub hash: u64,
    pub previous_location: PackedLocation,
    pub logical_seqno: u64,
    pub record_bytes: u32,
    // Constructed only after payload validation; the same borrowed bytes and
    // checksum travel together into staging without a second payload scan.
    pub payload: RecordPayload<'a>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegionStageValue {
    Staged {
        seqno: u64,
        previous_bytes: usize,
        current_bytes: usize,
        footerless_full: bool,
    },
    Contended,
    NeedsFlush,
    NeedsRotation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegionStageReinsert {
    Value(RegionStageValue),
    SkippedStale { index_removed: bool },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReinsertStageOutcome {
    Staged,
    SkippedStale { index_removed: bool },
    RejectedPressure,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StagedTombstone {
    pub shard_id: usize,
    pub previous_entries: u32,
    pub current_entries: u32,
    pub previous_bytes: usize,
    pub current_bytes: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeleteOutcome {
    Deleted {
        seqno: u64,
        staged_tombstone: Option<StagedTombstone>,
    },
    Contended,
    NeedsRotation {
        shard_id: usize,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FlushMode {
    Partial,
    FullSeal,
    WarmCloseSeal,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FlushOutcome {
    pub span: RegionWriteSpan,
    pub bytes_written: u64,
    pub rotated: bool,
    pub sealed_completed: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HotReclaimCandidate {
    pub key_hash: u64,
    pub location: PackedLocation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegionRotation {
    Idle,
    Pending,
    Rotated,
}

pub struct RegionValue {
    buffer: BufferLease,
    buffer_len: usize,
    value_range: Range<usize>,
    seqno: u64,
}

// SAFETY: this type is constructed only after the owned record read reaches
// terminal completion. From then until drop, it exposes initialized bytes only
// through shared slices and never returns the allocation to a mutable pool.
unsafe impl Sync for RegionValue {}

impl RegionValue {
    pub fn from_volatile_buffer(buffer: BufferLease, value_len: usize, seqno: u64) -> Self {
        Self {
            buffer,
            buffer_len: value_len,
            value_range: 0..value_len,
            seqno,
        }
    }

    pub fn value(&self) -> &[u8] {
        &self
            .buffer
            .prepared(self.buffer_len)
            .expect("validated read retains its prepared buffer")[self.value_range.clone()]
    }

    pub const fn seqno(&self) -> u64 {
        self.seqno
    }
}

impl RegionStore {
    #[cfg(test)]
    pub fn lock_manager_for_test(&self) -> MutexGuard<'_, RegionManager> {
        self.manager.lock().unwrap()
    }

    #[cfg(test)]
    pub fn lock_append_for_test(&self, shard_id: usize) -> MutexGuard<'_, ()> {
        self.append_gates[shard_id].lock().unwrap()
    }

    /// Consume the index and Region metadata into one live store.
    pub fn from_recovery(
        index: PartitionedIndexStorage,
        metadata: RegionMetadata,
    ) -> io::Result<Self> {
        let physical_stats = index.partition_stats().map_err(index_storage_io_error)?;
        let slot_count = u64::try_from(index.slot_count()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "index capacity is too large")
        })?;
        if metadata.root.index_slots != slot_count
            || metadata.root.partition_count as usize != index.partition_count()
            || !metadata_partition_stats_match(&metadata, &physical_stats)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "index and Region metadata do not describe one authority",
            ));
        }
        let data_file_len =
            DataGeometry::expected_file_len(metadata.root.region_size, metadata.root.region_count)
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "data geometry overflow")
                })?;
        let geometry = DataGeometry {
            data_file_len,
            region_size: metadata.root.region_size,
            region_count: metadata.root.region_count,
        };
        let manager = RegionManager::from_metadata(metadata).map_err(region_metadata_io_error)?;
        let mut append_gates = Vec::new();
        append_gates
            .try_reserve_exact(manager.active_regions().len())
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "cannot allocate append shard gates",
                )
            })?;
        append_gates.resize_with(manager.active_regions().len(), || Mutex::new(()));
        let mut region_generations = Vec::new();
        region_generations
            .try_reserve_exact(manager.regions().len())
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "cannot allocate Region generations",
                )
            })?;
        for region in manager.regions() {
            region_generations.push(AtomicU64::new(region.created_seqno));
        }
        let health = RegionHealthLatch::healthy();
        let index = RegionIndex::from_storage(index).map_err(index_storage_io_error)?;
        Ok(Self {
            index,
            geometry,
            manager: RegionManagerLock::new(manager, health.clone()),
            append_gates: append_gates.into_boxed_slice(),
            region_generations: region_generations.into_boxed_slice(),
            health,
        })
    }

    /// Freeze the quiescent index and Region metadata for a recovery image.
    /// The caller must stop mutation admission and finish all accepted writes first.
    pub fn freeze(self: Arc<Self>) -> io::Result<FrozenRegionStore> {
        self.health.require_healthy()?;
        let regions = self;
        if regions.append_gates.iter().any(Mutex::is_poisoned) {
            regions.health.enter_miss_only();
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "append shard gate is poisoned",
            ));
        }
        let partitions = index_partition_metadata(regions.index.storage(), &regions.health)?;
        let metadata = regions
            .manager
            .lock()?
            .freeze_metadata(partitions)
            .map_err(region_metadata_io_error)?;
        regions.health.require_healthy()?;
        Ok(FrozenRegionStore { regions, metadata })
    }

    pub fn release_index_backing(&self) {
        self.index.storage().release_backing();
    }

    pub const fn shard_count(&self) -> usize {
        self.append_gates.len()
    }

    pub const fn index_slot_count(&self) -> usize {
        self.index.storage().slot_count()
    }

    pub const fn region_count(&self) -> usize {
        self.region_generations.len()
    }

    pub fn is_reclaim_urgent(&self) -> io::Result<bool> {
        Ok(self.manager.lock()?.is_reclaim_urgent())
    }

    pub fn rotation_requested(&self, shard_id: usize) -> io::Result<bool> {
        self.manager
            .lock()?
            .rotation_requested(shard_id)
            .map_err(|error| region_mutation_context("rotation query", error))
    }

    pub fn configure_reclaim_workers(&self, workers: usize) -> io::Result<()> {
        self.manager
            .lock()?
            .configure_reclaim_workers(workers)
            .map_err(region_metadata_io_error)
    }

    pub fn append_shard(&self, hash: u64) -> usize {
        route_hash(hash, self.append_gates.len())
    }

    pub fn region_snapshot(&self) -> io::Result<RegionSnapshot> {
        self.manager
            .lock()?
            .region_snapshot()
            .map_err(region_metadata_io_error)
    }

    pub fn index_snapshot(&self) -> io::Result<CacheIndexSnapshot> {
        self.index.snapshot().map_err(index_storage_io_error)
    }

    pub fn set_cache_policy(&mut self, policy: CachePolicy) {
        self.index.cache_policy = policy;
    }

    pub fn set_index_activity_counters_enabled(&self, enabled: bool) {
        self.index.set_activity_counters_enabled(enabled);
    }

    pub fn begin_reclaim(&self) -> io::Result<Option<RegionReclaimReceipt>> {
        self.manager
            .lock()?
            .begin_reclaim()
            .map_err(|error| region_mutation_context("reclaim begin", error))
    }

    pub fn reclaim_needed(&self) -> io::Result<bool> {
        Ok(self.manager.lock()?.reclaim_needed())
    }

    pub fn reinsert_budget(&self) -> io::Result<ReinsertBudget> {
        Ok(self
            .manager
            .lock()?
            .reinsert_budget(self.index.cache_policy))
    }

    pub fn reclaim_absolute(&self, receipt: RegionReclaimReceipt) -> io::Result<u64> {
        self.geometry
            .region_offset(receipt.region_id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "reclaim offset overflow"))
    }

    /// Evaluates one chunk of decoded footer entries against `RegionIndex`
    /// purely in RAM, clearing all cold mappings with zero payload disk I/O and
    /// collecting hot current candidates for selective point-read reinsert.
    pub fn reclaim_prepare_footer_entries(
        &self,
        receipt: RegionReclaimReceipt,
        entries_bytes: &[u8],
        data_end_offset: u32,
        max_hot_candidates: usize,
        stats: &mut RegionReclaimStats,
        hot_candidates: &mut Vec<HotReclaimCandidate>,
    ) -> io::Result<u64> {
        let (chunks, remainder) = entries_bytes.as_chunks::<FOOTER_ENTRY_SIZE>();
        if !remainder.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "footer entries slice is not 16-byte aligned",
            ));
        }
        let mut live_records = 0_u64;
        for chunk in chunks {
            let entry = FooterEntry::decode(chunk).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "reclaim encountered corrupt footer entry",
                )
            })?;
            if entry.is_tombstone() {
                continue;
            }
            if entry.offset >= data_end_offset {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "reclaim footer entry offset exceeds data_end_offset",
                ));
            }
            let location = entry.packed_location(receipt.region_id).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "reclaim footer entry has invalid size class or offset",
                )
            })?;
            let action = self
                .index
                .prepare_reclaim(entry.key_hash, location)
                .map_err(index_storage_io_error)?;
            match action {
                ReclaimIndexAction::Missing => {}
                ReclaimIndexAction::Removed => {
                    stats.records_removed = stats.records_removed.saturating_add(1);
                }
                ReclaimIndexAction::Reinsert => {
                    let candidate = HotReclaimCandidate {
                        key_hash: entry.key_hash,
                        location,
                    };
                    if hot_candidates.len() < max_hot_candidates {
                        hot_candidates.push(candidate);
                    } else {
                        self.reclaim_drop_hot_candidate(candidate, stats)?;
                    }
                }
            }
            live_records = live_records.saturating_add(1);
            stats.records_scanned = stats.records_scanned.saturating_add(1);
        }
        Ok(live_records)
    }

    /// Reclaims a single-record footerless full Region (`footer_len == 0`) by
    /// reading only its 4 KiB header page (zero payload disk I/O).
    pub fn reclaim_single_footerless_header(
        &self,
        receipt: RegionReclaimReceipt,
        header_page: &[u8],
        budget: ReinsertBudget,
    ) -> io::Result<RegionReclaimStats> {
        if receipt.footer_len != 0 || receipt.physical_record_count != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "footerless reclaim requires exactly one physical record",
            ));
        }
        let header = header_page
            .get(..RECORD_HEADER_SIZE)
            .and_then(RecordHeader::decode)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "reclaim found invalid footerless record header",
                )
            })?;
        if header.region_generation != receipt.created_seqno
            || u64::from(header.record_len) > receipt.used_offset
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "reclaim footerless record header metadata mismatch",
            ));
        }
        let payload_end = RECORD_HEADER_SIZE
            .checked_add(usize::from(header.key_len))
            .and_then(|end| end.checked_add(header.value_len as usize))
            .filter(|end| *end <= header.record_len as usize)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "reclaim footerless record payload out of bounds",
                )
            })?;
        let _ = payload_end;
        let location = PackedLocation::new(receipt.region_id, 0, header.record_len)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        let mut stats = RegionReclaimStats {
            records_scanned: 1,
            bytes_read: header_page.len() as u64,
            ..RegionReclaimStats::default()
        };
        match self
            .index
            .prepare_reclaim(header.key_hash, location)
            .map_err(index_storage_io_error)?
        {
            ReclaimIndexAction::Missing => {}
            ReclaimIndexAction::Removed => {
                stats.records_removed = 1;
            }
            ReclaimIndexAction::Reinsert => {
                // A single-record footerless Region (> region_size - 80) can
                // never fit inside the <= 1/4 Region reinsert budget.
                if self
                    .index
                    .remove_if_match(header.key_hash, location)
                    .map_err(index_storage_io_error)?
                {
                    stats.records_removed = 1;
                }
                stats.reinsert_skipped = 1;
                if budget != ReinsertBudget::Disabled {
                    stats.reinsert_budget_skipped = 1;
                }
            }
        }
        Ok(stats)
    }

    /// Validates and selectively reinserts one hot candidate read from a
    /// coalesced hot span during footer-driven reclaim.
    #[expect(
        clippy::too_many_arguments,
        reason = "reclaim hot-candidate processor shares mutable budget and stats accumulators"
    )]
    pub fn reclaim_process_hot_candidate(
        &self,
        receipt: RegionReclaimReceipt,
        candidate: HotReclaimCandidate,
        record_slice: &[u8],
        reinsert_budget: &mut u64,
        accepting_reinserts: &mut bool,
        stats: &mut RegionReclaimStats,
        mut try_reinsert: impl FnMut(RegionReinsertRecord<'_>) -> io::Result<ReinsertStageOutcome>,
    ) -> io::Result<()> {
        let header = record_slice
            .get(..RECORD_HEADER_SIZE)
            .and_then(RecordHeader::decode)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "reclaim hot point-read found invalid record header",
                )
            })?;
        let record_len = usize::try_from(header.record_len).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "reclaim hot record length overflow",
            )
        })?;
        let exact_record = record_slice.get(..record_len).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "reclaim hot record crosses its read span",
            )
        })?;
        let key_end = RECORD_HEADER_SIZE
            .checked_add(usize::from(header.key_len))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "reclaim hot record key length overflow",
                )
            })?;
        let payload_end = key_end
            .checked_add(header.value_len as usize)
            .filter(|end| *end <= exact_record.len())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "reclaim hot record payload out of bounds",
                )
            })?;
        let exact_location = PackedLocation::new(
            receipt.region_id,
            candidate.location.offset(),
            header.record_len,
        )
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        if header.region_generation != receipt.created_seqno
            || header.key_hash != candidate.key_hash
            || !candidate.location.index_equivalent(exact_location)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "reclaim hot record identity does not match footer entry",
            ));
        }

        let key = &exact_record[RECORD_HEADER_SIZE..key_end];
        let value = &exact_record[key_end..payload_end];
        let rewrite_bytes = RecordHeader::aligned_len(key.len(), value.len()).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "reclaim replacement record is too large",
            )
        })?;
        let within_budget = u64::from(rewrite_bytes) <= *reinsert_budget;
        let mut outcome = None;
        if (*accepting_reinserts || !within_budget)
            && let Some(payload) = RecordPayload::validate(key, value, header.payload_crc)
        {
            if within_budget {
                let stage_outcome = try_reinsert(RegionReinsertRecord {
                    hash: header.key_hash,
                    previous_location: candidate.location,
                    logical_seqno: header.seqno,
                    record_bytes: rewrite_bytes,
                    payload,
                })?;
                if stage_outcome == ReinsertStageOutcome::RejectedPressure {
                    *accepting_reinserts = false;
                }
                outcome = Some(stage_outcome);
            } else {
                stats.reinsert_budget_skipped = stats.reinsert_budget_skipped.saturating_add(1);
            }
        }
        match outcome {
            Some(ReinsertStageOutcome::Staged) => {
                *reinsert_budget = reinsert_budget.saturating_sub(u64::from(rewrite_bytes));
                stats.reinsert_records = stats.reinsert_records.saturating_add(1);
                stats.reinsert_bytes = stats
                    .reinsert_bytes
                    .saturating_add(u64::from(rewrite_bytes));
            }
            Some(ReinsertStageOutcome::SkippedStale { index_removed }) => {
                if index_removed {
                    stats.records_removed = stats.records_removed.saturating_add(1);
                }
                stats.reinsert_skipped = stats.reinsert_skipped.saturating_add(1);
            }
            Some(ReinsertStageOutcome::RejectedPressure) | None => {
                self.reclaim_drop_hot_candidate(candidate, stats)?;
            }
        }
        Ok(())
    }

    /// Removes one un-reinserted hot candidate from `RegionIndex` without
    /// reading its payload from storage.
    pub fn reclaim_drop_hot_candidate(
        &self,
        candidate: HotReclaimCandidate,
        stats: &mut RegionReclaimStats,
    ) -> io::Result<()> {
        if self
            .index
            .remove_if_match(candidate.key_hash, candidate.location)
            .map_err(index_storage_io_error)?
        {
            stats.records_removed = stats.records_removed.saturating_add(1);
        }
        stats.reinsert_skipped = stats.reinsert_skipped.saturating_add(1);
        Ok(())
    }

    /// Computes the aligned per-Region hot-record reinsertion byte budget.
    pub fn reclaim_reinsert_budget_bytes(used_offset: u64, budget: ReinsertBudget) -> u64 {
        if budget == ReinsertBudget::Disabled {
            return 0;
        }
        let alignment = u64::from(RECORD_ALIGNMENT);
        let divisor = if budget == ReinsertBudget::Expanded {
            4
        } else {
            8
        };
        let raw_budget = (used_offset / divisor).saturating_sub(DIRECT_IO_ALIGNMENT as u64);
        raw_budget - raw_budget % alignment
    }

    /// Scans one exact sealed prefix (retained for unit-test coverage of payload
    /// validation & budget accounting).
    #[cfg(test)]
    pub fn scan_reclaim(
        &self,
        receipt: RegionReclaimReceipt,
        bytes: &[u8],
        budget: ReinsertBudget,
        mut try_reinsert: impl FnMut(RegionReinsertRecord<'_>) -> io::Result<ReinsertStageOutcome>,
    ) -> io::Result<RegionReclaimStats> {
        if bytes.len() as u64 != receipt.used_offset {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "reclaim read does not match the sealed Region prefix",
            ));
        }
        let mut offset = 0_usize;
        let mut stats = RegionReclaimStats {
            bytes_read: receipt.used_offset,
            ..RegionReclaimStats::default()
        };
        let alignment = u64::from(RECORD_ALIGNMENT);
        let mut accepting_reinserts = budget != ReinsertBudget::Disabled;
        let divisor = if budget == ReinsertBudget::Expanded {
            4
        } else {
            8
        };
        let raw_budget = (receipt.used_offset / divisor).saturating_sub(DIRECT_IO_ALIGNMENT as u64);
        let mut reinsert_budget = raw_budget - raw_budget % alignment;
        while offset < bytes.len() {
            let header_end = offset.checked_add(RECORD_HEADER_SIZE).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "reclaim header offset overflow")
            })?;
            let header = bytes
                .get(offset..header_end)
                .and_then(RecordHeader::decode)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "reclaim found an invalid record header",
                    )
                })?;
            let record_len = usize::try_from(header.record_len).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "reclaim record length is too large",
                )
            })?;
            let record_end = offset
                .checked_add(record_len)
                .filter(|end| *end <= bytes.len())
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "reclaim record crosses the sealed prefix",
                    )
                })?;
            let payload_end = header_end
                .checked_add(usize::from(header.key_len))
                .and_then(|end| end.checked_add(header.value_len as usize))
                .filter(|end| *end <= record_end)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "reclaim record payload is out of bounds",
                    )
                })?;
            if header.region_generation != receipt.created_seqno {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "reclaim record belongs to another Region generation",
                ));
            }
            let location = PackedLocation::new(
                receipt.region_id,
                u32::try_from(offset).map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "reclaim record offset is too large",
                    )
                })?,
                header.record_len,
            )
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
            let action = self
                .index
                .prepare_reclaim(header.key_hash, location)
                .map_err(index_storage_io_error)?;
            match action {
                ReclaimIndexAction::Missing => {}
                ReclaimIndexAction::Removed => {
                    stats.records_removed = stats.records_removed.saturating_add(1);
                }
                ReclaimIndexAction::Reinsert => {
                    let key_end = header_end + usize::from(header.key_len);
                    let key = &bytes[header_end..key_end];
                    let value = &bytes[key_end..payload_end];
                    let rewrite_bytes = RecordHeader::aligned_len(key.len(), value.len())
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidData,
                                "reclaim replacement record is too large",
                            )
                        })?;
                    let within_budget = u64::from(rewrite_bytes) <= reinsert_budget;
                    // Once the sink stops, in-budget records will only be removed.
                    // Over-budget records still need validation because the
                    // budget-skipped counter excludes corrupt payloads.
                    let mut outcome = None;
                    if (accepting_reinserts || !within_budget)
                        && let Some(payload) =
                            RecordPayload::validate(key, value, header.payload_crc)
                    {
                        if within_budget {
                            let stage_outcome = try_reinsert(RegionReinsertRecord {
                                hash: header.key_hash,
                                previous_location: location,
                                logical_seqno: header.seqno,
                                record_bytes: rewrite_bytes,
                                payload,
                            })?;
                            if stage_outcome == ReinsertStageOutcome::RejectedPressure {
                                accepting_reinserts = false;
                            }
                            outcome = Some(stage_outcome);
                        } else {
                            stats.reinsert_budget_skipped =
                                stats.reinsert_budget_skipped.saturating_add(1);
                        }
                    }
                    match outcome {
                        Some(ReinsertStageOutcome::Staged) => {
                            reinsert_budget =
                                reinsert_budget.saturating_sub(u64::from(rewrite_bytes));
                            stats.reinsert_records = stats.reinsert_records.saturating_add(1);
                            stats.reinsert_bytes = stats
                                .reinsert_bytes
                                .saturating_add(u64::from(rewrite_bytes));
                        }
                        Some(ReinsertStageOutcome::SkippedStale { index_removed }) => {
                            if index_removed {
                                stats.records_removed = stats.records_removed.saturating_add(1);
                            }
                            stats.reinsert_skipped = stats.reinsert_skipped.saturating_add(1);
                        }
                        Some(ReinsertStageOutcome::RejectedPressure) | None => {
                            if self
                                .index
                                .remove_if_match(header.key_hash, location)
                                .map_err(index_storage_io_error)?
                            {
                                stats.records_removed = stats.records_removed.saturating_add(1);
                            }
                            stats.reinsert_skipped = stats.reinsert_skipped.saturating_add(1);
                        }
                    }
                }
            }
            stats.records_scanned = stats.records_scanned.saturating_add(1);
            offset = record_end;
        }
        if stats.records_scanned != receipt.physical_record_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "reclaim record count does not match Region metadata",
            ));
        }
        Ok(stats)
    }

    /// Releases one fully scanned source only after every accepted replacement
    /// batch has completed and conditionally published.
    pub fn complete_reclaim(&self, receipt: RegionReclaimReceipt) -> io::Result<()> {
        let generation = self
            .region_generations
            .get(receipt.region_id as usize)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "reclaim Region id is out of bounds",
                )
            })?;
        generation.store(0, Ordering::Release);
        self.manager
            .lock()?
            .finish_reclaim(receipt)
            .map_err(|error| region_mutation_context("reclaim completion", error))?;
        Ok(())
    }

    pub fn enter_miss_only(&self) {
        self.health.enter_miss_only();
    }

    pub fn enter_miss_only_with_error(&self, reason: &'static str, error: &impl fmt::Display) {
        self.health.enter_miss_only_with_error(reason, error);
    }

    pub fn is_healthy(&self) -> bool {
        self.health.is_healthy()
    }

    fn lock_shard_mutation(&self, shard_id: usize) -> io::Result<MutexGuard<'_, ()>> {
        let gate = self.append_gate(shard_id)?;
        self.lock_shard_gate(gate)
    }

    fn append_gate(&self, shard_id: usize) -> io::Result<&Mutex<()>> {
        self.append_gates.get(shard_id).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "data shard is out of bounds")
        })
    }

    fn lock_shard_gate<'a>(&self, gate: &'a Mutex<()>) -> io::Result<MutexGuard<'a, ()>> {
        self.health.require_healthy()?;
        gate.lock().map_err(|_| {
            self.health.enter_miss_only();
            io::Error::new(io::ErrorKind::InvalidData, "append shard gate is poisoned")
        })
    }

    /// The first production-facing operation intentionally exposes only typed
    /// point semantics. A lazy image failure latches the whole L2 miss-only;
    /// it is never surfaced as a cache hit or allowed to authorize CLEAN.
    #[cfg(test)]
    fn lookup_snapshot(&self, hash: u64) -> Option<IndexEntry> {
        if !self.health.is_healthy() {
            return None;
        }
        match self.index.lookup_raw(hash) {
            Ok(result) if self.health.is_healthy() => result,
            Ok(_) => None,
            Err(error) => {
                enter_miss_only_for_index_error(&self.health, &error);
                None
            }
        }
    }

    pub fn should_retry_read(&self, previous: ReadCandidate) -> bool {
        self.index.cache_policy == CachePolicy::HighHitRate
            && self.health.is_healthy()
            && self
                .region_generations
                .get(previous.entry.location.region_id() as usize)
                .is_some_and(|generation| {
                    generation.load(Ordering::Acquire) != previous.region_generation
                })
    }

    /// Retries only transient contention, before allocating a read buffer.
    pub fn begin_point_read(&self, hash: u64) -> Option<ReadCandidate> {
        if !self.health.is_healthy() {
            return None;
        }
        let mut retries = if self.index.cache_policy == CachePolicy::HighHitRate {
            3
        } else {
            0
        };
        let entry = loop {
            match self.index.lookup_raw(hash) {
                Ok(entry) => break entry?,
                Err(
                    IndexStorageError::PageBusy { .. } | IndexStorageError::PartitionBusy { .. },
                ) => {
                    if retries == 0 {
                        return None;
                    }
                    retries -= 1;
                    spin_loop();
                }
                Err(IndexStorageError::Closed) => return None,
                Err(error) => {
                    enter_miss_only_for_index_error(&self.health, &error);
                    return None;
                }
            }
        };
        let generation = self
            .region_generations
            .get(entry.location.region_id() as usize)?;
        let region_generation = generation.load(Ordering::Acquire);
        if region_generation == 0 {
            return None;
        }
        Some(ReadCandidate {
            entry,
            region_generation,
        })
    }

    #[cfg(test)]
    fn read_value(
        &self,
        engine: &IoEngine,
        buffer: BufferLease,
        hash_seed: u64,
        key: &[u8],
    ) -> io::Result<Option<RegionValue>> {
        let hash = hash_key(hash_seed, key);
        let Some(candidate) = self.begin_point_read(hash) else {
            return Ok(None);
        };
        let desc = describe_read(self.geometry, hash, candidate, true)?;
        let slot = engine.try_reserve_read()?;
        self.read_value_from_desc(engine, slot, buffer, desc, key)
    }

    #[cfg(test)]
    fn read_value_from_desc(
        &self,
        engine: &IoEngine,
        slot: ReadSlot,
        buffer: BufferLease,
        desc: ReadDesc,
        key: &[u8],
    ) -> io::Result<Option<RegionValue>> {
        let pending = self.submit_value_read(engine, slot, buffer, desc)?;
        let completion = pending.wait(engine);
        self.finish_value_read(completion, key)
    }

    pub fn submit_value_read(
        &self,
        engine: &IoEngine,
        slot: ReadSlot,
        buffer: BufferLease,
        desc: ReadDesc,
    ) -> io::Result<PendingRead> {
        match submit_read(engine, slot, desc, buffer) {
            Ok(pending) => Ok(pending),
            Err(error) => {
                if !is_read_pressure(&error) {
                    self.health
                        .enter_miss_only_with_error("record_read_submit_failed", &error);
                }
                Err(error)
            }
        }
    }

    pub fn finish_value_read(
        &self,
        completion: ReadCompletion,
        key: &[u8],
    ) -> io::Result<Option<RegionValue>> {
        let hash = completion.desc.hash;
        let buffer = match completion.result {
            Ok(buffer) => buffer,
            Err(error) => {
                if !is_read_pressure(&error) {
                    self.health
                        .enter_miss_only_with_error("record_read_completion_failed", &error);
                }
                return Err(error);
            }
        };
        let Some(record) = buffer
            .prepared(completion.desc.read_len)
            .and_then(|bytes| bytes.get(completion.desc.record_range.clone()))
        else {
            let error = io::Error::new(
                io::ErrorKind::InvalidData,
                "record completion lost its bounded candidate range",
            );
            self.health
                .enter_miss_only_with_error("record_read_completion_invalid", &error);
            return Err(error);
        };
        let Some(header) = record
            .get(..RECORD_HEADER_SIZE)
            .and_then(RecordHeader::decode)
        else {
            return Ok(None);
        };
        if header.region_generation != completion.desc.region_generation || header.key_hash != hash
        {
            return Ok(None);
        }
        let indexed_location = completion.desc.entry.location;
        let Ok(exact_location) = PackedLocation::new(
            indexed_location.region_id(),
            indexed_location.offset(),
            header.record_len,
        ) else {
            return Ok(None);
        };
        if !indexed_location.index_equivalent(exact_location) {
            return Ok(None);
        }
        let Some(record) = usize::try_from(header.record_len)
            .ok()
            .and_then(|record_len| record.get(..record_len))
        else {
            return Ok(None);
        };
        let key_len = usize::from(header.key_len);
        let value_len = header.value_len as usize;
        let Some(payload_end) = RECORD_HEADER_SIZE
            .checked_add(key_len)
            .and_then(|end| end.checked_add(value_len))
            .filter(|end| *end <= record.len())
        else {
            return Ok(None);
        };
        let encoded_key = &record[RECORD_HEADER_SIZE..RECORD_HEADER_SIZE + key_len];
        if encoded_key != key {
            return Ok(None);
        }
        if crc32c(&[&record[RECORD_HEADER_SIZE..payload_end]]) != header.payload_crc {
            return Ok(None);
        }
        let value_start = completion.desc.record_range.start + RECORD_HEADER_SIZE + key_len;
        let Some(value_end) = value_start.checked_add(value_len) else {
            return Ok(None);
        };
        Ok(Some(RegionValue {
            buffer,
            buffer_len: completion.desc.read_len,
            value_range: value_start..value_end,
            seqno: header.seqno,
        }))
    }

    #[cfg(test)]
    pub fn try_stage_value(
        &self,
        staging: &AppendStaging,
        shard_id: usize,
        hash: u64,
        record_bytes: u32,
        key: &[u8],
        value: &[u8],
    ) -> io::Result<RegionStageValue> {
        let payload = RecordPayload::new(key, value);
        self.try_stage_payload(staging, shard_id, hash, record_bytes, &payload)
    }

    /// Preflights, reserves, and encodes one value directly into a shard's
    /// aligned fill buffer. Payload checksums are computed before the shard
    /// mutation gate; the gate protects reservation, copying and fill commit.
    /// Region reservation and open-span accounting share one manager try-lock.
    /// This method performs no device I/O and never publishes an index entry.
    pub fn try_stage_payload(
        &self,
        staging: &AppendStaging,
        shard_id: usize,
        hash: u64,
        record_bytes: u32,
        payload: &RecordPayload<'_>,
    ) -> io::Result<RegionStageValue> {
        self.validate_stage(staging, record_bytes)?;
        match self.try_stage_record(staging, shard_id, hash, record_bytes, payload, None)? {
            RegionStageReinsert::Value(value) => Ok(value),
            RegionStageReinsert::SkippedStale { .. } => {
                unreachable!("foreground value stage never carries a reinsert guard")
            }
        }
    }

    /// Routes a hot-reclaim candidate to its canonical hash-selected append
    /// shard and enforces the `GuardedCanonicalReinsert` coherence guard under
    /// that shard's append gate before staging.
    pub fn try_stage_reinsert(
        &self,
        staging: &AppendStaging,
        record: RegionReinsertRecord<'_>,
    ) -> io::Result<(usize, RegionStageReinsert)> {
        self.validate_stage(staging, record.record_bytes)?;
        let canonical_shard = self.append_shard(record.hash);
        let outcome = self.try_stage_record(
            staging,
            canonical_shard,
            record.hash,
            record.record_bytes,
            &record.payload,
            Some((record.logical_seqno, record.previous_location)),
        )?;
        Ok((canonical_shard, outcome))
    }

    fn validate_stage(&self, staging: &AppendStaging, record_bytes: u32) -> io::Result<()> {
        self.health.require_healthy()?;
        if record_bytes as usize > staging.chunk_bytes() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "value exceeds one Region staging buffer",
            ));
        }
        Ok(())
    }

    fn try_stage_record(
        &self,
        staging: &AppendStaging,
        shard_id: usize,
        hash: u64,
        record_bytes: u32,
        payload: &RecordPayload<'_>,
        reinsert: Option<(u64, PackedLocation)>,
    ) -> io::Result<RegionStageReinsert> {
        let shard_mutation = match self.append_gate(shard_id)?.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::WouldBlock) => {
                return Ok(RegionStageReinsert::Value(RegionStageValue::Contended));
            }
            Err(TryLockError::Poisoned(_)) => {
                self.health.enter_miss_only();
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "append shard gate is poisoned",
                ));
            }
        };
        if let Some((_, previous_location)) = reinsert {
            let has_unflushed = match staging.has_unflushed_hash(shard_id, hash) {
                Ok(has_unflushed) => has_unflushed,
                Err(error) => {
                    self.health.enter_miss_only();
                    staging.close();
                    return Err(staging_io_error(error));
                }
            };
            let still_current = if has_unflushed {
                false
            } else {
                match self.index.try_contains_exact(hash, previous_location) {
                    Ok(matches) => matches,
                    Err(
                        IndexStorageError::PageBusy { .. }
                        | IndexStorageError::PartitionBusy { .. }
                        | IndexStorageError::Closed,
                    ) => false,
                    Err(error) => {
                        enter_miss_only_for_index_error(&self.health, &error);
                        return Err(index_storage_io_error(error));
                    }
                }
            };
            if !still_current {
                drop(shard_mutation);
                let index_removed = self
                    .index
                    .remove_if_match(hash, previous_location)
                    .map_err(|error| {
                        enter_miss_only_for_index_error(&self.health, &error);
                        index_storage_io_error(error)
                    })?;
                return Ok(RegionStageReinsert::SkippedStale { index_removed });
            }
        }
        let (needs_seal, preflight_footerless_full) =
            match staging.preflight_append(shard_id, record_bytes) {
                Ok(StageAppend::Appended {
                    footerless_full, ..
                }) => (false, footerless_full),
                Ok(StageAppend::NeedsSeal) => (true, false),
                Err(StagingError::WouldBlock) => {
                    return Ok(RegionStageReinsert::Value(RegionStageValue::Contended));
                }
                Err(error) => {
                    self.health.enter_miss_only();
                    staging.close();
                    return Err(staging_io_error(error));
                }
            };
        let receipt = {
            let Some(mut manager) = self.manager.try_lock()? else {
                return Ok(RegionStageReinsert::Value(RegionStageValue::Contended));
            };
            if needs_seal {
                manager.request_rotation(shard_id).map_err(|error| {
                    self.health.enter_miss_only();
                    region_mutation_io_error(error)
                })?;
                return Ok(RegionStageReinsert::Value(RegionStageValue::NeedsRotation));
            }
            let receipt = match manager.reserve_append(shard_id, record_bytes) {
                Ok(receipt) => receipt,
                Err(RegionMutationError::WouldBlock) => {
                    return Ok(RegionStageReinsert::Value(RegionStageValue::NeedsFlush));
                }
                Err(RegionMutationError::FlushBeforeRotation | RegionMutationError::RegionFull) => {
                    return Ok(RegionStageReinsert::Value(RegionStageValue::NeedsRotation));
                }
                Err(error) => {
                    self.health.enter_miss_only();
                    return Err(region_mutation_io_error(error));
                }
            };
            if preflight_footerless_full && manager.can_eager_rotate() {
                manager.request_rotation(shard_id).map_err(|error| {
                    self.health.enter_miss_only();
                    region_mutation_io_error(error)
                })?;
            }
            receipt
        };

        let previous_location = reinsert.map(|(_, loc)| loc);
        let staged =
            staging.encode_reserved(
                receipt,
                hash,
                previous_location,
                |destination| match reinsert {
                    Some((logical_seqno, _)) => encode_reinsert_into_hashed(
                        destination,
                        receipt,
                        hash,
                        record_bytes,
                        payload,
                        logical_seqno,
                    ),
                    None => {
                        encode_value_into_hashed(destination, receipt, hash, record_bytes, payload)
                    }
                },
            );
        match staged {
            Ok(StageAppend::Appended {
                previous_bytes,
                current_bytes,
                footerless_full,
            }) => Ok(RegionStageReinsert::Value(RegionStageValue::Staged {
                seqno: receipt.seqno,
                previous_bytes,
                current_bytes,
                footerless_full,
            })),
            Ok(StageAppend::NeedsSeal) => self
                .fail_preflighted_stage(
                    staging,
                    "staging capacity changed after successful preflight",
                )
                .map(RegionStageReinsert::Value),
            Err(StagingEncodeError::Encode(error)) => {
                self.health.enter_miss_only();
                staging.close();
                Err(record_encode_io_error(error))
            }
            Err(StagingEncodeError::Staging(StagingError::WouldBlock)) => self
                .fail_preflighted_stage(staging, "staging became busy after preflight")
                .map(RegionStageReinsert::Value),
            Err(StagingEncodeError::Staging(error)) => {
                self.health.enter_miss_only();
                staging.close();
                Err(staging_io_error(error))
            }
        }
    }

    /// Allocates one ordering sequence, appends a 16-byte volatile tombstone
    /// if the routed shard has unsealed or flushing entries, and removes the
    /// current L2 index candidate with one non-waiting probe.
    pub fn try_delete_value(
        &self,
        staging: &AppendStaging,
        hash: u64,
    ) -> io::Result<DeleteOutcome> {
        let shard_id = self.append_shard(hash);
        let _shard_mutation = match self.append_gate(shard_id)?.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::WouldBlock) => return Ok(DeleteOutcome::Contended),
            Err(TryLockError::Poisoned(_)) => {
                self.health.enter_miss_only();
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "append shard gate is poisoned",
                ));
            }
        };
        let (region_id, region_generation, seqno) = {
            let Some(mut manager) = self.manager.try_lock()? else {
                return Ok(DeleteOutcome::Contended);
            };
            let (region_id, region_generation) = match manager.active_region_info(shard_id) {
                Ok(info) => info,
                Err(RegionMutationError::FlushBeforeRotation | RegionMutationError::RegionFull) => {
                    manager.request_rotation(shard_id).map_err(|error| {
                        self.health.enter_miss_only();
                        region_mutation_io_error(error)
                    })?;
                    return Ok(DeleteOutcome::NeedsRotation { shard_id });
                }
                Err(error) => {
                    self.health.enter_miss_only();
                    return Err(region_mutation_io_error(error));
                }
            };
            let seqno = match manager.allocate_seqno() {
                Ok(seqno) => seqno,
                Err(error) => {
                    self.health.enter_miss_only();
                    return Err(region_mutation_io_error(error));
                }
            };
            (region_id, region_generation, seqno)
        };
        let staged_tombstone =
            match staging.append_tombstone(shard_id, hash, region_id, region_generation, seqno) {
                Ok(TombstoneAppend::NotNeeded) => None,
                Ok(TombstoneAppend::Appended {
                    previous_entries,
                    current_entries,
                    previous_bytes,
                    current_bytes,
                }) => Some(StagedTombstone {
                    shard_id,
                    previous_entries,
                    current_entries,
                    previous_bytes,
                    current_bytes,
                }),
                Ok(TombstoneAppend::NeedsSeal) => {
                    let Some(mut manager) = self.manager.try_lock()? else {
                        return Ok(DeleteOutcome::Contended);
                    };
                    manager.request_rotation(shard_id).map_err(|error| {
                        self.health.enter_miss_only();
                        region_mutation_io_error(error)
                    })?;
                    return Ok(DeleteOutcome::NeedsRotation { shard_id });
                }
                Err(StagingError::WouldBlock) => return Ok(DeleteOutcome::Contended),
                Err(error) => {
                    self.health.enter_miss_only();
                    staging.close();
                    return Err(staging_io_error(error));
                }
            };
        match self.index.try_delete(hash) {
            Ok(_) => Ok(DeleteOutcome::Deleted {
                seqno,
                staged_tombstone,
            }),
            Err(IndexStorageError::PageBusy { .. } | IndexStorageError::PartitionBusy { .. }) => {
                if staged_tombstone.is_some() {
                    return Ok(DeleteOutcome::Deleted {
                        seqno,
                        staged_tombstone,
                    });
                }
                match staging.force_append_tombstone(
                    shard_id,
                    hash,
                    region_id,
                    region_generation,
                    seqno,
                ) {
                    Ok(TombstoneAppend::Appended {
                        previous_entries,
                        current_entries,
                        previous_bytes,
                        current_bytes,
                    }) => Ok(DeleteOutcome::Deleted {
                        seqno,
                        staged_tombstone: Some(StagedTombstone {
                            shard_id,
                            previous_entries,
                            current_entries,
                            previous_bytes,
                            current_bytes,
                        }),
                    }),
                    Ok(TombstoneAppend::NeedsSeal) => {
                        let Some(mut manager) = self.manager.try_lock()? else {
                            return Ok(DeleteOutcome::Contended);
                        };
                        manager.request_rotation(shard_id).map_err(|error| {
                            self.health.enter_miss_only();
                            region_mutation_io_error(error)
                        })?;
                        Ok(DeleteOutcome::NeedsRotation { shard_id })
                    }
                    Ok(TombstoneAppend::NotNeeded) | Err(StagingError::WouldBlock) => {
                        Ok(DeleteOutcome::Contended)
                    }
                    Err(error) => {
                        self.health.enter_miss_only();
                        staging.close();
                        Err(staging_io_error(error))
                    }
                }
            }
            Err(error) => {
                enter_miss_only_for_index_error(&self.health, &error);
                Err(index_storage_io_error(error))
            }
        }
    }

    fn fail_preflighted_stage(
        &self,
        staging: &AppendStaging,
        message: &'static str,
    ) -> io::Result<RegionStageValue> {
        self.health.enter_miss_only();
        staging.close();
        Err(io::Error::new(io::ErrorKind::InvalidData, message))
    }

    /// Shard-worker kernel for partial flush, full-Region seal + double-buffer
    /// rotation, or `close_warm()` partial footer seal.
    pub fn flush_staging_shard(
        &self,
        staging: &AppendStaging,
        engine: &IoEngine,
        shard_id: usize,
        mode: FlushMode,
        mut attempt: BackgroundIoAttempt<'_>,
    ) -> io::Result<Option<FlushOutcome>> {
        let shard_mutation = self.lock_shard_mutation(shard_id)?;
        let mut rotated_receipt = None;
        let job = match mode {
            FlushMode::Partial => {
                staging.take_partial_flush(shard_id, |region_id, start, end, live, max_seqno| {
                    self.manager
                        .lock()
                        .map_err(|_| StagingError::Failed)?
                        .begin_partial_span(shard_id, region_id, start, end, live, max_seqno)
                        .map_err(map_mutation_to_staging_error)
                })
            }
            FlushMode::FullSeal => staging.take_full_seal(
                shard_id,
                |region_id, start, end, live, max_seqno, footer_len| {
                    let (span, rotation) = self
                        .manager
                        .lock()
                        .map_err(|_| StagingError::Failed)?
                        .begin_seal_span(
                            shard_id, region_id, start, end, live, max_seqno, footer_len, true,
                        )
                        .map_err(map_mutation_to_staging_error)?;
                    rotated_receipt = rotation;
                    Ok(span)
                },
            ),
            FlushMode::WarmCloseSeal => staging.take_warm_close_seal(
                shard_id,
                |region_id, start, end, live, max_seqno, footer_len| {
                    let (span, _) = self
                        .manager
                        .lock()
                        .map_err(|_| StagingError::Failed)?
                        .begin_seal_span(
                            shard_id, region_id, start, end, live, max_seqno, footer_len, false,
                        )
                        .map_err(map_mutation_to_staging_error)?;
                    Ok(span)
                },
            ),
        };
        if let Some(receipt) = rotated_receipt {
            if let Some(generation) = self
                .region_generations
                .get(receipt.activated_region_id as usize)
            {
                generation.store(receipt.activated_created_seqno, Ordering::Release);
            } else {
                self.health.enter_miss_only();
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "rotation activated an untracked Region",
                ));
            }
        }
        let job = match job {
            Ok(Some(job)) => job,
            Ok(None) => return Ok(None),
            Err(StagingError::WouldBlock) => return Ok(None),
            Err(error) => {
                self.health.enter_miss_only();
                return Err(staging_io_error(error));
            }
        };
        drop(shard_mutation);

        let StagedFlush {
            span,
            buffer,
            kind,
            footer_base_offset,
            publish_start_entry,
            publish_end_entry,
            reinsert_overrides,
            footerless_single,
        } = job;

        let mut bytes_written = 0_u64;
        let mut tail_lease: Option<BufferLease> = None;
        let io_result: io::Result<()> = (|| {
            match kind {
                FlushKind::Partial {
                    full_pages,
                    tail_page,
                } => {
                    if let Some(segment) = full_pages {
                        bytes_written =
                            bytes_written.saturating_add(segment.end_offset - segment.start_offset);
                        self.execute_write_segment(engine, span.region_id, segment, &mut attempt)?;
                    }
                    if let Some(segment) = tail_page {
                        bytes_written =
                            bytes_written.saturating_add(segment.end_offset - segment.start_offset);
                        let returned = self.execute_write_segment_owned(
                            engine,
                            span.region_id,
                            segment,
                            &mut attempt,
                        )?;
                        tail_lease = Some(returned);
                    }
                }
                FlushKind::FullSeal { segment } | FlushKind::WarmCloseSeal { segment } => {
                    if let Some(segment) = segment {
                        bytes_written =
                            bytes_written.saturating_add(segment.end_offset - segment.start_offset);
                        self.execute_write_segment(engine, span.region_id, segment, &mut attempt)?;
                    }
                }
            }
            Ok(())
        })();
        if let Err(error) = io_result {
            self.fail_staged_span(staging, span, tail_lease);
            return Err(error);
        }

        // Synchronize footerless single-record publication and staging cursor
        // advancement with concurrent `delete()` calls on the same shard so a
        // delete cannot race between `is_single_record_deleted()`,
        // `index.upsert`, and `finish_success`.
        let _footerless_publish_gate = if footerless_single.is_some() {
            match self.lock_shard_mutation(span.shard_id) {
                Ok(gate) => Some(gate),
                Err(error) => {
                    self.fail_staged_span(staging, span, tail_lease);
                    return Err(error);
                }
            }
        } else {
            None
        };
        if let Err(error) = self.publish_memtable_entries(
            span.region_id,
            &buffer,
            footer_base_offset,
            publish_start_entry,
            publish_end_entry,
            &reinsert_overrides,
            footerless_single,
        ) {
            drop(_footerless_publish_gate);
            self.fail_staged_span(staging, span, tail_lease);
            return Err(error);
        }
        buffer.advance_flushed_entry_count(publish_end_entry);
        let finish_result = staging.finish_success(span, buffer, tail_lease);
        drop(_footerless_publish_gate);
        if let Err(error) = finish_result {
            self.health.enter_miss_only();
            return Err(staging_io_error(error));
        }
        // Completion makes an outgoing Region immediately eligible for reclaim,
        // including from a worker woken by another shard. Publish and retire the
        // entire batch first, without holding the shared manager lock.
        let sealed_completed = self
            .manager
            .lock()?
            .complete_write_span(span)
            .map_err(|error| {
                self.health.enter_miss_only();
                region_mutation_io_error(error)
            })?;
        attempt.finish();
        Ok(Some(FlushOutcome {
            span,
            bytes_written,
            rotated: rotated_receipt.is_some(),
            sealed_completed,
        }))
    }

    fn execute_write_segment(
        &self,
        engine: &IoEngine,
        region_id: u32,
        segment: IoWriteSegment,
        attempt: &mut BackgroundIoAttempt<'_>,
    ) -> io::Result<()> {
        let pending = submit_write_segment(
            engine,
            self.geometry,
            region_id,
            segment.start_offset,
            segment.end_offset,
            segment.buffer,
            attempt,
        )
        .map_err(|error| error.error)?;
        let WriteCompletion { result, buffer } = pending.wait(engine, attempt);
        drop(buffer);
        result
    }

    fn execute_write_segment_owned(
        &self,
        engine: &IoEngine,
        region_id: u32,
        segment: IoWriteSegment,
        attempt: &mut BackgroundIoAttempt<'_>,
    ) -> io::Result<BufferLease> {
        let pending = submit_write_segment(
            engine,
            self.geometry,
            region_id,
            segment.start_offset,
            segment.end_offset,
            segment.buffer,
            attempt,
        )
        .map_err(|error| error.error)?;
        let WriteCompletion { result, buffer } = pending.wait(engine, attempt);
        result?;
        let buffer = buffer.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "owned tail write completion lost its buffer",
            )
        })?;
        Ok(buffer.into_lease())
    }

    /// Rotates one empty or finalized data shard.
    pub fn rotate_shard(&self, shard_id: usize) -> io::Result<RegionRotation> {
        let _shard_mutation = self.lock_shard_mutation(shard_id)?;
        let mut manager = self.manager.lock()?;
        if !manager
            .rotation_requested(shard_id)
            .map_err(|error| region_mutation_context("rotation selection", error))?
        {
            return Ok(RegionRotation::Idle);
        }
        let receipt = match manager.rotate_shard(shard_id) {
            Ok(receipt) => receipt,
            Err(RegionMutationError::WouldBlock) => return Ok(RegionRotation::Pending),
            Err(error) => {
                self.health.enter_miss_only();
                return Err(region_mutation_context("rotation", error));
            }
        };
        let Some(generation) = self
            .region_generations
            .get(receipt.activated_region_id as usize)
        else {
            self.health.enter_miss_only();
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "rotation activated an untracked Region",
            ));
        };
        generation.store(receipt.activated_created_seqno, Ordering::Release);
        Ok(RegionRotation::Rotated)
    }

    /// Batch-publishes flushed MemTable entries in chronological order
    /// (`publish_start_entry..publish_end_entry`) into `RegionIndex`.
    #[expect(
        clippy::too_many_arguments,
        reason = "batch publish coordinates MemTable range, overrides, and footerless single entry"
    )]
    fn publish_memtable_entries(
        &self,
        region_id: u32,
        buffer: &MemTableBuffer,
        footer_base_offset: usize,
        publish_start_entry: u32,
        publish_end_entry: u32,
        reinsert_overrides: &[ReinsertOverride],
        footerless_single: Option<FooterlessSinglePublish>,
    ) -> io::Result<()> {
        if let Some(single) = footerless_single {
            if publish_start_entry < publish_end_entry {
                let published = if buffer.is_single_record_deleted() {
                    self.index.delete(single.key_hash).map(|_| ())
                } else {
                    let entry = IndexEntry {
                        location: single.location,
                    };
                    let res = match single.previous_location {
                        Some(previous) => self
                            .index
                            .replace_if_match(single.key_hash, previous, entry)
                            .map(|_| ()),
                        None => self.index.upsert(single.key_hash, entry),
                    };
                    if res.is_ok() && buffer.is_single_record_deleted() {
                        self.index.delete(single.key_hash).map(|_| ())
                    } else {
                        res
                    }
                };
                if let Err(error) = published {
                    enter_miss_only_for_index_error(&self.health, &error);
                    return Err(index_storage_io_error(error));
                }
            }
            return Ok(());
        }

        let mut override_cursor = 0_usize;
        for idx in publish_start_entry..publish_end_entry {
            let Some(entry) = buffer.entry_at(footer_base_offset, idx) else {
                self.health.enter_miss_only();
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "flushed MemTable entry could not be decoded",
                ));
            };
            while override_cursor < reinsert_overrides.len()
                && reinsert_overrides[override_cursor].entry_idx < idx
            {
                override_cursor += 1;
            }
            let previous_location = (override_cursor < reinsert_overrides.len()
                && reinsert_overrides[override_cursor].entry_idx == idx)
                .then(|| reinsert_overrides[override_cursor].previous_location);
            let published = if entry.is_tombstone() {
                self.index.delete(entry.key_hash).map(|_| ())
            } else {
                let Some(location) = entry.packed_location(region_id) else {
                    self.health.enter_miss_only();
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "flushed MemTable entry has invalid location",
                    ));
                };
                let index_entry = IndexEntry { location };
                match previous_location {
                    Some(previous) => self
                        .index
                        .replace_if_match(entry.key_hash, previous, index_entry)
                        .map(|_| ()),
                    None => self.index.upsert(entry.key_hash, index_entry),
                }
            };
            if let Err(error) = published {
                enter_miss_only_for_index_error(&self.health, &error);
                return Err(index_storage_io_error(error));
            }
        }
        Ok(())
    }

    fn fail_staged_span(
        &self,
        staging: &AppendStaging,
        span: RegionWriteSpan,
        tail_lease: Option<BufferLease>,
    ) {
        self.health.enter_miss_only();
        let _ = staging.finish_failure(span, tail_lease);
    }
}

fn map_mutation_to_staging_error(error: RegionMutationError) -> StagingError {
    match error {
        RegionMutationError::WouldBlock => StagingError::WouldBlock,
        RegionMutationError::InvalidShard => StagingError::InvalidShard,
        RegionMutationError::StaleReceipt => StagingError::StaleReceipt,
        _ => StagingError::Failed,
    }
}

/// Classifies transient read-availability failures: the caller may retry on an
/// alternate lane or surface a busy miss, but the failure says nothing about
/// the stored data and must not trip Region health.
pub fn is_read_pressure(error: &io::Error) -> bool {
    is_read_resource_exhaustion(error)
        || matches!(
            error.kind(),
            io::ErrorKind::WouldBlock
                | io::ErrorKind::TimedOut
                | io::ErrorKind::Interrupted
                | io::ErrorKind::BrokenPipe
        )
}

pub fn runtime_fixed_memory_bytes(index_slots: usize, region_count: u32) -> io::Result<usize> {
    let slots = u64::try_from(index_slots)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "index capacity is too large"))?;
    let index_bytes = recovery_image_index_len(slots)
        .and_then(|bytes| usize::try_from(bytes).ok())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "index memory does not fit the platform",
            )
        })?;
    let index_page_state_bytes = (index_bytes / INDEX_IMAGE_PAGE_SIZE)
        .checked_mul(size_of::<AtomicU8>())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "index page-state memory does not fit the platform",
            )
        })?;
    let region_count_usize = usize::try_from(region_count)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "Region count is too large"))?;
    // Manager, read-directory, shard gates, and FIFO nodes are all fixed by
    // Region count. Charge a conservative constant per Region instead of
    // exposing allocator-specific layout as a tuning surface.
    let region_bytes = region_count_usize
        .checked_mul(256)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "memory size overflow"))?;
    let partition_count = u32::try_from(
        canonical_index_partition_ranges(index_slots)
            .map_err(index_storage_io_error)?
            .len(),
    )
    .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many index partitions"))?;
    let metadata_bytes = region_metadata_encoded_len(region_count, partition_count)
        .and_then(|bytes| usize::try_from(bytes).ok())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "metadata size overflow"))?;
    // Warm close may hold an encoded metadata image, its cloned record tables,
    // and the fixed sequential write batch at once. Two encoded lengths are a
    // conservative bound for the first two components. The same reservation
    // also covers owned metadata decoding during warm open.
    let recovery_scratch = metadata_bytes
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(WARM_IMAGE_WRITE_BATCH_BYTES))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "recovery memory overflow"))?;
    let heat_bytes = heat_memory_bytes(index_slots).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "index heat memory does not fit the platform",
        )
    })?;
    index_bytes
        .checked_add(index_page_state_bytes)
        .and_then(|bytes| bytes.checked_add(heat_bytes))
        .and_then(|bytes| bytes.checked_add(region_bytes))
        .and_then(|bytes| bytes.checked_add(recovery_scratch))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "memory size overflow"))
}

fn region_metadata_io_error(error: RegionMetadataError) -> io::Error {
    match error {
        RegionMetadataError::Allocation => io::Error::new(io::ErrorKind::OutOfMemory, error),
        error => io::Error::new(io::ErrorKind::InvalidData, error),
    }
}

fn region_mutation_io_error(error: RegionMutationError) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("Region state mutation failed: {error:?}"),
    )
}

fn region_mutation_context(context: &'static str, error: RegionMutationError) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("Region {context} failed: {error:?}"),
    )
}

fn record_encode_io_error(error: RecordEncodeError) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, error)
}

fn staging_io_error(error: StagingError) -> io::Error {
    let kind = match error {
        StagingError::Closed => io::ErrorKind::BrokenPipe,
        StagingError::WouldBlock => io::ErrorKind::WouldBlock,
        StagingError::InvalidShard => io::ErrorKind::InvalidInput,
        _ => io::ErrorKind::InvalidData,
    };
    io::Error::new(kind, error)
}

fn index_storage_io_error(error: IndexStorageError) -> io::Error {
    match error {
        IndexStorageError::Io(error) => error,
        error => io::Error::new(io::ErrorKind::InvalidData, error),
    }
}

fn guarded_index_result<T>(
    health: &RegionHealthLatch,
    result: Result<T, IndexStorageError>,
) -> io::Result<T> {
    result.map_err(|error| {
        enter_miss_only_for_index_error(health, &error);
        index_storage_io_error(error)
    })
}

fn enter_miss_only_for_index_error(health: &RegionHealthLatch, error: &IndexStorageError) {
    let reason = match error {
        IndexStorageError::CorruptPage { .. } | IndexStorageError::CorruptSlot { .. } => {
            "index_recovery_validation_failed"
        }
        IndexStorageError::PartitionPoisoned { .. } => "index_partition_poisoned",
        IndexStorageError::Io(_) => "index_storage_io_failed",
        _ => "index_storage_invalid",
    };
    health.enter_miss_only_with_error(reason, error);
}

fn empty_partition_metadata(
    ranges: &[IndexPartitionRange],
) -> io::Result<Box<[PartitionMetadataRecord]>> {
    let mut stats = Vec::new();
    stats.try_reserve_exact(ranges.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::OutOfMemory,
            "cannot allocate index partition statistics",
        )
    })?;
    stats.resize(ranges.len(), IndexPhysicalStats::default());
    partition_metadata_from_stats(ranges, &stats)
}

fn index_partition_metadata(
    index: &PartitionedIndexStorage,
    health: &RegionHealthLatch,
) -> io::Result<Box<[PartitionMetadataRecord]>> {
    let stats = guarded_index_result(health, index.partition_stats())?;
    partition_metadata_from_stats(index.partition_ranges(), &stats)
}

fn partition_metadata_from_stats(
    ranges: &[IndexPartitionRange],
    stats: &[IndexPhysicalStats],
) -> io::Result<Box<[PartitionMetadataRecord]>> {
    if ranges.len() != stats.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "index partition ranges and statistics disagree",
        ));
    }
    let mut partitions = Vec::new();
    partitions.try_reserve_exact(ranges.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::OutOfMemory,
            "cannot allocate index partition directory",
        )
    })?;
    for (range, stats) in ranges.iter().zip(stats) {
        partitions.push(PartitionMetadataRecord {
            partition_id: u32::try_from(range.partition_id).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "partition id is too large")
            })?,
            first_index_page: u64::try_from(range.first_page).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "partition page offset is too large",
                )
            })?,
            index_page_count: u64::try_from(range.page_count).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "partition page count is too large",
                )
            })?,
            first_slot: u64::try_from(range.first_slot).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "partition slot offset is too large",
                )
            })?,
            slot_count: u64::try_from(range.slot_count).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "partition slot count is too large",
                )
            })?,
            physical_value_slots: stats.value,
            physical_deleted_slots: 0,
        });
    }
    Ok(partitions.into_boxed_slice())
}

fn metadata_partition_stats(metadata: &RegionMetadata) -> io::Result<Box<[IndexPhysicalStats]>> {
    let mut stats = Vec::new();
    stats
        .try_reserve_exact(metadata.partitions.len())
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::OutOfMemory,
                "cannot allocate index partition statistics",
            )
        })?;
    for partition in &metadata.partitions {
        if partition.physical_deleted_slots != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "partition metadata contains unsupported deleted slots",
            ));
        }
        stats.push(IndexPhysicalStats {
            value: partition.physical_value_slots,
        });
    }
    Ok(stats.into_boxed_slice())
}

fn metadata_partition_stats_match(metadata: &RegionMetadata, stats: &[IndexPhysicalStats]) -> bool {
    metadata.partitions.len() == stats.len()
        && metadata
            .partitions
            .iter()
            .zip(stats)
            .all(|(metadata, actual)| {
                metadata.physical_value_slots == actual.value
                    && metadata.physical_deleted_slots == 0
            })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::region::index::storage::page_format::INDEX_IMAGE_SLOTS_PER_PAGE;

    #[test]
    fn index_page_validation_state_is_fixed_memory_accounted() {
        let one_page = runtime_fixed_memory_bytes(INDEX_IMAGE_SLOTS_PER_PAGE, 2).unwrap();
        let two_pages = runtime_fixed_memory_bytes(INDEX_IMAGE_SLOTS_PER_PAGE + 1, 2).unwrap();

        assert_eq!(
            two_pages - one_page,
            INDEX_IMAGE_PAGE_SIZE + size_of::<AtomicU8>()
        );
    }
}
