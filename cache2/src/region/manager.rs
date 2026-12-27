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

//! In-memory Region authority reconstructed from one validated clean image.
//!
//! The manager deliberately does not retain the recovered index partition
//! directory or its physical counters. A clean freeze accepts the current
//! canonical partition records from the index owner and derives every Region and
//! queue field from live manager state.

use std::collections::VecDeque;

use crate::config::runtime::CachePolicy;
use crate::io::file::DIRECT_IO_ALIGNMENT;
use crate::region::footer::is_valid_footer_len;
use crate::region::record::RECORD_ALIGNMENT;
use crate::region::record::aligned_record_start;
use crate::region::recovery::PersistentId;
use crate::region::recovery::metadata::PartitionMetadataRecord;
use crate::region::recovery::metadata::RegionMetadata;
use crate::region::recovery::metadata::RegionMetadataError;
use crate::region::recovery::metadata::RegionMetadataRecord;
use crate::region::recovery::metadata::RegionMetadataRoot;
use crate::region::recovery::metadata::RegionState;
use crate::snapshot::RegionSnapshot;

const UNASSIGNED_REGION: u32 = u32::MAX;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct RegionMetadataBinding {
    cache_uuid: PersistentId,
    data_identity: PersistentId,
    data_superblock_generation: u64,
    image_identity: PersistentId,
    image_generation: u64,
    storage_fingerprint: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegionMutationError {
    InvalidShard,
    InvalidRecordLength,
    WouldBlock,
    FlushBeforeRotation,
    RegionFull,
    StaleReceipt,
    SequenceExhausted,
    ArithmeticOverflow,
    Invariant(&'static str),
}

/// Exclusive tail reservation owned by one data shard until its encoded
/// bytes have entered staging.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RegionAppendReservation {
    pub shard_id: usize,
    pub region_id: u32,
    pub region_created_seqno: u64,
    pub offset: u32,
    pub record_bytes: u32,
    pub seqno: u64,
}

/// One ordered write span covering either a partial active flush (`seal == false`,
/// `footer_len == 0`) or a Region-sealing flush (`seal == true`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RegionWriteSpan {
    pub shard_id: usize,
    pub region_id: u32,
    pub start_offset: u64,
    pub end_offset: u64,
    pub record_count: u64,
    pub max_seqno: u64,
    pub footer_len: u32,
    pub seal: bool,
}

/// Exact in-memory authority produced by one atomic Region rotation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RegionRotationReceipt {
    pub activated_region_id: u32,
    pub activated_created_seqno: u64,
}

/// Exclusive ownership of one sealed Region while its footer is read and cold
/// entries are removed / hot entries selectively reinserted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RegionReclaimReceipt {
    pub region_id: u32,
    pub created_seqno: u64,
    pub used_offset: u64,
    pub physical_record_count: u64,
    pub footer_len: u32,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct AppendShardState {
    submitted_span: Option<RegionWriteSpan>,
    /// Set when `seal_and_rotate` already installed a new Active Region while
    /// the outgoing Region is still finishing its flush to storage.
    flushing_outgoing_region: Option<u32>,
    rotation_requested: bool,
}

impl AppendShardState {
    const fn is_quiescent(self) -> bool {
        self.submitted_span.is_none() && self.flushing_outgoing_region.is_none()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RegionDesc {
    pub state: RegionState,
    pub created_seqno: u64,
    /// Last byte covered by a successful write completion.
    pub completed_used: u64,
    /// Reservation cursor for active appends.
    reserved_used: u64,
    pub physical_record_count: u64,
    /// Sealed footer byte length (`0` while active and unsealed, or for a
    /// single-record footerless full Region).
    pub footer_len: u32,
}

impl RegionDesc {
    fn is_finalized(self, region_size: u64) -> bool {
        self.footer_len != 0
            || (self.completed_used == region_size && self.physical_record_count > 0)
    }
}

#[derive(Debug)]
pub struct RegionManager {
    binding: RegionMetadataBinding,
    region_size: u64,
    next_seqno: u64,
    regions: Vec<RegionDesc>,
    active_regions: Vec<u32>,
    append_states: Vec<AppendShardState>,
    free_regions: VecDeque<u32>,
    sealed_regions: VecDeque<u32>,
    reclaiming: Vec<RegionReclaimReceipt>,
    reclaim_limit: usize,
    queue_capacity: usize,
    rotations: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReinsertBudget {
    Disabled,
    Standard,
    Expanded,
}

const fn compute_ahead_watermark(total_regions: usize, active_shards: usize) -> usize {
    let low = if active_shards == 0 { 1 } else { active_shards };
    let extra = if total_regions <= 2 * low + 4 {
        0
    } else {
        let scaled = total_regions / 64;
        let cap = 4 * low;
        if scaled < cap { scaled } else { cap }
    };
    low + extra
}

/// Caps automatic shard growth so opening an idle cache does not start
/// reclaiming sealed data just to populate the new writers.
pub fn warm_append_shards(root: &RegionMetadataRoot, requested: u32) -> u32 {
    let mut target = requested;
    while target > root.shard_count {
        let reserve = if root.sealed_region_count == 0 {
            1
        } else {
            compute_ahead_watermark(root.region_count as usize, target as usize) as u32
        };
        if target - root.shard_count <= root.free_region_count.saturating_sub(reserve) {
            break;
        }
        target -= 1;
    }
    target
}

impl RegionManager {
    /// Consumes one complete CLEAN metadata image and reconstructs runtime
    /// authority without scanning the index or Region data records.
    pub fn from_metadata(metadata: RegionMetadata) -> Result<Self, RegionMetadataError> {
        metadata.validate()?;
        let RegionMetadata {
            root,
            regions: encoded_regions,
            partitions,
        } = metadata;
        drop(partitions);

        let region_count = usize::try_from(root.region_count)
            .map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        let active_count = usize::try_from(root.shard_count)
            .map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        let free_count = usize::try_from(root.free_region_count)
            .map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        let sealed_count = usize::try_from(root.sealed_region_count)
            .map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        let sealed_capacity = region_count
            .checked_sub(active_count)
            .ok_or(RegionMetadataError::ArithmeticOverflow)?;
        let ahead_watermark = compute_ahead_watermark(region_count, active_count);

        let mut regions = try_vec(region_count)?;
        let mut active_regions = try_unassigned_vec(active_count)?;
        let mut append_states = try_vec(active_count)?;
        append_states.resize(active_count, AppendShardState::default());
        let mut free_regions = try_unassigned_queue(
            free_count,
            free_count.max(ahead_watermark).min(sealed_capacity),
        )?;
        let mut sealed_regions = try_unassigned_queue(sealed_count, sealed_capacity)?;
        let reclaiming = try_vec(1)?;

        for (region_id, encoded) in encoded_regions.iter().copied().enumerate() {
            let region_id =
                u32::try_from(region_id).map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
            let desc = RegionDesc {
                state: encoded.state,
                created_seqno: encoded.created_seqno,
                completed_used: encoded.durable_used_offset,
                reserved_used: encoded.durable_used_offset,
                physical_record_count: encoded.physical_record_count,
                footer_len: encoded.footer_len,
            };
            install_recovered_queue_entry(
                desc.state,
                encoded.queue_ordinal,
                region_id,
                &mut active_regions,
                &mut free_regions,
                &mut sealed_regions,
            )?;
            regions.push(desc);
        }
        if regions.len() != region_count
            || active_regions.contains(&UNASSIGNED_REGION)
            || free_regions.contains(&UNASSIGNED_REGION)
            || sealed_regions.contains(&UNASSIGNED_REGION)
        {
            return Err(RegionMetadataError::InvalidField(
                "region_queue_permutation",
            ));
        }
        // Any recovered Active Region that was finalized on disk (and is not
        // later reopened into a MemTable) requires rotation before new writes.
        for (shard_id, &region_id) in active_regions.iter().enumerate() {
            let region = regions[region_id as usize];
            if region.is_finalized(root.region_size) {
                append_states[shard_id].rotation_requested = true;
            }
        }
        let next_seqno = root
            .max_seqno
            .checked_add(1)
            .ok_or(RegionMetadataError::ArithmeticOverflow)?;
        Ok(Self {
            binding: RegionMetadataBinding {
                cache_uuid: root.cache_uuid,
                data_identity: root.data_identity,
                data_superblock_generation: root.data_superblock_generation,
                image_identity: root.image_identity,
                image_generation: root.image_generation,
                storage_fingerprint: root.storage_fingerprint,
            },
            region_size: root.region_size,
            next_seqno,
            regions,
            active_regions,
            append_states,
            free_regions,
            sealed_regions,
            reclaiming,
            reclaim_limit: 1,
            queue_capacity: sealed_capacity,
            rotations: 0,
        })
    }

    /// Reopens a warm-closed Active Region for continued appending after its
    /// footer entries and partial tail page have been loaded into its MemTable.
    pub fn reopen_active_region(
        &mut self,
        shard_id: usize,
        region_id: u32,
        data_end: u64,
    ) -> Result<(), RegionMutationError> {
        let active = *self
            .active_regions
            .get(shard_id)
            .ok_or(RegionMutationError::InvalidShard)?;
        if active != region_id {
            return Err(RegionMutationError::StaleReceipt);
        }
        let region = self
            .regions
            .get_mut(region_id as usize)
            .ok_or(RegionMutationError::StaleReceipt)?;
        if region.state != RegionState::Active || data_end > self.region_size {
            return Err(RegionMutationError::StaleReceipt);
        }
        region.completed_used = data_end;
        region.reserved_used = data_end;
        region.footer_len = 0;
        self.append_states[shard_id].rotation_requested = false;
        Ok(())
    }

    #[cfg(test)]
    pub const fn region_size(&self) -> u64 {
        self.region_size
    }

    #[cfg(test)]
    pub const fn next_seqno(&self) -> u64 {
        self.next_seqno
    }

    pub fn regions(&self) -> &[RegionDesc] {
        &self.regions
    }

    pub fn active_regions(&self) -> &[u32] {
        &self.active_regions
    }

    pub fn active_region_info(&self, shard_id: usize) -> Result<(u32, u64), RegionMutationError> {
        let shard = self
            .append_states
            .get(shard_id)
            .ok_or(RegionMutationError::InvalidShard)?;
        let region_id = *self
            .active_regions
            .get(shard_id)
            .ok_or(RegionMutationError::InvalidShard)?;
        let region = self
            .regions
            .get(region_id as usize)
            .ok_or(RegionMutationError::Invariant(
                "active Region id is out of bounds",
            ))?;
        if shard.rotation_requested
            || region.is_finalized(self.region_size)
            || shard
                .submitted_span
                .is_some_and(|span| span.seal && span.region_id == region_id)
        {
            return Err(RegionMutationError::FlushBeforeRotation);
        }
        Ok((region_id, region.created_seqno))
    }

    pub fn low_watermark(&self) -> usize {
        self.active_regions.len().max(1)
    }

    pub fn ahead_watermark(&self) -> usize {
        compute_ahead_watermark(self.regions.len(), self.active_regions.len())
    }

    /// Returns true when free + reclaiming capacity is at or below the urgent
    /// low watermark and reclaim must proceed with 0 ms pacing sleep.
    pub fn is_reclaim_urgent(&self) -> bool {
        self.free_regions
            .len()
            .saturating_add(self.reclaiming.len())
            <= self.low_watermark()
    }

    pub fn region_snapshot(&self) -> Result<RegionSnapshot, RegionMetadataError> {
        let mut snapshot = RegionSnapshot {
            capacity_bytes: u64::try_from(self.regions.len())
                .ok()
                .and_then(|count| count.checked_mul(self.region_size))
                .ok_or(RegionMetadataError::ArithmeticOverflow)?,
            append_shard_count: u32::try_from(self.active_regions.len())
                .map_err(|_| RegionMetadataError::ArithmeticOverflow)?,
            active_region_count: u32::try_from(self.active_regions.len())
                .map_err(|_| RegionMetadataError::ArithmeticOverflow)?,
            free_region_count: u32::try_from(self.free_regions.len())
                .map_err(|_| RegionMetadataError::ArithmeticOverflow)?,
            sealed_region_count: u32::try_from(self.sealed_regions.len())
                .map_err(|_| RegionMetadataError::ArithmeticOverflow)?,
            reclaiming_region_count: u32::try_from(self.reclaiming.len())
                .map_err(|_| RegionMetadataError::ArithmeticOverflow)?,
            rotations: self.rotations,
            ..RegionSnapshot::default()
        };
        for region in &self.regions {
            snapshot.physical_record_count = snapshot
                .physical_record_count
                .saturating_add(region.physical_record_count);
            snapshot.physical_bytes = snapshot
                .physical_bytes
                .saturating_add(region.completed_used);
        }
        Ok(snapshot)
    }

    #[cfg(test)]
    pub fn free_regions(&self) -> &VecDeque<u32> {
        &self.free_regions
    }

    #[cfg(test)]
    pub fn sealed_regions(&self) -> &VecDeque<u32> {
        &self.sealed_regions
    }

    pub fn configure_reclaim_workers(&mut self, workers: usize) -> Result<(), RegionMetadataError> {
        if workers == 0 || workers > self.active_regions.len() || !self.reclaiming.is_empty() {
            return Err(RegionMetadataError::InvalidField("reclaim_workers"));
        }
        if self.reclaiming.capacity() < workers {
            self.reclaiming
                .try_reserve_exact(workers)
                .map_err(|_| RegionMetadataError::Allocation)?;
        }
        self.reclaim_limit = workers;
        Ok(())
    }

    pub fn reclaim_needed(&self) -> bool {
        self.reclaiming.len() < self.reclaim_limit
            && !self.sealed_regions.is_empty()
            && self
                .free_regions
                .len()
                .saturating_add(self.reclaiming.len())
                < self.ahead_watermark()
    }

    /// Expands hot rewrites only when at least two spare Regions and half
    /// the normal reserve are available for foreground rotation.
    pub fn reinsert_budget(&self, policy: CachePolicy) -> ReinsertBudget {
        if self.free_regions.is_empty() {
            ReinsertBudget::Disabled
        } else if policy == CachePolicy::HighHitRate
            && self.free_regions.len() >= self.active_regions.len().div_ceil(2).max(2)
        {
            ReinsertBudget::Expanded
        } else {
            ReinsertBudget::Standard
        }
    }

    pub fn rotation_requested(&self, shard_id: usize) -> Result<bool, RegionMutationError> {
        self.append_states
            .get(shard_id)
            .map(|shard| shard.rotation_requested)
            .ok_or(RegionMutationError::InvalidShard)
    }

    /// Marks the shard's Active Region as requiring a seal and rotation.
    pub fn request_rotation(&mut self, shard_id: usize) -> Result<(), RegionMutationError> {
        let shard = self
            .append_states
            .get_mut(shard_id)
            .ok_or(RegionMutationError::InvalidShard)?;
        shard.rotation_requested = true;
        Ok(())
    }

    /// Returns true when eagerly rotating a full Active Region leaves at least
    /// `ahead_watermark` Free Regions so the rotation does not immediately
    /// trigger reclaim eviction of the just-written Region on minimal
    /// (`append_shards + 1`) geometries.
    pub fn can_eager_rotate(&self) -> bool {
        self.free_regions.len() > self.ahead_watermark()
    }

    /// Allocates one process-local ordering version. Sequence exhaustion is a
    /// terminal condition for the current cache identity; `u64::MAX` is never
    /// issued because clean metadata reserves it as invalid.
    pub fn allocate_seqno(&mut self) -> Result<u64, RegionMutationError> {
        if self.next_seqno == u64::MAX {
            return Err(RegionMutationError::SequenceExhausted);
        }
        let allocated = self.next_seqno;
        self.next_seqno += 1;
        Ok(allocated)
    }

    /// Reserves the aligned tail of one shard's Active Region.
    pub fn reserve_append(
        &mut self,
        shard_id: usize,
        record_bytes: u32,
    ) -> Result<RegionAppendReservation, RegionMutationError> {
        if record_bytes == 0 || !record_bytes.is_multiple_of(RECORD_ALIGNMENT) {
            return Err(RegionMutationError::InvalidRecordLength);
        }
        let shard = self
            .append_states
            .get(shard_id)
            .ok_or(RegionMutationError::InvalidShard)?;
        if shard.rotation_requested {
            return Err(RegionMutationError::FlushBeforeRotation);
        }
        let region_id = *self
            .active_regions
            .get(shard_id)
            .ok_or(RegionMutationError::InvalidShard)?;
        let region_index =
            usize::try_from(region_id).map_err(|_| RegionMutationError::ArithmeticOverflow)?;
        let region =
            self.regions
                .get(region_index)
                .copied()
                .ok_or(RegionMutationError::Invariant(
                    "active Region id is out of bounds",
                ))?;
        if region.state != RegionState::Active {
            return Err(RegionMutationError::Invariant(
                "data shard does not own an Active Region",
            ));
        }
        if region.is_finalized(self.region_size)
            || shard
                .submitted_span
                .is_some_and(|span| span.seal && span.region_id == region_id)
        {
            self.append_states[shard_id].rotation_requested = true;
            return Err(RegionMutationError::RegionFull);
        }
        let start = aligned_record_start(region.reserved_used, record_bytes)
            .ok_or(RegionMutationError::ArithmeticOverflow)?;
        let end = start
            .checked_add(u64::from(record_bytes))
            .ok_or(RegionMutationError::ArithmeticOverflow)?;
        if end > self.region_size {
            self.append_states[shard_id].rotation_requested = true;
            return Err(RegionMutationError::FlushBeforeRotation);
        }
        let offset = u32::try_from(start).map_err(|_| RegionMutationError::ArithmeticOverflow)?;
        let seqno = self.allocate_seqno()?;
        let receipt = RegionAppendReservation {
            shard_id,
            region_id,
            region_created_seqno: region.created_seqno,
            offset,
            record_bytes,
            seqno,
        };
        self.regions[region_index].reserved_used = end;
        Ok(receipt)
    }

    /// Begins a partial (non-sealing) write span on `shard_id`.
    pub fn begin_partial_span(
        &mut self,
        shard_id: usize,
        region_id: u32,
        start_offset: u64,
        end_offset: u64,
        record_count: u64,
        max_seqno: u64,
    ) -> Result<RegionWriteSpan, RegionMutationError> {
        let shard = self
            .append_states
            .get(shard_id)
            .ok_or(RegionMutationError::InvalidShard)?;
        if shard.submitted_span.is_some() {
            return Err(RegionMutationError::WouldBlock);
        }
        let active_id = *self
            .active_regions
            .get(shard_id)
            .ok_or(RegionMutationError::InvalidShard)?;
        if active_id != region_id {
            return Err(RegionMutationError::StaleReceipt);
        }
        let region = self
            .regions
            .get(region_id as usize)
            .copied()
            .ok_or(RegionMutationError::StaleReceipt)?;
        if region.state != RegionState::Active
            || region.completed_used != start_offset
            || end_offset < start_offset
            || end_offset > region.reserved_used
        {
            return Err(RegionMutationError::StaleReceipt);
        }
        let span = RegionWriteSpan {
            shard_id,
            region_id,
            start_offset,
            end_offset,
            record_count,
            max_seqno,
            footer_len: 0,
            seal: false,
        };
        self.append_states[shard_id].submitted_span = Some(span);
        Ok(span)
    }

    /// Begins a Region-sealing write span (`FullSeal` or `WarmCloseSeal`).
    ///
    /// When `allow_double_buffer_rotate` is true and a Free Region is
    /// available, immediately activates the Free Region for `shard_id` while
    /// keeping the outgoing Region out of `sealed_regions` until
    /// [`Self::complete_write_span`] commits the published span.
    #[expect(
        clippy::too_many_arguments,
        reason = "internal seal span coordinates region metadata, footer length, and rotation mode"
    )]
    pub fn begin_seal_span(
        &mut self,
        shard_id: usize,
        region_id: u32,
        start_offset: u64,
        end_offset: u64,
        record_count: u64,
        max_seqno: u64,
        footer_len: u32,
        allow_double_buffer_rotate: bool,
    ) -> Result<(RegionWriteSpan, Option<RegionRotationReceipt>), RegionMutationError> {
        let shard = self
            .append_states
            .get(shard_id)
            .ok_or(RegionMutationError::InvalidShard)?;
        if shard.submitted_span.is_some() || shard.flushing_outgoing_region.is_some() {
            return Err(RegionMutationError::WouldBlock);
        }
        let active_id = *self
            .active_regions
            .get(shard_id)
            .ok_or(RegionMutationError::InvalidShard)?;
        if active_id != region_id {
            return Err(RegionMutationError::StaleReceipt);
        }
        let region = self
            .regions
            .get(region_id as usize)
            .copied()
            .ok_or(RegionMutationError::StaleReceipt)?;
        let total_live = region
            .physical_record_count
            .checked_add(record_count)
            .ok_or(RegionMutationError::ArithmeticOverflow)?;
        if region.state != RegionState::Active
            || region.completed_used != start_offset
            || end_offset < region.reserved_used
            || end_offset > self.region_size
            || (end_offset != 0 && !end_offset.is_multiple_of(DIRECT_IO_ALIGNMENT as u64))
            || !is_valid_footer_len(end_offset, total_live, footer_len)
        {
            return Err(RegionMutationError::StaleReceipt);
        }

        let span = RegionWriteSpan {
            shard_id,
            region_id,
            start_offset,
            end_offset,
            record_count,
            max_seqno,
            footer_len,
            seal: true,
        };
        self.regions[region_id as usize].reserved_used = end_offset;
        self.append_states[shard_id].submitted_span = Some(span);

        if allow_double_buffer_rotate && let Some(&victim_id) = self.free_regions.front() {
            let victim_index =
                usize::try_from(victim_id).map_err(|_| RegionMutationError::ArithmeticOverflow)?;
            let victim =
                self.regions
                    .get(victim_index)
                    .copied()
                    .ok_or(RegionMutationError::Invariant(
                        "rotation victim id is out of bounds",
                    ))?;
            if victim.state != RegionState::Free || victim_id == region_id {
                return Err(RegionMutationError::Invariant(
                    "rotation victim queue is inconsistent",
                ));
            }
            let created_seqno = self.allocate_seqno()?;
            let removed = self.free_regions.pop_front();
            debug_assert_eq!(removed, Some(victim_id));

            self.regions[region_id as usize].state = RegionState::Sealed;
            self.regions[victim_index] = RegionDesc {
                state: RegionState::Active,
                created_seqno,
                completed_used: 0,
                reserved_used: 0,
                physical_record_count: 0,
                footer_len: 0,
            };
            self.active_regions[shard_id] = victim_id;
            self.rotations = self.rotations.saturating_add(1);
            self.append_states[shard_id].flushing_outgoing_region = Some(region_id);
            self.append_states[shard_id].rotation_requested = false;
            return Ok((
                span,
                Some(RegionRotationReceipt {
                    activated_region_id: victim_id,
                    activated_created_seqno: created_seqno,
                }),
            ));
        }

        Ok((span, None))
    }

    /// Advances the completed prefix after device I/O and index publication.
    /// An outgoing Region becomes reclaimable at this point.
    pub fn complete_write_span(
        &mut self,
        receipt: RegionWriteSpan,
    ) -> Result<bool, RegionMutationError> {
        let shard = self
            .append_states
            .get(receipt.shard_id)
            .copied()
            .ok_or(RegionMutationError::InvalidShard)?;
        if shard.submitted_span != Some(receipt) {
            return Err(RegionMutationError::StaleReceipt);
        }
        let region_index = usize::try_from(receipt.region_id)
            .map_err(|_| RegionMutationError::ArithmeticOverflow)?;
        let region = self
            .regions
            .get(region_index)
            .copied()
            .ok_or(RegionMutationError::StaleReceipt)?;
        let is_outgoing = shard.flushing_outgoing_region == Some(receipt.region_id);
        let is_active = self.active_regions.get(receipt.shard_id) == Some(&receipt.region_id)
            && region.state == RegionState::Active;
        if (!is_outgoing && !is_active)
            || (is_outgoing && region.state != RegionState::Sealed)
            || region.completed_used != receipt.start_offset
            || receipt.end_offset > region.reserved_used
            || receipt.end_offset < receipt.start_offset
        {
            return Err(RegionMutationError::StaleReceipt);
        }
        let physical_record_count = region
            .physical_record_count
            .checked_add(receipt.record_count)
            .ok_or(RegionMutationError::ArithmeticOverflow)?;
        let region = &mut self.regions[region_index];
        region.completed_used = receipt.end_offset;
        region.physical_record_count = physical_record_count;
        if receipt.seal {
            region.reserved_used = receipt.end_offset;
            region.footer_len = receipt.footer_len;
        }
        let shard_state = &mut self.append_states[receipt.shard_id];
        shard_state.submitted_span = None;
        if is_outgoing {
            shard_state.flushing_outgoing_region = None;
            if self
                .free_regions
                .len()
                .saturating_add(self.sealed_regions.len())
                >= self.queue_capacity
            {
                return Err(RegionMutationError::Invariant(
                    "sealed Region queue exceeded its reserved capacity",
                ));
            }
            self.sealed_regions.push_back(receipt.region_id);
            return Ok(true);
        }
        Ok(false)
    }

    #[cfg(test)]
    pub fn request_rotation_for_test(
        &mut self,
        shard_id: usize,
    ) -> Result<(), RegionMutationError> {
        self.request_rotation(shard_id)
    }

    /// Atomically rotates a finalized or empty shard from the Free FIFO and
    /// seals its outgoing Active Region into the reclaim FIFO.
    pub fn rotate_shard(
        &mut self,
        shard_id: usize,
    ) -> Result<RegionRotationReceipt, RegionMutationError> {
        let shard = self
            .append_states
            .get(shard_id)
            .ok_or(RegionMutationError::InvalidShard)?;
        if !shard.rotation_requested
            || shard.submitted_span.is_some()
            || shard.flushing_outgoing_region.is_some()
        {
            return Err(RegionMutationError::WouldBlock);
        }
        let old_region_id = *self
            .active_regions
            .get(shard_id)
            .ok_or(RegionMutationError::InvalidShard)?;
        let old_index =
            usize::try_from(old_region_id).map_err(|_| RegionMutationError::ArithmeticOverflow)?;
        let old = self
            .regions
            .get(old_index)
            .copied()
            .ok_or(RegionMutationError::Invariant(
                "active Region id is out of bounds",
            ))?;
        if old.state != RegionState::Active || old.reserved_used != old.completed_used {
            return Err(RegionMutationError::WouldBlock);
        }
        // Any non-empty Active Region must have its footer finalized before entering Sealed FIFO.
        if old.completed_used > 0 && !old.is_finalized(self.region_size) {
            return Err(RegionMutationError::WouldBlock);
        }

        let victim_region_id = self
            .free_regions
            .front()
            .copied()
            .ok_or(RegionMutationError::WouldBlock)?;
        let victim_index = usize::try_from(victim_region_id)
            .map_err(|_| RegionMutationError::ArithmeticOverflow)?;
        let victim =
            self.regions
                .get(victim_index)
                .copied()
                .ok_or(RegionMutationError::Invariant(
                    "rotation victim id is out of bounds",
                ))?;
        if victim.state != RegionState::Free || victim_region_id == old_region_id {
            return Err(RegionMutationError::Invariant(
                "rotation victim queue is inconsistent",
            ));
        }
        if self
            .free_regions
            .len()
            .saturating_add(self.sealed_regions.len())
            > self.queue_capacity
        {
            return Err(RegionMutationError::Invariant(
                "sealed Region queue exceeded its reserved capacity",
            ));
        }

        let created_seqno = self.allocate_seqno()?;
        let removed = self.free_regions.pop_front();
        debug_assert_eq!(removed, Some(victim_region_id));

        self.regions[old_index].state = RegionState::Sealed;
        self.regions[victim_index] = RegionDesc {
            state: RegionState::Active,
            created_seqno,
            completed_used: 0,
            reserved_used: 0,
            physical_record_count: 0,
            footer_len: 0,
        };
        self.active_regions[shard_id] = victim_region_id;
        self.sealed_regions.push_back(old_region_id);
        self.rotations = self.rotations.saturating_add(1);
        self.append_states[shard_id].rotation_requested = false;
        Ok(RegionRotationReceipt {
            activated_region_id: victim_region_id,
            activated_created_seqno: created_seqno,
        })
    }

    /// Removes the oldest sealed Region from the reusable queues when free +
    /// reclaiming capacity falls below `ahead_watermark`.
    pub fn begin_reclaim(&mut self) -> Result<Option<RegionReclaimReceipt>, RegionMutationError> {
        if !self.reclaim_needed() {
            return Ok(None);
        }
        let region_id = self
            .sealed_regions
            .pop_front()
            .ok_or(RegionMutationError::Invariant(
                "reclaim selection lost its sealed Region",
            ))?;
        let index =
            usize::try_from(region_id).map_err(|_| RegionMutationError::ArithmeticOverflow)?;
        let region = self
            .regions
            .get(index)
            .copied()
            .ok_or(RegionMutationError::Invariant(
                "reclaim Region id is out of bounds",
            ))?;
        if region.state != RegionState::Sealed || region.completed_used != region.reserved_used {
            return Err(RegionMutationError::Invariant(
                "reclaim victim is not a completed sealed Region",
            ));
        }
        let receipt = RegionReclaimReceipt {
            region_id,
            created_seqno: region.created_seqno,
            used_offset: region.completed_used,
            physical_record_count: region.physical_record_count,
            footer_len: region.footer_len,
        };
        debug_assert!(self.reclaiming.len() < self.reclaim_limit);
        debug_assert!(self.reclaiming.len() < self.reclaiming.capacity());
        self.reclaiming.push(receipt);
        Ok(Some(receipt))
    }

    /// Makes a reclaimed Region reusable.
    pub fn finish_reclaim(
        &mut self,
        receipt: RegionReclaimReceipt,
    ) -> Result<(), RegionMutationError> {
        let reclaiming = self
            .reclaiming
            .iter()
            .position(|current| *current == receipt)
            .ok_or(RegionMutationError::StaleReceipt)?;
        let index = usize::try_from(receipt.region_id)
            .map_err(|_| RegionMutationError::ArithmeticOverflow)?;
        let region = self
            .regions
            .get_mut(index)
            .ok_or(RegionMutationError::StaleReceipt)?;
        if region.state != RegionState::Sealed
            || region.created_seqno != receipt.created_seqno
            || region.completed_used != receipt.used_offset
            || region.physical_record_count != receipt.physical_record_count
            || region.footer_len != receipt.footer_len
        {
            return Err(RegionMutationError::StaleReceipt);
        }
        if self
            .free_regions
            .len()
            .saturating_add(self.sealed_regions.len())
            >= self.queue_capacity
        {
            return Err(RegionMutationError::Invariant(
                "free Region queue exceeded its reserved capacity",
            ));
        }
        *region = RegionDesc {
            state: RegionState::Free,
            created_seqno: 0,
            completed_used: 0,
            reserved_used: 0,
            physical_record_count: 0,
            footer_len: 0,
        };
        self.free_regions.push_back(receipt.region_id);
        self.reclaiming.swap_remove(reclaiming);
        Ok(())
    }

    /// Freezes the complete Region metadata table against the current
    /// canonical index partition directory and physical counters.
    pub fn freeze_metadata(
        &self,
        partitions: Box<[PartitionMetadataRecord]>,
    ) -> Result<RegionMetadata, RegionMetadataError> {
        if !self.reclaiming.is_empty()
            || self.append_states.iter().any(|shard| !shard.is_quiescent())
        {
            return Err(RegionMetadataError::InvalidField("live_region_authority"));
        }
        let partition_totals = PartitionTotals::from_records(&partitions)?;
        let queue_ordinals = self.freeze_queue_ordinals()?;
        let mut records = try_vec(self.regions.len())?;

        for (expected_id, region) in self.regions.iter().enumerate() {
            if region.reserved_used != region.completed_used {
                return Err(RegionMetadataError::InvalidField("live_region_authority"));
            }
            records.push(RegionMetadataRecord {
                state: region.state,
                queue_ordinal: queue_ordinals[expected_id],
                created_seqno: region.created_seqno,
                durable_used_offset: region.completed_used,
                physical_record_count: region.physical_record_count,
                footer_len: region.footer_len,
            });
        }

        let region_count = u32::try_from(self.regions.len())
            .map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        let shard_count = u32::try_from(self.active_regions.len())
            .map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        let free_region_count = u32::try_from(self.free_regions.len())
            .map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        let sealed_region_count = u32::try_from(self.sealed_regions.len())
            .map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        let max_seqno = self
            .next_seqno
            .checked_sub(1)
            .ok_or(RegionMetadataError::ArithmeticOverflow)?;

        let metadata = RegionMetadata {
            root: RegionMetadataRoot {
                cache_uuid: self.binding.cache_uuid,
                data_identity: self.binding.data_identity,
                data_superblock_generation: self.binding.data_superblock_generation,
                image_identity: self.binding.image_identity,
                image_generation: self.binding.image_generation,
                storage_fingerprint: self.binding.storage_fingerprint,
                index_slots: partition_totals.slot_count,
                index_page_count: partition_totals.page_count,
                region_size: self.region_size,
                region_count,
                partition_count: partition_totals.partition_count,
                shard_count,
                max_seqno,
                free_region_count,
                active_region_count: shard_count,
                sealed_region_count,
            },
            regions: records.into_boxed_slice(),
            partitions,
        };
        metadata.validate()?;
        Ok(metadata)
    }

    fn freeze_queue_ordinals(&self) -> Result<Vec<u32>, RegionMetadataError> {
        let mut ordinals = try_unassigned_vec(self.regions.len())?;
        install_live_queue(
            &self.regions,
            RegionState::Active,
            self.active_regions.iter().copied(),
            &mut ordinals,
        )?;
        install_live_queue(
            &self.regions,
            RegionState::Free,
            self.free_regions.iter().copied(),
            &mut ordinals,
        )?;
        install_live_queue(
            &self.regions,
            RegionState::Sealed,
            self.sealed_regions.iter().copied(),
            &mut ordinals,
        )?;
        if ordinals.contains(&UNASSIGNED_REGION) {
            return Err(RegionMetadataError::InvalidField(
                "live_region_queue_permutation",
            ));
        }
        Ok(ordinals)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct PartitionTotals {
    partition_count: u32,
    page_count: u64,
    slot_count: u64,
}

impl PartitionTotals {
    fn from_records(partitions: &[PartitionMetadataRecord]) -> Result<Self, RegionMetadataError> {
        let mut totals = Self {
            partition_count: u32::try_from(partitions.len())
                .map_err(|_| RegionMetadataError::ArithmeticOverflow)?,
            ..Self::default()
        };
        for partition in partitions {
            totals.page_count = totals
                .page_count
                .checked_add(partition.index_page_count)
                .ok_or(RegionMetadataError::ArithmeticOverflow)?;
            totals.slot_count = totals
                .slot_count
                .checked_add(partition.slot_count)
                .ok_or(RegionMetadataError::ArithmeticOverflow)?;
        }
        Ok(totals)
    }
}

fn install_recovered_queue_entry(
    state: RegionState,
    ordinal: u32,
    region_id: u32,
    active: &mut [u32],
    free: &mut VecDeque<u32>,
    sealed: &mut VecDeque<u32>,
) -> Result<(), RegionMetadataError> {
    let target: &mut [u32] = match state {
        RegionState::Active => active,
        RegionState::Free => free.make_contiguous(),
        RegionState::Sealed => sealed.make_contiguous(),
    };
    let ordinal = usize::try_from(ordinal).map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
    let slot = target
        .get_mut(ordinal)
        .ok_or(RegionMetadataError::InvalidField("region_queue_ordinal"))?;
    if *slot != UNASSIGNED_REGION {
        return Err(RegionMetadataError::InvalidField("region_queue_ordinal"));
    }
    *slot = region_id;
    Ok(())
}

fn install_live_queue<I>(
    regions: &[RegionDesc],
    expected_state: RegionState,
    queue: I,
    ordinals: &mut [u32],
) -> Result<(), RegionMetadataError>
where
    I: IntoIterator<Item = u32>,
{
    for (ordinal, region_id) in queue.into_iter().enumerate() {
        let region_index =
            usize::try_from(region_id).map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        let region = regions
            .get(region_index)
            .ok_or(RegionMetadataError::InvalidField("live_region_queue"))?;
        let ordinal =
            u32::try_from(ordinal).map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        if region.state != expected_state || ordinals[region_index] != UNASSIGNED_REGION {
            return Err(RegionMetadataError::InvalidField(
                "live_region_queue_permutation",
            ));
        }
        ordinals[region_index] = ordinal;
    }
    Ok(())
}

fn try_vec<T>(capacity: usize) -> Result<Vec<T>, RegionMetadataError> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(capacity)
        .map_err(|_| RegionMetadataError::Allocation)?;
    Ok(values)
}

fn try_unassigned_vec(count: usize) -> Result<Vec<u32>, RegionMetadataError> {
    let mut values = try_vec(count)?;
    values.resize(count, UNASSIGNED_REGION);
    Ok(values)
}

fn try_unassigned_queue(
    count: usize,
    capacity: usize,
) -> Result<VecDeque<u32>, RegionMetadataError> {
    let mut values = VecDeque::new();
    values
        .try_reserve_exact(capacity)
        .map_err(|_| RegionMetadataError::Allocation)?;
    values.resize(count, UNASSIGNED_REGION);
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::region::index::storage::canonical_index_partition_ranges;
    use crate::region::index::storage::page_format::INDEX_IMAGE_SLOTS_PER_PAGE;

    fn id(byte: u8) -> PersistentId {
        PersistentId::from_bytes([byte; 16]).unwrap()
    }

    fn sample() -> RegionMetadata {
        let index_slots = 2 * INDEX_IMAGE_SLOTS_PER_PAGE;
        let ranges = canonical_index_partition_ranges(index_slots).unwrap();
        let mut shards = ranges
            .iter()
            .map(|range| PartitionMetadataRecord {
                partition_id: range.partition_id as u32,
                first_index_page: range.first_page as u64,
                index_page_count: range.page_count as u64,
                first_slot: range.first_slot as u64,
                slot_count: range.slot_count as u64,
                physical_value_slots: 0,
                physical_deleted_slots: 0,
            })
            .collect::<Vec<_>>();
        shards[0].physical_value_slots = 2;
        shards[1].physical_value_slots = 1;

        RegionMetadata {
            root: RegionMetadataRoot {
                cache_uuid: id(1),
                data_identity: id(2),
                data_superblock_generation: 3,
                image_identity: id(4),
                image_generation: 5,
                storage_fingerprint: 6,
                index_slots: index_slots as u64,
                index_page_count: 2,
                region_size: 32 * 1024 * 1024,
                region_count: 6,
                partition_count: 2,
                shard_count: 2,
                max_seqno: 7,
                free_region_count: 2,
                active_region_count: 2,
                sealed_region_count: 2,
            },
            regions: vec![
                region(RegionState::Active, 1, 2, 0, 0, 0),
                region(RegionState::Free, 1, 0, 0, 0, 0),
                region(RegionState::Sealed, 1, 7, 4096, 1, 80),
                region(RegionState::Active, 0, 1, 0, 0, 0),
                region(RegionState::Sealed, 0, 4, 4096, 2, 96),
                region(RegionState::Free, 0, 0, 0, 0, 0),
            ]
            .into_boxed_slice(),
            partitions: shards.into_boxed_slice(),
        }
    }

    fn region(
        state: RegionState,
        queue_ordinal: u32,
        created_seqno: u64,
        used_bytes: u64,
        records: u64,
        footer_len: u32,
    ) -> RegionMetadataRecord {
        RegionMetadataRecord {
            state,
            queue_ordinal,
            created_seqno,
            durable_used_offset: used_bytes,
            physical_record_count: records,
            footer_len,
        }
    }

    fn sample_without_free_regions() -> RegionMetadata {
        let mut metadata = sample();
        metadata.root.free_region_count = 0;
        metadata.root.sealed_region_count = 4;

        metadata.regions[4].created_seqno = 3;
        metadata.regions[4].queue_ordinal = 0;

        metadata.regions[1].state = RegionState::Sealed;
        metadata.regions[1].created_seqno = 4;
        metadata.regions[1].queue_ordinal = 1;

        metadata.regions[5].state = RegionState::Sealed;
        metadata.regions[5].created_seqno = 6;
        metadata.regions[5].queue_ordinal = 2;

        metadata.regions[2].queue_ordinal = 3;
        metadata.validate().unwrap();
        metadata
    }

    #[test]
    fn restores_non_id_queue_and_shard_order() {
        let manager = RegionManager::from_metadata(sample()).unwrap();
        assert_eq!(manager.active_regions(), &[3, 0]);
        assert_eq!(
            manager.free_regions().iter().copied().collect::<Vec<_>>(),
            [5, 1]
        );
        assert_eq!(
            manager.sealed_regions().iter().copied().collect::<Vec<_>>(),
            [4, 2]
        );
        assert!(
            manager
                .regions()
                .iter()
                .all(|region| region.reserved_used == region.completed_used)
        );
        assert_eq!(manager.next_seqno(), 8);
    }

    #[test]
    fn freeze_preserves_physical_region_state() {
        let source = sample();
        let shards = source.partitions.clone();
        let manager = RegionManager::from_metadata(source.clone()).unwrap();

        assert_eq!(manager.freeze_metadata(shards).unwrap(), source);
    }

    #[test]
    fn ahead_watermark_scales_only_above_small_region_counts() {
        assert_eq!(compute_ahead_watermark(6, 2), 2);
        assert_eq!(compute_ahead_watermark(12, 4), 4);
        assert_eq!(compute_ahead_watermark(128, 4), 6);
        assert_eq!(compute_ahead_watermark(1024, 4), 20);
        assert_eq!(compute_ahead_watermark(4096, 4), 20);
    }

    #[test]
    fn partial_and_double_buffered_seal_spans_advance_state_cleanly() {
        let metadata = sample();
        let shards = metadata.partitions.clone();
        let mut manager = RegionManager::from_metadata(metadata).unwrap();

        let first = manager.reserve_append(0, 64).unwrap();
        let second = manager.reserve_append(0, 128).unwrap();
        assert_eq!(first.offset, 0);
        assert_eq!(second.offset, 64);
        let partial = manager
            .begin_partial_span(0, first.region_id, 0, 192, 2, second.seqno)
            .unwrap();
        assert!(!manager.complete_write_span(partial).unwrap());
        assert_eq!(manager.regions[3].completed_used, 192);
        assert_eq!(manager.regions[3].physical_record_count, 2);

        // Seal & double-buffer rotate while region 3 finishes flushing.
        let (seal_span, rotation) = manager
            .begin_seal_span(
                0,
                first.region_id,
                192,
                manager.region_size(),
                0,
                second.seqno,
                96,
                true,
            )
            .unwrap();
        let rotation = rotation.expect("free region available for double-buffered rotate");
        assert_eq!(rotation.activated_region_id, 5);
        assert_eq!(manager.active_regions()[0], 5);
        // Region 3 is NOT in sealed_regions yet while DMA is in flight.
        assert!(!manager.sealed_regions().contains(&3));
        assert!(manager.complete_write_span(seal_span).unwrap());
        assert!(manager.sealed_regions().contains(&3));
        assert_eq!(manager.regions[3].footer_len, 96);
        manager.freeze_metadata(shards).unwrap();
    }

    #[test]
    fn recovered_empty_free_queue_does_not_allocate_during_reclaim() {
        let mut manager = RegionManager::from_metadata(sample_without_free_regions()).unwrap();
        let free_capacity = manager.free_regions.capacity();
        assert!(free_capacity >= manager.ahead_watermark());

        let reclaim = manager.begin_reclaim().unwrap().unwrap();
        manager.finish_reclaim(reclaim).unwrap();

        assert_eq!(manager.free_regions.capacity(), free_capacity);
        assert_eq!(manager.free_regions(), &[4]);
    }

    #[test]
    fn configured_reclaim_workers_own_distinct_regions_and_finish_out_of_order() {
        let metadata = sample_without_free_regions();
        let partitions = metadata.partitions.clone();
        let mut manager = RegionManager::from_metadata(metadata).unwrap();
        assert_eq!(
            manager.configure_reclaim_workers(0),
            Err(RegionMetadataError::InvalidField("reclaim_workers"))
        );
        assert_eq!(
            manager.configure_reclaim_workers(3),
            Err(RegionMetadataError::InvalidField("reclaim_workers"))
        );
        manager.configure_reclaim_workers(2).unwrap();

        let first = manager.begin_reclaim().unwrap().unwrap();
        let second = manager.begin_reclaim().unwrap().unwrap();
        assert_eq!((first.region_id, second.region_id), (4, 1));
        assert_eq!(manager.begin_reclaim().unwrap(), None);
        manager.finish_reclaim(second).unwrap();
        manager.finish_reclaim(first).unwrap();
        manager.freeze_metadata(partitions).unwrap();
    }

    #[test]
    fn invalid_metadata_is_rejected_before_install() {
        let mut invalid = sample();
        invalid.regions[1].queue_ordinal = 0;
        assert_eq!(
            RegionManager::from_metadata(invalid).unwrap_err(),
            RegionMetadataError::InvalidField("region_queue_ordinal")
        );
    }

    #[test]
    fn shard_accounting_outside_partition_capacity_is_rejected_during_freeze() {
        let metadata = sample();
        let mut shards = metadata.partitions.clone();
        let manager = RegionManager::from_metadata(metadata).unwrap();
        shards[0].physical_value_slots = u64::MAX;
        shards[1].physical_value_slots = 1;
        assert_eq!(
            manager.freeze_metadata(shards).unwrap_err(),
            RegionMetadataError::InvalidField("partition")
        );
    }

    #[test]
    fn sealed_region_must_be_reclaimed_before_rotation_reuses_it() {
        let metadata = sample_without_free_regions();
        let shards = metadata.partitions.clone();
        let mut manager = RegionManager::from_metadata(metadata).unwrap();
        manager.request_rotation_for_test(0).unwrap();
        assert_eq!(
            manager.rotate_shard(0),
            Err(RegionMutationError::WouldBlock)
        );
        let reclaim = manager.begin_reclaim().unwrap().unwrap();
        assert_eq!(reclaim.region_id, 4);
        manager.finish_reclaim(reclaim).unwrap();
        let rotation = manager.rotate_shard(0).unwrap();
        assert_eq!(rotation.activated_region_id, 4);
        assert_eq!(rotation.activated_created_seqno, 8);
        assert_eq!(manager.regions[4].physical_record_count, 0);
        assert_eq!(
            manager.sealed_regions().iter().copied().collect::<Vec<_>>(),
            [1, 5, 2, 3]
        );
        let frozen = manager.freeze_metadata(shards).unwrap();
        assert_eq!(frozen.regions[4].physical_record_count, 0);
    }

    #[test]
    fn reclaim_always_selects_the_fifo_head() {
        let mut manager = RegionManager::from_metadata(sample_without_free_regions()).unwrap();
        assert_eq!(
            manager.reinsert_budget(CachePolicy::HighHitRate),
            ReinsertBudget::Disabled
        );
        let reclaim = manager.begin_reclaim().unwrap().unwrap();
        assert_eq!(reclaim.region_id, 4);
        assert_eq!(
            manager.sealed_regions().iter().copied().collect::<Vec<_>>(),
            [1, 5, 2]
        );
    }

    #[test]
    fn reclaim_cuts_back_hot_rewrites_on_the_last_free_region() {
        let mut manager = RegionManager::from_metadata(sample()).unwrap();
        assert_eq!(
            manager.reinsert_budget(CachePolicy::HighHitRate),
            ReinsertBudget::Expanded
        );
        manager.request_rotation_for_test(0).unwrap();
        manager.rotate_shard(0).unwrap();

        assert_eq!(manager.free_regions().len(), 1);
        assert_eq!(
            manager.reinsert_budget(CachePolicy::LowLatency),
            ReinsertBudget::Standard
        );
        assert_eq!(
            manager.reinsert_budget(CachePolicy::HighHitRate),
            ReinsertBudget::Standard
        );
        assert!(manager.begin_reclaim().unwrap().is_some());
    }

    #[test]
    fn rotation_rejects_a_victim_queue_state_mismatch() {
        let mut manager = RegionManager::from_metadata(sample()).unwrap();
        let next_seqno = manager.next_seqno();
        let active = manager.active_regions().to_vec();
        let sealed = manager.sealed_regions().clone();

        // Region 4 is Sealed, so it cannot be selected from the Free FIFO.
        manager.free_regions[0] = 4;
        manager.request_rotation_for_test(0).unwrap();
        assert_eq!(
            manager.rotate_shard(0),
            Err(RegionMutationError::Invariant(
                "rotation victim queue is inconsistent"
            ))
        );
        assert_eq!(manager.next_seqno(), next_seqno);
        assert_eq!(manager.active_regions(), active);
        assert_eq!(manager.sealed_regions(), &sealed);
    }

    #[test]
    fn incomplete_or_late_span_cannot_cross_a_region_generation() {
        let mut manager = RegionManager::from_metadata(sample()).unwrap();
        let reservation = manager.reserve_append(0, 64).unwrap();
        let (span, rotation) = manager
            .begin_seal_span(
                0,
                reservation.region_id,
                0,
                4096,
                1,
                reservation.seqno,
                80,
                false,
            )
            .unwrap();
        assert!(rotation.is_none());
        manager.request_rotation_for_test(0).unwrap();
        assert_eq!(
            manager.rotate_shard(0),
            Err(RegionMutationError::WouldBlock)
        );
        manager.complete_write_span(span).unwrap();

        let rotation = manager.rotate_shard(0).unwrap();
        let activated = manager.regions[rotation.activated_region_id as usize];
        assert_eq!(
            manager.complete_write_span(span),
            Err(RegionMutationError::StaleReceipt)
        );
        assert_eq!(
            manager.regions[rotation.activated_region_id as usize],
            activated
        );
    }
}
