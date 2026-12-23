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

//! Stable, bounded Region/FIFO metadata for a clean recovery image.
//!
//! The complete section is eagerly validated before any recovered Region
//! manager or index mapping becomes visible. Index slots remain independently
//! lazy-validated; this section contains only O(regions + index partitions) state.

use std::error;
use std::fmt;
use std::mem;
use std::ops::Range;

use crate::checksum::crc32c;
use crate::codec::get_u16;
use crate::codec::get_u32;
use crate::codec::get_u64;
use crate::codec::put_u16;
use crate::codec::put_u32;
use crate::codec::put_u64;
use crate::region::index::packed::MAX_INDEX_PARTITIONS;
use crate::region::index::packed::MAX_PACKED_REGION_COUNT;
use crate::region::index::packed::MAX_PACKED_REGION_SIZE;
use crate::region::index::storage::IndexStorageError;
use crate::region::index::storage::canonical_index_partition_ranges;
use crate::region::index::storage::page_format::INDEX_IMAGE_PAGE_SIZE;
use crate::region::index::storage::page_format::INDEX_IMAGE_SLOTS_PER_PAGE;
use crate::region::index::storage::validated_index_partition_ranges;
use crate::region::recovery::DataSuperblock;
use crate::region::recovery::PersistentId;
use crate::region::recovery::RECOVERY_PAGE_SIZE;
use crate::region::recovery::RecoveryImageHeader;

const REGION_METADATA_PAGE_SIZE: usize = RECOVERY_PAGE_SIZE;
const REGION_METADATA_PAGE_HEADER_SIZE: usize = 64;
const REGION_METADATA_ROOT_SIZE: usize = 256;
const REGION_METADATA_REGION_SIZE: usize = 21;
const REGION_METADATA_PARTITION_SIZE: usize = 16;
const REGION_METADATA_REGIONS_PER_PAGE: usize =
    (REGION_METADATA_PAGE_SIZE - REGION_METADATA_PAGE_HEADER_SIZE) / REGION_METADATA_REGION_SIZE;
const REGION_METADATA_PARTITIONS_PER_PAGE: usize =
    (REGION_METADATA_PAGE_SIZE - REGION_METADATA_PAGE_HEADER_SIZE) / REGION_METADATA_PARTITION_SIZE;

const PAGE_MAGIC: [u8; 8] = *b"CRRMD\0\0\0";
const FORMAT_VERSION: u16 = 2;
const MIN_ENCODED_RECORD_SIZE: u64 = 64;
const MAX_SHARDS: usize = 256;

const PAGE_VERSION_OFFSET: usize = 8;
const PAGE_HEADER_SIZE_OFFSET: usize = 10;
const PAGE_KIND_OFFSET: usize = 12;
const PAGE_RECORD_SIZE_OFFSET: usize = 14;
const PAGE_IMAGE_IDENTITY_OFFSET: usize = 16;
const PAGE_IMAGE_GENERATION_OFFSET: usize = 32;
const PAGE_INDEX_OFFSET: usize = 40;
const PAGE_FIRST_RECORD_OFFSET: usize = 44;
const PAGE_RECORD_COUNT_OFFSET: usize = 48;
const PAGE_FLAGS_OFFSET: usize = 52;
const PAGE_CRC_OFFSET: usize = 56;
const PAGE_RESERVED_OFFSET: usize = 60;

const ROOT_CACHE_UUID_OFFSET: usize = 0;
const ROOT_DATA_IDENTITY_OFFSET: usize = 16;
const ROOT_DATA_GENERATION_OFFSET: usize = 32;
const ROOT_IMAGE_IDENTITY_OFFSET: usize = 40;
const ROOT_IMAGE_GENERATION_OFFSET: usize = 56;
const ROOT_STORAGE_FINGERPRINT_OFFSET: usize = 64;
const ROOT_INDEX_SLOTS_OFFSET: usize = 72;
const ROOT_INDEX_PAGE_COUNT_OFFSET: usize = 80;
const ROOT_REGION_SIZE_OFFSET: usize = 88;
const ROOT_REGION_COUNT_OFFSET: usize = 96;
const ROOT_PARTITION_COUNT_OFFSET: usize = 100;
const ROOT_SHARD_COUNT_OFFSET: usize = 104;
const ROOT_RESERVED32_OFFSET: usize = 108;
const ROOT_RESERVED_EPOCH_OFFSET: usize = 112;
const ROOT_RESERVED_CLEAR_FLOOR_OFFSET: usize = 120;
const ROOT_MAX_SEQNO_OFFSET: usize = 128;
const ROOT_RESERVED_ACCOUNTING_START: usize = 136;
const ROOT_RESERVED_ACCOUNTING_END: usize = 184;
const ROOT_RESERVED_TAIL_START: usize = 184;
const ROOT_RESERVED_TAIL_END: usize = 224;
const ROOT_REGION_FIRST_PAGE_OFFSET: usize = 224;
const ROOT_REGION_PAGE_COUNT_OFFSET: usize = 228;
const ROOT_PARTITION_FIRST_PAGE_OFFSET: usize = 232;
const ROOT_PARTITION_PAGE_COUNT_OFFSET: usize = 236;
const ROOT_FREE_REGION_COUNT_OFFSET: usize = 240;
const ROOT_ACTIVE_REGION_COUNT_OFFSET: usize = 244;
const ROOT_SEALED_REGION_COUNT_OFFSET: usize = 248;
const ROOT_RECLAIMING_REGION_COUNT_OFFSET: usize = 252;

const REGION_CREATED_SEQNO_OFFSET: usize = 0;
const REGION_DURABLE_USED_OFFSET: usize = 8;
const REGION_RECORD_COUNT_OFFSET: usize = 12;
const REGION_QUEUE_ORDINAL_OFFSET: usize = 16;
const REGION_STATE_OFFSET: usize = 20;

const PARTITION_ID_OFFSET: usize = 0;
const PARTITION_PHYSICAL_VALUE_SLOTS_OFFSET: usize = 4;
const PARTITION_PHYSICAL_DELETED_SLOTS_OFFSET: usize = 8;
const PARTITION_RESERVED_OFFSET: usize = 12;

const _: () = assert!(REGION_METADATA_PAGE_SIZE == INDEX_IMAGE_PAGE_SIZE);
const _: () = assert!(REGION_METADATA_REGIONS_PER_PAGE == 192);
const _: () = assert!(REGION_METADATA_PARTITIONS_PER_PAGE == 252);

#[repr(u16)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PageKind {
    Root = 1,
    Region = 2,
    Partition = 3,
}

impl PageKind {
    fn decode(value: u16) -> Option<Self> {
        match value {
            1 => Some(Self::Root),
            2 => Some(Self::Region),
            3 => Some(Self::Partition),
            _ => None,
        }
    }
}

/// Persistent Region states encoded in a CLEAN or fuzzy checkpoint image.
///
/// A `CLEAN` image contains only `Free`, `Active`, and `Sealed` Regions. A
/// fuzzy periodic checkpoint may also record `Reclaiming` Regions, which crash
/// recovery always includes in the tainted set `T` and resets to `Free`.
#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegionState {
    Free = 0,
    Active = 1,
    Sealed = 2,
    Reclaiming = 3,
}

impl RegionState {
    fn decode(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::Free),
            1 => Some(Self::Active),
            2 => Some(Self::Sealed),
            3 => Some(Self::Reclaiming),
            _ => None,
        }
    }
}

/// Exact global authority frozen together with the index and Region table.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RegionMetadataRoot {
    pub cache_uuid: PersistentId,
    pub data_identity: PersistentId,
    pub data_superblock_generation: u64,
    pub image_identity: PersistentId,
    pub image_generation: u64,
    pub storage_fingerprint: u64,
    pub index_slots: u64,
    pub index_page_count: u64,
    pub region_size: u64,
    pub region_count: u32,
    pub partition_count: u32,
    pub shard_count: u32,
    pub max_seqno: u64,
    pub free_region_count: u32,
    pub active_region_count: u32,
    pub sealed_region_count: u32,
    pub reclaiming_region_count: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RegionMetadataRecord {
    pub state: RegionState,
    /// Free queue position, Active shard id, or Sealed FIFO position.
    pub queue_ordinal: u32,
    pub created_seqno: u64,
    pub durable_used_offset: u64,
    pub physical_record_count: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PartitionMetadataRecord {
    pub partition_id: u32,
    pub first_index_page: u64,
    pub index_page_count: u64,
    pub first_slot: u64,
    pub slot_count: u64,
    pub physical_value_slots: u64,
    pub physical_deleted_slots: u64,
}

#[derive(Clone, Copy)]
struct EncodedPartitionCounters {
    partition_id: u32,
    physical_value_slots: u32,
    physical_deleted_slots: u32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RegionMetadata {
    pub root: RegionMetadataRoot,
    pub regions: Box<[RegionMetadataRecord]>,
    pub partitions: Box<[PartitionMetadataRecord]>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegionMetadataError {
    InvalidLength,
    InvalidMagic,
    UnsupportedVersion(u16),
    ChecksumMismatch,
    InvalidField(&'static str),
    ArithmeticOverflow,
    Allocation,
}

impl fmt::Display for RegionMetadataError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLength => formatter.write_str("invalid Region metadata length"),
            Self::InvalidMagic => formatter.write_str("invalid Region metadata magic"),
            Self::UnsupportedVersion(version) => {
                write!(formatter, "unsupported Region metadata version {version}")
            }
            Self::ChecksumMismatch => formatter.write_str("Region metadata checksum mismatch"),
            Self::InvalidField(field) => {
                write!(formatter, "invalid Region metadata field: {field}")
            }
            Self::ArithmeticOverflow => formatter.write_str("Region metadata size overflow"),
            Self::Allocation => formatter.write_str("Region metadata allocation failed"),
        }
    }
}

impl error::Error for RegionMetadataError {}

impl RegionMetadata {
    pub fn encoded_len(&self) -> Result<u64, RegionMetadataError> {
        Ok(MetadataLayout::new(self.root.region_count, self.root.partition_count)?.encoded_len)
    }

    /// Proves that this section belongs to the exact data and image authority
    /// selected by CLEAN. Content validation is performed separately by
    /// [`Self::validate`].
    pub fn matches_image(&self, data: DataSuperblock, image: RecoveryImageHeader) -> bool {
        let Ok(encoded_len) = self.encoded_len() else {
            return false;
        };
        self.root.cache_uuid == data.cache_uuid
            && self.root.data_identity == data.data_identity
            && self.root.data_superblock_generation == data.generation
            && self.root.region_size == data.geometry.region_size
            && self.root.region_count == data.geometry.region_count
            && self.root.storage_fingerprint == data.storage_fingerprint
            && self.root.cache_uuid == image.cache_uuid
            && self.root.data_identity == image.data_identity
            && self.root.data_superblock_generation == image.data_superblock_generation
            && self.root.image_identity == image.image_identity
            && self.root.image_generation == image.image_generation
            && self.root.storage_fingerprint == image.storage_fingerprint
            && self.root.index_slots == image.index_slots
            && encoded_len == image.region_table_len
    }

    pub fn encode(&self) -> Result<Vec<u8>, RegionMetadataError> {
        self.validate()?;
        let layout = MetadataLayout::new(self.root.region_count, self.root.partition_count)?;
        let encoded_len = usize::try_from(layout.encoded_len)
            .map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        let mut output = Vec::new();
        output
            .try_reserve_exact(encoded_len)
            .map_err(|_| RegionMetadataError::Allocation)?;
        output.resize(encoded_len, 0);

        {
            let page = page_mut(&mut output, 0)?;
            encode_page_envelope(
                page,
                PageEnvelope {
                    kind: PageKind::Root,
                    record_size: REGION_METADATA_ROOT_SIZE as u16,
                    image_identity: self.root.image_identity,
                    image_generation: self.root.image_generation,
                    page_index: 0,
                    first_record: 0,
                    record_count: 1,
                },
            );
            encode_root(
                &self.root,
                layout,
                page_payload_mut(page, 0, REGION_METADATA_ROOT_SIZE),
            );
            finish_page(page);
        }

        encode_record_pages(
            &mut output,
            RecordSectionSpec {
                first_page: layout.region_first_page,
                kind: PageKind::Region,
                record_size: REGION_METADATA_REGION_SIZE,
                records_per_page: REGION_METADATA_REGIONS_PER_PAGE,
                image_identity: self.root.image_identity,
                image_generation: self.root.image_generation,
            },
            &self.regions,
            encode_region,
        )?;
        encode_record_pages(
            &mut output,
            RecordSectionSpec {
                first_page: layout.partition_first_page,
                kind: PageKind::Partition,
                record_size: REGION_METADATA_PARTITION_SIZE,
                records_per_page: REGION_METADATA_PARTITIONS_PER_PAGE,
                image_identity: self.root.image_identity,
                image_generation: self.root.image_generation,
            },
            &self.partitions,
            encode_partition,
        )?;
        Ok(output)
    }

    #[cfg(test)]
    pub fn decode(input: &[u8]) -> Result<Self, RegionMetadataError> {
        let metadata = Self::decode_pages(input)?;
        metadata.validate()?;
        Ok(metadata)
    }

    /// Decodes an owned image and releases its encoded pages before allocating
    /// the queue-validation workspaces used by [`Self::validate`].
    pub fn decode_owned(input: Vec<u8>) -> Result<Self, RegionMetadataError> {
        let metadata = Self::decode_pages(&input)?;
        drop(input);
        metadata.validate()?;
        Ok(metadata)
    }

    fn decode_pages(input: &[u8]) -> Result<Self, RegionMetadataError> {
        if input.len() < REGION_METADATA_PAGE_SIZE
            || !input.len().is_multiple_of(REGION_METADATA_PAGE_SIZE)
        {
            return Err(RegionMetadataError::InvalidLength);
        }
        let first = page(input, 0)?;
        let first_envelope = decode_page_envelope(first)?;
        validate_envelope_shape(
            first_envelope,
            PageKind::Root,
            REGION_METADATA_ROOT_SIZE,
            0,
            0,
            1,
        )?;
        require_zero_padding(first, REGION_METADATA_ROOT_SIZE)?;
        let root = decode_root(page_payload(first, 0, REGION_METADATA_ROOT_SIZE))?;
        if root.image_identity != first_envelope.image_identity
            || root.image_generation != first_envelope.image_generation
        {
            return Err(RegionMetadataError::InvalidField("root_image_binding"));
        }
        let layout = MetadataLayout::new(root.region_count, root.partition_count)?;
        if input.len() as u64 != layout.encoded_len {
            return Err(RegionMetadataError::InvalidLength);
        }
        validate_encoded_root_directory(page_payload(first, 0, REGION_METADATA_ROOT_SIZE), layout)?;
        validate_root_directory(root)?;

        let regions = decode_record_pages(
            input,
            RecordSectionSpec {
                first_page: layout.region_first_page,
                kind: PageKind::Region,
                record_size: REGION_METADATA_REGION_SIZE,
                records_per_page: REGION_METADATA_REGIONS_PER_PAGE,
                image_identity: root.image_identity,
                image_generation: root.image_generation,
            },
            root.region_count as usize,
            decode_region,
        )?;
        let counters = decode_record_pages(
            input,
            RecordSectionSpec {
                first_page: layout.partition_first_page,
                kind: PageKind::Partition,
                record_size: REGION_METADATA_PARTITION_SIZE,
                records_per_page: REGION_METADATA_PARTITIONS_PER_PAGE,
                image_identity: root.image_identity,
                image_generation: root.image_generation,
            },
            root.partition_count as usize,
            decode_partition,
        )?;
        let index_slots = usize::try_from(root.index_slots)
            .map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        let canonical =
            canonical_index_partition_ranges(index_slots).map_err(index_layout_metadata_error)?;
        if counters.len() != canonical.len() {
            return Err(RegionMetadataError::InvalidField(
                "canonical_partition_directory",
            ));
        }
        let mut partitions = Vec::new();
        partitions
            .try_reserve_exact(counters.len())
            .map_err(|_| RegionMetadataError::Allocation)?;
        for (counter, range) in counters.into_iter().zip(canonical) {
            if counter.partition_id as usize != range.partition_id {
                return Err(RegionMetadataError::InvalidField(
                    "canonical_partition_directory",
                ));
            }
            partitions.push(PartitionMetadataRecord {
                partition_id: counter.partition_id,
                first_index_page: range.first_page as u64,
                index_page_count: range.page_count as u64,
                first_slot: range.first_slot as u64,
                slot_count: range.slot_count as u64,
                physical_value_slots: u64::from(counter.physical_value_slots),
                physical_deleted_slots: u64::from(counter.physical_deleted_slots),
            });
        }
        Ok(Self {
            root,
            regions: regions.into_boxed_slice(),
            partitions: partitions.into_boxed_slice(),
        })
    }

    pub fn validate(&self) -> Result<(), RegionMetadataError> {
        MetadataLayout::new(self.root.region_count, self.root.partition_count)?;
        validate_root_directory(self.root)?;
        if self.regions.len() != self.root.region_count as usize {
            return Err(RegionMetadataError::InvalidField("region_count"));
        }
        if self.partitions.len() != self.root.partition_count as usize {
            return Err(RegionMetadataError::InvalidField("partition_count"));
        }
        validate_regions(self.root, &self.regions)?;
        validate_partitions(self.root, &self.partitions)?;
        Ok(())
    }

    /// Rebinds validated recovered Active Regions to a new process-local append
    /// topology.
    ///
    /// Shrinking seals excess Active Regions at the back of the sealed FIFO.
    /// Growing activates Regions from the back of the free FIFO so its existing
    /// rotation order remains stable. No index or Region data needs rewriting.
    pub fn rebind_append_shards(&mut self, shard_count: u32) -> Result<(), RegionMetadataError> {
        if self.root.reclaiming_region_count != 0 {
            return Err(RegionMetadataError::InvalidField("reclaiming_regions"));
        }
        let old_shard_count = self.root.shard_count;
        if shard_count == old_shard_count {
            return Ok(());
        }
        if shard_count == 0
            || shard_count as usize > MAX_SHARDS
            || shard_count >= self.root.region_count
        {
            return Err(RegionMetadataError::InvalidField("append_shards"));
        }

        if shard_count < old_shard_count {
            let removed = old_shard_count - shard_count;
            let first_new_sealed = self.root.sealed_region_count;
            let sealed_region_count = first_new_sealed
                .checked_add(removed)
                .ok_or(RegionMetadataError::ArithmeticOverflow)?;
            for region in &mut self.regions {
                if region.state == RegionState::Active && region.queue_ordinal >= shard_count {
                    let removed_ordinal = region.queue_ordinal - shard_count;
                    region.state = RegionState::Sealed;
                    region.queue_ordinal = first_new_sealed
                        .checked_add(removed_ordinal)
                        .ok_or(RegionMetadataError::ArithmeticOverflow)?;
                }
            }
            self.root.shard_count = shard_count;
            self.root.active_region_count = shard_count;
            self.root.sealed_region_count = sealed_region_count;
        } else {
            let added = shard_count - old_shard_count;
            let free_region_count = self.root.free_region_count.checked_sub(added).ok_or(
                RegionMetadataError::InvalidField("append_shards_free_capacity"),
            )?;
            let max_seqno = self
                .root
                .max_seqno
                .checked_add(u64::from(added))
                .filter(|seqno| *seqno != u64::MAX)
                .ok_or(RegionMetadataError::ArithmeticOverflow)?;
            let first_seqno = self
                .root
                .max_seqno
                .checked_add(1)
                .ok_or(RegionMetadataError::ArithmeticOverflow)?;
            for region in &mut self.regions {
                if region.state == RegionState::Free && region.queue_ordinal >= free_region_count {
                    let added_ordinal = region.queue_ordinal - free_region_count;
                    region.state = RegionState::Active;
                    region.queue_ordinal = old_shard_count
                        .checked_add(added_ordinal)
                        .ok_or(RegionMetadataError::ArithmeticOverflow)?;
                    region.created_seqno = first_seqno
                        .checked_add(u64::from(added_ordinal))
                        .ok_or(RegionMetadataError::ArithmeticOverflow)?;
                }
            }
            self.root.shard_count = shard_count;
            self.root.active_region_count = shard_count;
            self.root.free_region_count = free_region_count;
            self.root.max_seqno = max_seqno;
        }
        self.validate()
    }

    /// Applies the crash-recovery taint set `T` in O(region_count):
    ///
    /// - Every Region marked `Active`, `Reclaiming`, or set in `tainted` is reset to `Free`
    ///   (`created_seqno = 0`, `durable_used_offset = 0`, `physical_record_count = 0`).
    /// - Every untouched `Sealed` and `Free` Region is preserved in its exact original FIFO order.
    /// - Fresh `Free` Regions are activated for `append_shards` with strictly monotonic
    ///   `created_seqno` values above `max(self.root.max_seqno, min_seqno_floor)`.
    ///
    /// Returns the newly activated Region ids and the full sorted taint set `T`
    /// for double-crash journal carryover.
    pub fn apply_crash_taint(
        &mut self,
        journal_tainted: &[u32],
        min_seqno_floor: u64,
        append_shards: u32,
    ) -> Result<(Vec<u32>, Vec<u32>), RegionMetadataError> {
        self.validate()?;
        if append_shards == 0
            || append_shards as usize > MAX_SHARDS
            || append_shards >= self.root.region_count
        {
            return Err(RegionMetadataError::InvalidField("append_shards"));
        }

        let region_count = self.regions.len();
        let mut tainted = vec![false; region_count];
        for (region_id, region) in self.regions.iter().enumerate() {
            if matches!(region.state, RegionState::Active | RegionState::Reclaiming) {
                tainted[region_id] = true;
            }
        }
        for &region_id in journal_tainted {
            let index = usize::try_from(region_id)
                .map_err(|_| RegionMetadataError::InvalidField("tainted_region_id"))?;
            let slot = tainted
                .get_mut(index)
                .ok_or(RegionMetadataError::InvalidField("tainted_region_id"))?;
            *slot = true;
        }

        // Preserve existing FIFO order for untouched Free and Sealed Regions.
        let mut untouched_free: Vec<(u32, u32)> = Vec::new();
        let mut untouched_sealed: Vec<(u32, u32)> = Vec::new();
        let mut full_taint_set: Vec<u32> = Vec::new();
        for (region_id, region) in self.regions.iter().enumerate() {
            let region_id_u32 =
                u32::try_from(region_id).map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
            if tainted[region_id] {
                full_taint_set.push(region_id_u32);
                continue;
            }
            match region.state {
                RegionState::Free => untouched_free.push((region.queue_ordinal, region_id_u32)),
                RegionState::Sealed => untouched_sealed.push((region.queue_ordinal, region_id_u32)),
                RegionState::Active | RegionState::Reclaiming => unreachable!("always tainted"),
            }
        }
        untouched_free.sort_unstable_by_key(|&(ordinal, _)| ordinal);
        untouched_sealed.sort_unstable_by_key(|&(ordinal, _)| ordinal);

        let mut free_pool: Vec<u32> = Vec::new();
        free_pool
            .try_reserve_exact(untouched_free.len() + full_taint_set.len())
            .map_err(|_| RegionMetadataError::Allocation)?;
        free_pool.extend(untouched_free.into_iter().map(|(_, id)| id));
        free_pool.extend(full_taint_set.iter().copied());

        let shards_usize = append_shards as usize;
        if free_pool.len() < shards_usize {
            return Err(RegionMetadataError::InvalidField(
                "append_shards_free_capacity",
            ));
        }

        let base_max_seqno = self.root.max_seqno.max(min_seqno_floor);
        let new_max_seqno = base_max_seqno
            .checked_add(u64::from(append_shards))
            .filter(|&seqno| seqno != u64::MAX)
            .ok_or(RegionMetadataError::ArithmeticOverflow)?;

        // Reset every tainted Region to Free before assigning new queues.
        for &region_id in &full_taint_set {
            self.regions[region_id as usize] = RegionMetadataRecord {
                state: RegionState::Free,
                queue_ordinal: 0,
                created_seqno: 0,
                durable_used_offset: 0,
                physical_record_count: 0,
            };
        }

        // Activate fresh Free Regions for the requested append shard topology.
        let mut activated = Vec::new();
        activated
            .try_reserve_exact(shards_usize)
            .map_err(|_| RegionMetadataError::Allocation)?;
        for (shard_idx, &region_id) in free_pool[..shards_usize].iter().enumerate() {
            let created_seqno = base_max_seqno
                .checked_add(shard_idx as u64 + 1)
                .ok_or(RegionMetadataError::ArithmeticOverflow)?;
            self.regions[region_id as usize] = RegionMetadataRecord {
                state: RegionState::Active,
                queue_ordinal: u32::try_from(shard_idx)
                    .map_err(|_| RegionMetadataError::ArithmeticOverflow)?,
                created_seqno,
                durable_used_offset: 0,
                physical_record_count: 0,
            };
            activated.push(region_id);
        }

        let remaining_free = &free_pool[shards_usize..];
        for (ordinal, &region_id) in remaining_free.iter().enumerate() {
            let record = &mut self.regions[region_id as usize];
            record.state = RegionState::Free;
            record.queue_ordinal =
                u32::try_from(ordinal).map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
            record.created_seqno = 0;
            record.durable_used_offset = 0;
            record.physical_record_count = 0;
        }

        for (ordinal, &(_, region_id)) in untouched_sealed.iter().enumerate() {
            self.regions[region_id as usize].queue_ordinal =
                u32::try_from(ordinal).map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        }

        self.root.shard_count = append_shards;
        self.root.active_region_count = append_shards;
        self.root.free_region_count = u32::try_from(remaining_free.len())
            .map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        self.root.sealed_region_count = u32::try_from(untouched_sealed.len())
            .map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        self.root.reclaiming_region_count = 0;
        self.root.max_seqno = new_max_seqno;
        self.validate()?;
        Ok((activated, full_taint_set))
    }
}

#[derive(Clone, Copy)]
struct MetadataLayout {
    region_first_page: u32,
    region_page_count: u32,
    partition_first_page: u32,
    partition_page_count: u32,
    encoded_len: u64,
}

impl MetadataLayout {
    fn new(region_count: u32, partition_count: u32) -> Result<Self, RegionMetadataError> {
        if region_count == 0 || partition_count == 0 {
            return Err(RegionMetadataError::InvalidField("record_count"));
        }
        let region_page_count = pages_for_records(
            u64::from(region_count),
            REGION_METADATA_REGIONS_PER_PAGE as u64,
        )?;
        let partition_page_count = pages_for_records(
            u64::from(partition_count),
            REGION_METADATA_PARTITIONS_PER_PAGE as u64,
        )?;
        let region_first_page = 1_u32;
        let partition_first_page = region_first_page
            .checked_add(region_page_count)
            .ok_or(RegionMetadataError::ArithmeticOverflow)?;
        let page_count = partition_first_page
            .checked_add(partition_page_count)
            .ok_or(RegionMetadataError::ArithmeticOverflow)?;
        let encoded_len = u64::from(page_count)
            .checked_mul(REGION_METADATA_PAGE_SIZE as u64)
            .ok_or(RegionMetadataError::ArithmeticOverflow)?;
        Ok(Self {
            region_first_page,
            region_page_count,
            partition_first_page,
            partition_page_count,
            encoded_len,
        })
    }
}

pub fn region_metadata_encoded_len(region_count: u32, partition_count: u32) -> Option<u64> {
    MetadataLayout::new(region_count, partition_count)
        .ok()
        .map(|layout| layout.encoded_len)
}

fn pages_for_records(records: u64, per_page: u64) -> Result<u32, RegionMetadataError> {
    let pages = records
        .checked_add(per_page - 1)
        .ok_or(RegionMetadataError::ArithmeticOverflow)?
        / per_page;
    u32::try_from(pages).map_err(|_| RegionMetadataError::ArithmeticOverflow)
}

fn validate_root_directory(root: RegionMetadataRoot) -> Result<(), RegionMetadataError> {
    if root.index_slots < 8 {
        return Err(RegionMetadataError::InvalidField("root"));
    }
    let index_slots =
        usize::try_from(root.index_slots).map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
    validated_index_partition_ranges(index_slots).map_err(index_layout_metadata_error)?;
    let expected_index_pages = root.index_slots.div_ceil(INDEX_IMAGE_SLOTS_PER_PAGE as u64);
    if root.data_superblock_generation == 0
        || root.image_generation == 0
        || root.index_page_count != expected_index_pages
        || root.region_size < RECOVERY_PAGE_SIZE as u64
        || root.region_size > MAX_PACKED_REGION_SIZE
        || !root.region_size.is_multiple_of(RECOVERY_PAGE_SIZE as u64)
        || root.region_count == 0
        || root.region_count > MAX_PACKED_REGION_COUNT
        || root.partition_count == 0
        || root.partition_count as usize > MAX_INDEX_PARTITIONS
        || !root.partition_count.is_power_of_two()
        || u64::from(root.partition_count) > root.index_page_count
        || root.shard_count == 0
        || root.shard_count as usize > MAX_SHARDS
        || root.shard_count >= root.region_count
        || root.max_seqno == u64::MAX
        || root.active_region_count != root.shard_count
        || root
            .free_region_count
            .checked_add(root.active_region_count)
            .and_then(|count| count.checked_add(root.sealed_region_count))
            .and_then(|count| count.checked_add(root.reclaiming_region_count))
            != Some(root.region_count)
    {
        return Err(RegionMetadataError::InvalidField("root"));
    }
    Ok(())
}

fn validate_encoded_root_directory(
    input: &[u8],
    layout: MetadataLayout,
) -> Result<(), RegionMetadataError> {
    if get_u32(input, ROOT_REGION_FIRST_PAGE_OFFSET).ok_or(RegionMetadataError::InvalidLength)?
        != layout.region_first_page
        || get_u32(input, ROOT_REGION_PAGE_COUNT_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?
            != layout.region_page_count
        || get_u32(input, ROOT_PARTITION_FIRST_PAGE_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?
            != layout.partition_first_page
        || get_u32(input, ROOT_PARTITION_PAGE_COUNT_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?
            != layout.partition_page_count
    {
        return Err(RegionMetadataError::InvalidField("section_directory"));
    }
    Ok(())
}

fn validate_regions(
    root: RegionMetadataRoot,
    regions: &[RegionMetadataRecord],
) -> Result<(), RegionMetadataError> {
    let mut free_seen = zeroed_bytes(root.free_region_count as usize)?;
    let mut active_seen = zeroed_bytes(root.active_region_count as usize)?;
    let mut sealed_seen = zeroed_bytes(root.sealed_region_count as usize)?;
    let mut reclaiming_seen = zeroed_bytes(root.reclaiming_region_count as usize)?;
    for region in regions.iter().copied() {
        if region.durable_used_offset > root.region_size || region.durable_used_offset % 32 != 0 {
            return Err(RegionMetadataError::InvalidField("region_geometry"));
        }
        let (seen, state_count) = match region.state {
            RegionState::Free => (&mut free_seen, root.free_region_count),
            RegionState::Active => (&mut active_seen, root.active_region_count),
            RegionState::Sealed => (&mut sealed_seen, root.sealed_region_count),
            RegionState::Reclaiming => (&mut reclaiming_seen, root.reclaiming_region_count),
        };
        if region.queue_ordinal >= state_count
            || mem::replace(&mut seen[region.queue_ordinal as usize], 1) != 0
        {
            return Err(RegionMetadataError::InvalidField("region_queue_ordinal"));
        }
        if region.state == RegionState::Free {
            if region.created_seqno != 0
                || region.durable_used_offset != 0
                || region.physical_record_count != 0
            {
                return Err(RegionMetadataError::InvalidField("free_region"));
            }
            continue;
        }

        let used_bytes = region.durable_used_offset;
        let empty = used_bytes == 0;
        if region.created_seqno == 0
            || region.created_seqno > root.max_seqno
            || empty != (region.physical_record_count == 0)
            || !minimum_bytes_fit(region.physical_record_count, used_bytes)?
        {
            return Err(RegionMetadataError::InvalidField("allocated_region"));
        }
    }
    if free_seen
        .iter()
        .chain(&active_seen)
        .chain(&sealed_seen)
        .chain(&reclaiming_seen)
        .any(|seen| *seen == 0)
    {
        return Err(RegionMetadataError::InvalidField(
            "region_queue_permutation",
        ));
    }
    Ok(())
}

fn validate_partitions(
    root: RegionMetadataRoot,
    partitions: &[PartitionMetadataRecord],
) -> Result<(), RegionMetadataError> {
    let index_slots =
        usize::try_from(root.index_slots).map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
    let canonical =
        canonical_index_partition_ranges(index_slots).map_err(index_layout_metadata_error)?;
    if canonical.len() != partitions.len() {
        return Err(RegionMetadataError::InvalidField(
            "canonical_partition_directory",
        ));
    }

    for (partition, expected) in partitions.iter().copied().zip(canonical.iter().copied()) {
        let expected_first_page = u64::try_from(expected.first_page)
            .map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        let expected_page_count = u64::try_from(expected.page_count)
            .map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        let expected_first_slot = u64::try_from(expected.first_slot)
            .map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        let expected_slot_count = u64::try_from(expected.slot_count)
            .map_err(|_| RegionMetadataError::ArithmeticOverflow)?;
        if partition.partition_id as usize != expected.partition_id
            || partition.first_index_page != expected_first_page
            || partition.index_page_count != expected_page_count
            || partition.first_slot != expected_first_slot
            || partition.slot_count != expected_slot_count
        {
            return Err(RegionMetadataError::InvalidField(
                "canonical_partition_directory",
            ));
        }
        if partition.physical_deleted_slots != 0 {
            return Err(RegionMetadataError::InvalidField("partition_deleted_slots"));
        }
        if partition.physical_value_slots > partition.slot_count {
            return Err(RegionMetadataError::InvalidField("partition"));
        }
    }
    Ok(())
}

fn index_layout_metadata_error(error: IndexStorageError) -> RegionMetadataError {
    match error {
        IndexStorageError::SizeOverflow => RegionMetadataError::ArithmeticOverflow,
        // Canonical layout construction only allocates its O(partitions)
        // directory; no index pages or slot storage are materialized here.
        IndexStorageError::Io(_) => RegionMetadataError::Allocation,
        _ => RegionMetadataError::InvalidField("canonical_partition_directory"),
    }
}

fn minimum_bytes_fit(count: u64, bytes: u64) -> Result<bool, RegionMetadataError> {
    Ok(count
        .checked_mul(MIN_ENCODED_RECORD_SIZE)
        .ok_or(RegionMetadataError::ArithmeticOverflow)?
        <= bytes)
}

fn zeroed_bytes(len: usize) -> Result<Vec<u8>, RegionMetadataError> {
    let mut output = Vec::new();
    output
        .try_reserve_exact(len)
        .map_err(|_| RegionMetadataError::Allocation)?;
    output.resize(len, 0);
    Ok(output)
}

#[derive(Clone, Copy)]
struct PageEnvelope {
    kind: PageKind,
    record_size: u16,
    image_identity: PersistentId,
    image_generation: u64,
    page_index: u32,
    first_record: u32,
    record_count: u32,
}

fn encode_page_envelope(page: &mut [u8], envelope: PageEnvelope) {
    page[..8].copy_from_slice(&PAGE_MAGIC);
    put_u16(page, PAGE_VERSION_OFFSET, FORMAT_VERSION);
    put_u16(
        page,
        PAGE_HEADER_SIZE_OFFSET,
        REGION_METADATA_PAGE_HEADER_SIZE as u16,
    );
    put_u16(page, PAGE_KIND_OFFSET, envelope.kind as u16);
    put_u16(page, PAGE_RECORD_SIZE_OFFSET, envelope.record_size);
    page[PAGE_IMAGE_IDENTITY_OFFSET..PAGE_IMAGE_IDENTITY_OFFSET + 16]
        .copy_from_slice(&envelope.image_identity.to_bytes());
    put_u64(
        page,
        PAGE_IMAGE_GENERATION_OFFSET,
        envelope.image_generation,
    );
    put_u32(page, PAGE_INDEX_OFFSET, envelope.page_index);
    put_u32(page, PAGE_FIRST_RECORD_OFFSET, envelope.first_record);
    put_u32(page, PAGE_RECORD_COUNT_OFFSET, envelope.record_count);
    put_u32(page, PAGE_FLAGS_OFFSET, 0);
    put_u32(page, PAGE_CRC_OFFSET, 0);
    put_u32(page, PAGE_RESERVED_OFFSET, 0);
}

fn decode_page_envelope(page: &[u8]) -> Result<PageEnvelope, RegionMetadataError> {
    if page.len() != REGION_METADATA_PAGE_SIZE {
        return Err(RegionMetadataError::InvalidLength);
    }
    if page[..8] != PAGE_MAGIC {
        return Err(RegionMetadataError::InvalidMagic);
    }
    if page_crc(page) != get_u32(page, PAGE_CRC_OFFSET).ok_or(RegionMetadataError::InvalidLength)? {
        return Err(RegionMetadataError::ChecksumMismatch);
    }
    let version = get_u16(page, PAGE_VERSION_OFFSET).ok_or(RegionMetadataError::InvalidLength)?;
    if version != FORMAT_VERSION {
        return Err(RegionMetadataError::UnsupportedVersion(version));
    }
    if get_u16(page, PAGE_HEADER_SIZE_OFFSET).ok_or(RegionMetadataError::InvalidLength)?
        != REGION_METADATA_PAGE_HEADER_SIZE as u16
        || get_u32(page, PAGE_FLAGS_OFFSET).ok_or(RegionMetadataError::InvalidLength)? != 0
        || get_u32(page, PAGE_RESERVED_OFFSET).ok_or(RegionMetadataError::InvalidLength)? != 0
    {
        return Err(RegionMetadataError::InvalidField("page_header"));
    }
    let identity: [u8; 16] = page
        .get(PAGE_IMAGE_IDENTITY_OFFSET..PAGE_IMAGE_IDENTITY_OFFSET + 16)
        .ok_or(RegionMetadataError::InvalidLength)?
        .try_into()
        .map_err(|_| RegionMetadataError::InvalidLength)?;
    Ok(PageEnvelope {
        kind: PageKind::decode(
            get_u16(page, PAGE_KIND_OFFSET).ok_or(RegionMetadataError::InvalidLength)?,
        )
        .ok_or(RegionMetadataError::InvalidField("page_kind"))?,
        record_size: get_u16(page, PAGE_RECORD_SIZE_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        image_identity: PersistentId::from_bytes(identity)
            .ok_or(RegionMetadataError::InvalidField("page_image_identity"))?,
        image_generation: get_u64(page, PAGE_IMAGE_GENERATION_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        page_index: get_u32(page, PAGE_INDEX_OFFSET).ok_or(RegionMetadataError::InvalidLength)?,
        first_record: get_u32(page, PAGE_FIRST_RECORD_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        record_count: get_u32(page, PAGE_RECORD_COUNT_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
    })
}

fn validate_envelope_shape(
    envelope: PageEnvelope,
    kind: PageKind,
    record_size: usize,
    page_index: u32,
    first_record: u32,
    record_count: u32,
) -> Result<(), RegionMetadataError> {
    if envelope.kind != kind
        || usize::from(envelope.record_size) != record_size
        || envelope.image_generation == 0
        || envelope.page_index != page_index
        || envelope.first_record != first_record
        || envelope.record_count != record_count
    {
        return Err(RegionMetadataError::InvalidField("page_directory"));
    }
    Ok(())
}

fn finish_page(page: &mut [u8]) {
    let checksum = page_crc(page);
    put_u32(page, PAGE_CRC_OFFSET, checksum);
}

fn page_crc(page: &[u8]) -> u32 {
    crc32c(&[
        &page[..PAGE_CRC_OFFSET],
        &[0; 4],
        &page[PAGE_CRC_OFFSET + 4..],
    ])
}

struct RecordSectionSpec {
    first_page: u32,
    kind: PageKind,
    record_size: usize,
    records_per_page: usize,
    image_identity: PersistentId,
    image_generation: u64,
}

fn encode_record_pages<T>(
    output: &mut [u8],
    section: RecordSectionSpec,
    records: &[T],
    encode_record: fn(&T, &mut [u8]),
) -> Result<(), RegionMetadataError> {
    for (page_in_section, records) in records.chunks(section.records_per_page).enumerate() {
        let first_record = page_in_section
            .checked_mul(section.records_per_page)
            .ok_or(RegionMetadataError::ArithmeticOverflow)?;
        let page_index = usize::try_from(section.first_page)
            .map_err(|_| RegionMetadataError::ArithmeticOverflow)?
            .checked_add(page_in_section)
            .ok_or(RegionMetadataError::ArithmeticOverflow)?;
        let page = page_mut(output, page_index)?;
        encode_page_envelope(
            page,
            PageEnvelope {
                kind: section.kind,
                record_size: u16::try_from(section.record_size)
                    .map_err(|_| RegionMetadataError::ArithmeticOverflow)?,
                image_identity: section.image_identity,
                image_generation: section.image_generation,
                page_index: u32::try_from(page_index)
                    .map_err(|_| RegionMetadataError::ArithmeticOverflow)?,
                first_record: u32::try_from(first_record)
                    .map_err(|_| RegionMetadataError::ArithmeticOverflow)?,
                record_count: u32::try_from(records.len())
                    .map_err(|_| RegionMetadataError::ArithmeticOverflow)?,
            },
        );
        for (index, record) in records.iter().enumerate() {
            encode_record(record, page_payload_mut(page, index, section.record_size));
        }
        finish_page(page);
    }
    Ok(())
}

fn decode_record_pages<T>(
    input: &[u8],
    section: RecordSectionSpec,
    record_count: usize,
    decode_record: fn(&[u8]) -> Result<T, RegionMetadataError>,
) -> Result<Vec<T>, RegionMetadataError> {
    let mut output = Vec::new();
    output
        .try_reserve_exact(record_count)
        .map_err(|_| RegionMetadataError::Allocation)?;
    let page_count = record_count.div_ceil(section.records_per_page);
    for page_in_section in 0..page_count {
        let first_record = page_in_section
            .checked_mul(section.records_per_page)
            .ok_or(RegionMetadataError::ArithmeticOverflow)?;
        let records_here = (record_count - first_record).min(section.records_per_page);
        let page_index = section.first_page as usize + page_in_section;
        let source = page(input, page_index)?;
        let envelope = decode_page_envelope(source)?;
        validate_envelope_shape(
            envelope,
            section.kind,
            section.record_size,
            u32::try_from(page_index).map_err(|_| RegionMetadataError::ArithmeticOverflow)?,
            u32::try_from(first_record).map_err(|_| RegionMetadataError::ArithmeticOverflow)?,
            u32::try_from(records_here).map_err(|_| RegionMetadataError::ArithmeticOverflow)?,
        )?;
        if envelope.image_identity != section.image_identity
            || envelope.image_generation != section.image_generation
        {
            return Err(RegionMetadataError::InvalidField("page_image_binding"));
        }
        require_zero_padding(source, records_here * section.record_size)?;
        for record in 0..records_here {
            output.push(decode_record(page_payload(
                source,
                record,
                section.record_size,
            ))?);
        }
    }
    Ok(output)
}

fn require_zero_padding(page: &[u8], payload_len: usize) -> Result<(), RegionMetadataError> {
    let end = REGION_METADATA_PAGE_HEADER_SIZE
        .checked_add(payload_len)
        .ok_or(RegionMetadataError::ArithmeticOverflow)?;
    if end > page.len() || page[end..].iter().any(|byte| *byte != 0) {
        return Err(RegionMetadataError::InvalidField("page_padding"));
    }
    Ok(())
}

fn encode_root(root: &RegionMetadataRoot, layout: MetadataLayout, output: &mut [u8]) {
    put_id(output, ROOT_CACHE_UUID_OFFSET, root.cache_uuid);
    put_id(output, ROOT_DATA_IDENTITY_OFFSET, root.data_identity);
    put_u64(
        output,
        ROOT_DATA_GENERATION_OFFSET,
        root.data_superblock_generation,
    );
    put_id(output, ROOT_IMAGE_IDENTITY_OFFSET, root.image_identity);
    put_u64(output, ROOT_IMAGE_GENERATION_OFFSET, root.image_generation);
    put_u64(
        output,
        ROOT_STORAGE_FINGERPRINT_OFFSET,
        root.storage_fingerprint,
    );
    put_u64(output, ROOT_INDEX_SLOTS_OFFSET, root.index_slots);
    put_u64(output, ROOT_INDEX_PAGE_COUNT_OFFSET, root.index_page_count);
    put_u64(output, ROOT_REGION_SIZE_OFFSET, root.region_size);
    put_u32(output, ROOT_REGION_COUNT_OFFSET, root.region_count);
    put_u32(output, ROOT_PARTITION_COUNT_OFFSET, root.partition_count);
    put_u32(output, ROOT_SHARD_COUNT_OFFSET, root.shard_count);
    put_u32(output, ROOT_RESERVED32_OFFSET, 0);
    put_u64(output, ROOT_RESERVED_EPOCH_OFFSET, 0);
    put_u64(output, ROOT_RESERVED_CLEAR_FLOOR_OFFSET, 0);
    put_u64(output, ROOT_MAX_SEQNO_OFFSET, root.max_seqno);
    output[ROOT_RESERVED_ACCOUNTING_START..ROOT_RESERVED_ACCOUNTING_END].fill(0);
    output[ROOT_RESERVED_TAIL_START..ROOT_RESERVED_TAIL_END].fill(0);
    put_u32(
        output,
        ROOT_REGION_FIRST_PAGE_OFFSET,
        layout.region_first_page,
    );
    put_u32(
        output,
        ROOT_REGION_PAGE_COUNT_OFFSET,
        layout.region_page_count,
    );
    put_u32(
        output,
        ROOT_PARTITION_FIRST_PAGE_OFFSET,
        layout.partition_first_page,
    );
    put_u32(
        output,
        ROOT_PARTITION_PAGE_COUNT_OFFSET,
        layout.partition_page_count,
    );
    put_u32(
        output,
        ROOT_FREE_REGION_COUNT_OFFSET,
        root.free_region_count,
    );
    put_u32(
        output,
        ROOT_ACTIVE_REGION_COUNT_OFFSET,
        root.active_region_count,
    );
    put_u32(
        output,
        ROOT_SEALED_REGION_COUNT_OFFSET,
        root.sealed_region_count,
    );
    put_u32(
        output,
        ROOT_RECLAIMING_REGION_COUNT_OFFSET,
        root.reclaiming_region_count,
    );
}

fn decode_root(input: &[u8]) -> Result<RegionMetadataRoot, RegionMetadataError> {
    if input.len() != REGION_METADATA_ROOT_SIZE
        || get_u32(input, ROOT_RESERVED32_OFFSET).ok_or(RegionMetadataError::InvalidLength)? != 0
        || get_u64(input, ROOT_RESERVED_EPOCH_OFFSET).ok_or(RegionMetadataError::InvalidLength)?
            != 0
        || get_u64(input, ROOT_RESERVED_CLEAR_FLOOR_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?
            != 0
        || input[ROOT_RESERVED_ACCOUNTING_START..ROOT_RESERVED_ACCOUNTING_END]
            .iter()
            .any(|byte| *byte != 0)
        || input[ROOT_RESERVED_TAIL_START..ROOT_RESERVED_TAIL_END]
            .iter()
            .any(|byte| *byte != 0)
    {
        return Err(RegionMetadataError::InvalidField("root_encoding"));
    }
    Ok(RegionMetadataRoot {
        cache_uuid: get_id(input, ROOT_CACHE_UUID_OFFSET)?,
        data_identity: get_id(input, ROOT_DATA_IDENTITY_OFFSET)?,
        data_superblock_generation: get_u64(input, ROOT_DATA_GENERATION_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        image_identity: get_id(input, ROOT_IMAGE_IDENTITY_OFFSET)?,
        image_generation: get_u64(input, ROOT_IMAGE_GENERATION_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        storage_fingerprint: get_u64(input, ROOT_STORAGE_FINGERPRINT_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        index_slots: get_u64(input, ROOT_INDEX_SLOTS_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        index_page_count: get_u64(input, ROOT_INDEX_PAGE_COUNT_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        region_size: get_u64(input, ROOT_REGION_SIZE_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        region_count: get_u32(input, ROOT_REGION_COUNT_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        partition_count: get_u32(input, ROOT_PARTITION_COUNT_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        shard_count: get_u32(input, ROOT_SHARD_COUNT_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        max_seqno: get_u64(input, ROOT_MAX_SEQNO_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        free_region_count: get_u32(input, ROOT_FREE_REGION_COUNT_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        active_region_count: get_u32(input, ROOT_ACTIVE_REGION_COUNT_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        sealed_region_count: get_u32(input, ROOT_SEALED_REGION_COUNT_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        reclaiming_region_count: get_u32(input, ROOT_RECLAIMING_REGION_COUNT_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
    })
}

fn encode_region(region: &RegionMetadataRecord, output: &mut [u8]) {
    let durable_used = u32::try_from(region.durable_used_offset)
        .expect("validated Region used offset fits its packed field");
    let physical_record_count = u32::try_from(region.physical_record_count)
        .expect("validated Region record count fits its packed field");
    put_u64(output, REGION_CREATED_SEQNO_OFFSET, region.created_seqno);
    put_u32(output, REGION_DURABLE_USED_OFFSET, durable_used);
    put_u32(output, REGION_RECORD_COUNT_OFFSET, physical_record_count);
    put_u32(output, REGION_QUEUE_ORDINAL_OFFSET, region.queue_ordinal);
    output[REGION_STATE_OFFSET] = region.state as u8;
}

fn decode_region(input: &[u8]) -> Result<RegionMetadataRecord, RegionMetadataError> {
    if input.len() != REGION_METADATA_REGION_SIZE {
        return Err(RegionMetadataError::InvalidField("region_encoding"));
    }
    Ok(RegionMetadataRecord {
        state: RegionState::decode(input[REGION_STATE_OFFSET])
            .ok_or(RegionMetadataError::InvalidField("region_state"))?,
        queue_ordinal: get_u32(input, REGION_QUEUE_ORDINAL_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        created_seqno: get_u64(input, REGION_CREATED_SEQNO_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        durable_used_offset: u64::from(
            get_u32(input, REGION_DURABLE_USED_OFFSET).ok_or(RegionMetadataError::InvalidLength)?,
        ),
        physical_record_count: u64::from(
            get_u32(input, REGION_RECORD_COUNT_OFFSET).ok_or(RegionMetadataError::InvalidLength)?,
        ),
    })
}

fn encode_partition(partition: &PartitionMetadataRecord, output: &mut [u8]) {
    let physical_value_slots = u32::try_from(partition.physical_value_slots)
        .expect("validated partition value count fits its packed field");
    let physical_deleted_slots = u32::try_from(partition.physical_deleted_slots)
        .expect("validated partition deleted count fits its packed field");
    put_u32(output, PARTITION_ID_OFFSET, partition.partition_id);
    put_u32(
        output,
        PARTITION_PHYSICAL_VALUE_SLOTS_OFFSET,
        physical_value_slots,
    );
    put_u32(
        output,
        PARTITION_PHYSICAL_DELETED_SLOTS_OFFSET,
        physical_deleted_slots,
    );
    put_u32(output, PARTITION_RESERVED_OFFSET, 0);
}

fn decode_partition(input: &[u8]) -> Result<EncodedPartitionCounters, RegionMetadataError> {
    if input.len() != REGION_METADATA_PARTITION_SIZE
        || get_u32(input, PARTITION_RESERVED_OFFSET).ok_or(RegionMetadataError::InvalidLength)? != 0
    {
        return Err(RegionMetadataError::InvalidField("partition_encoding"));
    }
    Ok(EncodedPartitionCounters {
        partition_id: get_u32(input, PARTITION_ID_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        physical_value_slots: get_u32(input, PARTITION_PHYSICAL_VALUE_SLOTS_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
        physical_deleted_slots: get_u32(input, PARTITION_PHYSICAL_DELETED_SLOTS_OFFSET)
            .ok_or(RegionMetadataError::InvalidLength)?,
    })
}

fn page_range(page_index: usize) -> Result<Range<usize>, RegionMetadataError> {
    let start = page_index
        .checked_mul(REGION_METADATA_PAGE_SIZE)
        .ok_or(RegionMetadataError::ArithmeticOverflow)?;
    let end = start
        .checked_add(REGION_METADATA_PAGE_SIZE)
        .ok_or(RegionMetadataError::ArithmeticOverflow)?;
    Ok(start..end)
}

fn page(input: &[u8], page_index: usize) -> Result<&[u8], RegionMetadataError> {
    input
        .get(page_range(page_index)?)
        .ok_or(RegionMetadataError::InvalidLength)
}

fn page_mut(input: &mut [u8], page_index: usize) -> Result<&mut [u8], RegionMetadataError> {
    input
        .get_mut(page_range(page_index)?)
        .ok_or(RegionMetadataError::InvalidLength)
}

fn page_payload(page: &[u8], record: usize, record_size: usize) -> &[u8] {
    let start = REGION_METADATA_PAGE_HEADER_SIZE + record * record_size;
    &page[start..start + record_size]
}

fn page_payload_mut(page: &mut [u8], record: usize, record_size: usize) -> &mut [u8] {
    let start = REGION_METADATA_PAGE_HEADER_SIZE + record * record_size;
    &mut page[start..start + record_size]
}

fn get_id(input: &[u8], offset: usize) -> Result<PersistentId, RegionMetadataError> {
    let bytes: [u8; 16] = input
        .get(offset..offset + 16)
        .ok_or(RegionMetadataError::InvalidLength)?
        .try_into()
        .map_err(|_| RegionMetadataError::InvalidLength)?;
    PersistentId::from_bytes(bytes).ok_or(RegionMetadataError::InvalidField("identity"))
}

fn put_id(output: &mut [u8], offset: usize, id: PersistentId) {
    output[offset..offset + 16].copy_from_slice(&id.to_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::assert_golden;

    fn id(byte: u8) -> PersistentId {
        PersistentId::from_bytes([byte; 16]).unwrap()
    }

    fn sample() -> RegionMetadata {
        RegionMetadata {
            root: RegionMetadataRoot {
                cache_uuid: id(1),
                data_identity: id(2),
                data_superblock_generation: 3,
                image_identity: id(4),
                image_generation: 5,
                storage_fingerprint: 6,
                index_slots: 508,
                index_page_count: 2,
                region_size: 32 * 1024 * 1024,
                region_count: 4,
                partition_count: 2,
                shard_count: 1,
                max_seqno: 4,
                free_region_count: 1,
                active_region_count: 1,
                sealed_region_count: 2,
                reclaiming_region_count: 0,
            },
            regions: vec![
                RegionMetadataRecord {
                    state: RegionState::Active,
                    queue_ordinal: 0,
                    created_seqno: 1,
                    durable_used_offset: 0,
                    physical_record_count: 0,
                },
                RegionMetadataRecord {
                    state: RegionState::Sealed,
                    queue_ordinal: 0,
                    created_seqno: 2,
                    durable_used_offset: 128,
                    physical_record_count: 2,
                },
                RegionMetadataRecord {
                    state: RegionState::Sealed,
                    queue_ordinal: 1,
                    created_seqno: 4,
                    durable_used_offset: 64,
                    physical_record_count: 1,
                },
                RegionMetadataRecord {
                    state: RegionState::Free,
                    queue_ordinal: 0,
                    created_seqno: 0,
                    durable_used_offset: 0,
                    physical_record_count: 0,
                },
            ]
            .into_boxed_slice(),
            partitions: vec![
                PartitionMetadataRecord {
                    partition_id: 0,
                    first_index_page: 0,
                    index_page_count: 1,
                    first_slot: 0,
                    slot_count: 504,
                    physical_value_slots: 2,
                    physical_deleted_slots: 0,
                },
                PartitionMetadataRecord {
                    partition_id: 1,
                    first_index_page: 1,
                    index_page_count: 1,
                    first_slot: 504,
                    slot_count: 4,
                    physical_value_slots: 1,
                    physical_deleted_slots: 0,
                },
            ]
            .into_boxed_slice(),
        }
    }

    fn sample_with_index_slots(index_slots: usize) -> RegionMetadata {
        let mut metadata = sample();
        let ranges = canonical_index_partition_ranges(index_slots).unwrap();
        metadata.root.index_slots = index_slots as u64;
        metadata.root.index_page_count = ranges.iter().map(|range| range.page_count as u64).sum();
        metadata.root.partition_count = ranges.len() as u32;
        metadata.partitions = ranges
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
            .collect::<Vec<_>>()
            .into_boxed_slice();
        metadata.partitions[0].physical_value_slots = 3;
        metadata
    }

    #[test]
    fn append_shards_rebind_between_active_and_free_or_sealed_queues() {
        let mut metadata = sample();

        metadata.rebind_append_shards(2).unwrap();
        assert_eq!(metadata.root.shard_count, 2);
        assert_eq!(metadata.root.active_region_count, 2);
        assert_eq!(metadata.root.free_region_count, 0);
        assert_eq!(metadata.root.sealed_region_count, 2);
        assert_eq!(metadata.root.max_seqno, 5);
        assert_eq!(metadata.regions[3].state, RegionState::Active);
        assert_eq!(metadata.regions[3].queue_ordinal, 1);
        assert_eq!(metadata.regions[3].created_seqno, 5);

        metadata.rebind_append_shards(1).unwrap();
        assert_eq!(metadata.root.shard_count, 1);
        assert_eq!(metadata.root.active_region_count, 1);
        assert_eq!(metadata.root.free_region_count, 0);
        assert_eq!(metadata.root.sealed_region_count, 3);
        assert_eq!(metadata.root.max_seqno, 5);
        assert_eq!(metadata.regions[3].state, RegionState::Sealed);
        assert_eq!(metadata.regions[3].queue_ordinal, 2);
        metadata.validate().unwrap();
    }

    #[test]
    fn append_shard_growth_requires_free_regions() {
        let mut metadata = sample();
        let original = metadata.clone();

        assert_eq!(
            metadata.rebind_append_shards(3),
            Err(RegionMetadataError::InvalidField(
                "append_shards_free_capacity"
            ))
        );
        assert_eq!(metadata, original);
    }

    #[test]
    fn complete_metadata_matches_committed_golden_bytes() {
        let expected = sample();
        let encoded = expected.encode().unwrap();
        let golden = assert_golden(&encoded, include_str!("format_v2/region_metadata.golden"));
        assert_eq!(RegionMetadata::decode(&golden).unwrap(), expected);
        let v1_bytes =
            crate::fixtures::sparse_golden_bytes(include_str!("format_v1/region_metadata.golden"));
        assert_eq!(
            RegionMetadata::decode(&v1_bytes),
            Err(RegionMetadataError::UnsupportedVersion(1))
        );
    }

    #[test]
    fn reserved_root_slots_are_rejected() {
        let mut reserved32 = sample().encode().unwrap();
        let root_page = page_mut(&mut reserved32, 0).unwrap();
        put_u32(
            page_payload_mut(root_page, 0, REGION_METADATA_ROOT_SIZE),
            ROOT_RESERVED32_OFFSET,
            1,
        );
        finish_page(root_page);
        assert_eq!(
            RegionMetadata::decode(&reserved32),
            Err(RegionMetadataError::InvalidField("root_encoding"))
        );

        let mut root_reserved = sample().encode().unwrap();
        let root_page = page_mut(&mut root_reserved, 0).unwrap();
        page_payload_mut(root_page, 0, REGION_METADATA_ROOT_SIZE)[ROOT_RESERVED_ACCOUNTING_START] =
            1;
        finish_page(root_page);
        assert_eq!(
            RegionMetadata::decode(&root_reserved),
            Err(RegionMetadataError::InvalidField("root_encoding"))
        );

        let mut reserved_epoch = sample().encode().unwrap();
        let root_page = page_mut(&mut reserved_epoch, 0).unwrap();
        put_u64(
            page_payload_mut(root_page, 0, REGION_METADATA_ROOT_SIZE),
            ROOT_RESERVED_EPOCH_OFFSET,
            1,
        );
        finish_page(root_page);
        assert_eq!(
            RegionMetadata::decode(&reserved_epoch),
            Err(RegionMetadataError::InvalidField("root_encoding"))
        );
    }

    #[test]
    fn any_metadata_page_crc_failure_rejects_the_whole_image() {
        let mut encoded = sample().encode().unwrap();
        encoded[REGION_METADATA_PAGE_SIZE + REGION_METADATA_PAGE_HEADER_SIZE + 7] ^= 0x40;
        assert_eq!(
            RegionMetadata::decode(&encoded),
            Err(RegionMetadataError::ChecksumMismatch)
        );
    }

    #[test]
    fn owned_decode_runs_queue_validation_after_page_parsing() {
        let mut encoded = sample().encode().unwrap();
        let region_page = page_mut(&mut encoded, 1).unwrap();
        put_u32(
            page_payload_mut(region_page, 2, REGION_METADATA_REGION_SIZE),
            REGION_QUEUE_ORDINAL_OFFSET,
            0,
        );
        finish_page(region_page);
        assert_eq!(
            RegionMetadata::decode_owned(encoded),
            Err(RegionMetadataError::InvalidField("region_queue_ordinal"))
        );
    }

    #[test]
    fn sealed_fifo_order_is_defined_only_by_queue_ordinal() {
        let mut metadata = sample();
        metadata.regions[1].created_seqno = 3;
        metadata.regions[2].created_seqno = 2;
        metadata.validate().unwrap();
        let decoded = RegionMetadata::decode(&metadata.encode().unwrap()).unwrap();
        assert_eq!(decoded.regions[1].queue_ordinal, 0);
        assert_eq!(decoded.regions[2].queue_ordinal, 1);
        assert!(decoded.regions[1].created_seqno > decoded.regions[2].created_seqno);
    }

    #[test]
    fn partition_ranges_must_be_page_aligned_and_cover_every_slot() {
        let mut invalid = sample();
        invalid.partitions[1].first_slot = 125;
        assert_eq!(
            invalid.encode(),
            Err(RegionMetadataError::InvalidField(
                "canonical_partition_directory"
            ))
        );
    }

    #[test]
    fn tombstone_accounting_is_not_valid_in_the_compact_index_format() {
        let mut invalid = sample();
        invalid.partitions[0].physical_deleted_slots = 1;
        assert_eq!(
            invalid.encode(),
            Err(RegionMetadataError::InvalidField("partition_deleted_slots"))
        );
    }

    #[test]
    fn compact_partition_ids_must_match_the_derived_directory() {
        let metadata = sample_with_index_slots(12 * INDEX_IMAGE_SLOTS_PER_PAGE);
        let mut encoded = metadata.encode().unwrap();
        let layout =
            MetadataLayout::new(metadata.root.region_count, metadata.root.partition_count).unwrap();
        let partition_page = page_mut(&mut encoded, layout.partition_first_page as usize).unwrap();
        let second = page_payload_mut(partition_page, 1, REGION_METADATA_PARTITION_SIZE);
        put_u32(second, PARTITION_ID_OFFSET, 0);
        finish_page(partition_page);

        assert_eq!(
            RegionMetadata::decode(&encoded),
            Err(RegionMetadataError::InvalidField(
                "canonical_partition_directory"
            ))
        );
    }

    #[test]
    fn metadata_accepts_canonical_partial_tail_and_large_layouts() {
        for index_slots in [
            INDEX_IMAGE_SLOTS_PER_PAGE + 1,
            INDEX_IMAGE_SLOTS_PER_PAGE + 7,
            INDEX_IMAGE_SLOTS_PER_PAGE + 8,
            1_usize << 32,
        ] {
            sample_with_index_slots(index_slots).validate().unwrap();
        }
    }

    #[test]
    fn clean_metadata_rejects_trailing_pages() {
        let mut trailing = sample().encode().unwrap();
        trailing.resize(trailing.len() + REGION_METADATA_PAGE_SIZE, 0);
        assert_eq!(
            RegionMetadata::decode(&trailing),
            Err(RegionMetadataError::InvalidLength)
        );
    }
}
