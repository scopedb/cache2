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

//! Stable codecs for the recovery control plane.
//!
//! Session state deliberately lives outside the data superblock. The data
//! superblock describes an immutable cache/data identity and geometry. A small
//! two-page state file is the sole authority for `EMPTY`, `RUNNING`, and
//! `CLEAN`. This module performs no I/O; callers must write the returned page
//! to the selected slot and sync the state file.

use crate::checksum::crc32c;
use crate::codec::get_u16;
use crate::codec::get_u32;
use crate::codec::get_u64;
use crate::codec::put_u16;
use crate::codec::put_u32;
use crate::codec::put_u64;
use crate::region::index::packed::MAX_PACKED_REGION_COUNT;
use crate::region::index::packed::MAX_PACKED_REGION_SIZE;
use crate::region::index::storage::page_format::INDEX_IMAGE_PAGE_SIZE;
use crate::region::index::storage::page_format::INDEX_IMAGE_SLOTS_PER_PAGE;
use crate::region::record::RECORD_ALIGNMENT;
use crate::region::record::RECORD_FORMAT_VERSION;

pub mod journal;
pub mod metadata;

const RECOVERY_FORMAT_VERSION: u16 = 2;
pub const RECOVERY_PAGE_SIZE: usize = 4 * 1024;
pub const STATE_SLOT_COUNT: usize = 2;
pub const IMAGE_SLOT_COUNT: usize = 2;
pub const STATE_FILE_SIZE: usize = STATE_SLOT_COUNT * RECOVERY_PAGE_SIZE;
pub const DATA_REGION_AREA_OFFSET: u64 = RECOVERY_PAGE_SIZE as u64;
pub const RECOVERY_IMAGE_INDEX_OFFSET: u64 = INDEX_IMAGE_PAGE_SIZE as u64;
const RECOVERY_IMAGE_SLOTS_PER_PAGE: u64 = INDEX_IMAGE_SLOTS_PER_PAGE as u64;
pub const KEY_HASH_ALGORITHM_XXH3_64: u32 = 1;

const DATA_MAGIC: [u8; 8] = *b"CRDATA\0\0";
const STATE_MAGIC: [u8; 8] = *b"CRSTATE\0";
const IMAGE_MAGIC: [u8; 8] = *b"CRIMAGE\0";
const PAGE_CRC_OFFSET: usize = RECOVERY_PAGE_SIZE - size_of::<u32>();

const _: () = assert!(RECOVERY_PAGE_SIZE == INDEX_IMAGE_PAGE_SIZE);

const DATA_HEADER_SIZE: u16 = 112;
const DATA_VERSION_OFFSET: usize = 8;
const DATA_HEADER_SIZE_OFFSET: usize = 10;
const DATA_HASH_ALGORITHM_OFFSET: usize = 12;
const DATA_GENERATION_OFFSET: usize = 16;
const DATA_CACHE_UUID_OFFSET: usize = 24;
const DATA_IDENTITY_OFFSET: usize = 40;
const DATA_FILE_LEN_OFFSET: usize = 56;
const DATA_REGION_SIZE_OFFSET: usize = 64;
const DATA_REGION_AREA_FIELD_OFFSET: usize = 72;
const DATA_REGION_COUNT_OFFSET: usize = 80;
const DATA_RECORD_ALIGNMENT_OFFSET: usize = 84;
const DATA_RECORD_FORMAT_OFFSET: usize = 88;
const DATA_HASH_SEED_OFFSET: usize = 96;
const DATA_STORAGE_FINGERPRINT_OFFSET: usize = 104;

const STATE_HEADER_SIZE: u16 = 120;
const STATE_VERSION_OFFSET: usize = 8;
const STATE_HEADER_SIZE_OFFSET: usize = 10;
const STATE_KIND_OFFSET: usize = 12;
const STATE_FLAGS_OFFSET: usize = 13;
const STATE_IMAGE_SLOT_OFFSET: usize = 14;
const STATE_RESERVED_OFFSET: usize = 15;
const STATE_GENERATION_OFFSET: usize = 16;
const STATE_CACHE_UUID_OFFSET: usize = 24;
const STATE_DATA_IDENTITY_OFFSET: usize = 40;
const STATE_DATA_GENERATION_OFFSET: usize = 56;
const STATE_DATA_FILE_LEN_OFFSET: usize = 64;
const STATE_HASH_SEED_OFFSET: usize = 72;
const STATE_STORAGE_FINGERPRINT_OFFSET: usize = 80;
const STATE_IMAGE_IDENTITY_OFFSET: usize = 88;
const STATE_IMAGE_GENERATION_OFFSET: usize = 104;
const STATE_IMAGE_FILE_LEN_OFFSET: usize = 112;

const STATE_FLAG_HAS_IMAGE: u8 = 1;

const IMAGE_FORMAT_VERSION: u16 = 2;
const IMAGE_HEADER_SIZE: u16 = 144;
const IMAGE_VERSION_OFFSET: usize = 8;
const IMAGE_HEADER_SIZE_OFFSET: usize = 10;
const IMAGE_SLOT_OFFSET: usize = 12;
const IMAGE_RESERVED_OFFSET: usize = 13;
const IMAGE_CACHE_UUID_OFFSET: usize = 16;
const IMAGE_DATA_IDENTITY_OFFSET: usize = 32;
const IMAGE_DATA_GENERATION_OFFSET: usize = 48;
const IMAGE_HASH_SEED_OFFSET: usize = 56;
const IMAGE_STORAGE_FINGERPRINT_OFFSET: usize = 64;
const IMAGE_IDENTITY_OFFSET: usize = 72;
const IMAGE_GENERATION_OFFSET: usize = 88;
const IMAGE_FILE_LEN_OFFSET: usize = 96;
const IMAGE_INDEX_SLOTS_OFFSET: usize = 104;
const IMAGE_INDEX_OFFSET_OFFSET: usize = 112;
const IMAGE_INDEX_LEN_OFFSET: usize = 120;
const IMAGE_REGION_TABLE_OFFSET_OFFSET: usize = 128;
const IMAGE_REGION_TABLE_LEN_OFFSET: usize = 136;

/// A format-time generated, non-zero 128-bit identity.
///
/// This type does not generate randomness. The format owner must supply bytes
/// from its UUID/random source and must never reuse the resulting cache UUID.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct PersistentId([u8; 16]);

impl PersistentId {
    pub fn from_bytes(bytes: [u8; 16]) -> Option<Self> {
        (bytes != [0; 16]).then_some(Self(bytes))
    }

    pub const fn to_bytes(self) -> [u8; 16] {
        self.0
    }
}

/// Geometry whose exact values are part of the data identity.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DataGeometry {
    pub data_file_len: u64,
    pub region_size: u64,
    pub region_count: u32,
}

impl DataGeometry {
    pub fn expected_file_len(region_size: u64, region_count: u32) -> Option<u64> {
        region_size
            .checked_mul(u64::from(region_count))?
            .checked_add(DATA_REGION_AREA_OFFSET)
    }

    pub fn region_offset(self, region_id: u32) -> Option<u64> {
        if region_id >= self.region_count {
            return None;
        }
        u64::from(region_id)
            .checked_mul(self.region_size)?
            .checked_add(DATA_REGION_AREA_OFFSET)
    }

    pub fn span_offset(self, region_id: u32, offset: u64, len: u64) -> Option<u64> {
        if len == 0 || offset.checked_add(len)? > self.region_size {
            return None;
        }
        self.region_offset(region_id)?.checked_add(offset)
    }

    pub fn is_valid(self) -> bool {
        self.region_count != 0
            && self.region_count <= MAX_PACKED_REGION_COUNT
            && self.region_size >= RECOVERY_PAGE_SIZE as u64
            && self.region_size <= MAX_PACKED_REGION_SIZE
            && self.region_size.is_multiple_of(RECOVERY_PAGE_SIZE as u64)
            && Self::expected_file_len(self.region_size, self.region_count)
                == Some(self.data_file_len)
    }
}

/// Immutable metadata at offset zero of a data file.
///
/// There is intentionally no clean/dirty/session bit here. Rewriting this page
/// is a format/reset operation, not a normal cache mutation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DataSuperblock {
    pub generation: u64,
    pub cache_uuid: PersistentId,
    pub data_identity: PersistentId,
    pub geometry: DataGeometry,
    pub hash_seed: u64,
    pub storage_fingerprint: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PageProbe<T> {
    Empty,
    Valid(T),
    Corrupt,
    Unsupported(u16),
    Unrecognized,
    Truncated,
}

pub type DataSuperblockProbe = PageProbe<DataSuperblock>;

impl DataSuperblock {
    pub fn encode(self) -> Result<[u8; RECOVERY_PAGE_SIZE], CodecError> {
        if !self.is_valid() {
            return Err(CodecError::DataSuperblock);
        }

        let mut page = [0_u8; RECOVERY_PAGE_SIZE];
        page[..DATA_MAGIC.len()].copy_from_slice(&DATA_MAGIC);
        put_u16(&mut page, DATA_VERSION_OFFSET, RECOVERY_FORMAT_VERSION);
        put_u16(&mut page, DATA_HEADER_SIZE_OFFSET, DATA_HEADER_SIZE);
        put_u32(
            &mut page,
            DATA_HASH_ALGORITHM_OFFSET,
            KEY_HASH_ALGORITHM_XXH3_64,
        );
        put_u64(&mut page, DATA_GENERATION_OFFSET, self.generation);
        put_id(&mut page, DATA_CACHE_UUID_OFFSET, self.cache_uuid);
        put_id(&mut page, DATA_IDENTITY_OFFSET, self.data_identity);
        put_u64(&mut page, DATA_FILE_LEN_OFFSET, self.geometry.data_file_len);
        put_u64(
            &mut page,
            DATA_REGION_SIZE_OFFSET,
            self.geometry.region_size,
        );
        put_u64(
            &mut page,
            DATA_REGION_AREA_FIELD_OFFSET,
            DATA_REGION_AREA_OFFSET,
        );
        put_u32(
            &mut page,
            DATA_REGION_COUNT_OFFSET,
            self.geometry.region_count,
        );
        put_u32(&mut page, DATA_RECORD_ALIGNMENT_OFFSET, RECORD_ALIGNMENT);
        put_u16(&mut page, DATA_RECORD_FORMAT_OFFSET, RECORD_FORMAT_VERSION);
        put_u64(&mut page, DATA_HASH_SEED_OFFSET, self.hash_seed);
        put_u64(
            &mut page,
            DATA_STORAGE_FINGERPRINT_OFFSET,
            self.storage_fingerprint,
        );
        write_page_crc(&mut page);
        Ok(page)
    }

    pub fn probe(page: &[u8]) -> DataSuperblockProbe {
        if page.len() != RECOVERY_PAGE_SIZE {
            return DataSuperblockProbe::Truncated;
        }
        if page.iter().all(|byte| *byte == 0) {
            return DataSuperblockProbe::Empty;
        }
        if page[..DATA_MAGIC.len()] != DATA_MAGIC {
            return DataSuperblockProbe::Unrecognized;
        }
        if !page_crc_matches(page) {
            return DataSuperblockProbe::Corrupt;
        }
        let Some(version) = get_u16(page, DATA_VERSION_OFFSET) else {
            return DataSuperblockProbe::Corrupt;
        };
        if version != RECOVERY_FORMAT_VERSION {
            return DataSuperblockProbe::Unsupported(version);
        }
        if get_u16(page, DATA_HEADER_SIZE_OFFSET) != Some(DATA_HEADER_SIZE)
            || get_u32(page, DATA_HASH_ALGORITHM_OFFSET) != Some(KEY_HASH_ALGORITHM_XXH3_64)
            || get_u64(page, DATA_REGION_AREA_FIELD_OFFSET) != Some(DATA_REGION_AREA_OFFSET)
            || get_u32(page, DATA_RECORD_ALIGNMENT_OFFSET) != Some(RECORD_ALIGNMENT)
            || get_u16(page, DATA_RECORD_FORMAT_OFFSET) != Some(RECORD_FORMAT_VERSION)
            || page[DATA_RECORD_FORMAT_OFFSET + size_of::<u16>()..DATA_HASH_SEED_OFFSET]
                .iter()
                .any(|byte| *byte != 0)
            || page[usize::from(DATA_HEADER_SIZE)..PAGE_CRC_OFFSET]
                .iter()
                .any(|byte| *byte != 0)
        {
            return DataSuperblockProbe::Corrupt;
        }

        let Some(cache_uuid) = get_id(page, DATA_CACHE_UUID_OFFSET) else {
            return DataSuperblockProbe::Corrupt;
        };
        let Some(data_identity) = get_id(page, DATA_IDENTITY_OFFSET) else {
            return DataSuperblockProbe::Corrupt;
        };
        let Some(superblock) = (|| {
            Some(Self {
                generation: get_u64(page, DATA_GENERATION_OFFSET)?,
                cache_uuid,
                data_identity,
                geometry: DataGeometry {
                    data_file_len: get_u64(page, DATA_FILE_LEN_OFFSET)?,
                    region_size: get_u64(page, DATA_REGION_SIZE_OFFSET)?,
                    region_count: get_u32(page, DATA_REGION_COUNT_OFFSET)?,
                },
                hash_seed: get_u64(page, DATA_HASH_SEED_OFFSET)?,
                storage_fingerprint: get_u64(page, DATA_STORAGE_FINGERPRINT_OFFSET)?,
            })
        })() else {
            return DataSuperblockProbe::Corrupt;
        };

        if !superblock.is_valid() {
            return DataSuperblockProbe::Corrupt;
        }
        DataSuperblockProbe::Valid(superblock)
    }

    fn is_valid(self) -> bool {
        self.generation != 0 && self.geometry.is_valid()
    }
}

/// Durable session status; CLEAN alone makes a recovery image eligible.
#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionState {
    Empty = 0,
    Running = 1,
    Clean = 2,
}

impl SessionState {
    fn decode(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::Empty),
            1 => Some(Self::Running),
            2 => Some(Self::Clean),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ImageBinding {
    pub identity: PersistentId,
    pub generation: u64,
    pub file_len: u64,
    pub slot: u8,
}

impl ImageBinding {
    fn is_valid(self) -> bool {
        self.generation != 0
            && self.file_len >= RECOVERY_PAGE_SIZE as u64
            && usize::from(self.slot) < IMAGE_SLOT_COUNT
    }
}

/// Header of an immutable A/B checkpoint or clean recovery image.
///
/// The index mapping starts at exactly 4 KiB. A mandatory page-aligned Region
/// metadata section follows it; that format can evolve independently of this header.
/// The state file must bind the exact `image_binding()` before this image is
/// eligible for a clean or crash-recovery open.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoveryImageHeader {
    pub cache_uuid: PersistentId,
    pub data_identity: PersistentId,
    pub data_superblock_generation: u64,
    pub hash_seed: u64,
    pub storage_fingerprint: u64,
    pub image_identity: PersistentId,
    pub image_generation: u64,
    pub image_file_len: u64,
    pub image_slot: u8,
    pub index_slots: u64,
    pub index_offset: u64,
    pub index_len: u64,
    pub region_table_offset: u64,
    pub region_table_len: u64,
}

pub type RecoveryImageHeaderProbe = PageProbe<RecoveryImageHeader>;

impl RecoveryImageHeader {
    pub fn encode(self) -> Result<[u8; RECOVERY_PAGE_SIZE], CodecError> {
        if !self.is_valid() {
            return Err(CodecError::RecoveryImageHeader);
        }

        let mut page = [0_u8; RECOVERY_PAGE_SIZE];
        page[..IMAGE_MAGIC.len()].copy_from_slice(&IMAGE_MAGIC);
        put_u16(&mut page, IMAGE_VERSION_OFFSET, IMAGE_FORMAT_VERSION);
        put_u16(&mut page, IMAGE_HEADER_SIZE_OFFSET, IMAGE_HEADER_SIZE);
        page[IMAGE_SLOT_OFFSET] = self.image_slot;
        put_id(&mut page, IMAGE_CACHE_UUID_OFFSET, self.cache_uuid);
        put_id(&mut page, IMAGE_DATA_IDENTITY_OFFSET, self.data_identity);
        put_u64(
            &mut page,
            IMAGE_DATA_GENERATION_OFFSET,
            self.data_superblock_generation,
        );
        put_u64(&mut page, IMAGE_HASH_SEED_OFFSET, self.hash_seed);
        put_u64(
            &mut page,
            IMAGE_STORAGE_FINGERPRINT_OFFSET,
            self.storage_fingerprint,
        );
        put_id(&mut page, IMAGE_IDENTITY_OFFSET, self.image_identity);
        put_u64(&mut page, IMAGE_GENERATION_OFFSET, self.image_generation);
        put_u64(&mut page, IMAGE_FILE_LEN_OFFSET, self.image_file_len);
        put_u64(&mut page, IMAGE_INDEX_SLOTS_OFFSET, self.index_slots);
        put_u64(&mut page, IMAGE_INDEX_OFFSET_OFFSET, self.index_offset);
        put_u64(&mut page, IMAGE_INDEX_LEN_OFFSET, self.index_len);
        put_u64(
            &mut page,
            IMAGE_REGION_TABLE_OFFSET_OFFSET,
            self.region_table_offset,
        );
        put_u64(
            &mut page,
            IMAGE_REGION_TABLE_LEN_OFFSET,
            self.region_table_len,
        );
        write_page_crc(&mut page);
        Ok(page)
    }

    pub fn probe(page: &[u8]) -> RecoveryImageHeaderProbe {
        if page.len() != RECOVERY_PAGE_SIZE {
            return RecoveryImageHeaderProbe::Truncated;
        }
        if page.iter().all(|byte| *byte == 0) {
            return RecoveryImageHeaderProbe::Empty;
        }
        if page[..IMAGE_MAGIC.len()] != IMAGE_MAGIC {
            return RecoveryImageHeaderProbe::Unrecognized;
        }
        if !page_crc_matches(page) {
            return RecoveryImageHeaderProbe::Corrupt;
        }
        let Some(version) = get_u16(page, IMAGE_VERSION_OFFSET) else {
            return RecoveryImageHeaderProbe::Corrupt;
        };
        if version != IMAGE_FORMAT_VERSION {
            return RecoveryImageHeaderProbe::Unsupported(version);
        }
        if get_u16(page, IMAGE_HEADER_SIZE_OFFSET) != Some(IMAGE_HEADER_SIZE)
            || page[IMAGE_RESERVED_OFFSET..IMAGE_CACHE_UUID_OFFSET]
                .iter()
                .any(|byte| *byte != 0)
            || page[usize::from(IMAGE_HEADER_SIZE)..PAGE_CRC_OFFSET]
                .iter()
                .any(|byte| *byte != 0)
        {
            return RecoveryImageHeaderProbe::Corrupt;
        }

        let Some(cache_uuid) = get_id(page, IMAGE_CACHE_UUID_OFFSET) else {
            return RecoveryImageHeaderProbe::Corrupt;
        };
        let Some(data_identity) = get_id(page, IMAGE_DATA_IDENTITY_OFFSET) else {
            return RecoveryImageHeaderProbe::Corrupt;
        };
        let Some(image_identity) = get_id(page, IMAGE_IDENTITY_OFFSET) else {
            return RecoveryImageHeaderProbe::Corrupt;
        };
        let Some(header) = (|| {
            Some(Self {
                cache_uuid,
                data_identity,
                data_superblock_generation: get_u64(page, IMAGE_DATA_GENERATION_OFFSET)?,
                hash_seed: get_u64(page, IMAGE_HASH_SEED_OFFSET)?,
                storage_fingerprint: get_u64(page, IMAGE_STORAGE_FINGERPRINT_OFFSET)?,
                image_identity,
                image_generation: get_u64(page, IMAGE_GENERATION_OFFSET)?,
                image_file_len: get_u64(page, IMAGE_FILE_LEN_OFFSET)?,
                image_slot: page[IMAGE_SLOT_OFFSET],
                index_slots: get_u64(page, IMAGE_INDEX_SLOTS_OFFSET)?,
                index_offset: get_u64(page, IMAGE_INDEX_OFFSET_OFFSET)?,
                index_len: get_u64(page, IMAGE_INDEX_LEN_OFFSET)?,
                region_table_offset: get_u64(page, IMAGE_REGION_TABLE_OFFSET_OFFSET)?,
                region_table_len: get_u64(page, IMAGE_REGION_TABLE_LEN_OFFSET)?,
            })
        })() else {
            return RecoveryImageHeaderProbe::Corrupt;
        };
        if !header.is_valid() {
            return RecoveryImageHeaderProbe::Corrupt;
        }
        RecoveryImageHeaderProbe::Valid(header)
    }

    pub const fn image_binding(self) -> ImageBinding {
        ImageBinding {
            identity: self.image_identity,
            generation: self.image_generation,
            file_len: self.image_file_len,
            slot: self.image_slot,
        }
    }

    pub fn matches_data(self, data: DataSuperblock) -> bool {
        self.cache_uuid == data.cache_uuid
            && self.data_identity == data.data_identity
            && self.data_superblock_generation == data.generation
            && self.hash_seed == data.hash_seed
            && self.storage_fingerprint == data.storage_fingerprint
    }

    fn is_valid(self) -> bool {
        let Some(expected_index_len) = recovery_image_index_len(self.index_slots) else {
            return false;
        };
        let Some(index_end) = self.index_offset.checked_add(self.index_len) else {
            return false;
        };
        let expected_file_len = (self.region_table_offset == index_end
            && self
                .region_table_len
                .is_multiple_of(RECOVERY_PAGE_SIZE as u64)
            && self.region_table_len != 0)
            .then(|| self.region_table_offset.checked_add(self.region_table_len))
            .flatten();

        self.data_superblock_generation != 0
            && self.image_generation != 0
            && usize::from(self.image_slot) < IMAGE_SLOT_COUNT
            && self.index_slots != 0
            && self.index_offset == RECOVERY_IMAGE_INDEX_OFFSET
            && self.index_len == expected_index_len
            && expected_file_len == Some(self.image_file_len)
    }
}

/// Exact byte length of the self-checking index pages.
pub fn recovery_image_index_len(index_slots: u64) -> Option<u64> {
    if index_slots == 0 {
        return None;
    }
    let complete_pages = index_slots / RECOVERY_IMAGE_SLOTS_PER_PAGE;
    let partial_page = u64::from(!index_slots.is_multiple_of(RECOVERY_IMAGE_SLOTS_PER_PAGE));
    complete_pages
        .checked_add(partial_page)?
        .checked_mul(RECOVERY_PAGE_SIZE as u64)
}

/// Values that bind one state record to an exact data file and, for `CLEAN`,
/// an exact recovery image.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StateBinding {
    pub cache_uuid: PersistentId,
    pub data_identity: PersistentId,
    pub data_superblock_generation: u64,
    pub data_file_len: u64,
    pub hash_seed: u64,
    pub storage_fingerprint: u64,
    pub image: Option<ImageBinding>,
}

impl StateBinding {
    pub fn from_data(data: DataSuperblock, image: Option<ImageBinding>) -> Self {
        Self {
            cache_uuid: data.cache_uuid,
            data_identity: data.data_identity,
            data_superblock_generation: data.generation,
            data_file_len: data.geometry.data_file_len,
            hash_seed: data.hash_seed,
            storage_fingerprint: data.storage_fingerprint,
            image,
        }
    }

    pub fn matches_data(self, data: DataSuperblock) -> bool {
        self.cache_uuid == data.cache_uuid
            && self.data_identity == data.data_identity
            && self.data_superblock_generation == data.generation
            && self.data_file_len == data.geometry.data_file_len
            && self.hash_seed == data.hash_seed
            && self.storage_fingerprint == data.storage_fingerprint
    }

    fn is_valid(self) -> bool {
        self.data_superblock_generation != 0
            && self.data_file_len >= RECOVERY_PAGE_SIZE as u64
            && self.image.is_none_or(ImageBinding::is_valid)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StateRecord {
    pub generation: u64,
    pub state: SessionState,
    pub binding: StateBinding,
}

pub type StateSlotProbe = PageProbe<StateRecord>;

impl StateRecord {
    pub fn encode(self) -> Result<[u8; RECOVERY_PAGE_SIZE], CodecError> {
        if !self.is_valid() {
            return Err(CodecError::StateRecord);
        }

        let mut page = [0_u8; RECOVERY_PAGE_SIZE];
        page[..STATE_MAGIC.len()].copy_from_slice(&STATE_MAGIC);
        put_u16(&mut page, STATE_VERSION_OFFSET, RECOVERY_FORMAT_VERSION);
        put_u16(&mut page, STATE_HEADER_SIZE_OFFSET, STATE_HEADER_SIZE);
        page[STATE_KIND_OFFSET] = self.state as u8;
        page[STATE_FLAGS_OFFSET] = u8::from(self.binding.image.is_some()) * STATE_FLAG_HAS_IMAGE;
        page[STATE_IMAGE_SLOT_OFFSET] = self.binding.image.map_or(0, |image| image.slot);
        page[STATE_RESERVED_OFFSET] = 0;
        put_u64(&mut page, STATE_GENERATION_OFFSET, self.generation);
        put_id(&mut page, STATE_CACHE_UUID_OFFSET, self.binding.cache_uuid);
        put_id(
            &mut page,
            STATE_DATA_IDENTITY_OFFSET,
            self.binding.data_identity,
        );
        put_u64(
            &mut page,
            STATE_DATA_GENERATION_OFFSET,
            self.binding.data_superblock_generation,
        );
        put_u64(
            &mut page,
            STATE_DATA_FILE_LEN_OFFSET,
            self.binding.data_file_len,
        );
        put_u64(&mut page, STATE_HASH_SEED_OFFSET, self.binding.hash_seed);
        put_u64(
            &mut page,
            STATE_STORAGE_FINGERPRINT_OFFSET,
            self.binding.storage_fingerprint,
        );
        if let Some(image) = self.binding.image {
            put_id(&mut page, STATE_IMAGE_IDENTITY_OFFSET, image.identity);
            put_u64(&mut page, STATE_IMAGE_GENERATION_OFFSET, image.generation);
            put_u64(&mut page, STATE_IMAGE_FILE_LEN_OFFSET, image.file_len);
        }
        write_page_crc(&mut page);
        Ok(page)
    }

    pub fn decode(page: &[u8]) -> Option<Self> {
        match Self::probe(page) {
            StateSlotProbe::Valid(record) => Some(record),
            _ => None,
        }
    }

    pub fn probe(page: &[u8]) -> StateSlotProbe {
        if page.len() != RECOVERY_PAGE_SIZE {
            return StateSlotProbe::Truncated;
        }
        if page.iter().all(|byte| *byte == 0) {
            return StateSlotProbe::Empty;
        }
        if page[..STATE_MAGIC.len()] != STATE_MAGIC {
            return StateSlotProbe::Unrecognized;
        }
        if !page_crc_matches(page) {
            return StateSlotProbe::Corrupt;
        }
        let Some(version) = get_u16(page, STATE_VERSION_OFFSET) else {
            return StateSlotProbe::Corrupt;
        };
        if version != RECOVERY_FORMAT_VERSION {
            return StateSlotProbe::Unsupported(version);
        }
        let flags = page[STATE_FLAGS_OFFSET];
        let image_slot = page[STATE_IMAGE_SLOT_OFFSET];
        if get_u16(page, STATE_HEADER_SIZE_OFFSET) != Some(STATE_HEADER_SIZE)
            || flags & !STATE_FLAG_HAS_IMAGE != 0
            || page[STATE_RESERVED_OFFSET] != 0
            || page[usize::from(STATE_HEADER_SIZE)..PAGE_CRC_OFFSET]
                .iter()
                .any(|byte| *byte != 0)
        {
            return StateSlotProbe::Corrupt;
        }

        let Some(state) = SessionState::decode(page[STATE_KIND_OFFSET]) else {
            return StateSlotProbe::Corrupt;
        };
        let Some(cache_uuid) = get_id(page, STATE_CACHE_UUID_OFFSET) else {
            return StateSlotProbe::Corrupt;
        };
        let Some(data_identity) = get_id(page, STATE_DATA_IDENTITY_OFFSET) else {
            return StateSlotProbe::Corrupt;
        };
        let has_image = flags & STATE_FLAG_HAS_IMAGE != 0;
        let image = if has_image {
            let Some(identity) = get_id(page, STATE_IMAGE_IDENTITY_OFFSET) else {
                return StateSlotProbe::Corrupt;
            };
            Some(ImageBinding {
                identity,
                generation: get_u64(page, STATE_IMAGE_GENERATION_OFFSET).unwrap_or(0),
                file_len: get_u64(page, STATE_IMAGE_FILE_LEN_OFFSET).unwrap_or(0),
                slot: image_slot,
            })
        } else {
            if image_slot != 0
                || page[STATE_IMAGE_IDENTITY_OFFSET..STATE_HEADER_SIZE as usize]
                    .iter()
                    .any(|byte| *byte != 0)
            {
                return StateSlotProbe::Corrupt;
            }
            None
        };

        let Some(record) = (|| {
            Some(Self {
                generation: get_u64(page, STATE_GENERATION_OFFSET)?,
                state,
                binding: StateBinding {
                    cache_uuid,
                    data_identity,
                    data_superblock_generation: get_u64(page, STATE_DATA_GENERATION_OFFSET)?,
                    data_file_len: get_u64(page, STATE_DATA_FILE_LEN_OFFSET)?,
                    hash_seed: get_u64(page, STATE_HASH_SEED_OFFSET)?,
                    storage_fingerprint: get_u64(page, STATE_STORAGE_FINGERPRINT_OFFSET)?,
                    image,
                },
            })
        })() else {
            return StateSlotProbe::Corrupt;
        };

        if !record.is_valid() {
            return StateSlotProbe::Corrupt;
        }
        StateSlotProbe::Valid(record)
    }

    fn matches_clean(self, data: DataSuperblock, image: ImageBinding) -> bool {
        self.state == SessionState::Clean
            && self.binding.matches_data(data)
            && self.binding.image == Some(image)
    }

    fn matches_running_checkpoint(self, data: DataSuperblock, image: ImageBinding) -> bool {
        self.state == SessionState::Running
            && self.binding.matches_data(data)
            && self.binding.image == Some(image)
    }

    fn is_valid(self) -> bool {
        self.generation != 0
            && self.binding.is_valid()
            && match self.state {
                SessionState::Empty => self.binding.image.is_none(),
                SessionState::Running => true,
                SessionState::Clean => self.binding.image.is_some(),
            }
    }
}

/// Validates the state/data/image identity triad and the runtime index layout.
///
/// This proves that a complete-layout immutable image is the one named by
/// `CLEAN`; the Region recovery adapter must additionally validate the
/// contents of its mandatory Region table before restoring any cache state.
pub fn clean_image_matches(
    state: StateRecord,
    data: DataSuperblock,
    header: RecoveryImageHeader,
    actual_file_len: u64,
    expected_slots: u64,
) -> bool {
    header.is_valid()
        && state.matches_clean(data, header.image_binding())
        && header.matches_data(data)
        && header.image_file_len == actual_file_len
        && header.index_slots == expected_slots
}

/// Validates the state/data/image identity triad for a `RUNNING` crash-recovery
/// checkpoint image bound in `.state`.
pub fn running_image_matches(
    state: StateRecord,
    data: DataSuperblock,
    header: RecoveryImageHeader,
    actual_file_len: u64,
    expected_slots: u64,
) -> bool {
    header.is_valid()
        && state.matches_running_checkpoint(data, header.image_binding())
        && header.matches_data(data)
        && header.image_file_len == actual_file_len
        && header.index_slots == expected_slots
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SelectedState {
    pub slot: u8,
    pub record: StateRecord,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StateSelectionError {
    ConflictingGeneration(u64),
    UnsupportedVersion { slot: u8, version: u16 },
}

/// Selects the checksum-valid state with the greatest generation.
///
/// Corrupt, torn, and blank pages are ignored. A page with the state magic but
/// an unsupported version rejects the selection: falling back to an older
/// `CLEAN` generation would allow a newer implementation's state to be
/// misinterpreted. Two different records with the same greatest generation are
/// likewise rejected instead of choosing an arbitrary recovery authority.
pub fn latest_state(
    pages: [&[u8]; STATE_SLOT_COUNT],
) -> Result<Option<SelectedState>, StateSelectionError> {
    let mut selected: Option<SelectedState> = None;
    for (slot, page) in pages.into_iter().enumerate() {
        let record = match StateRecord::probe(page) {
            StateSlotProbe::Valid(record) => record,
            StateSlotProbe::Unsupported(version) => {
                return Err(StateSelectionError::UnsupportedVersion {
                    slot: slot as u8,
                    version,
                });
            }
            _ => continue,
        };
        let candidate = SelectedState {
            slot: slot as u8,
            record,
        };
        match selected {
            None => selected = Some(candidate),
            Some(current) if candidate.record.generation > current.record.generation => {
                selected = Some(candidate);
            }
            Some(current) if candidate.record.generation == current.record.generation => {
                if candidate.record != current.record {
                    return Err(StateSelectionError::ConflictingGeneration(
                        candidate.record.generation,
                    ));
                }
            }
            Some(_) => {}
        }
    }
    Ok(selected)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatePageWrite {
    pub slot: u8,
    pub record: StateRecord,
    pub page: [u8; RECOVERY_PAGE_SIZE],
}

/// The two writes required to invalidate every old `CLEAN` authority before
/// opening the cache to mutations.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RunningBarrierWrite {
    /// Write this page first, without an intervening sync.
    pub first: StatePageWrite,
    /// Write this page second, then sync the state file once.
    pub second: StatePageWrite,
}

impl StatePageWrite {
    pub const fn offset(&self) -> u64 {
        self.slot as u64 * RECOVERY_PAGE_SIZE as u64
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PrepareStateError {
    GenerationExhausted,
    InvalidSlot(u8),
    InvalidStateRecord,
}

/// Encodes the next monotonic state into the slot opposite the selected one.
///
/// With a blank state file, generation one is written to slot zero. This is a
/// pure preparation step; publication still requires a full-page positioned
/// write and a successful sync before the caller acts on the transition.
pub fn prepare_next_state(
    current: Option<SelectedState>,
    state: SessionState,
    binding: StateBinding,
) -> Result<StatePageWrite, PrepareStateError> {
    let (slot, generation) = match current {
        None => (0, 1),
        Some(current) => {
            if usize::from(current.slot) >= STATE_SLOT_COUNT {
                return Err(PrepareStateError::InvalidSlot(current.slot));
            }
            (
                1 - current.slot,
                current
                    .record
                    .generation
                    .checked_add(1)
                    .ok_or(PrepareStateError::GenerationExhausted)?,
            )
        }
    };
    let record = StateRecord {
        generation,
        state,
        binding,
    };
    let page = record
        .encode()
        .map_err(|_| PrepareStateError::InvalidStateRecord)?;
    Ok(StatePageWrite { slot, record, page })
}

/// Prepares a crash-safe startup `RUNNING` barrier covering both state slots.
///
/// A caller opening from `CLEAN` must not publish only one `RUNNING` page: if
/// that page were later unreadable, latest-valid selection could fall back to
/// the old `CLEAN` record after this session had mutated data. Write `first`,
/// write `second`, and sync both pages before admitting any operation.
/// A failed barrier must abort open.
pub fn prepare_running_barrier(
    current: Option<SelectedState>,
    binding: StateBinding,
) -> Result<RunningBarrierWrite, PrepareStateError> {
    let first = prepare_next_state(current, SessionState::Running, binding)?;
    let first_selected = SelectedState {
        slot: first.slot,
        record: first.record,
    };
    let second = prepare_next_state(Some(first_selected), SessionState::Running, binding)?;
    Ok(RunningBarrierWrite { first, second })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CodecError {
    DataSuperblock,
    RecoveryImageHeader,
    StateRecord,
}

fn put_id(output: &mut [u8], offset: usize, value: PersistentId) {
    output[offset..offset + 16].copy_from_slice(&value.to_bytes());
}

fn get_id(input: &[u8], offset: usize) -> Option<PersistentId> {
    PersistentId::from_bytes(input.get(offset..offset + 16)?.try_into().ok()?)
}

fn write_page_crc(page: &mut [u8; RECOVERY_PAGE_SIZE]) {
    let checksum = page_crc(page);
    put_u32(page, PAGE_CRC_OFFSET, checksum);
}

fn page_crc_matches(page: &[u8]) -> bool {
    page.len() == RECOVERY_PAGE_SIZE && get_u32(page, PAGE_CRC_OFFSET) == Some(page_crc(page))
}

fn page_crc(page: &[u8]) -> u32 {
    crc32c(&[&page[..PAGE_CRC_OFFSET], &[0; 4]])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::assert_golden;

    const TEST_INDEX_SLOTS: u64 = RECOVERY_IMAGE_SLOTS_PER_PAGE * 16;
    const TEST_INDEX_LEN: u64 = RECOVERY_PAGE_SIZE as u64 * 16;
    const TEST_REGION_TABLE_LEN: u64 = RECOVERY_PAGE_SIZE as u64;
    const TEST_IMAGE_FILE_LEN: u64 =
        RECOVERY_IMAGE_INDEX_OFFSET + TEST_INDEX_LEN + TEST_REGION_TABLE_LEN;

    fn id(byte: u8) -> PersistentId {
        PersistentId::from_bytes([byte; 16]).unwrap()
    }

    fn data_superblock() -> DataSuperblock {
        let region_size = 32 * 1024 * 1024;
        let region_count = 128;
        DataSuperblock {
            generation: 7,
            cache_uuid: id(1),
            data_identity: id(2),
            geometry: DataGeometry {
                data_file_len: DataGeometry::expected_file_len(region_size, region_count).unwrap(),
                region_size,
                region_count,
            },
            hash_seed: 0x1234_5678_9abc_def0,
            storage_fingerprint: 0x8877_6655_4433_2211,
        }
    }

    fn image() -> ImageBinding {
        ImageBinding {
            identity: id(3),
            generation: 11,
            file_len: TEST_IMAGE_FILE_LEN,
            slot: 0,
        }
    }

    fn image_header() -> RecoveryImageHeader {
        let image = image();
        let data = data_superblock();
        RecoveryImageHeader {
            cache_uuid: data.cache_uuid,
            data_identity: data.data_identity,
            data_superblock_generation: data.generation,
            hash_seed: data.hash_seed,
            storage_fingerprint: data.storage_fingerprint,
            image_identity: image.identity,
            image_generation: image.generation,
            image_file_len: image.file_len,
            image_slot: image.slot,
            index_slots: TEST_INDEX_SLOTS,
            index_offset: RECOVERY_IMAGE_INDEX_OFFSET,
            index_len: TEST_INDEX_LEN,
            region_table_offset: RECOVERY_IMAGE_INDEX_OFFSET + TEST_INDEX_LEN,
            region_table_len: TEST_REGION_TABLE_LEN,
        }
    }

    fn record(generation: u64, state: SessionState) -> StateRecord {
        StateRecord {
            generation,
            state,
            binding: StateBinding::from_data(
                data_superblock(),
                (state == SessionState::Clean).then_some(image()),
            ),
        }
    }

    #[test]
    fn data_superblock_matches_committed_golden_bytes() {
        let data = data_superblock();
        let data_golden = assert_golden(
            &data.encode().unwrap(),
            include_str!("format_v2/data_superblock.golden"),
        );
        assert_eq!(
            DataSuperblock::probe(&data_golden),
            DataSuperblockProbe::Valid(data)
        );
        // Format v1 fixture is cleanly rejected as Unsupported(1).
        let v1_bytes =
            crate::fixtures::sparse_golden_bytes(include_str!("format_v1/data_superblock.golden"));
        assert_eq!(
            DataSuperblock::probe(&v1_bytes),
            DataSuperblockProbe::Unsupported(1)
        );
    }

    #[test]
    fn clean_state_matches_committed_golden_bytes() {
        let clean = record(19, SessionState::Clean);
        let clean_golden = assert_golden(
            &clean.encode().unwrap(),
            include_str!("format_v2/clean_state.golden"),
        );
        assert_eq!(StateRecord::decode(&clean_golden), Some(clean));
        let v1_bytes =
            crate::fixtures::sparse_golden_bytes(include_str!("format_v1/clean_state.golden"));
        assert_eq!(
            StateRecord::probe(&v1_bytes),
            StateSlotProbe::Unsupported(1)
        );
    }

    #[test]
    fn running_state_with_image_matches_committed_golden_bytes() {
        let running = StateRecord {
            generation: 20,
            state: SessionState::Running,
            binding: StateBinding::from_data(
                data_superblock(),
                Some(ImageBinding { slot: 1, ..image() }),
            ),
        };
        let running_golden = assert_golden(
            &running.encode().unwrap(),
            include_str!("format_v2/running_state_with_image.golden"),
        );
        assert_eq!(StateRecord::decode(&running_golden), Some(running));
    }

    #[test]
    fn recovery_image_header_matches_committed_golden_bytes() {
        let data = data_superblock();
        let header = image_header();
        let image_golden = assert_golden(
            &header.encode().unwrap(),
            include_str!("format_v2/recovery_image_header.golden"),
        );
        assert_eq!(
            RecoveryImageHeader::probe(&image_golden),
            RecoveryImageHeaderProbe::Valid(header)
        );
        assert!(header.matches_data(data));
        assert_eq!(header.image_binding(), image());
        let v1_bytes = crate::fixtures::sparse_golden_bytes(include_str!(
            "format_v1/recovery_image_header.golden"
        ));
        assert_eq!(
            RecoveryImageHeader::probe(&v1_bytes),
            RecoveryImageHeaderProbe::Unsupported(1)
        );

        let mut wrong_data = data;
        wrong_data.generation += 1;
        assert!(!header.matches_data(wrong_data));
    }

    #[test]
    fn data_superblock_probe_rejects_corrupt_truncated_and_reserved_pages() {
        let encoded = data_superblock().encode().unwrap();
        assert_eq!(
            DataSuperblock::probe(&encoded[..2048]),
            DataSuperblockProbe::Truncated
        );

        let mut corrupt = encoded;
        corrupt[64] ^= 1;
        assert_eq!(
            DataSuperblock::probe(&corrupt),
            DataSuperblockProbe::Corrupt
        );

        let mut reserved = data_superblock().encode().unwrap();
        reserved[DATA_RECORD_FORMAT_OFFSET + size_of::<u16>()] = 1;
        write_page_crc(&mut reserved);
        assert!(page_crc_matches(&reserved));
        assert_eq!(
            DataSuperblock::probe(&reserved),
            DataSuperblockProbe::Corrupt
        );

        let mut legacy_hash = data_superblock().encode().unwrap();
        put_u32(&mut legacy_hash, DATA_HASH_ALGORITHM_OFFSET, 0);
        write_page_crc(&mut legacy_hash);
        assert!(page_crc_matches(&legacy_hash));
        assert_eq!(
            DataSuperblock::probe(&legacy_hash),
            DataSuperblockProbe::Corrupt
        );
    }

    #[test]
    fn data_superblock_encode_rejects_unrepresentable_geometry() {
        let mut bad = data_superblock();
        bad.geometry.data_file_len += 4096;
        assert_eq!(bad.encode(), Err(CodecError::DataSuperblock));

        let mut too_many_regions = data_superblock();
        too_many_regions.geometry.region_count = MAX_PACKED_REGION_COUNT + 1;
        too_many_regions.geometry.data_file_len = DataGeometry::expected_file_len(
            too_many_regions.geometry.region_size,
            too_many_regions.geometry.region_count,
        )
        .unwrap();
        assert_eq!(too_many_regions.encode(), Err(CodecError::DataSuperblock));

        let mut oversized_region = data_superblock();
        oversized_region.geometry.region_size = MAX_PACKED_REGION_SIZE + RECOVERY_PAGE_SIZE as u64;
        oversized_region.geometry.data_file_len = DataGeometry::expected_file_len(
            oversized_region.geometry.region_size,
            oversized_region.geometry.region_count,
        )
        .unwrap();
        assert_eq!(oversized_region.encode(), Err(CodecError::DataSuperblock));
    }

    #[test]
    fn state_records_round_trip_all_states() {
        for state in [
            SessionState::Empty,
            SessionState::Running,
            SessionState::Clean,
        ] {
            let expected = record(19, state);
            let encoded = expected.encode().unwrap();
            assert_eq!(StateRecord::decode(&encoded), Some(expected));
        }
    }

    #[test]
    fn recovery_image_header_probe_rejects_corruption() {
        let mut corrupt = image_header().encode().unwrap();
        corrupt[IMAGE_INDEX_SLOTS_OFFSET] ^= 1;
        assert_eq!(
            RecoveryImageHeader::probe(&corrupt),
            RecoveryImageHeaderProbe::Corrupt
        );
    }

    #[test]
    fn recovery_image_header_encode_rejects_invalid_layouts() {
        let mut bad = image_header();
        bad.index_offset += RECOVERY_PAGE_SIZE as u64;
        assert_eq!(bad.encode(), Err(CodecError::RecoveryImageHeader));

        let mut wrong_slot_length = image_header();
        wrong_slot_length.index_len += RECOVERY_PAGE_SIZE as u64;
        wrong_slot_length.region_table_offset += RECOVERY_PAGE_SIZE as u64;
        wrong_slot_length.image_file_len += RECOVERY_PAGE_SIZE as u64;
        assert_eq!(
            wrong_slot_length.encode(),
            Err(CodecError::RecoveryImageHeader)
        );

        let mut trailing_bytes = image_header();
        trailing_bytes.image_file_len += RECOVERY_PAGE_SIZE as u64;
        assert_eq!(
            trailing_bytes.encode(),
            Err(CodecError::RecoveryImageHeader)
        );

        let mut metadata_gap = image_header();
        metadata_gap.region_table_offset += RECOVERY_PAGE_SIZE as u64;
        metadata_gap.image_file_len += RECOVERY_PAGE_SIZE as u64;
        assert_eq!(metadata_gap.encode(), Err(CodecError::RecoveryImageHeader));

        let mut index_only = image_header();
        index_only.region_table_offset = 0;
        index_only.region_table_len = 0;
        index_only.image_file_len = index_only.index_offset + index_only.index_len;
        assert_eq!(index_only.encode(), Err(CodecError::RecoveryImageHeader));
    }

    #[test]
    fn recovery_image_length_is_exact_and_checked() {
        assert_eq!(recovery_image_index_len(0), None);
        assert_eq!(recovery_image_index_len(1), Some(4096));
        assert_eq!(recovery_image_index_len(504), Some(4096));
        assert_eq!(recovery_image_index_len(505), Some(8192));
        assert_eq!(recovery_image_index_len(u64::MAX), None);
    }

    #[test]
    fn clean_requires_an_image_binding() {
        let mut invalid = record(1, SessionState::Running);
        invalid.state = SessionState::Clean;
        assert_eq!(invalid.encode(), Err(CodecError::StateRecord));
    }

    #[test]
    fn latest_valid_ignores_a_torn_or_corrupt_newer_slot() {
        let older = record(8, SessionState::Clean).encode().unwrap();
        let newer = record(9, SessionState::Running).encode().unwrap();
        let mut corrupt = newer;
        corrupt[72] ^= 1;

        for invalid_newer in [&corrupt[..], &newer[..2048]] {
            let selected = latest_state([&older, invalid_newer]).unwrap().unwrap();
            assert_eq!(selected.slot, 0);
            assert_eq!(selected.record.generation, 8);
            assert_eq!(selected.record.state, SessionState::Clean);
        }
    }

    #[test]
    fn latest_valid_uses_monotonic_generation_not_slot_number() {
        let newer = record(42, SessionState::Running).encode().unwrap();
        let older = record(41, SessionState::Clean).encode().unwrap();

        let selected = latest_state([&newer, &older]).unwrap().unwrap();
        assert_eq!(selected.slot, 0);
        assert_eq!(selected.record.generation, 42);
    }

    #[test]
    fn equal_generation_with_different_records_is_ambiguous() {
        let first = record(5, SessionState::Running).encode().unwrap();
        let second = record(5, SessionState::Clean).encode().unwrap();

        assert_eq!(
            latest_state([&first, &second]),
            Err(StateSelectionError::ConflictingGeneration(5))
        );
    }

    #[test]
    fn unsupported_state_version_never_falls_back_to_old_clean() {
        let old_clean = record(7, SessionState::Clean).encode().unwrap();
        let mut unsupported = record(8, SessionState::Running).encode().unwrap();
        put_u16(&mut unsupported, STATE_VERSION_OFFSET, 99);
        write_page_crc(&mut unsupported);

        assert_eq!(
            latest_state([&old_clean, &unsupported]),
            Err(StateSelectionError::UnsupportedVersion {
                slot: 1,
                version: 99,
            })
        );
    }

    #[test]
    fn unsupported_versions_require_an_intact_envelope_checksum() {
        let mut data = data_superblock().encode().unwrap();
        put_u16(&mut data, DATA_VERSION_OFFSET, 99);
        assert_eq!(DataSuperblock::probe(&data), DataSuperblockProbe::Corrupt);
        write_page_crc(&mut data);
        assert_eq!(
            DataSuperblock::probe(&data),
            DataSuperblockProbe::Unsupported(99)
        );

        let mut image = image_header().encode().unwrap();
        put_u16(&mut image, IMAGE_VERSION_OFFSET, 99);
        assert_eq!(
            RecoveryImageHeader::probe(&image),
            RecoveryImageHeaderProbe::Corrupt
        );
        write_page_crc(&mut image);
        assert_eq!(
            RecoveryImageHeader::probe(&image),
            RecoveryImageHeaderProbe::Unsupported(99)
        );

        let mut state = record(8, SessionState::Running).encode().unwrap();
        put_u16(&mut state, STATE_VERSION_OFFSET, 99);
        assert_eq!(StateRecord::probe(&state), StateSlotProbe::Corrupt);
        write_page_crc(&mut state);
        assert_eq!(StateRecord::probe(&state), StateSlotProbe::Unsupported(99));
    }

    #[test]
    fn prepare_next_state_alternates_slots_and_increments_generation() {
        let binding = StateBinding::from_data(data_superblock(), None);
        let first = prepare_next_state(None, SessionState::Running, binding).unwrap();
        assert_eq!(first.slot, 0);
        assert_eq!(first.offset(), 0);
        assert_eq!(first.record.generation, 1);

        let selected = SelectedState {
            slot: first.slot,
            record: first.record,
        };
        let second = prepare_next_state(Some(selected), SessionState::Empty, binding).unwrap();
        assert_eq!(second.slot, 1);
        assert_eq!(second.offset(), RECOVERY_PAGE_SIZE as u64);
        assert_eq!(second.record.generation, 2);
        assert_eq!(StateRecord::decode(&second.page), Some(second.record));
    }

    #[test]
    fn prepare_next_state_rejects_an_invalid_selected_slot() {
        let current = SelectedState {
            slot: 2,
            record: record(10, SessionState::Running),
        };
        assert_eq!(
            prepare_next_state(Some(current), SessionState::Running, current.record.binding),
            Err(PrepareStateError::InvalidSlot(2))
        );
    }

    #[test]
    fn running_barrier_replaces_both_slots_before_open() {
        let old_clean = record(9, SessionState::Clean);
        let old_running = record(8, SessionState::Running);
        let current = SelectedState {
            slot: 0,
            record: old_clean,
        };
        let binding = StateBinding::from_data(data_superblock(), Some(image()));
        let barrier = prepare_running_barrier(Some(current), binding).unwrap();

        assert_eq!(barrier.first.slot, 1);
        assert_eq!(barrier.first.record.generation, 10);
        assert_eq!(barrier.second.slot, 0);
        assert_eq!(barrier.second.record.generation, 11);
        assert_eq!(barrier.first.record.state, SessionState::Running);
        assert_eq!(barrier.second.record.state, SessionState::Running);

        let mut slot0 = barrier.second.page;
        let mut slot1 = barrier.first.page;
        slot0[200] ^= 1;
        let selected = latest_state([&slot0, &slot1]).unwrap().unwrap();
        assert_eq!(selected.record.state, SessionState::Running);

        slot0 = barrier.second.page;
        slot1[201] ^= 1;
        let selected = latest_state([&slot0, &slot1]).unwrap().unwrap();
        assert_eq!(selected.record.state, SessionState::Running);

        // Before either new page reaches storage, the old CLEAN remains safe:
        // this session has not yet admitted mutations.
        let old_clean_page = old_clean.encode().unwrap();
        let old_running_page = old_running.encode().unwrap();
        assert_eq!(
            latest_state([&old_clean_page, &old_running_page])
                .unwrap()
                .unwrap()
                .record
                .state,
            SessionState::Clean
        );
    }

    #[test]
    fn generation_overflow_is_rejected() {
        let selected = SelectedState {
            slot: 1,
            record: record(u64::MAX, SessionState::Running),
        };
        assert_eq!(
            prepare_next_state(
                Some(selected),
                SessionState::Running,
                selected.record.binding
            ),
            Err(PrepareStateError::GenerationExhausted)
        );
    }

    #[test]
    fn clean_match_binds_every_identity_and_generation() {
        let data = data_superblock();
        let image = image();
        let clean = record(23, SessionState::Clean);
        assert!(clean.matches_clean(data, image));

        let mut wrong_data = data;
        wrong_data.data_identity = id(9);
        assert!(!clean.matches_clean(wrong_data, image));

        let mut wrong_image = image;
        wrong_image.generation += 1;
        assert!(!clean.matches_clean(data, wrong_image));

        let mut wrong_config = data;
        wrong_config.storage_fingerprint ^= 1;
        assert!(!clean.matches_clean(wrong_config, image));
    }

    #[test]
    fn clean_image_match_checks_the_complete_identity_triad() {
        let data = data_superblock();
        let clean = record(23, SessionState::Clean);
        let header = image_header();
        assert!(clean_image_matches(
            clean,
            data,
            header,
            TEST_IMAGE_FILE_LEN,
            TEST_INDEX_SLOTS,
        ));
        assert!(!clean_image_matches(
            clean,
            data,
            header,
            TEST_IMAGE_FILE_LEN + 1,
            TEST_INDEX_SLOTS,
        ));
        assert!(!clean_image_matches(
            clean,
            data,
            header,
            TEST_IMAGE_FILE_LEN,
            TEST_INDEX_SLOTS + 1,
        ));
        assert!(!clean_image_matches(
            record(24, SessionState::Running),
            data,
            header,
            TEST_IMAGE_FILE_LEN,
            TEST_INDEX_SLOTS,
        ));
    }

    #[test]
    fn zero_identifiers_are_never_decoded_as_owned_data() {
        assert_eq!(PersistentId::from_bytes([0; 16]), None);

        let mut encoded = data_superblock().encode().unwrap();
        encoded[DATA_CACHE_UUID_OFFSET..DATA_CACHE_UUID_OFFSET + 16].fill(0);
        write_page_crc(&mut encoded);
        assert_eq!(
            DataSuperblock::probe(&encoded),
            DataSuperblockProbe::Corrupt
        );
    }
}
