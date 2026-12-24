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

//! Sealed Region footer entries and trailer codecs.
//!
//! Each Region buffer uses a two-ended layout: 32-byte-aligned records grow
//! upward from offset zero while 16-byte [`FooterEntry`] records grow downward
//! from the 64-byte [`FooterTrailer`] slot at the top of the Region. During
//! reclaim, reading only the footer suffices to invalidate every cold entry in
//! RAM without reading cold payload extents from storage.

use crate::checksum::crc32c;
use crate::codec::get_u16;
use crate::codec::get_u32;
use crate::codec::get_u64;
use crate::codec::put_u16;
use crate::codec::put_u32;
use crate::codec::put_u64;
use crate::region::index::packed::MAX_REGION_OFFSET;
use crate::region::index::packed::PackedLocation;
use crate::region::index::packed::record_size_class_upper_bound;
use crate::region::record::RECORD_ALIGNMENT;

pub const FOOTER_MAGIC: [u8; 8] = *b"CRFTR\0\0\0";
pub const FOOTER_FORMAT_VERSION: u16 = 2;
pub const FOOTER_ENTRY_SIZE: usize = 16;
pub const FOOTER_TRAILER_SIZE: usize = 64;
pub const FOOTER_TOMBSTONE_SIZE_CLASS: u8 = 0;
pub const FOOTER_NO_PREV: u32 = u32::MAX;

const ENTRY_KEY_HASH_OFFSET: usize = 0;
const ENTRY_PACKED_META_OFFSET: usize = 8;
const ENTRY_PREV_INDEX_OFFSET: usize = 12;

const OFFSET_UNITS_MASK: u32 = (1_u32 << 20) - 1;
const SIZE_CLASS_SHIFT: u32 = 20;
const SIZE_CLASS_MASK: u32 = 0xff;
const RESERVED_META_MASK: u32 = 0xf000_0000;

const TRAILER_VERSION_OFFSET: usize = 8;
const TRAILER_FLAGS_OFFSET: usize = 10;
const TRAILER_ENTRY_COUNT_OFFSET: usize = 12;
const TRAILER_REGION_GENERATION_OFFSET: usize = 16;
const TRAILER_DATA_END_OFFSET: usize = 24;
const TRAILER_FOOTER_START_OFFSET: usize = 28;
const TRAILER_PHYSICAL_RECORD_COUNT_OFFSET: usize = 32;
const TRAILER_ENTRIES_CRC_OFFSET: usize = 36;
const TRAILER_RESERVED_START: usize = 40;
const TRAILER_CRC_OFFSET: usize = 60;

/// One 16-byte footer directory entry encoded in explicit little-endian bytes.
///
/// `size_class == 0` encodes a deletion tombstone for `key_hash`. Live entries
/// carry a non-zero index size class (`1..=255`) and a 32-byte-aligned Region
/// offset. `prev_entry_idx` links the in-RAM per-bucket hash chain and is
/// ignored during on-disk reclaim.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FooterEntry {
    pub key_hash: u64,
    pub offset: u32,
    pub size_class: u8,
    pub prev_entry_idx: u32,
}

impl FooterEntry {
    pub fn new_live(
        key_hash: u64,
        offset: u32,
        size_class: u8,
        prev_entry_idx: u32,
    ) -> Option<Self> {
        if size_class == FOOTER_TOMBSTONE_SIZE_CLASS
            || !offset.is_multiple_of(RECORD_ALIGNMENT)
            || offset > MAX_REGION_OFFSET
        {
            return None;
        }
        Some(Self {
            key_hash,
            offset,
            size_class,
            prev_entry_idx,
        })
    }

    pub const fn new_tombstone(key_hash: u64, prev_entry_idx: u32) -> Self {
        Self {
            key_hash,
            offset: 0,
            size_class: FOOTER_TOMBSTONE_SIZE_CLASS,
            prev_entry_idx,
        }
    }

    pub const fn is_tombstone(self) -> bool {
        self.size_class == FOOTER_TOMBSTONE_SIZE_CLASS
    }

    pub fn packed_location(self, region_id: u32) -> Option<PackedLocation> {
        if self.is_tombstone() {
            return None;
        }
        let upper_bound = record_size_class_upper_bound(self.size_class)?;
        PackedLocation::new(region_id, self.offset, upper_bound).ok()
    }

    pub fn encode(self) -> [u8; FOOTER_ENTRY_SIZE] {
        debug_assert!(self.offset.is_multiple_of(RECORD_ALIGNMENT));
        debug_assert!(self.offset <= MAX_REGION_OFFSET);
        debug_assert!(!self.is_tombstone() || self.offset == 0);
        let offset_units = (self.offset / RECORD_ALIGNMENT) & OFFSET_UNITS_MASK;
        let packed_meta = offset_units | (u32::from(self.size_class) << SIZE_CLASS_SHIFT);
        let mut out = [0_u8; FOOTER_ENTRY_SIZE];
        put_u64(&mut out, ENTRY_KEY_HASH_OFFSET, self.key_hash);
        put_u32(&mut out, ENTRY_PACKED_META_OFFSET, packed_meta);
        put_u32(&mut out, ENTRY_PREV_INDEX_OFFSET, self.prev_entry_idx);
        out
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != FOOTER_ENTRY_SIZE {
            return None;
        }
        let key_hash = get_u64(bytes, ENTRY_KEY_HASH_OFFSET)?;
        let packed_meta = get_u32(bytes, ENTRY_PACKED_META_OFFSET)?;
        if packed_meta & RESERVED_META_MASK != 0 {
            return None;
        }
        let offset_units = packed_meta & OFFSET_UNITS_MASK;
        let size_class = ((packed_meta >> SIZE_CLASS_SHIFT) & SIZE_CLASS_MASK) as u8;
        if size_class == FOOTER_TOMBSTONE_SIZE_CLASS && offset_units != 0 {
            return None;
        }
        let prev_entry_idx = get_u32(bytes, ENTRY_PREV_INDEX_OFFSET)?;
        Some(Self {
            key_hash,
            offset: offset_units * RECORD_ALIGNMENT,
            size_class,
            prev_entry_idx,
        })
    }
}

/// 64-byte checksummed trailer terminating every footer-backed Region.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FooterTrailer {
    pub entry_count: u32,
    pub region_generation: u64,
    pub data_end_offset: u32,
    pub footer_start_offset: u32,
    pub physical_record_count: u32,
    pub entries_crc32c: u32,
}

impl FooterTrailer {
    pub fn footer_len(self) -> Option<u32> {
        let entries_len = u64::from(self.entry_count).checked_mul(FOOTER_ENTRY_SIZE as u64)?;
        let total = entries_len.checked_add(FOOTER_TRAILER_SIZE as u64)?;
        u32::try_from(total).ok()
    }

    pub fn used_offset(self) -> Option<u64> {
        let footer_len = u64::from(self.footer_len()?);
        u64::from(self.footer_start_offset).checked_add(footer_len)
    }

    pub fn is_valid(self) -> bool {
        self.region_generation != 0
            && self.data_end_offset.is_multiple_of(RECORD_ALIGNMENT)
            && self.data_end_offset <= self.footer_start_offset
            && self.physical_record_count <= self.entry_count
            && self.footer_len().is_some()
            && self.used_offset().is_some()
    }

    pub fn encode(self) -> Option<[u8; FOOTER_TRAILER_SIZE]> {
        if !self.is_valid() {
            return None;
        }
        let mut out = [0_u8; FOOTER_TRAILER_SIZE];
        out[..FOOTER_MAGIC.len()].copy_from_slice(&FOOTER_MAGIC);
        put_u16(&mut out, TRAILER_VERSION_OFFSET, FOOTER_FORMAT_VERSION);
        put_u16(&mut out, TRAILER_FLAGS_OFFSET, 0);
        put_u32(&mut out, TRAILER_ENTRY_COUNT_OFFSET, self.entry_count);
        put_u64(
            &mut out,
            TRAILER_REGION_GENERATION_OFFSET,
            self.region_generation,
        );
        put_u32(&mut out, TRAILER_DATA_END_OFFSET, self.data_end_offset);
        put_u32(
            &mut out,
            TRAILER_FOOTER_START_OFFSET,
            self.footer_start_offset,
        );
        put_u32(
            &mut out,
            TRAILER_PHYSICAL_RECORD_COUNT_OFFSET,
            self.physical_record_count,
        );
        put_u32(&mut out, TRAILER_ENTRIES_CRC_OFFSET, self.entries_crc32c);
        let checksum = trailer_crc(&out);
        put_u32(&mut out, TRAILER_CRC_OFFSET, checksum);
        Some(out)
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != FOOTER_TRAILER_SIZE {
            return None;
        }
        if bytes[..FOOTER_MAGIC.len()] != FOOTER_MAGIC {
            return None;
        }
        if get_u32(bytes, TRAILER_CRC_OFFSET) != Some(trailer_crc(bytes)) {
            return None;
        }
        if get_u16(bytes, TRAILER_VERSION_OFFSET) != Some(FOOTER_FORMAT_VERSION)
            || get_u16(bytes, TRAILER_FLAGS_OFFSET) != Some(0)
            || bytes[TRAILER_RESERVED_START..TRAILER_CRC_OFFSET]
                .iter()
                .any(|byte| *byte != 0)
        {
            return None;
        }
        let trailer = Self {
            entry_count: get_u32(bytes, TRAILER_ENTRY_COUNT_OFFSET)?,
            region_generation: get_u64(bytes, TRAILER_REGION_GENERATION_OFFSET)?,
            data_end_offset: get_u32(bytes, TRAILER_DATA_END_OFFSET)?,
            footer_start_offset: get_u32(bytes, TRAILER_FOOTER_START_OFFSET)?,
            physical_record_count: get_u32(bytes, TRAILER_PHYSICAL_RECORD_COUNT_OFFSET)?,
            entries_crc32c: get_u32(bytes, TRAILER_ENTRIES_CRC_OFFSET)?,
        };
        trailer.is_valid().then_some(trailer)
    }
}

/// Validates a footer length recorded in
/// [`RegionMetadataRecord`](crate::region::recovery::metadata::RegionMetadataRecord).
pub const fn is_valid_footer_len(
    used_offset: u64,
    physical_record_count: u64,
    footer_len: u32,
) -> bool {
    if footer_len == 0 {
        return used_offset == 0 || physical_record_count == 1;
    }
    let len = footer_len as u64;
    len >= FOOTER_TRAILER_SIZE as u64
        && len <= used_offset
        && (len - FOOTER_TRAILER_SIZE as u64).is_multiple_of(FOOTER_ENTRY_SIZE as u64)
}

fn trailer_crc(bytes: &[u8]) -> u32 {
    crc32c(&[&bytes[..TRAILER_CRC_OFFSET], &[0; 4]])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn footer_entry_round_trips_live_and_tombstone_forms() {
        let live = FooterEntry::new_live(0x1234_5678_9abc_def0, 4096, 17, 42).unwrap();
        assert!(!live.is_tombstone());
        let encoded = live.encode();
        assert_eq!(FooterEntry::decode(&encoded), Some(live));
        let location = live.packed_location(3).unwrap();
        assert_eq!(location.region_id(), 3);
        assert_eq!(location.offset(), 4096);
        assert_eq!(location.index_size_class(), 17);

        let tombstone = FooterEntry::new_tombstone(0xfedc_ba98_7654_3210, FOOTER_NO_PREV);
        assert!(tombstone.is_tombstone());
        assert_eq!(tombstone.packed_location(3), None);
        assert_eq!(FooterEntry::decode(&tombstone.encode()), Some(tombstone));

        // Reserved top bits in packed_meta must be rejected.
        let mut bad = encoded;
        bad[11] |= 0x10;
        assert_eq!(FooterEntry::decode(&bad), None);

        // Tombstone with non-zero offset must be rejected.
        let mut bad_tomb = tombstone.encode();
        bad_tomb[8] = 1;
        assert_eq!(FooterEntry::decode(&bad_tomb), None);
    }

    #[test]
    fn footer_trailer_round_trips_and_rejects_corruption() {
        let trailer = FooterTrailer {
            entry_count: 10,
            region_generation: 7,
            data_end_offset: 1024,
            footer_start_offset: 4096 - 64 - 160,
            physical_record_count: 9,
            entries_crc32c: 0xdead_beef,
        };
        assert_eq!(trailer.footer_len(), Some(224));
        assert_eq!(trailer.used_offset(), Some(4096));
        let encoded = trailer.encode().unwrap();
        assert_eq!(FooterTrailer::decode(&encoded), Some(trailer));

        let mut corrupt = encoded;
        corrupt[20] ^= 1;
        assert_eq!(FooterTrailer::decode(&corrupt), None);

        let mut wrong_version = encoded;
        put_u16(&mut wrong_version, TRAILER_VERSION_OFFSET, 1);
        let crc = trailer_crc(&wrong_version);
        put_u32(&mut wrong_version, TRAILER_CRC_OFFSET, crc);
        assert_eq!(FooterTrailer::decode(&wrong_version), None);

        let mut non_zero_reserved = encoded;
        non_zero_reserved[TRAILER_RESERVED_START] = 1;
        let crc = trailer_crc(&non_zero_reserved);
        put_u32(&mut non_zero_reserved, TRAILER_CRC_OFFSET, crc);
        assert_eq!(FooterTrailer::decode(&non_zero_reserved), None);
    }
}
