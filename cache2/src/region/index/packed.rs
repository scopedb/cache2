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

//! Shared packed-location and index-entry primitives for the index.

use std::error;
use std::fmt;

const REGION_BITS: u32 = 20;
const OFFSET_BITS: u32 = 20;
const RECORD_LEN_BITS: u32 = 20;

const REGION_SHIFT: u32 = 0;
const OFFSET_SHIFT: u32 = REGION_SHIFT + REGION_BITS;
const RECORD_LEN_SHIFT: u32 = OFFSET_SHIFT + OFFSET_BITS;

const REGION_MASK: u64 = (1_u64 << REGION_BITS) - 1;
const OFFSET_MASK: u64 = (1_u64 << OFFSET_BITS) - 1;
const RECORD_LEN_MASK: u64 = (1_u64 << RECORD_LEN_BITS) - 1;

const OFFSET_ALIGNMENT: u32 = 32;
const RECORD_LEN_ALIGNMENT: u32 = 32;

const EXACT_SIZE_CLASS_UNITS: u32 = 32;
const TRANSITION_SIZE_CLASS_UNITS: u32 = 64;
const TRANSITION_SIZE_CLASS_STEPS: u32 = 13;
const LOG_SIZE_CLASS_FIRST_CODE: u32 = 46;
const LOG_SIZE_CLASS_FIRST_EXPONENT: u32 = 6;
const LOG_SIZE_CLASS_STEPS: u32 = 15;
const PAGE_ALIGNED_SIZE_CLASS_FIRST_CODE: u32 = 121;
const PAGE_ALIGNED_SIZE_CLASS_FIRST_EXPONENT: u32 = 11;
const PAGE_ALIGNED_SIZE_CLASS_FIRST_PAGES: u32 = 16;
const PAGE_ALIGNED_SIZE_CLASS_OCTAVES: u32 = 9;
const PAGE_ALIGNED_SIZE_CLASS_BYTES: u32 = 4096;
const PAGE_ALIGNED_SIZE_CLASS_THRESHOLD_UNITS: u32 = 2048;
const GEOM_STEP_Q16: [u32; 14] = [
    3326, 6822, 10494, 14353, 18408, 22669, 27146, 31850, 36793, 41987, 47445, 53179, 59205, 65536,
];
const RECORD_SIZE_CLASS_UPPER_BOUNDS: [u32; 256] = build_record_size_class_upper_bounds();

const MAX_REGION_ID: u32 = REGION_MASK as u32;
pub const MAX_REGION_OFFSET: u32 = (OFFSET_MASK as u32) * OFFSET_ALIGNMENT;
pub const MAX_RECORD_LEN: u32 = (RECORD_LEN_MASK as u32 + 1) * RECORD_LEN_ALIGNMENT;
pub const MAX_PACKED_REGION_COUNT: u32 = MAX_REGION_ID + 1;
pub const MAX_PACKED_REGION_SIZE: u64 = MAX_REGION_OFFSET as u64 + OFFSET_ALIGNMENT as u64;
pub const INDEX_CANDIDATES: usize = 4;
pub const MAX_INDEX_PARTITIONS: usize = 4096;

/// A record location packed into one machine word.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct PackedLocation(u64);

impl PackedLocation {
    pub fn new(region_id: u32, offset: u32, record_len: u32) -> Result<Self, PackedLocationError> {
        if region_id > MAX_REGION_ID {
            return Err(PackedLocationError::RegionOutOfRange);
        }
        if !offset.is_multiple_of(OFFSET_ALIGNMENT) {
            return Err(PackedLocationError::OffsetUnaligned);
        }
        if offset > MAX_REGION_OFFSET {
            return Err(PackedLocationError::OffsetOutOfRange);
        }
        if record_len == 0 {
            return Err(PackedLocationError::RecordLengthZero);
        }
        if !record_len.is_multiple_of(RECORD_LEN_ALIGNMENT) {
            return Err(PackedLocationError::RecordLengthUnaligned);
        }
        if record_len > MAX_RECORD_LEN {
            return Err(PackedLocationError::RecordLengthOutOfRange);
        }

        let offset_units = u64::from(offset / OFFSET_ALIGNMENT);
        let record_len_units = u64::from(record_len / RECORD_LEN_ALIGNMENT - 1);
        Ok(Self(
            u64::from(region_id)
                | (offset_units << OFFSET_SHIFT)
                | (record_len_units << RECORD_LEN_SHIFT),
        ))
    }

    #[cfg(test)]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    #[cfg(any(test, feature = "benchmarking"))]
    pub const fn raw(self) -> u64 {
        self.0
    }

    pub const fn region_id(self) -> u32 {
        ((self.0 >> REGION_SHIFT) & REGION_MASK) as u32
    }

    pub const fn offset(self) -> u32 {
        (((self.0 >> OFFSET_SHIFT) & OFFSET_MASK) as u32) * OFFSET_ALIGNMENT
    }

    pub const fn record_len(self) -> u32 {
        ((((self.0 >> RECORD_LEN_SHIFT) & RECORD_LEN_MASK) as u32) + 1) * RECORD_LEN_ALIGNMENT
    }

    pub fn index_size_class(self) -> u8 {
        record_size_class(self.record_len())
            .expect("a valid packed location always has an index size class")
    }

    /// Smallest aligned record that could have produced this footer size class.
    pub fn index_size_class_min_len(self) -> u32 {
        let previous = usize::from(self.index_size_class()) - 1;
        RECORD_SIZE_CLASS_UPPER_BOUNDS[previous] + RECORD_LEN_ALIGNMENT
    }

    pub fn index_equivalent(self, other: Self) -> bool {
        self.region_id() == other.region_id()
            && self.offset() == other.offset()
            && self.index_size_class() == other.index_size_class()
    }
}

/// Encodes one exact 32-byte unit count into the smallest representable upper
/// bound. Sizes through 1 KiB remain exact; classes above 64 KiB (`121..=255`)
/// align strictly to 4 KiB page boundaries while keeping over-read below 7%
/// across the complete 32 MiB Region limit.
pub fn record_size_class(record_len: u32) -> Option<u8> {
    if record_len == 0
        || record_len > MAX_RECORD_LEN
        || !record_len.is_multiple_of(RECORD_LEN_ALIGNMENT)
    {
        return None;
    }
    let units = record_len / RECORD_LEN_ALIGNMENT;
    let code = if units <= EXACT_SIZE_CLASS_UNITS {
        units
    } else if units <= TRANSITION_SIZE_CLASS_UNITS {
        let step = ((units - EXACT_SIZE_CLASS_UNITS - 1) * TRANSITION_SIZE_CLASS_STEPS
            / EXACT_SIZE_CLASS_UNITS)
            + 1;
        EXACT_SIZE_CLASS_UNITS + step
    } else if units <= PAGE_ALIGNED_SIZE_CLASS_THRESHOLD_UNITS {
        let exponent = u32::BITS - 1 - (units - 1).leading_zeros();
        let base = 1_u32 << exponent;
        let step = ((units - base - 1) * LOG_SIZE_CLASS_STEPS / base) + 1;
        LOG_SIZE_CLASS_FIRST_CODE
            + (exponent - LOG_SIZE_CLASS_FIRST_EXPONENT) * LOG_SIZE_CLASS_STEPS
            + step
            - 1
    } else {
        let exponent = u32::BITS - 1 - (units - 1).leading_zeros();
        let octave = exponent - PAGE_ALIGNED_SIZE_CLASS_FIRST_EXPONENT;
        let base_code =
            (PAGE_ALIGNED_SIZE_CLASS_FIRST_CODE + octave * LOG_SIZE_CLASS_STEPS) as usize;
        let slice =
            &RECORD_SIZE_CLASS_UPPER_BOUNDS[base_code..base_code + LOG_SIZE_CLASS_STEPS as usize];
        let offset = slice.partition_point(|&upper| upper < record_len);
        debug_assert!(offset < slice.len());
        (base_code + offset) as u32
    };
    u8::try_from(code).ok()
}

pub fn record_size_class_upper_bound(class: u8) -> Option<u32> {
    let upper = RECORD_SIZE_CLASS_UPPER_BOUNDS[usize::from(class)];
    (upper != 0).then_some(upper)
}

const fn build_record_size_class_upper_bounds() -> [u32; 256] {
    let mut bounds = [0_u32; 256];
    let mut class = 1_u32;
    while class < PAGE_ALIGNED_SIZE_CLASS_FIRST_CODE {
        let units = if class <= EXACT_SIZE_CLASS_UNITS {
            class
        } else if class < LOG_SIZE_CLASS_FIRST_CODE {
            let step = class - EXACT_SIZE_CLASS_UNITS;
            EXACT_SIZE_CLASS_UNITS
                + (step * EXACT_SIZE_CLASS_UNITS).div_ceil(TRANSITION_SIZE_CLASS_STEPS)
        } else {
            let ordinal = class - LOG_SIZE_CLASS_FIRST_CODE;
            let exponent = LOG_SIZE_CLASS_FIRST_EXPONENT + ordinal / LOG_SIZE_CLASS_STEPS;
            let step = ordinal % LOG_SIZE_CLASS_STEPS + 1;
            let base = 1_u32 << exponent;
            base + (step * base).div_ceil(LOG_SIZE_CLASS_STEPS)
        };
        bounds[class as usize] = units * RECORD_LEN_ALIGNMENT;
        class += 1;
    }

    let mut octave = 0_u32;
    while octave < PAGE_ALIGNED_SIZE_CLASS_OCTAVES {
        let base_p = PAGE_ALIGNED_SIZE_CLASS_FIRST_PAGES << octave;
        let mut prev_p = base_p;
        let mut step = 0_u32;
        while step < LOG_SIZE_CLASS_STEPS {
            let pages = if step == 0 {
                base_p + 1
            } else if step == LOG_SIZE_CLASS_STEPS - 1 {
                2 * base_p
            } else {
                let geom = base_p + ((base_p * GEOM_STEP_Q16[(step - 1) as usize] + 32_768) >> 16);
                if prev_p + 1 > geom { prev_p + 1 } else { geom }
            };
            let code = PAGE_ALIGNED_SIZE_CLASS_FIRST_CODE + octave * LOG_SIZE_CLASS_STEPS + step;
            bounds[code as usize] = pages * PAGE_ALIGNED_SIZE_CLASS_BYTES;
            prev_p = pages;
            step += 1;
        }
        octave += 1;
    }
    bounds
}

impl fmt::Debug for PackedLocation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PackedLocation")
            .field("region_id", &self.region_id())
            .field("offset", &self.offset())
            .field("record_len", &self.record_len())
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PackedLocationError {
    RegionOutOfRange,
    OffsetUnaligned,
    OffsetOutOfRange,
    RecordLengthZero,
    RecordLengthUnaligned,
    RecordLengthOutOfRange,
}

impl fmt::Display for PackedLocationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::RegionOutOfRange => "region id does not fit in 20 bits",
            Self::OffsetUnaligned => "region offset is not 32-byte aligned",
            Self::OffsetOutOfRange => "region offset does not fit in 20 units",
            Self::RecordLengthZero => "record length must be non-zero",
            Self::RecordLengthUnaligned => "record length is not 32-byte aligned",
            Self::RecordLengthOutOfRange => "record length does not fit in 20 units",
        })
    }
}

impl error::Error for PackedLocationError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IndexEntry {
    pub location: PackedLocation,
}

/// Stable power-of-two partition routing for persisted index layouts.
pub fn index_partition_for(hash: u64, partition_count: usize) -> usize {
    debug_assert!(partition_count.is_power_of_two());
    if partition_count == 1 {
        return 0;
    }
    let partition_bits = partition_count.trailing_zeros();
    (mix_for_partition(hash) >> (u64::BITS - partition_bits)) as usize
}

fn mix_for_partition(mut hash: u64) -> u64 {
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(0xff51_afd7_ed55_8ccd);
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    hash ^ (hash >> 33)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packed_location_round_trips_boundaries() {
        for (region, offset, len) in [
            (0, 0, 32),
            (MAX_REGION_ID, MAX_REGION_OFFSET, MAX_RECORD_LEN),
        ] {
            let location = PackedLocation::new(region, offset, len).unwrap();
            assert_eq!(PackedLocation::from_raw(location.raw()), location);
            assert_eq!(location.region_id(), region);
            assert_eq!(location.offset(), offset);
            assert_eq!(location.record_len(), len);
        }
    }

    #[test]
    fn index_size_classes_are_monotonic_upper_bounds() {
        let mut previous_class = 0;
        let mut previous_upper = 0;
        for units in 1..=RECORD_LEN_MASK as u32 + 1 {
            let record_len = units * RECORD_LEN_ALIGNMENT;
            let class = record_size_class(record_len).unwrap();
            let upper = record_size_class_upper_bound(class).unwrap();
            assert!(class >= previous_class);
            assert!(upper >= record_len);
            assert!(upper >= previous_upper);
            assert_eq!(record_size_class(upper), Some(class));
            if class != previous_class {
                let footer_location = PackedLocation::new(0, 0, upper).unwrap();
                assert_eq!(footer_location.index_size_class_min_len(), record_len);
            }
            if record_len <= 1024 {
                assert_eq!(upper, record_len);
            } else {
                assert!(
                    u64::from(upper) * 100 < u64::from(record_len) * 107,
                    "record_len={record_len}, upper={upper}, class={class}"
                );
            }
            previous_class = class;
            previous_upper = upper;
        }
        assert_eq!(previous_class, u8::MAX);
        assert_eq!(previous_upper, MAX_RECORD_LEN);
        assert_eq!(record_size_class(0), None);
        assert_eq!(record_size_class_upper_bound(0), None);
    }

    #[test]
    fn large_size_classes_are_page_aligned_and_fit_power_of_two_payloads() {
        for class in 120_u8..=u8::MAX {
            let upper = record_size_class_upper_bound(class).unwrap();
            assert_eq!(
                upper % PAGE_ALIGNED_SIZE_CLASS_BYTES,
                0,
                "class {class} upper bound {upper} must be 4 KiB aligned"
            );
        }
        for octave in 0_u32..PAGE_ALIGNED_SIZE_CLASS_OCTAVES {
            let base_p = PAGE_ALIGNED_SIZE_CLASS_FIRST_PAGES << octave;
            let payload_bytes = base_p * PAGE_ALIGNED_SIZE_CLASS_BYTES;
            // Value of exact power-of-two size + 48B header + small key (64B total overhead).
            let record_len = payload_bytes + 64;
            let class = record_size_class(record_len).unwrap();
            let upper = record_size_class_upper_bound(class).unwrap();
            assert_eq!(
                class,
                (PAGE_ALIGNED_SIZE_CLASS_FIRST_CODE + octave * LOG_SIZE_CLASS_STEPS) as u8
            );
            assert_eq!(upper, (base_p + 1) * PAGE_ALIGNED_SIZE_CLASS_BYTES);
        }
    }
}
