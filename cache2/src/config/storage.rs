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

//! Persistent layout construction and disk accounting.

use std::io;

#[cfg(test)]
use crate::CacheConfig;
use crate::config::StorageLayout;
use crate::config::invalid_config;
#[cfg(test)]
use crate::config::runtime::RuntimeOptions;
use crate::error::Error;
use crate::error::ErrorOperation;
use crate::error::from_io;
use crate::io::file::DIRECT_IO_ALIGNMENT;
use crate::region::footer::FOOTER_ENTRY_SIZE;
use crate::region::footer::FOOTER_TRAILER_SIZE;
use crate::region::index::packed::MAX_PACKED_REGION_COUNT;
use crate::region::index::packed::MAX_PACKED_REGION_SIZE;
use crate::region::index::storage::IndexStorageError;
use crate::region::index::storage::validated_index_partition_ranges;
use crate::region::record::MAX_KEY_SIZE;
use crate::region::record::PAGE_ALIGN_RECORD_THRESHOLD;
use crate::region::record::RECORD_ALIGNMENT;
use crate::region::record::RECORD_HEADER_SIZE;
use crate::region::recovery::DataGeometry;
use crate::region::recovery::KEY_HASH_ALGORITHM_XXH3_64;
use crate::region::recovery::RECOVERY_IMAGE_INDEX_OFFSET;
use crate::region::recovery::STATE_FILE_SIZE;
use crate::region::recovery::metadata::region_metadata_encoded_len;
use crate::region::recovery::recovery_image_index_len;

pub const DEFAULT_REGION_SIZE: u64 = 32 * 1024 * 1024;
pub const DEFAULT_AVG_KEY_BYTES: usize = 32;
pub const DEFAULT_AVG_VALUE_BYTES: usize = 16 * 1024;
pub const KEY_HASH_SEED: u64 = 0x6a09_e667_f3bc_c909;
pub const MIN_INDEX_SLOTS: usize = 8;
const STORAGE_FINGERPRINT_SCHEMA: u64 = 5;

/// Computes the Format v2 32-byte-aligned record size and effective data-area
/// stride (4 KiB page-aligned when `record_bytes >= 64 KiB`).
pub fn format_v2_record_stride(
    avg_key_bytes: usize,
    avg_value_bytes: usize,
) -> io::Result<(u64, u64)> {
    if avg_key_bytes > MAX_KEY_SIZE {
        return Err(invalid_config("average key size exceeds 4 KiB"));
    }
    let key_bytes =
        u64::try_from(avg_key_bytes).map_err(|_| invalid_config("average key size overflow"))?;
    let value_bytes = u64::try_from(avg_value_bytes)
        .map_err(|_| invalid_config("average value size overflow"))?;
    let raw = (RECORD_HEADER_SIZE as u64)
        .checked_add(key_bytes)
        .and_then(|bytes| bytes.checked_add(value_bytes))
        .ok_or_else(|| invalid_config("average record size overflow"))?;
    let record_bytes = raw
        .checked_next_multiple_of(u64::from(RECORD_ALIGNMENT))
        .ok_or_else(|| invalid_config("average record size overflow"))?;
    let data_stride = if record_bytes >= u64::from(PAGE_ALIGN_RECORD_THRESHOLD) {
        record_bytes
            .checked_next_multiple_of(DIRECT_IO_ALIGNMENT as u64)
            .ok_or_else(|| invalid_config("aligned record stride overflow"))?
    } else {
        record_bytes
    };
    Ok((record_bytes, data_stride))
}

/// Estimates how many Format v2 records physically fit in one Region, accounting
/// for the 64-byte footer trailer, 16-byte footer entries, 4 KiB start alignment
/// at `>= 64 KiB` (including the final record's unpadded tail slack), and the
/// single-record footerless boundary.
pub const fn estimate_region_entries(
    region_size_bytes: u64,
    record_bytes: u64,
    data_stride: u64,
) -> u64 {
    if record_bytes > region_size_bytes {
        return 0;
    }
    if region_size_bytes < FOOTER_TRAILER_SIZE as u64 {
        return 1;
    }
    let tail_slack = data_stride.saturating_sub(record_bytes);
    let numerator = (region_size_bytes - FOOTER_TRAILER_SIZE as u64).saturating_add(tail_slack);
    let entry_span = data_stride.saturating_add(FOOTER_ENTRY_SIZE as u64);
    if entry_span == 0 {
        return 0;
    }
    let with_footer = numerator / entry_span;
    if with_footer == 0 { 1 } else { with_footer }
}

/// Inputs for a persistent L2 layout, checked by [`Self::build`].
///
/// Start with [`Self::new`] or [`Self::with_entry_size`] and assign the fields
/// to customize before building.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageOptions {
    /// Total Region capacity, excluding file headers, state, and recovery images.
    /// Must contain at least two Regions and be an exact multiple of their size.
    pub capacity_bytes: u64,
    /// Bytes per Region, in 4 KiB multiples through 32 MiB. Each encoded record
    /// must fit in one Region. Defaults to 32 MiB.
    pub region_size_bytes: u64,
    /// Expected simultaneously live keys. The index reserves two slots per key,
    /// with a minimum of eight slots. When `None`, [`Self::build`] estimates the
    /// physical Format v2 entry density from [`Self::avg_key_bytes`],
    /// [`Self::avg_value_bytes`], [`Self::region_size_bytes`], and
    /// [`Self::capacity_bytes`]. If both size hints are omitted and the
    /// default record exceeds a Region, the estimate is one entry per Region.
    pub expected_entries: Option<usize>,
    /// Optional expected average key size in bytes (at most 4 KiB) used when
    /// [`Self::expected_entries`] is `None`. Defaults to 32 bytes when `None`.
    pub avg_key_bytes: Option<usize>,
    /// Optional expected average value size in bytes used when
    /// [`Self::expected_entries`] is `None`. Defaults to 16 KiB when `None`.
    pub avg_value_bytes: Option<usize>,
}

impl StorageOptions {
    /// Selects a Region capacity with default Region and Format v2 index sizing.
    pub const fn new(capacity_bytes: u64) -> Self {
        Self {
            capacity_bytes,
            region_size_bytes: DEFAULT_REGION_SIZE,
            expected_entries: None,
            avg_key_bytes: None,
            avg_value_bytes: None,
        }
    }

    /// Selects a Region capacity and explicit average key and value sizes for
    /// Format v2 physical density index estimation.
    pub const fn with_entry_size(
        capacity_bytes: u64,
        avg_key_bytes: usize,
        avg_value_bytes: usize,
    ) -> Self {
        Self {
            capacity_bytes,
            region_size_bytes: DEFAULT_REGION_SIZE,
            expected_entries: None,
            avg_key_bytes: Some(avg_key_bytes),
            avg_value_bytes: Some(avg_value_bytes),
        }
    }

    /// Checks the inputs and computes an immutable layout without opening files.
    ///
    /// Use [`StorageLayout::peak_disk_bytes`] to compare a candidate with a disk
    /// budget, then pass the chosen layout to [`CacheConfig::new`](crate::CacheConfig::new).
    ///
    /// # Errors
    ///
    /// Returns [`ErrorOperation::BuildStorage`] if the geometry or index cannot
    /// be represented, an explicit average entry size exceeds the Region size,
    /// disk accounting overflows, or bounded layout allocation fails.
    pub fn build(self) -> Result<StorageLayout, Error> {
        let build = || {
            let region_count = validate_geometry(self.capacity_bytes, self.region_size_bytes)?;
            let entries = match self.expected_entries {
                Some(entries) => entries,
                None => {
                    let explicit_entry_size =
                        self.avg_key_bytes.is_some() || self.avg_value_bytes.is_some();
                    let avg_key_bytes = self.avg_key_bytes.unwrap_or(DEFAULT_AVG_KEY_BYTES);
                    let avg_value_bytes = self.avg_value_bytes.unwrap_or(DEFAULT_AVG_VALUE_BYTES);
                    let (record_bytes, data_stride) =
                        format_v2_record_stride(avg_key_bytes, avg_value_bytes)?;
                    let per_region =
                        estimate_region_entries(self.region_size_bytes, record_bytes, data_stride);
                    if per_region == 0 && explicit_entry_size {
                        return Err(invalid_config("average encoded record exceeds Region size"));
                    }
                    let total = u64::from(region_count)
                        .checked_mul(per_region.max(1))
                        .ok_or_else(|| invalid_config("expected entries overflow"))?;
                    usize::try_from(total)
                        .map_err(|_| invalid_config("expected entries do not fit usize"))?
                }
            };
            let index_slots = entries
                .checked_mul(2)
                .ok_or_else(|| invalid_config("index slot count overflow"))?
                .max(MIN_INDEX_SLOTS);
            StorageLayout::new(self.capacity_bytes, self.region_size_bytes, index_slots)
        };
        build().map_err(|error| from_io(ErrorOperation::BuildStorage, error))
    }
}

fn validate_geometry(capacity_bytes: u64, region_size_bytes: u64) -> io::Result<u32> {
    if region_size_bytes == 0
        || region_size_bytes > MAX_PACKED_REGION_SIZE
        || !region_size_bytes.is_multiple_of(4096)
        || capacity_bytes == 0
        || !capacity_bytes.is_multiple_of(region_size_bytes)
    {
        return Err(invalid_config(
            "capacity must be a non-zero multiple of an aligned representable Region size",
        ));
    }
    let region_count = u32::try_from(capacity_bytes / region_size_bytes)
        .ok()
        .filter(|count| *count <= MAX_PACKED_REGION_COUNT)
        .ok_or_else(|| invalid_config("cache Region count is not representable"))?;
    if region_count < 2 {
        return Err(invalid_config("cache requires at least two Regions"));
    }
    Ok(region_count)
}

impl StorageLayout {
    pub(crate) fn new(
        capacity_bytes: u64,
        region_size_bytes: u64,
        index_slots: usize,
    ) -> io::Result<Self> {
        let region_count = validate_geometry(capacity_bytes, region_size_bytes)?;
        if index_slots < MIN_INDEX_SLOTS {
            return Err(invalid_config("index slots must be at least 8"));
        }
        let data_file_len = DataGeometry::expected_file_len(region_size_bytes, region_count)
            .ok_or_else(|| invalid_config("cache data length overflow"))?;
        let geometry = DataGeometry {
            data_file_len,
            region_size: region_size_bytes,
            region_count,
        };
        Ok(Self {
            geometry,
            index_slots,
            fingerprint: fingerprint(geometry, index_slots, u64::from(KEY_HASH_ALGORITHM_XXH3_64)),
            peak_disk_bytes: disk_peak_bytes(geometry, index_slots)?,
        })
    }
}

fn disk_peak_bytes(geometry: DataGeometry, index_slots: usize) -> io::Result<u64> {
    let image_slots = u64::try_from(index_slots)
        .map_err(|_| invalid_config("index capacity does not fit u64"))?;
    let index_len = recovery_image_index_len(image_slots)
        .ok_or_else(|| invalid_config("index image length overflow"))?;
    let partition_count = u32::try_from(
        validated_index_partition_ranges(index_slots)
            .map_err(index_layout_error)?
            .len(),
    )
    .map_err(|_| invalid_config("index partition count does not fit u32"))?;
    let metadata_len = region_metadata_encoded_len(geometry.region_count, partition_count)
        .ok_or_else(|| invalid_config("Region metadata length overflow"))?;
    let image_len = RECOVERY_IMAGE_INDEX_OFFSET
        .checked_add(index_len)
        .and_then(|bytes| bytes.checked_add(metadata_len))
        .ok_or_else(|| invalid_config("recovery image length overflow"))?;
    geometry
        .data_file_len
        .checked_add(STATE_FILE_SIZE as u64)
        .and_then(|bytes| bytes.checked_add(image_len.checked_mul(2)?))
        .ok_or_else(|| invalid_config("peak disk usage overflow"))
}

fn fingerprint(geometry: DataGeometry, index_slots: usize, hash_algorithm_id: u64) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for value in [
        STORAGE_FINGERPRINT_SCHEMA,
        geometry.data_file_len,
        geometry.region_size,
        u64::from(geometry.region_count),
        index_slots as u64,
        KEY_HASH_SEED,
        hash_algorithm_id,
    ] {
        for byte in value.to_le_bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x100_0000_01b3);
        }
    }
    hash.max(1)
}

fn index_layout_error(error: IndexStorageError) -> io::Error {
    match error {
        IndexStorageError::Io(error) => error,
        error => io::Error::new(io::ErrorKind::InvalidInput, error),
    }
}

#[cfg(test)]
pub fn cache_config(
    geometry: DataGeometry,
    index_slots: usize,
    runtime: RuntimeOptions,
) -> CacheConfig {
    let storage = StorageLayout::new(
        geometry.region_size * u64::from(geometry.region_count),
        geometry.region_size,
        index_slots,
    )
    .expect("test storage layout must be valid");
    CacheConfig::new(storage, runtime).expect("test configuration must be valid")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::region::recovery::DataSuperblock;
    use crate::region::recovery::PersistentId;

    #[test]
    fn constructed_layouts_encode_at_format_boundaries() {
        for (region_size, region_count) in
            [(4096, 2), (MAX_PACKED_REGION_SIZE, MAX_PACKED_REGION_COUNT)]
        {
            let mut storage = StorageOptions::new(region_size * u64::from(region_count));
            storage.region_size_bytes = region_size;
            let storage = storage.build().unwrap();
            let data = DataSuperblock {
                generation: 1,
                cache_uuid: PersistentId::from_bytes([1; 16]).unwrap(),
                data_identity: PersistentId::from_bytes([2; 16]).unwrap(),
                geometry: storage.geometry,
                hash_seed: KEY_HASH_SEED,
                storage_fingerprint: storage.fingerprint,
            };
            assert!(data.encode().is_ok());
            assert_ne!(
                storage.fingerprint,
                fingerprint(
                    storage.geometry,
                    storage.index_slots,
                    u64::from(KEY_HASH_ALGORITHM_XXH3_64) + 1
                )
            );
        }
    }

    #[test]
    fn format_v2_density_accounts_for_page_alignment_and_footerless_single() {
        let (rec16, stride16) = format_v2_record_stride(32, 16 * 1024).unwrap();
        assert_eq!(rec16, 16_480);
        assert_eq!(stride16, 16_480);
        assert_eq!(
            estimate_region_entries(DEFAULT_REGION_SIZE, rec16, stride16),
            2_034
        );

        let (rec64, stride64) = format_v2_record_stride(32, 64 * 1024).unwrap();
        assert_eq!(rec64, 65_632);
        assert_eq!(stride64, 69_632);
        assert_eq!(
            estimate_region_entries(DEFAULT_REGION_SIZE, rec64, stride64),
            481
        );

        // The final >= 64 KiB record does not pad its trailing page before the
        // footer, so two (16 MiB - 2048 B) values fit in a 32 MiB Region.
        let (rec16m, stride16m) = format_v2_record_stride(32, 16 * 1024 * 1024 - 2048).unwrap();
        assert_eq!(
            estimate_region_entries(DEFAULT_REGION_SIZE, rec16m, stride16m),
            2
        );

        // A single full-Region record leaves no footer room and occupies the
        // Region as FooterlessSingle.
        let (big_rec, big_stride) =
            format_v2_record_stride(32, DEFAULT_REGION_SIZE as usize - 128).unwrap();
        assert!(big_rec <= DEFAULT_REGION_SIZE);
        assert_eq!(
            estimate_region_entries(DEFAULT_REGION_SIZE, big_rec, big_stride),
            1
        );

        let layout = StorageOptions::with_entry_size(1024 * 1024 * 1024, 32, 64 * 1024)
            .build()
            .unwrap();
        assert_eq!(layout.index_slots(), 32 * 481 * 2);

        let mut oversized = StorageOptions::with_entry_size(1024 * 1024, 32, 64 * 1024);
        oversized.region_size_bytes = 32 * 1024;
        let error = oversized.build().unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::InvalidInput);
        assert_eq!(error.operation(), ErrorOperation::BuildStorage);
    }
}
