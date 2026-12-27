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

//! Explicit little-endian header codec for persistent Region value records.
//!
//! These headers are encoded field-by-field; Rust struct layout is not part of
//! the on-disk format.

use crate::checksum::crc32c;
use crate::codec::get_u16;
use crate::codec::get_u32;
use crate::codec::get_u64;
use crate::codec::put_u16;
use crate::codec::put_u32;
use crate::codec::put_u64;
use crate::io::file::DIRECT_IO_ALIGNMENT;

pub mod codec;

pub const RECORD_FORMAT_VERSION: u16 = 1;

pub const RECORD_HEADER_SIZE: usize = 48;
pub const RECORD_ALIGNMENT: u32 = 32;
pub const MIN_ENCODED_RECORD_SIZE: u64 =
    RECORD_HEADER_SIZE.next_multiple_of(RECORD_ALIGNMENT as usize) as u64;
pub const PAGE_ALIGN_RECORD_THRESHOLD: u32 = 64 * 1024;

/// Returns the aligned start offset for appending a `record_bytes`-byte record
/// at `cursor`. Records at or above [`PAGE_ALIGN_RECORD_THRESHOLD`] (`64 KiB`)
/// start on a `4 KiB` direct-I/O page boundary so single-read `O_DIRECT`
/// fetches never spill across an extra leading page.
#[inline]
pub const fn aligned_record_start(cursor: u64, record_bytes: u32) -> Option<u64> {
    if record_bytes >= PAGE_ALIGN_RECORD_THRESHOLD {
        cursor.checked_next_multiple_of(DIRECT_IO_ALIGNMENT as u64)
    } else {
        Some(cursor)
    }
}

pub const MAX_KEY_SIZE: usize = 4 * 1024;

const RECORD_HEADER_MAGIC: [u8; 4] = *b"CRCD";

const RECORD_HEADER_CRC_OFFSET: usize = RECORD_HEADER_SIZE - size_of::<u32>();

const RECORD_VERSION_OFFSET: usize = 4;
const RECORD_KEY_LEN_OFFSET: usize = 6;
const RECORD_VALUE_LEN_OFFSET: usize = 8;
const RECORD_SEQNO_OFFSET: usize = 12;
const RECORD_KEY_HASH_OFFSET: usize = 20;
const RECORD_PAYLOAD_CRC_OFFSET: usize = 28;
const RECORD_REGION_GENERATION_OFFSET: usize = 32;
const RECORD_LEN_OFFSET: usize = 40;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecordHeader {
    pub key_len: u16,
    pub value_len: u32,
    /// Logical mutation order, preserved when reclaim rewrites a value.
    pub seqno: u64,
    pub key_hash: u64,
    pub payload_crc: u32,
    /// Physical Region incarnation containing this encoded record.
    pub region_generation: u64,
    pub record_len: u32,
}

impl RecordHeader {
    /// Returns the smallest 32-byte-aligned record length for this payload.
    pub fn aligned_len(key_len: usize, value_len: usize) -> Option<u32> {
        let unaligned = RECORD_HEADER_SIZE
            .checked_add(key_len)?
            .checked_add(value_len)?;
        let aligned = unaligned.checked_next_multiple_of(RECORD_ALIGNMENT as usize)?;
        u32::try_from(aligned).ok()
    }

    pub fn encode(&self) -> [u8; RECORD_HEADER_SIZE] {
        let mut output = [0_u8; RECORD_HEADER_SIZE];
        output[..RECORD_HEADER_MAGIC.len()].copy_from_slice(&RECORD_HEADER_MAGIC);
        put_u16(&mut output, RECORD_VERSION_OFFSET, RECORD_FORMAT_VERSION);
        put_u16(&mut output, RECORD_KEY_LEN_OFFSET, self.key_len);
        put_u32(&mut output, RECORD_VALUE_LEN_OFFSET, self.value_len);
        put_u64(&mut output, RECORD_SEQNO_OFFSET, self.seqno);
        put_u64(&mut output, RECORD_KEY_HASH_OFFSET, self.key_hash);
        put_u32(&mut output, RECORD_PAYLOAD_CRC_OFFSET, self.payload_crc);
        put_u64(
            &mut output,
            RECORD_REGION_GENERATION_OFFSET,
            self.region_generation,
        );
        put_u32(&mut output, RECORD_LEN_OFFSET, self.record_len);

        let checksum = header_crc(&output);
        put_u32(&mut output, RECORD_HEADER_CRC_OFFSET, checksum);
        output
    }

    pub fn decode(input: &[u8]) -> Option<Self> {
        if input.len() != RECORD_HEADER_SIZE
            || input.get(..RECORD_HEADER_MAGIC.len())? != RECORD_HEADER_MAGIC
            || get_u16(input, RECORD_VERSION_OFFSET)? != RECORD_FORMAT_VERSION
            || get_u32(input, RECORD_HEADER_CRC_OFFSET)? != header_crc(input)
        {
            return None;
        }

        let header = Self {
            key_len: get_u16(input, RECORD_KEY_LEN_OFFSET)?,
            value_len: get_u32(input, RECORD_VALUE_LEN_OFFSET)?,
            seqno: get_u64(input, RECORD_SEQNO_OFFSET)?,
            key_hash: get_u64(input, RECORD_KEY_HASH_OFFSET)?,
            payload_crc: get_u32(input, RECORD_PAYLOAD_CRC_OFFSET)?,
            region_generation: get_u64(input, RECORD_REGION_GENERATION_OFFSET)?,
            record_len: get_u32(input, RECORD_LEN_OFFSET)?,
        };

        if !header.has_valid_lengths() {
            return None;
        }
        Some(header)
    }

    fn has_valid_lengths(&self) -> bool {
        let key_len = usize::from(self.key_len);
        let Ok(value_len) = usize::try_from(self.value_len) else {
            return false;
        };
        if key_len > MAX_KEY_SIZE || self.region_generation == 0 || self.seqno == 0 {
            return false;
        }
        Self::aligned_len(key_len, value_len).is_some_and(|minimum| {
            self.record_len >= minimum && self.record_len.is_multiple_of(RECORD_ALIGNMENT)
        })
    }
}

fn header_crc(header: &[u8]) -> u32 {
    crc32c(&[&header[..RECORD_HEADER_CRC_OFFSET], &[0; 4]])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::assert_golden;

    #[test]
    fn value_record_matches_committed_golden_bytes() {
        let key = b"key";
        let value = b"value";
        let mut payload = key.to_vec();
        payload.extend_from_slice(value);
        let record_len = RecordHeader::aligned_len(key.len(), value.len()).unwrap();
        let header = RecordHeader {
            key_len: key.len() as u16,
            value_len: value.len() as u32,
            seqno: 34,
            key_hash: 0x1122_3344_5566_7788,
            payload_crc: crc32c(&[&payload]),
            region_generation: 17,
            record_len,
        };
        let mut encoded = vec![0_u8; record_len as usize];
        encoded[..RECORD_HEADER_SIZE].copy_from_slice(&header.encode());
        encoded[RECORD_HEADER_SIZE..RECORD_HEADER_SIZE + payload.len()].copy_from_slice(&payload);
        let golden = assert_golden(&encoded, include_str!("format_v1/value_record.golden"));
        assert_eq!(
            RecordHeader::decode(&golden[..RECORD_HEADER_SIZE]),
            Some(header)
        );
    }

    #[test]
    fn record_decode_rejects_bad_crc_and_lengths() {
        let header = RecordHeader {
            key_len: 8,
            value_len: 1,
            seqno: 2,
            key_hash: 3,
            payload_crc: 4,
            region_generation: 1,
            record_len: 64,
        };
        let mut encoded = header.encode();
        encoded[RECORD_SEQNO_OFFSET] ^= 0x80;
        assert_eq!(RecordHeader::decode(&encoded), None);

        let oversized_key = RecordHeader {
            key_len: MAX_KEY_SIZE as u16 + 1,
            ..header
        };
        assert_eq!(RecordHeader::decode(&oversized_key.encode()), None);

        let mut wrong_version = header.encode();
        put_u16(
            &mut wrong_version,
            RECORD_VERSION_OFFSET,
            RECORD_FORMAT_VERSION + 1,
        );
        let checksum = header_crc(&wrong_version);
        put_u32(&mut wrong_version, RECORD_HEADER_CRC_OFFSET, checksum);
        assert_eq!(RecordHeader::decode(&wrong_version), None);

        assert_eq!(RecordHeader::aligned_len(usize::MAX, 1), None);
    }

    #[test]
    fn aligned_record_start_enforces_64k_page_threshold_and_overflow() {
        assert_eq!(aligned_record_start(64, 65_504), Some(64));
        assert_eq!(aligned_record_start(64, 65_536), Some(4096));
        assert_eq!(aligned_record_start(0, 32 * 1024 * 1024), Some(0));
        assert_eq!(aligned_record_start(4096, 65_536), Some(4096));
        assert_eq!(aligned_record_start(u64::MAX, 65_536), None);
    }
}
