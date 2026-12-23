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

//! Append-only Region lifecycle journal for near-O(1) crash recovery.
//!
//! Each record is a fixed 32-byte CRC32C-checksummed entry bound to one active
//! checkpoint generation. Region activations, reclaim starts, monotonic seqno
//! leases, and double-crash tainted carryovers are written ahead of any data
//! mutation to the affected Region so crash recovery can invalidate only the
//! bounded tainted set `T` without scanning Region data extents.

use crate::checksum::crc32c;
use crate::codec::get_u32;
use crate::codec::get_u64;
use crate::codec::put_u32;
use crate::codec::put_u64;

pub const JOURNAL_RECORD_SIZE: usize = 32;
pub const SEQNO_LEASE_STRIDE: u64 = 1 << 24;
const JOURNAL_LEASE_HEADROOM_RECORDS: u64 = 64;

/// Upper bound in bytes for one deduplicated `.journal.{slot}` file.
///
/// With per-checkpoint taint deduplication, each Region is appended at most
/// once per checkpoint generation, plus a small bounded allowance for monotonic
/// `SeqnoLease` records.
pub fn max_journal_bytes(region_count: u32) -> Option<u64> {
    u64::from(region_count)
        .checked_add(JOURNAL_LEASE_HEADROOM_RECORDS)?
        .checked_mul(JOURNAL_RECORD_SIZE as u64)
}

const JOURNAL_MAGIC: [u8; 4] = *b"CRJL";
const JOURNAL_CHECKPOINT_GENERATION_OFFSET: usize = 4;
const JOURNAL_SEQNO_HIGH_WATER_OFFSET: usize = 12;
const JOURNAL_REGION_ID_OFFSET: usize = 20;
const JOURNAL_OP_OFFSET: usize = 24;
const JOURNAL_RESERVED_OFFSET: usize = 25;
const JOURNAL_CRC_OFFSET: usize = 28;

const _: () = assert!(JOURNAL_CRC_OFFSET + size_of::<u32>() == JOURNAL_RECORD_SIZE);

/// Operation recorded in the Region lifecycle journal.
#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JournalOp {
    Activate = 1,
    BeginReclaim = 2,
    SeqnoLease = 3,
    TaintedCarryover = 4,
}

impl JournalOp {
    fn decode(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Activate),
            2 => Some(Self::BeginReclaim),
            3 => Some(Self::SeqnoLease),
            4 => Some(Self::TaintedCarryover),
            _ => None,
        }
    }
}

/// One 32-byte CRC32C-protected entry in `.journal`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JournalRecord {
    pub checkpoint_generation: u64,
    pub seqno_high_water: u64,
    pub region_id: u32,
    pub op: JournalOp,
}

impl JournalRecord {
    pub fn encode(self) -> [u8; JOURNAL_RECORD_SIZE] {
        let mut bytes = [0_u8; JOURNAL_RECORD_SIZE];
        bytes[..JOURNAL_MAGIC.len()].copy_from_slice(&JOURNAL_MAGIC);
        put_u64(
            &mut bytes,
            JOURNAL_CHECKPOINT_GENERATION_OFFSET,
            self.checkpoint_generation,
        );
        put_u64(
            &mut bytes,
            JOURNAL_SEQNO_HIGH_WATER_OFFSET,
            self.seqno_high_water,
        );
        put_u32(&mut bytes, JOURNAL_REGION_ID_OFFSET, self.region_id);
        bytes[JOURNAL_OP_OFFSET] = self.op as u8;
        let checksum = crc32c(&[&bytes[..JOURNAL_CRC_OFFSET]]);
        put_u32(&mut bytes, JOURNAL_CRC_OFFSET, checksum);
        bytes
    }

    pub fn decode(bytes: &[u8; JOURNAL_RECORD_SIZE]) -> Option<Self> {
        if bytes[..JOURNAL_MAGIC.len()] != JOURNAL_MAGIC {
            return None;
        }
        if bytes[JOURNAL_RESERVED_OFFSET..JOURNAL_CRC_OFFSET]
            .iter()
            .any(|byte| *byte != 0)
        {
            return None;
        }
        let stored_crc = get_u32(bytes, JOURNAL_CRC_OFFSET)?;
        let computed_crc = crc32c(&[&bytes[..JOURNAL_CRC_OFFSET]]);
        if stored_crc != computed_crc {
            return None;
        }
        let op = JournalOp::decode(bytes[JOURNAL_OP_OFFSET])?;
        let checkpoint_generation = get_u64(bytes, JOURNAL_CHECKPOINT_GENERATION_OFFSET)?;
        if checkpoint_generation == 0 {
            return None;
        }
        let seqno_high_water = get_u64(bytes, JOURNAL_SEQNO_HIGH_WATER_OFFSET)?;
        let region_id = get_u32(bytes, JOURNAL_REGION_ID_OFFSET)?;
        if op == JournalOp::SeqnoLease && region_id != 0 {
            return None;
        }
        Some(Self {
            checkpoint_generation,
            seqno_high_water,
            region_id,
            op,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JournalReplay {
    pub tainted_regions: Vec<u32>,
    pub max_seqno_high_water: u64,
    pub record_count: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JournalReplayError {
    MissingHeaderRecord,
    CheckpointGenerationMismatch { expected: u64, actual: u64 },
    RegionOutOfBounds { region_id: u32, region_count: u32 },
    CorruptMidJournal { offset: usize },
}

/// Replays valid 32-byte records from `.journal.{slot}`, stopping cleanly at an
/// empty or torn tail while rejecting mid-journal corruption.
///
/// Every active `RUNNING` session with a bound checkpoint writes an initial
/// `SeqnoLease` record before publishing its state, so an empty journal or a
/// generation mismatch rejects crash recovery rather than accepting a missing
/// taint set. If a 32-byte slot fails decoding and any subsequent byte in the
/// file is non-zero, the journal is treated as corrupt mid-stream so trailing
/// `Activate`/`BeginReclaim`/`SeqnoLease` records are never silently dropped.
pub fn replay_journal_bytes(
    bytes: &[u8],
    expected_checkpoint_generation: u64,
    region_count: u32,
) -> Result<JournalReplay, JournalReplayError> {
    let mut tainted_regions = Vec::new();
    let mut max_seqno_high_water = 0_u64;
    let mut record_count = 0_usize;

    let (chunks, _trailing_partial) = bytes.as_chunks::<JOURNAL_RECORD_SIZE>();
    for (index, raw) in chunks.iter().enumerate() {
        let Some(record) = JournalRecord::decode(raw) else {
            let after_slot = (index + 1) * JOURNAL_RECORD_SIZE;
            if bytes[after_slot..].iter().any(|&byte| byte != 0) {
                return Err(JournalReplayError::CorruptMidJournal {
                    offset: index * JOURNAL_RECORD_SIZE,
                });
            }
            break;
        };
        if record.checkpoint_generation != expected_checkpoint_generation {
            return Err(JournalReplayError::CheckpointGenerationMismatch {
                expected: expected_checkpoint_generation,
                actual: record.checkpoint_generation,
            });
        }
        max_seqno_high_water = max_seqno_high_water.max(record.seqno_high_water);
        record_count += 1;
        match record.op {
            JournalOp::Activate | JournalOp::BeginReclaim | JournalOp::TaintedCarryover => {
                if record.region_id >= region_count {
                    return Err(JournalReplayError::RegionOutOfBounds {
                        region_id: record.region_id,
                        region_count,
                    });
                }
                tainted_regions.push(record.region_id);
            }
            JournalOp::SeqnoLease => {}
        }
    }

    if record_count == 0 {
        return Err(JournalReplayError::MissingHeaderRecord);
    }
    Ok(JournalReplay {
        tainted_regions,
        max_seqno_high_water,
        record_count,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::assert_golden;

    #[test]
    fn journal_record_round_trips_all_ops_and_matches_golden() {
        let sample = JournalRecord {
            checkpoint_generation: 11,
            seqno_high_water: 1 << 24,
            region_id: 7,
            op: JournalOp::Activate,
        };
        let encoded = sample.encode();
        assert_golden(&encoded, include_str!("format_v2/journal_record.golden"));
        assert_eq!(JournalRecord::decode(&encoded), Some(sample));

        for (op, region_id) in [
            (JournalOp::Activate, 3),
            (JournalOp::BeginReclaim, 9),
            (JournalOp::SeqnoLease, 0),
            (JournalOp::TaintedCarryover, 12),
        ] {
            let record = JournalRecord {
                checkpoint_generation: 5,
                seqno_high_water: 999,
                region_id,
                op,
            };
            let encoded = record.encode();
            assert_eq!(JournalRecord::decode(&encoded), Some(record));

            let mut corrupt = encoded;
            corrupt[15] ^= 1;
            assert_eq!(JournalRecord::decode(&corrupt), None);
        }
    }

    #[test]
    fn replay_stops_cleanly_at_torn_empty_or_corrupt_tail() {
        let r0 = JournalRecord {
            checkpoint_generation: 7,
            seqno_high_water: 100,
            region_id: 0,
            op: JournalOp::SeqnoLease,
        };
        let r1 = JournalRecord {
            checkpoint_generation: 7,
            seqno_high_water: 100,
            region_id: 2,
            op: JournalOp::Activate,
        };
        let r2 = JournalRecord {
            checkpoint_generation: 7,
            seqno_high_water: 200,
            region_id: 4,
            op: JournalOp::BeginReclaim,
        };

        let mut bytes = Vec::new();
        bytes.extend_from_slice(&r0.encode());
        bytes.extend_from_slice(&r1.encode());
        bytes.extend_from_slice(&r2.encode());
        // Append a torn 17-byte tail.
        bytes.extend_from_slice(&r1.encode()[..17]);

        let replay = replay_journal_bytes(&bytes, 7, 16).unwrap();
        assert_eq!(replay.record_count, 3);
        assert_eq!(replay.max_seqno_high_water, 200);
        assert_eq!(replay.tainted_regions, vec![2, 4]);

        // Corrupting the 3rd record stops cleanly after the 2nd.
        let mut corrupt_tail = Vec::new();
        corrupt_tail.extend_from_slice(&r0.encode());
        corrupt_tail.extend_from_slice(&r1.encode());
        let mut bad = r2.encode();
        bad[20] ^= 0xff;
        corrupt_tail.extend_from_slice(&bad);
        let replay = replay_journal_bytes(&corrupt_tail, 7, 16).unwrap();
        assert_eq!(replay.record_count, 2);
        assert_eq!(replay.max_seqno_high_water, 100);
        assert_eq!(replay.tainted_regions, vec![2]);

        // Mismatched checkpoint generation rejects replay.
        assert_eq!(
            replay_journal_bytes(&bytes, 8, 16),
            Err(JournalReplayError::CheckpointGenerationMismatch {
                expected: 8,
                actual: 7,
            })
        );

        // Mid-journal corruption with valid/non-zero trailing records MUST fail
        // instead of silently truncating subsequent Activate/BeginReclaim records.
        let mut mid_corrupt = Vec::new();
        mid_corrupt.extend_from_slice(&r0.encode());
        let mut bad_mid = r1.encode();
        bad_mid[20] ^= 0xff;
        mid_corrupt.extend_from_slice(&bad_mid);
        mid_corrupt.extend_from_slice(&r2.encode());
        assert_eq!(
            replay_journal_bytes(&mid_corrupt, 7, 16),
            Err(JournalReplayError::CorruptMidJournal {
                offset: JOURNAL_RECORD_SIZE,
            })
        );

        // Trailing all-zero preallocated space after a torn/zero slot is valid.
        let mut zero_padded = Vec::new();
        zero_padded.extend_from_slice(&r0.encode());
        zero_padded.extend_from_slice(&r1.encode());
        zero_padded.extend_from_slice(&[0_u8; JOURNAL_RECORD_SIZE * 4]);
        let replay = replay_journal_bytes(&zero_padded, 7, 16).unwrap();
        assert_eq!(replay.record_count, 2);
        assert_eq!(replay.tainted_regions, vec![2]);
    }
}
