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

//! Two-ended volatile MemTable staging with lock-free per-shard lookup.
//!
//! Each append shard owns two fixed `region_size` [`MemTableBuffer`] instances
//! plus one 4 KiB partial-tail bounce buffer. Inside each `MemTableBuffer`:
//!
//! ```text
//! 0                        data_end       footer_start           used_offset-64   used_offset
//! +------------------------+--------------+----------------------+----------------+
//! | Records (32B aligned)  |  zero pad    | FooterEntry[N] (16B) | FooterTrailer  |
//! |   grows UP -->         | (0..<4 KiB)  |   <-- grows DOWN     |     (64 B)     |
//! +------------------------+--------------+----------------------+----------------+
//! ```
//!
//! Foreground writes append to disjoint unexposed byte ranges via raw pointers
//! under the shard's append gate and publish visibility with a Release store to
//! `buckets[b]`. Readers acquire the bucket head and read only immutable,
//! already-published byte ranges without locking or forming `&mut [u8]`.

use std::error;
use std::fmt;
use std::mem;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use crate::checksum::crc32c;
use crate::io::engine::IoBuffer;
use crate::io::file::DIRECT_IO_ALIGNMENT;
use crate::managed_memory::BUFFER_ALIGNMENT;
use crate::managed_memory::BufferLease;
use crate::managed_memory::ManagedMemory;
use crate::managed_memory::ManagedMemoryError;
use crate::managed_memory::MemoryReservation;
use crate::managed_memory::SharedAlignedBuffer;
use crate::region::footer::FOOTER_ENTRY_SIZE;
use crate::region::footer::FOOTER_NO_PREV;
use crate::region::footer::FOOTER_TRAILER_SIZE;
use crate::region::footer::FooterEntry;
use crate::region::footer::FooterTrailer;
use crate::region::index::packed::IndexEntry;
use crate::region::index::packed::PackedLocation;
use crate::region::manager::RegionAppendReservation;
use crate::region::manager::RegionWriteSpan;
use crate::region::record::RECORD_ALIGNMENT;
use crate::region::record::RECORD_HEADER_SIZE;
use crate::region::record::RecordHeader;
use crate::region::record::aligned_record_start;
use crate::region::recovery::RECOVERY_PAGE_SIZE;

pub const MEMTABLE_MIN_BUCKETS: usize = 256;
pub const MEMTABLE_MAX_BUCKETS: usize = 65_536;

/// Returns the power-of-two volatile hash bucket count for a Region of
/// `region_bytes` bytes (`256..=65_536`, giving `8,192` buckets / `32 KiB`
/// for the default `32 MiB` Region).
pub const fn memtable_buckets_for_region(region_bytes: usize) -> usize {
    let raw = (region_bytes / 4096).next_power_of_two();
    if raw < MEMTABLE_MIN_BUCKETS {
        MEMTABLE_MIN_BUCKETS
    } else if raw > MEMTABLE_MAX_BUCKETS {
        MEMTABLE_MAX_BUCKETS
    } else {
        raw
    }
}

pub const fn memtable_buckets_bytes(region_bytes: usize) -> usize {
    memtable_buckets_for_region(region_bytes) * size_of::<AtomicU32>()
}

pub const fn reader_stripes_bytes_per_slot() -> usize {
    READER_STRIPE_COUNT * size_of::<CachePadded<AtomicU64>>()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StageAppend {
    Appended {
        previous_bytes: usize,
        current_bytes: usize,
        footerless_full: bool,
    },
    NeedsSeal,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TombstoneAppend {
    NotNeeded,
    Appended {
        previous_entries: u32,
        current_entries: u32,
        previous_bytes: usize,
        current_bytes: usize,
    },
    NeedsSeal,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShardFillSnapshot {
    pub bytes: usize,
    pub records: usize,
    pub has_cursor_entries: bool,
    pub has_unsealed_footer: bool,
    pub footerless_full: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VolatileLookup<T> {
    Hit(T),
    Deleted,
    Miss,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReinsertOverride {
    pub entry_idx: u32,
    pub previous_location: PackedLocation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FooterlessSinglePublish {
    pub key_hash: u64,
    pub location: PackedLocation,
    pub previous_location: Option<PackedLocation>,
}

/// Restored state for a partially-filled Active Region reopened from a warm
/// `close_warm()` footer.
#[derive(Clone, Debug)]
pub struct RestoredActiveMemTable {
    pub shard_id: usize,
    pub region_id: u32,
    pub region_generation: u64,
    pub data_end: u32,
    pub physical_record_count: u32,
    pub tail_offset: u32,
    pub tail_bytes: Vec<u8>,
    pub entries_bytes: Vec<u8>,
    pub entry_count: u32,
}

pub struct IoWriteSegment {
    pub start_offset: u64,
    pub end_offset: u64,
    pub buffer: IoBuffer,
}

pub enum FlushKind {
    Partial {
        full_pages: Option<IoWriteSegment>,
        tail_page: Option<IoWriteSegment>,
    },
    FullSeal {
        segment: Option<IoWriteSegment>,
    },
    WarmCloseSeal {
        segment: Option<IoWriteSegment>,
    },
}

/// A zero-copy write job produced by [`AppendStaging`].
pub struct StagedFlush {
    pub span: RegionWriteSpan,
    pub buffer: Arc<MemTableBuffer>,
    pub kind: FlushKind,
    pub footer_base_offset: usize,
    pub publish_start_entry: u32,
    pub publish_end_entry: u32,
    pub reinsert_overrides: Vec<ReinsertOverride>,
    pub footerless_single: Option<FooterlessSinglePublish>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StagingError {
    Failed,
    Closed,
    InvalidShard,
    WouldBlock,
    StaleReceipt,
    Invariant(&'static str),
}

impl fmt::Display for StagingError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Failed => formatter.write_str("Region staging is failed"),
            Self::Closed => formatter.write_str("Region staging is closed"),
            Self::InvalidShard => formatter.write_str("Region staging shard is out of bounds"),
            Self::WouldBlock => formatter.write_str("Region staging shard is busy"),
            Self::StaleReceipt => formatter.write_str("Region staging receipt is stale"),
            Self::Invariant(message) => formatter.write_str(message),
        }
    }
}

impl error::Error for StagingError {}

#[derive(Debug, Eq, PartialEq)]
pub enum StagingEncodeError<E> {
    Staging(StagingError),
    Encode(E),
}

impl<E> From<StagingError> for StagingEncodeError<E> {
    fn from(error: StagingError) -> Self {
        Self::Staging(error)
    }
}

/// One `region_size` two-ended MemTable buffer with an intrusive power-of-two
/// atomic hash table for lock-free volatile lookups.
pub struct MemTableBuffer {
    data: Arc<SharedAlignedBuffer>,
    buckets: Box<[AtomicU32]>,
    bucket_shift: u32,
    flushed_entry_count: AtomicU32,
    single_record_hash: AtomicU64,
    single_record_len: AtomicU32,
    single_record_deleted: AtomicBool,
}

impl MemTableBuffer {
    #[cfg(test)]
    pub fn try_new_for_test(region_bytes: usize) -> Self {
        Self::try_new(region_bytes).expect("test MemTableBuffer allocation must succeed")
    }

    fn try_new(region_bytes: usize) -> Result<Self, ManagedMemoryError> {
        let data = Arc::new(SharedAlignedBuffer::try_fixed(region_bytes)?);
        let bucket_count = memtable_buckets_for_region(region_bytes);
        debug_assert!(bucket_count.is_power_of_two() && bucket_count >= MEMTABLE_MIN_BUCKETS);
        let bucket_shift = u64::BITS - bucket_count.trailing_zeros();
        let mut buckets = Vec::new();
        buckets
            .try_reserve_exact(bucket_count)
            .map_err(|_| ManagedMemoryError::Allocation)?;
        buckets.resize_with(bucket_count, || AtomicU32::new(FOOTER_NO_PREV));
        Ok(Self {
            data,
            buckets: buckets.into_boxed_slice(),
            bucket_shift,
            flushed_entry_count: AtomicU32::new(0),
            single_record_hash: AtomicU64::new(0),
            single_record_len: AtomicU32::new(0),
            single_record_deleted: AtomicBool::new(false),
        })
    }

    #[inline]
    fn bucket_index(&self, hash: u64) -> usize {
        memtable_bucket(hash, self.bucket_shift)
    }

    /// Reads an immutable published [`FooterEntry`] relative to `footer_base_offset`
    /// (`region_size` while active/full-sealed, or `used_offset` after warm-close compaction).
    pub fn entry_at(&self, footer_base_offset: usize, entry_idx: u32) -> Option<FooterEntry> {
        let offset = footer_entry_offset(footer_base_offset, entry_idx)?;
        // SAFETY: callers only read entries already published by the single
        // shard writer (or after exclusive ownership on flush completion).
        let bytes = unsafe { self.data.slice_unchecked(offset, FOOTER_ENTRY_SIZE) };
        FooterEntry::decode(bytes)
    }

    pub fn is_single_record_deleted(&self) -> bool {
        self.single_record_deleted.load(Ordering::SeqCst)
    }

    pub fn advance_flushed_entry_count(&self, count: u32) {
        self.flushed_entry_count.store(count, Ordering::Release);
    }

    /// Checks whether any unflushed entry (`Live`, `Reinsert`, or `Tombstone`)
    /// with `key_hash == hash` is currently staged in this buffer.
    pub fn has_unflushed_hash(&self, hash: u64) -> bool {
        let flushed_cut = self.flushed_entry_count.load(Ordering::Acquire);
        let single_len = self.single_record_len.load(Ordering::Acquire);
        if single_len != 0 {
            return flushed_cut == 0 && self.single_record_hash.load(Ordering::Acquire) == hash;
        }

        let bucket = self.bucket_index(hash);
        let mut idx = self.buckets[bucket].load(Ordering::Acquire);
        let region_bytes = self.data.len();
        while idx != FOOTER_NO_PREV && idx >= flushed_cut {
            let Some(entry_offset) = footer_entry_offset(region_bytes, idx) else {
                break;
            };
            // SAFETY: `idx` was observed via Acquire from `buckets[bucket]`,
            // establishing happens-before with the writer's writes to this
            // entry and all earlier entries in its chain.
            let entry_bytes = unsafe { self.data.slice_unchecked(entry_offset, FOOTER_ENTRY_SIZE) };
            let Some(entry) = FooterEntry::decode(entry_bytes) else {
                break;
            };
            if entry.key_hash == hash {
                return true;
            }
            let prev = entry.prev_entry_idx;
            debug_assert!(
                prev == FOOTER_NO_PREV || prev < idx,
                "memtable bucket chain must strictly decrease"
            );
            if prev != FOOTER_NO_PREV && prev >= idx {
                break;
            }
            idx = prev;
        }
        false
    }

    /// Lock-free volatile lookup for `(hash, key)`.
    ///
    /// Stops at entries `< flushed_entry_count`, ensuring drained entries fall
    /// through to the durable `RegionIndex` -> `.data` read path.
    pub fn probe_volatile<R>(
        &self,
        hash: u64,
        key: &[u8],
        on_hit: impl FnOnce(&[u8], u64) -> R,
    ) -> VolatileLookup<R> {
        let flushed_cut = self.flushed_entry_count.load(Ordering::Acquire);
        let single_len = self.single_record_len.load(Ordering::Acquire);
        if single_len != 0 {
            if flushed_cut > 0 {
                return VolatileLookup::Miss;
            }
            if self.single_record_hash.load(Ordering::Acquire) == hash {
                if self.single_record_deleted.load(Ordering::Acquire) {
                    return VolatileLookup::Deleted;
                }
                let len = single_len as usize;
                if len <= self.data.len() && len >= RECORD_HEADER_SIZE {
                    // SAFETY: single_record_len was stored with Release after
                    // writing all record bytes into `[0..len]`.
                    let record = unsafe { self.data.slice_unchecked(0, len) };
                    if let Some((value, seqno)) = validate_volatile_record(record, hash, key) {
                        return VolatileLookup::Hit(on_hit(value, seqno));
                    }
                }
            }
            return VolatileLookup::Miss;
        }

        let bucket = self.bucket_index(hash);
        let mut idx = self.buckets[bucket].load(Ordering::Acquire);
        let region_bytes = self.data.len();
        while idx != FOOTER_NO_PREV && idx >= flushed_cut {
            let Some(entry_offset) = footer_entry_offset(region_bytes, idx) else {
                break;
            };
            // SAFETY: `idx` was observed via Acquire from `buckets[bucket]`,
            // establishing happens-before with the writer's writes to this
            // entry and all earlier entries in its chain.
            let entry_bytes = unsafe { self.data.slice_unchecked(entry_offset, FOOTER_ENTRY_SIZE) };
            let Some(entry) = FooterEntry::decode(entry_bytes) else {
                break;
            };
            if entry.key_hash == hash {
                if entry.is_tombstone() {
                    return VolatileLookup::Deleted;
                }
                let offset = entry.offset as usize;
                if offset + RECORD_HEADER_SIZE <= region_bytes {
                    // SAFETY: the record bytes at `offset` were written before
                    // publishing `idx` to `buckets[bucket]`.
                    let header_bytes =
                        unsafe { self.data.slice_unchecked(offset, RECORD_HEADER_SIZE) };
                    if let Some(header) = RecordHeader::decode(header_bytes) {
                        let record_len = header.record_len as usize;
                        if record_len >= RECORD_HEADER_SIZE
                            && offset
                                .checked_add(record_len)
                                .is_some_and(|end| end <= region_bytes)
                        {
                            // SAFETY: full record bounds validated above and
                            // immutable since publication.
                            let record = unsafe { self.data.slice_unchecked(offset, record_len) };
                            if let Some((value, seqno)) =
                                validate_volatile_record(record, hash, key)
                            {
                                return VolatileLookup::Hit(on_hit(value, seqno));
                            }
                        }
                    }
                }
            }
            let prev = entry.prev_entry_idx;
            debug_assert!(
                prev == FOOTER_NO_PREV || prev < idx,
                "memtable bucket chain must strictly decrease"
            );
            if prev != FOOTER_NO_PREV && prev >= idx {
                break;
            }
            idx = prev;
        }
        VolatileLookup::Miss
    }

    /// Resets the volatile lookup metadata for reuse without zeroing the full
    /// `region_size` payload buffer. Every encode and seal path explicitly
    /// writes or zeroes all byte ranges that can be flushed to disk.
    ///
    /// # Safety
    ///
    /// Caller must hold the sole strong reference to both `self` and
    /// `self.data`.
    unsafe fn reset_exclusive(&self) {
        for bucket in self.buckets.iter() {
            bucket.store(FOOTER_NO_PREV, Ordering::Relaxed);
        }
        self.flushed_entry_count.store(0, Ordering::Relaxed);
        self.single_record_hash.store(0, Ordering::Relaxed);
        self.single_record_len.store(0, Ordering::Relaxed);
        self.single_record_deleted.store(false, Ordering::Relaxed);
    }
}

#[derive(Default)]
struct ActiveCursor {
    region_id: u32,
    region_generation: u64,
    data_end: u32,
    flushed_data_cursor: u32,
    entry_count: u32,
    flushed_entry_count: u32,
    physical_record_count: u32,
    flushed_physical_record_count: u32,
    max_seqno: u64,
    footerless: bool,
    footerless_single: Option<FooterlessSinglePublish>,
    reinsert_overrides: Vec<ReinsertOverride>,
}

impl ActiveCursor {
    fn reset(&mut self) {
        self.region_id = 0;
        self.region_generation = 0;
        self.data_end = 0;
        self.flushed_data_cursor = 0;
        self.entry_count = 0;
        self.flushed_entry_count = 0;
        self.physical_record_count = 0;
        self.flushed_physical_record_count = 0;
        self.max_seqno = 0;
        self.footerless = false;
        self.footerless_single = None;
        self.reinsert_overrides = Vec::new();
    }

    fn is_empty(&self) -> bool {
        self.data_end == 0 && self.entry_count == 0 && !self.footerless
    }

    fn unflushed_entries(&self) -> u32 {
        if self.footerless {
            u32::from(self.flushed_entry_count == 0)
        } else {
            self.entry_count.saturating_sub(self.flushed_entry_count)
        }
    }

    fn unflushed_bytes(&self) -> usize {
        self.data_end.saturating_sub(self.flushed_data_cursor) as usize
    }

    fn unflushed_bytes_with_footer(&self) -> usize {
        self.unflushed_bytes()
            .saturating_add((self.unflushed_entries() as usize).saturating_mul(FOOTER_ENTRY_SIZE))
    }

    fn has_unsealed_data_for_warm_close(&self) -> bool {
        self.physical_record_count > 0 || self.unflushed_entries() > 0
    }

    fn can_fit_record(&self, region_size: u64, record_bytes: u32) -> RecordFit {
        if self.footerless {
            return RecordFit::Full;
        }
        let next_entries = match self.entry_count.checked_add(1) {
            Some(next) => next,
            None => return RecordFit::Full,
        };
        let next_footer =
            u64::from(next_entries) * FOOTER_ENTRY_SIZE as u64 + FOOTER_TRAILER_SIZE as u64;
        let Some(start) = aligned_record_start(u64::from(self.data_end), record_bytes) else {
            return RecordFit::Full;
        };
        let Some(next_data) = start.checked_add(u64::from(record_bytes)) else {
            return RecordFit::Full;
        };
        if next_data
            .checked_add(next_footer)
            .is_some_and(|total| total <= region_size)
        {
            return RecordFit::Normal;
        }
        if self.data_end == 0 && self.entry_count == 0 && u64::from(record_bytes) <= region_size {
            return RecordFit::FooterlessSingle;
        }
        RecordFit::Full
    }

    fn can_fit_tombstone(&self, region_size: u64) -> bool {
        if self.footerless {
            return false;
        }
        let Some(next_entries) = self.entry_count.checked_add(1) else {
            return false;
        };
        let next_footer =
            u64::from(next_entries) * FOOTER_ENTRY_SIZE as u64 + FOOTER_TRAILER_SIZE as u64;
        u64::from(self.data_end)
            .checked_add(next_footer)
            .is_some_and(|total| total <= region_size)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RecordFit {
    Normal,
    FooterlessSingle,
    Full,
}

const READER_STRIPE_COUNT: usize = 64;
const SLOT_COUNT: usize = 2;
const SLOT_NONE: u64 = 0b11;
const SLOT_MASK: u64 = 0b11;
const ACTIVE_SLOT_SHIFT: u32 = 0;
const FLUSHING_SLOT_SHIFT: u32 = 2;
const EPOCH_SHIFT: u32 = 4;
const EPOCH_MASK: u64 = (1_u64 << (u64::BITS - EPOCH_SHIFT)) - 1;

const SLOT_LIFECYCLE_LIVE: u32 = 0;
const SLOT_LIFECYCLE_DRAINING: u32 = 1;
const SLOT_LIFECYCLE_SPARE_IDLE: u32 = 2;

static NEXT_READER_STRIPE: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static READER_STRIPE: usize =
        NEXT_READER_STRIPE.fetch_add(1, Ordering::Relaxed) % READER_STRIPE_COUNT;
}

#[inline]
fn current_reader_stripe() -> usize {
    READER_STRIPE.try_with(|stripe| *stripe).unwrap_or(0)
}

#[inline]
const fn next_epoch(epoch: u64) -> u64 {
    epoch.wrapping_add(1) & EPOCH_MASK
}

#[inline]
const fn pack_lookup_word(epoch: u64, active: Option<usize>, flushing: Option<usize>) -> u64 {
    let active_bits = match active {
        Some(idx) => (idx as u64) & SLOT_MASK,
        None => SLOT_NONE,
    };
    let flushing_bits = match flushing {
        Some(idx) => (idx as u64) & SLOT_MASK,
        None => SLOT_NONE,
    };
    ((epoch & EPOCH_MASK) << EPOCH_SHIFT)
        | (flushing_bits << FLUSHING_SLOT_SHIFT)
        | (active_bits << ACTIVE_SLOT_SHIFT)
}

#[inline]
const fn unpack_lookup_word(word: u64) -> (Option<usize>, Option<usize>) {
    let active_bits = (word >> ACTIVE_SLOT_SHIFT) & SLOT_MASK;
    let flushing_bits = (word >> FLUSHING_SLOT_SHIFT) & SLOT_MASK;
    let active = if active_bits < SLOT_COUNT as u64 {
        Some(active_bits as usize)
    } else {
        None
    };
    let flushing = if flushing_bits < SLOT_COUNT as u64 {
        Some(flushing_bits as usize)
    } else {
        None
    };
    (active, flushing)
}

#[repr(align(64))]
struct CachePadded<T>(T);

type SpareReadyNotifier = Arc<dyn Fn() + Send + Sync>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InFlightMode {
    Partial {
        snapshot_data_end: u32,
        snapshot_entry_count: u32,
        snapshot_physical_record_count: u32,
        used_tail_buffer: bool,
    },
    FullSeal {
        slot_idx: usize,
    },
    WarmCloseSeal {
        slot_idx: usize,
    },
}

struct InFlightFlush {
    span: RegionWriteSpan,
    mode: InFlightMode,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DrainTarget {
    None,
    ReturnToSpare,
    WarmCloseWait,
}

struct StagingBufferSlot {
    buffer: Arc<MemTableBuffer>,
    lifecycle: CachePadded<AtomicU32>,
    reader_stripes: Box<[CachePadded<AtomicU64>; READER_STRIPE_COUNT]>,
}

impl StagingBufferSlot {
    fn try_new(
        buffer: Arc<MemTableBuffer>,
        initial_lifecycle: u32,
    ) -> Result<Self, ManagedMemoryError> {
        let mut stripes = Vec::new();
        stripes
            .try_reserve_exact(READER_STRIPE_COUNT)
            .map_err(|_| ManagedMemoryError::Allocation)?;
        stripes.resize_with(READER_STRIPE_COUNT, || CachePadded(AtomicU64::new(0)));
        let reader_stripes: Box<[CachePadded<AtomicU64>; READER_STRIPE_COUNT]> = stripes
            .into_boxed_slice()
            .try_into()
            .map_err(|_| ManagedMemoryError::Allocation)?;
        Ok(Self {
            buffer,
            lifecycle: CachePadded(AtomicU32::new(initial_lifecycle)),
            reader_stripes,
        })
    }

    #[inline]
    fn total_readers_seqcst(&self) -> u64 {
        let mut total = 0_u64;
        for stripe in self.reader_stripes.iter() {
            total = total.wrapping_add(stripe.0.load(Ordering::SeqCst));
        }
        total
    }
}

struct SlotReadGuard<'a> {
    shard: &'a ShardStaging,
    slot_idx: usize,
    stripe: usize,
}

impl SlotReadGuard<'_> {
    #[inline]
    fn buffer(&self) -> &MemTableBuffer {
        &self.shard.slots[self.slot_idx].buffer
    }
}

impl Drop for SlotReadGuard<'_> {
    fn drop(&mut self) {
        let slot = &self.shard.slots[self.slot_idx];
        slot.reader_stripes[self.stripe]
            .0
            .fetch_sub(1, Ordering::SeqCst);
        if slot.lifecycle.0.load(Ordering::SeqCst) == SLOT_LIFECYCLE_DRAINING {
            try_complete_slot_drain(self.shard, self.slot_idx);
        }
    }
}

#[inline]
fn try_enter_slot(
    shard: &ShardStaging,
    slot_idx: usize,
    stripe: usize,
    expected_word: u64,
) -> Option<SlotReadGuard<'_>> {
    let slot = &shard.slots[slot_idx];
    slot.reader_stripes[stripe].0.fetch_add(1, Ordering::SeqCst);
    let guard = SlotReadGuard {
        shard,
        slot_idx,
        stripe,
    };
    if slot.lifecycle.0.load(Ordering::SeqCst) == SLOT_LIFECYCLE_LIVE
        && shard.lookup_word.0.load(Ordering::Acquire) == expected_word
    {
        Some(guard)
    } else {
        drop(guard);
        None
    }
}

struct ShardState {
    active_slot: Option<usize>,
    spare_slot: Option<usize>,
    drain_targets: [DrainTarget; SLOT_COUNT],
    lookup_epoch: u64,
    cursor: ActiveCursor,
    tail_page_buffer: Option<BufferLease>,
    in_flight: Option<InFlightFlush>,
    failed: bool,
    closed: bool,
}

struct ShardStaging {
    lookup_word: CachePadded<AtomicU64>,
    slots: [StagingBufferSlot; SLOT_COUNT],
    state: Mutex<ShardState>,
    slot_drained: Condvar,
    spare_ready_notify: OnceLock<SpareReadyNotifier>,
}

/// Shard-local, fixed-memory two-ended MemTable staging.
pub struct AppendStaging {
    shards: Vec<ShardStaging>,
    chunk_bytes: usize,
    region_size: u64,
    #[expect(
        dead_code,
        reason = "retains the aggregate shard reservation until staging drops"
    )]
    reservation: MemoryReservation,
}

impl AppendStaging {
    pub fn reservation_bytes(shard_count: usize, chunk_bytes: usize) -> Option<usize> {
        let memtables_per_shard = chunk_bytes
            .checked_add(memtable_buckets_bytes(chunk_bytes))?
            .checked_add(reader_stripes_bytes_per_slot())?
            .checked_mul(SLOT_COUNT)?;
        let per_shard = memtables_per_shard.checked_add(BUFFER_ALIGNMENT)?;
        per_shard.checked_mul(shard_count)
    }

    pub fn try_new(
        shard_count: usize,
        chunk_bytes: usize,
        region_size: u64,
        managed_memory: &ManagedMemory,
    ) -> Result<Self, ManagedMemoryError> {
        if shard_count == 0 {
            return Err(ManagedMemoryError::Invalid(
                "Region staging requires at least one shard",
            ));
        }
        if region_size < RECOVERY_PAGE_SIZE as u64
            || !region_size.is_multiple_of(BUFFER_ALIGNMENT as u64)
        {
            return Err(ManagedMemoryError::Invalid(
                "Region staging Region size is invalid",
            ));
        }
        let region_bytes = usize::try_from(region_size).map_err(|_| {
            ManagedMemoryError::Invalid("Region staging Region size does not fit usize")
        })?;
        if chunk_bytes != region_bytes {
            return Err(ManagedMemoryError::Invalid(
                "Region staging chunk must equal Region size",
            ));
        }

        let reserved = Self::reservation_bytes(shard_count, chunk_bytes)
            .ok_or(ManagedMemoryError::Allocation)?;
        let reservation = managed_memory.reserve(reserved)?;

        let mut shards = Vec::new();
        shards
            .try_reserve_exact(shard_count)
            .map_err(|_| ManagedMemoryError::Allocation)?;
        for _ in 0..shard_count {
            let slot0 = StagingBufferSlot::try_new(
                Arc::new(MemTableBuffer::try_new(chunk_bytes)?),
                SLOT_LIFECYCLE_LIVE,
            )?;
            let slot1 = StagingBufferSlot::try_new(
                Arc::new(MemTableBuffer::try_new(chunk_bytes)?),
                SLOT_LIFECYCLE_SPARE_IDLE,
            )?;
            let tail_page_buffer = BufferLease::try_fixed(BUFFER_ALIGNMENT)?;
            shards.push(ShardStaging {
                lookup_word: CachePadded(AtomicU64::new(pack_lookup_word(0, Some(0), None))),
                slots: [slot0, slot1],
                state: Mutex::new(ShardState {
                    active_slot: Some(0),
                    spare_slot: Some(1),
                    drain_targets: [DrainTarget::None; SLOT_COUNT],
                    lookup_epoch: 0,
                    cursor: ActiveCursor::default(),
                    tail_page_buffer: Some(tail_page_buffer),
                    in_flight: None,
                    failed: false,
                    closed: false,
                }),
                slot_drained: Condvar::new(),
                spare_ready_notify: OnceLock::new(),
            });
        }

        Ok(Self {
            shards,
            chunk_bytes,
            region_size,
            reservation,
        })
    }

    /// Registers a per-shard callback invoked when an asynchronously draining
    /// slot finishes and restores the shard's `spare` buffer.
    pub fn set_spare_ready_notifier(&self, shard_id: usize, notifier: SpareReadyNotifier) {
        if let Some(shard) = self.shards.get(shard_id) {
            let _ = shard.spare_ready_notify.set(notifier);
        }
    }

    pub const fn chunk_bytes(&self) -> usize {
        self.chunk_bytes
    }

    /// Restores a partially-filled Active Region's tail bytes and footer entries
    /// after warm recovery so new writes append contiguously without losing
    /// prior footer entries.
    pub fn restore_active(&self, restored: RestoredActiveMemTable) -> Result<(), StagingError> {
        let shard = self
            .shards
            .get(restored.shard_id)
            .ok_or(StagingError::InvalidShard)?;
        let mut state = lock_unpoisoned(&shard.state);
        ensure_open(&state)?;
        if !state.cursor.is_empty() || state.in_flight.is_some() {
            return Err(StagingError::Invariant(
                "cannot restore onto a non-empty staging shard",
            ));
        }
        let entries_len = restored.entries_bytes.len();
        if entries_len != restored.entry_count as usize * FOOTER_ENTRY_SIZE {
            return Err(StagingError::Invariant(
                "restored footer entry byte length mismatch",
            ));
        }
        let footer_start = self
            .chunk_bytes
            .checked_sub(FOOTER_TRAILER_SIZE)
            .and_then(|end| end.checked_sub(entries_len))
            .ok_or(StagingError::Invariant("restored footer exceeds Region"))?;
        if (restored.data_end as usize) > footer_start {
            return Err(StagingError::Invariant(
                "restored Active Region data overlaps footer",
            ));
        }
        let tail_start = restored.tail_offset as usize;
        let tail_end = tail_start
            .checked_add(restored.tail_bytes.len())
            .ok_or(StagingError::Invariant("restored tail range overflow"))?;
        if tail_end > restored.data_end as usize {
            return Err(StagingError::Invariant(
                "restored tail bytes exceed data_end",
            ));
        }
        let active_idx = state
            .active_slot
            .ok_or(StagingError::Invariant("staging lost active buffer"))?;
        let active = &shard.slots[active_idx].buffer;
        // SAFETY: startup restore runs before any worker or reader starts.
        unsafe {
            if !restored.tail_bytes.is_empty() {
                active.data.write_bytes_at(tail_start, &restored.tail_bytes);
            }
            if !restored.entries_bytes.is_empty() {
                active
                    .data
                    .write_bytes_at(footer_start, &restored.entries_bytes);
            }
        }
        active.advance_flushed_entry_count(restored.entry_count);
        state.cursor.region_id = restored.region_id;
        state.cursor.region_generation = restored.region_generation;
        state.cursor.data_end = restored.data_end;
        state.cursor.flushed_data_cursor = restored.data_end;
        state.cursor.entry_count = restored.entry_count;
        state.cursor.flushed_entry_count = restored.entry_count;
        state.cursor.physical_record_count = restored.physical_record_count;
        state.cursor.flushed_physical_record_count = restored.physical_record_count;
        state.cursor.max_seqno = restored.region_generation;
        Ok(())
    }

    /// Lock-free volatile lookup for one key routed to `shard_id`.
    ///
    /// Probes `active` first, then `flushing` only on `active` miss. Uses a
    /// generation-tagged lookup word and 64 cache-line-padded reader stripes
    /// with zero mutexes or `Arc::clone` on the read path.
    pub fn lookup_volatile<R>(
        &self,
        shard_id: usize,
        hash: u64,
        key: &[u8],
        mut on_hit: impl FnMut(&[u8], u64) -> R,
    ) -> VolatileLookup<R> {
        let Some(shard) = self.shards.get(shard_id) else {
            return VolatileLookup::Miss;
        };
        let stripe = current_reader_stripe();
        loop {
            let word = shard.lookup_word.0.load(Ordering::Acquire);
            let (active_idx, flushing_idx) = unpack_lookup_word(word);

            if let Some(slot_idx) = active_idx {
                let Some(guard) = try_enter_slot(shard, slot_idx, stripe, word) else {
                    continue;
                };
                match guard.buffer().probe_volatile(hash, key, &mut on_hit) {
                    VolatileLookup::Miss => {}
                    found => return found,
                }
                drop(guard);
            }

            if let Some(slot_idx) = flushing_idx {
                let Some(guard) = try_enter_slot(shard, slot_idx, stripe, word) else {
                    continue;
                };
                return guard.buffer().probe_volatile(hash, key, &mut on_hit);
            }

            return VolatileLookup::Miss;
        }
    }

    /// Checks whether `shard_id` currently holds any unflushed volatile entry
    /// (`Live`, `Reinsert`, or `Tombstone`) matching `hash` in `active` or
    /// `flushing`.
    pub fn has_unflushed_hash(&self, shard_id: usize, hash: u64) -> Result<bool, StagingError> {
        let shard = self
            .shards
            .get(shard_id)
            .ok_or(StagingError::InvalidShard)?;
        let stripe = current_reader_stripe();
        loop {
            let word = shard.lookup_word.0.load(Ordering::Acquire);
            let (active_idx, flushing_idx) = unpack_lookup_word(word);

            if let Some(slot_idx) = active_idx {
                let Some(guard) = try_enter_slot(shard, slot_idx, stripe, word) else {
                    continue;
                };
                if guard.buffer().has_unflushed_hash(hash) {
                    return Ok(true);
                }
                drop(guard);
            }

            if let Some(slot_idx) = flushing_idx {
                let Some(guard) = try_enter_slot(shard, slot_idx, stripe, word) else {
                    continue;
                };
                return Ok(guard.buffer().has_unflushed_hash(hash));
            }

            return Ok(false);
        }
    }

    /// Checks whether the active MemTable can admit `record_bytes` under the
    /// two-ended layout (or as a single-record footerless full Region).
    pub fn preflight_append(
        &self,
        shard_id: usize,
        record_bytes: u32,
    ) -> Result<StageAppend, StagingError> {
        let record_bytes_usize = usize::try_from(record_bytes)
            .map_err(|_| StagingError::Invariant("staging record length does not fit usize"))?;
        if record_bytes_usize == 0
            || record_bytes_usize > self.chunk_bytes
            || record_bytes_usize % RECORD_ALIGNMENT as usize != 0
        {
            return Err(StagingError::Invariant(
                "staging preflight record length is invalid",
            ));
        }
        let shard = self
            .shards
            .get(shard_id)
            .ok_or(StagingError::InvalidShard)?;
        let state = lock_unpoisoned(&shard.state);
        ensure_open(&state)?;
        if state.active_slot.is_none() {
            return Err(StagingError::WouldBlock);
        }
        match state.cursor.can_fit_record(self.region_size, record_bytes) {
            RecordFit::Normal => {
                let start = aligned_record_start(u64::from(state.cursor.data_end), record_bytes)
                    .ok_or(StagingError::Invariant("staging aligned offset overflow"))?;
                let gap = (start - u64::from(state.cursor.data_end)) as usize;
                let previous_bytes = state.cursor.unflushed_bytes();
                Ok(StageAppend::Appended {
                    previous_bytes,
                    current_bytes: previous_bytes + gap + record_bytes_usize,
                    footerless_full: false,
                })
            }
            RecordFit::FooterlessSingle => Ok(StageAppend::Appended {
                previous_bytes: 0,
                current_bytes: record_bytes_usize,
                footerless_full: true,
            }),
            RecordFit::Full => Ok(StageAppend::NeedsSeal),
        }
    }

    /// Returns the currently flushable/sealable fill snapshot without waiting.
    pub fn shard_fill_snapshot(
        &self,
        shard_id: usize,
    ) -> Result<Option<ShardFillSnapshot>, StagingError> {
        let shard = self
            .shards
            .get(shard_id)
            .ok_or(StagingError::InvalidShard)?;
        let state = lock_unpoisoned(&shard.state);
        ensure_open(&state)?;
        if state.in_flight.is_some() {
            return Err(StagingError::WouldBlock);
        }
        if state.cursor.is_empty() {
            return Ok(None);
        }
        let unflushed_entries = state.cursor.unflushed_entries() as usize;
        Ok(Some(ShardFillSnapshot {
            bytes: state.cursor.unflushed_bytes(),
            records: unflushed_entries,
            has_cursor_entries: true,
            has_unsealed_footer: state.cursor.physical_record_count > 0,
            footerless_full: state.cursor.footerless,
        }))
    }

    /// Encodes one reserved record directly into the active MemTable via raw
    /// pointer writes and publishes its [`FooterEntry`] to the atomic bucket
    /// head with Release ordering.
    ///
    /// Caller must hold `append_gates[shard_id]`.
    pub fn encode_reserved<E>(
        &self,
        receipt: RegionAppendReservation,
        hash: u64,
        previous_location: Option<PackedLocation>,
        encode: impl FnOnce(&mut [u8]) -> Result<IndexEntry, E>,
    ) -> Result<StageAppend, StagingEncodeError<E>> {
        self.validate_reservation(receipt)?;
        let shard = self
            .shards
            .get(receipt.shard_id)
            .ok_or(StagingError::InvalidShard)?;

        let mut state = lock_unpoisoned(&shard.state);
        ensure_open(&state)?;
        let fit = state
            .cursor
            .can_fit_record(self.region_size, receipt.record_bytes);
        if fit == RecordFit::Full {
            return Ok(StageAppend::NeedsSeal);
        }
        let expected_offset =
            aligned_record_start(u64::from(state.cursor.data_end), receipt.record_bytes);
        if expected_offset != Some(u64::from(receipt.offset)) {
            return Err(StagingError::StaleReceipt.into());
        }
        if !state.cursor.is_empty()
            && (state.cursor.region_id != receipt.region_id
                || state.cursor.region_generation != receipt.region_created_seqno
                || receipt.seqno <= state.cursor.max_seqno)
        {
            return Err(StagingError::StaleReceipt.into());
        }
        if previous_location.is_some()
            && fit == RecordFit::Normal
            && state.cursor.reinsert_overrides.try_reserve(1).is_err()
        {
            return Ok(StageAppend::NeedsSeal);
        }

        let active_idx = state
            .active_slot
            .ok_or(StagingError::Invariant("staging active lost its buffer"))?;
        let active = &shard.slots[active_idx].buffer;
        let cursor = &mut state.cursor;
        let offset = receipt.offset as usize;
        let len = receipt.record_bytes as usize;
        let previous_unflushed = cursor.unflushed_bytes();

        // SAFETY: caller holds `append_gates[shard_id]` (sole writer), and
        // `offset..offset + len` lies strictly above `data_end` and below
        // `footer_start`, so no concurrent reader or DMA can observe it yet.
        let dst =
            unsafe { std::slice::from_raw_parts_mut(active.data.as_mut_ptr().add(offset), len) };
        let entry = encode(dst).map_err(StagingEncodeError::Encode)?;
        let loc = entry.location;
        if loc.region_id() != receipt.region_id
            || loc.offset() != receipt.offset
            || loc.record_len() != receipt.record_bytes
        {
            return Err(StagingError::StaleReceipt.into());
        }

        let gap_start = cursor.data_end as usize;
        if offset > gap_start {
            // SAFETY: caller holds `append_gates[shard_id]` (sole writer) and
            // `gap_start..offset` lies strictly above `cursor.data_end` and below
            // `footer_start`, so no concurrent reader or DMA can observe it.
            // Zeroing the alignment skip gap prevents `take_partial_flush`
            // zero-copy `full_pages` from persisting stale bytes from a reused
            // MemTableBuffer.
            unsafe {
                active.data.zero_range(gap_start, offset - gap_start);
            }
        }
        if cursor.is_empty() {
            cursor.region_id = receipt.region_id;
            cursor.region_generation = receipt.region_created_seqno;
        }
        cursor.data_end = receipt
            .offset
            .checked_add(receipt.record_bytes)
            .ok_or(StagingError::Invariant("staging data_end overflow"))?;
        cursor.max_seqno = cursor.max_seqno.max(receipt.seqno);
        cursor.physical_record_count = cursor
            .physical_record_count
            .checked_add(1)
            .ok_or(StagingError::Invariant("staging physical record overflow"))?;

        match fit {
            RecordFit::Normal => {
                let entry_idx = cursor.entry_count;
                let bucket = active.bucket_index(hash);
                let prev_idx = active.buckets[bucket].load(Ordering::Relaxed);
                let footer_entry =
                    FooterEntry::new_live(hash, receipt.offset, loc.index_size_class(), prev_idx)
                        .ok_or(StagingError::Invariant("invalid footer entry metadata"))?;
                let entry_offset = footer_entry_offset(self.chunk_bytes, entry_idx)
                    .ok_or(StagingError::Invariant("footer entry offset underflow"))?;
                let encoded = footer_entry.encode();
                // SAFETY: `entry_offset..entry_offset + 16` is unexposed until
                // `buckets[bucket].store(entry_idx, Release)`.
                unsafe {
                    active.data.write_bytes_at(entry_offset, &encoded);
                }
                if let Some(previous_location) = previous_location {
                    cursor.reinsert_overrides.push(ReinsertOverride {
                        entry_idx,
                        previous_location,
                    });
                }
                cursor.entry_count = entry_idx + 1;
                active.buckets[bucket].store(entry_idx, Ordering::Release);
                Ok(StageAppend::Appended {
                    previous_bytes: previous_unflushed,
                    current_bytes: cursor.unflushed_bytes(),
                    footerless_full: false,
                })
            }
            RecordFit::FooterlessSingle => {
                cursor.footerless = true;
                cursor.footerless_single = Some(FooterlessSinglePublish {
                    key_hash: hash,
                    location: loc,
                    previous_location,
                });
                active.single_record_deleted.store(false, Ordering::Relaxed);
                active.single_record_hash.store(hash, Ordering::Release);
                active
                    .single_record_len
                    .store(receipt.record_bytes, Ordering::Release);
                Ok(StageAppend::Appended {
                    previous_bytes: previous_unflushed,
                    current_bytes: cursor.unflushed_bytes(),
                    footerless_full: true,
                })
            }
            RecordFit::Full => unreachable!("checked above"),
        }
    }

    /// Appends a 16-byte `TOMBSTONE` [`FooterEntry`] to `active` if `active`
    /// has unsealed entries or `flushing` is in flight, maintaining delete
    /// linearizability for volatile readers and deferred `RegionIndex` flush.
    ///
    /// Caller must hold `append_gates[shard_id]`.
    pub fn append_tombstone(
        &self,
        shard_id: usize,
        hash: u64,
        region_id: u32,
        region_generation: u64,
        seqno: u64,
    ) -> Result<TombstoneAppend, StagingError> {
        self.append_tombstone_inner(shard_id, hash, region_id, region_generation, seqno, false)
    }

    /// Appends a 16-byte `TOMBSTONE` [`FooterEntry`] unconditionally into
    /// `active` when an otherwise-empty shard hits `RegionIndex` partition
    /// contention on `try_delete`, ensuring no `Ok` delete completes without
    /// either clearing `RegionIndex` or staging a volatile tombstone.
    ///
    /// Caller must hold `append_gates[shard_id]`.
    pub fn force_append_tombstone(
        &self,
        shard_id: usize,
        hash: u64,
        region_id: u32,
        region_generation: u64,
        seqno: u64,
    ) -> Result<TombstoneAppend, StagingError> {
        self.append_tombstone_inner(shard_id, hash, region_id, region_generation, seqno, true)
    }

    fn append_tombstone_inner(
        &self,
        shard_id: usize,
        hash: u64,
        region_id: u32,
        region_generation: u64,
        seqno: u64,
        force: bool,
    ) -> Result<TombstoneAppend, StagingError> {
        let shard = self
            .shards
            .get(shard_id)
            .ok_or(StagingError::InvalidShard)?;
        let mut state = lock_unpoisoned(&shard.state);
        ensure_open(&state)?;
        let flushing_active = matches!(
            state.in_flight,
            Some(InFlightFlush {
                mode: InFlightMode::FullSeal { .. },
                ..
            })
        );
        let has_unflushed = state.cursor.unflushed_entries() > 0;
        if !force && !has_unflushed && !flushing_active {
            return Ok(TombstoneAppend::NotNeeded);
        }
        let Some(active_idx) = state.active_slot else {
            return Err(StagingError::WouldBlock);
        };
        let active = &shard.slots[active_idx].buffer;
        let inflight_partial_end = match state.in_flight {
            Some(InFlightFlush {
                mode:
                    InFlightMode::Partial {
                        snapshot_entry_count,
                        ..
                    },
                ..
            }) => snapshot_entry_count,
            _ => 0,
        };
        let cursor = &mut state.cursor;
        if cursor.footerless {
            if cursor.flushed_entry_count == 0
                && active.flushed_entry_count.load(Ordering::Acquire) == 0
            {
                if active.single_record_hash.load(Ordering::Acquire) == hash {
                    active.single_record_deleted.store(true, Ordering::SeqCst);
                    let unflushed = cursor.unflushed_bytes();
                    return Ok(TombstoneAppend::Appended {
                        previous_entries: 1,
                        current_entries: 1,
                        previous_bytes: unflushed,
                        current_bytes: unflushed,
                    });
                }
                if !force && !flushing_active {
                    return Ok(TombstoneAppend::NotNeeded);
                }
            }
            return Ok(TombstoneAppend::NeedsSeal);
        }
        let unsubmitted_cut = cursor
            .flushed_entry_count
            .max(active.flushed_entry_count.load(Ordering::Acquire))
            .max(inflight_partial_end);
        let bucket = active.bucket_index(hash);
        let prev_idx = active.buckets[bucket].load(Ordering::Relaxed);
        if prev_idx != FOOTER_NO_PREV
            && prev_idx >= unsubmitted_cut
            && let Some(head) = active.entry_at(self.chunk_bytes, prev_idx)
            && head.key_hash == hash
            && head.is_tombstone()
        {
            cursor.max_seqno = cursor.max_seqno.max(seqno);
            let entries = cursor.unflushed_entries();
            let bytes = cursor.unflushed_bytes_with_footer();
            return Ok(TombstoneAppend::Appended {
                previous_entries: entries,
                current_entries: entries,
                previous_bytes: bytes,
                current_bytes: bytes,
            });
        }
        if !cursor.can_fit_tombstone(self.region_size) {
            return Ok(TombstoneAppend::NeedsSeal);
        }
        let previous_entries = cursor.unflushed_entries();
        let previous_bytes = cursor.unflushed_bytes_with_footer();
        if cursor.is_empty() {
            cursor.region_id = region_id;
            cursor.region_generation = region_generation;
        }
        cursor.max_seqno = cursor.max_seqno.max(seqno);
        let entry_idx = cursor.entry_count;
        let tombstone = FooterEntry::new_tombstone(hash, prev_idx);
        let entry_offset = footer_entry_offset(self.chunk_bytes, entry_idx)
            .ok_or(StagingError::Invariant("tombstone entry offset underflow"))?;
        let encoded = tombstone.encode();
        // SAFETY: `entry_offset..entry_offset + 16` is unexposed until Release.
        unsafe {
            active.data.write_bytes_at(entry_offset, &encoded);
        }
        cursor.entry_count = entry_idx + 1;
        active.buckets[bucket].store(entry_idx, Ordering::Release);
        Ok(TombstoneAppend::Appended {
            previous_entries,
            current_entries: cursor.unflushed_entries(),
            previous_bytes,
            current_bytes: cursor.unflushed_bytes_with_footer(),
        })
    }

    /// Snapshots a partial flush for `drain()` or periodic flush without
    /// sealing or rotating the Active Region.
    ///
    /// Copies any partial `< 4 KiB` tail into the shard's 4 KiB bounce buffer
    /// so `append_gates[shard_id]` can be released immediately before disk I/O.
    pub fn take_partial_flush(
        &self,
        shard_id: usize,
        make_span: impl FnOnce(u32, u64, u64, u64, u64) -> Result<RegionWriteSpan, StagingError>,
    ) -> Result<Option<StagedFlush>, StagingError> {
        let shard = self
            .shards
            .get(shard_id)
            .ok_or(StagingError::InvalidShard)?;
        let mut state = lock_unpoisoned(&shard.state);
        ensure_open(&state)?;
        if state.in_flight.is_some() {
            return Err(StagingError::WouldBlock);
        }
        if state.cursor.unflushed_entries() == 0 {
            return Ok(None);
        }
        let active_idx = state
            .active_slot
            .ok_or(StagingError::Invariant("staging active lost its buffer"))?;
        let active = Arc::clone(&shard.slots[active_idx].buffer);
        let region_id = state.cursor.region_id;
        let start_logical = u64::from(state.cursor.flushed_data_cursor);
        let end_logical = u64::from(state.cursor.data_end);
        let publish_start = state.cursor.flushed_entry_count;
        let publish_end = if state.cursor.footerless {
            1
        } else {
            state.cursor.entry_count
        };
        let delta_live = u64::from(
            state
                .cursor
                .physical_record_count
                .saturating_sub(state.cursor.flushed_physical_record_count),
        );
        let max_seqno = state.cursor.max_seqno;
        let span = make_span(region_id, start_logical, end_logical, delta_live, max_seqno)?;

        let write_start = align_down_4k(start_logical as usize);
        let full_pages_end = align_down_4k(end_logical as usize);
        let full_pages = if full_pages_end > write_start {
            // SAFETY: bytes `[write_start..full_pages_end]` are below
            // `data_end` and are never modified again by future appends.
            let buffer = unsafe {
                IoBuffer::for_shared_write(
                    Arc::clone(&active.data),
                    write_start,
                    full_pages_end - write_start,
                )
            }
            .map_err(|_| StagingError::Invariant("shared partial write buffer invalid"))?;
            Some(IoWriteSegment {
                start_offset: write_start as u64,
                end_offset: full_pages_end as u64,
                buffer,
            })
        } else {
            None
        };

        let tail_len = (end_logical as usize) - full_pages_end;
        let (tail_page, used_tail_buffer) = if tail_len > 0 {
            let mut lease = state
                .tail_page_buffer
                .take()
                .ok_or(StagingError::Invariant("staging lost tail bounce buffer"))?;
            let dst = lease
                .prepared_mut(BUFFER_ALIGNMENT)
                .ok_or(StagingError::Invariant("tail bounce buffer undersized"))?;
            // SAFETY: `full_pages_end..end_logical` is already written and we
            // hold `append_gates[shard_id]`, so no writer is mutating it.
            let src = unsafe { active.data.slice_unchecked(full_pages_end, tail_len) };
            dst[..tail_len].copy_from_slice(src);
            dst[tail_len..].fill(0);
            let buffer = IoBuffer::for_write(lease, BUFFER_ALIGNMENT)
                .map_err(|_| StagingError::Invariant("tail bounce IoBuffer invalid"))?;
            (
                Some(IoWriteSegment {
                    start_offset: full_pages_end as u64,
                    end_offset: (full_pages_end + BUFFER_ALIGNMENT) as u64,
                    buffer,
                }),
                true,
            )
        } else {
            (None, false)
        };

        let reinsert_overrides = mem::take(&mut state.cursor.reinsert_overrides);
        let footerless_single = state.cursor.footerless_single;
        let snapshot_data_end = state.cursor.data_end;
        let snapshot_entry_count = publish_end;
        let snapshot_physical_record_count = state.cursor.physical_record_count;

        state.in_flight = Some(InFlightFlush {
            span,
            mode: InFlightMode::Partial {
                snapshot_data_end,
                snapshot_entry_count,
                snapshot_physical_record_count,
                used_tail_buffer,
            },
        });
        Ok(Some(StagedFlush {
            span,
            buffer: active,
            kind: FlushKind::Partial {
                full_pages,
                tail_page,
            },
            footer_base_offset: self.chunk_bytes,
            publish_start_entry: publish_start,
            publish_end_entry: publish_end,
            reinsert_overrides,
            footerless_single,
        }))
    }

    /// Seals the active MemTable's footer in place at the end of the `region_size`
    /// buffer, moves `active -> flushing`, and swaps in `spare -> active` so
    /// foreground writes can resume immediately into a rotated Region.
    pub fn take_full_seal(
        &self,
        shard_id: usize,
        make_span: impl FnOnce(u32, u64, u64, u64, u64, u32) -> Result<RegionWriteSpan, StagingError>,
    ) -> Result<Option<StagedFlush>, StagingError> {
        let shard = self
            .shards
            .get(shard_id)
            .ok_or(StagingError::InvalidShard)?;
        let mut state = lock_unpoisoned(&shard.state);
        ensure_open(&state)?;
        if state.in_flight.is_some() {
            return Err(StagingError::WouldBlock);
        }
        if state.cursor.is_empty() {
            return Ok(None);
        }
        let Some(spare_idx) = state.spare_slot else {
            return Err(StagingError::WouldBlock);
        };
        let active_idx = state
            .active_slot
            .ok_or(StagingError::Invariant("staging active lost its buffer"))?;
        debug_assert_ne!(active_idx, spare_idx);
        let active = &shard.slots[active_idx].buffer;

        let region_id = state.cursor.region_id;
        let region_generation = state.cursor.region_generation;
        let data_end = state.cursor.data_end;
        let flushed_data_cursor = state.cursor.flushed_data_cursor;
        let entry_count = state.cursor.entry_count;
        let publish_start = state.cursor.flushed_entry_count;
        let physical_record_count = state.cursor.physical_record_count;
        let delta_live = u64::from(
            physical_record_count.saturating_sub(state.cursor.flushed_physical_record_count),
        );
        let max_seqno = state.cursor.max_seqno;
        let footerless = state.cursor.footerless;
        let footerless_single = state.cursor.footerless_single;

        let (used_offset, footer_len, publish_end) = if footerless {
            let used = align_up_4k(data_end as usize);
            // SAFETY: `[data_end..used]` is unexposed (readers stop at `single_record_len`).
            if used > data_end as usize {
                unsafe {
                    active
                        .data
                        .zero_range(data_end as usize, used - data_end as usize);
                }
            }
            (used, 0_u32, 1_u32)
        } else if physical_record_count == 0 {
            // Tombstones only, no physical data written to this Region.
            (0_usize, 0_u32, entry_count)
        } else {
            let entries_len = entry_count as usize * FOOTER_ENTRY_SIZE;
            let footer_len = u32::try_from(entries_len + FOOTER_TRAILER_SIZE)
                .map_err(|_| StagingError::Invariant("footer length overflow"))?;
            let footer_start = self.chunk_bytes - footer_len as usize;
            if footer_start > data_end as usize {
                // SAFETY: `[data_end..footer_start]` is unexposed to volatile readers
                // (append gate held) and must be zeroed before sealing to disk because
                // `reset_exclusive` only resets the volatile hash buckets.
                unsafe {
                    active
                        .data
                        .zero_range(data_end as usize, footer_start - data_end as usize);
                }
            }
            // SAFETY: `[footer_start..region_size - 64]` is immutable (append
            // gate held) and `[region_size - 64..region_size]` is never read by
            // volatile readers.
            let entries_slice = unsafe { active.data.slice_unchecked(footer_start, entries_len) };
            let entries_crc32c = crc32c(&[entries_slice]);
            let trailer = FooterTrailer {
                entry_count,
                region_generation,
                data_end_offset: data_end,
                footer_start_offset: footer_start as u32,
                physical_record_count,
                entries_crc32c,
            };
            let encoded_trailer = trailer.encode().ok_or(StagingError::Invariant(
                "failed to encode full-seal trailer",
            ))?;
            unsafe {
                active
                    .data
                    .write_bytes_at(self.chunk_bytes - FOOTER_TRAILER_SIZE, &encoded_trailer);
            }
            (self.chunk_bytes, footer_len, entry_count)
        };

        let span = make_span(
            region_id,
            u64::from(flushed_data_cursor),
            used_offset as u64,
            delta_live,
            max_seqno,
            footer_len,
        )?;

        let write_start = align_down_4k(flushed_data_cursor as usize);
        let segment = if used_offset > write_start {
            // SAFETY: `active` is moving to `flushing` and will never be
            // written again until recycled after I/O completion and reader drain.
            let buffer = unsafe {
                IoBuffer::for_shared_write(
                    Arc::clone(&active.data),
                    write_start,
                    used_offset - write_start,
                )
            }
            .map_err(|_| StagingError::Invariant("shared full-seal write buffer invalid"))?;
            Some(IoWriteSegment {
                start_offset: write_start as u64,
                end_offset: used_offset as u64,
                buffer,
            })
        } else {
            None
        };

        let reinsert_overrides = mem::take(&mut state.cursor.reinsert_overrides);
        state.cursor.reset();
        state.spare_slot = None;
        state.active_slot = Some(spare_idx);
        shard.slots[spare_idx]
            .lifecycle
            .0
            .store(SLOT_LIFECYCLE_LIVE, Ordering::SeqCst);
        state.lookup_epoch = next_epoch(state.lookup_epoch);
        shard.lookup_word.0.store(
            pack_lookup_word(state.lookup_epoch, Some(spare_idx), Some(active_idx)),
            Ordering::Release,
        );
        state.in_flight = Some(InFlightFlush {
            span,
            mode: InFlightMode::FullSeal {
                slot_idx: active_idx,
            },
        });
        Ok(Some(StagedFlush {
            span,
            buffer: Arc::clone(active),
            kind: FlushKind::FullSeal { segment },
            footer_base_offset: self.chunk_bytes,
            publish_start_entry: publish_start,
            publish_end_entry: publish_end,
            reinsert_overrides,
            footerless_single,
        }))
    }

    /// Detaches the active MemTable during `close_warm()`, waits via condvar
    /// for all in-flight volatile readers on that slot to exit, compacts its
    /// footer to `used_offset = align_up_4k(data_end + footer_len)`, and
    /// returns one final aligned write segment.
    pub fn take_warm_close_seal(
        &self,
        shard_id: usize,
        make_span: impl FnOnce(u32, u64, u64, u64, u64, u32) -> Result<RegionWriteSpan, StagingError>,
    ) -> Result<Option<StagedFlush>, StagingError> {
        let shard = self
            .shards
            .get(shard_id)
            .ok_or(StagingError::InvalidShard)?;
        let (
            active_idx,
            active,
            region_id,
            region_generation,
            data_end,
            flushed_data_cursor,
            entry_count,
            publish_start,
            physical_record_count,
            delta_live,
            max_seqno,
            footerless,
            footerless_single,
            reinsert_overrides,
        ) = {
            let mut state = lock_unpoisoned(&shard.state);
            ensure_open(&state)?;
            if state.in_flight.is_some() {
                return Err(StagingError::WouldBlock);
            }
            if !state.cursor.has_unsealed_data_for_warm_close() {
                return Ok(None);
            }
            let active_idx = state
                .active_slot
                .take()
                .ok_or(StagingError::Invariant("staging active lost its buffer"))?;
            let region_id = state.cursor.region_id;
            let region_generation = state.cursor.region_generation;
            let data_end = state.cursor.data_end;
            let flushed_data_cursor = state.cursor.flushed_data_cursor;
            let entry_count = state.cursor.entry_count;
            let publish_start = state.cursor.flushed_entry_count;
            let physical_record_count = state.cursor.physical_record_count;
            let delta_live = u64::from(
                physical_record_count.saturating_sub(state.cursor.flushed_physical_record_count),
            );
            let max_seqno = state.cursor.max_seqno;
            let footerless = state.cursor.footerless;
            let footerless_single = state.cursor.footerless_single;
            let reinsert_overrides = mem::take(&mut state.cursor.reinsert_overrides);
            state.cursor.reset();

            // Detach from lookup_word and transition to DRAINING with SeqCst
            // Dekker ordering before checking reader stripes.
            state.lookup_epoch = next_epoch(state.lookup_epoch);
            shard.lookup_word.0.store(
                pack_lookup_word(state.lookup_epoch, None, None),
                Ordering::Release,
            );
            state.drain_targets[active_idx] = DrainTarget::WarmCloseWait;
            shard.slots[active_idx]
                .lifecycle
                .0
                .store(SLOT_LIFECYCLE_DRAINING, Ordering::SeqCst);
            while shard.slots[active_idx].total_readers_seqcst() != 0 {
                state = wait_unpoisoned(&shard.slot_drained, state);
            }
            state.drain_targets[active_idx] = DrainTarget::None;

            let slot = &shard.slots[active_idx];
            if Arc::strong_count(&slot.buffer) != 1 || Arc::strong_count(&slot.buffer.data) != 1 {
                state.failed = true;
                return Err(StagingError::Invariant(
                    "warm-close staging buffer still referenced",
                ));
            }
            let active = Arc::clone(&slot.buffer);
            (
                active_idx,
                active,
                region_id,
                region_generation,
                data_end,
                flushed_data_cursor,
                entry_count,
                publish_start,
                physical_record_count,
                delta_live,
                max_seqno,
                footerless,
                footerless_single,
                reinsert_overrides,
            )
        };

        let (used_offset, footer_len, publish_end) = if physical_record_count == 0 {
            (0_usize, 0_u32, entry_count)
        } else if footerless {
            let used = align_up_4k(data_end as usize);
            if used > data_end as usize {
                // SAFETY: exclusive ownership established above.
                unsafe {
                    active
                        .data
                        .zero_range(data_end as usize, used - data_end as usize);
                }
            }
            (used, 0_u32, 1_u32)
        } else {
            let entries_len = entry_count as usize * FOOTER_ENTRY_SIZE;
            let footer_len = u32::try_from(entries_len + FOOTER_TRAILER_SIZE)
                .map_err(|_| StagingError::Invariant("warm-close footer length overflow"))?;
            let min_total = (data_end as usize)
                .checked_add(footer_len as usize)
                .ok_or(StagingError::Invariant("warm-close used_offset overflow"))?;
            let used_offset = align_up_4k(min_total);
            if used_offset > self.chunk_bytes {
                return Err(StagingError::Invariant(
                    "warm-close used_offset exceeds Region size",
                ));
            }
            let old_entries_start = self.chunk_bytes - FOOTER_TRAILER_SIZE - entries_len;
            let new_entries_start = used_offset - FOOTER_TRAILER_SIZE - entries_len;
            // SAFETY: exclusive ownership of `active` and `active.data` is
            // established above; `copy_within_exclusive` handles overlap.
            unsafe {
                if old_entries_start != new_entries_start && entries_len > 0 {
                    active.data.copy_within_exclusive(
                        old_entries_start,
                        new_entries_start,
                        entries_len,
                    );
                }
                if new_entries_start > data_end as usize {
                    active
                        .data
                        .zero_range(data_end as usize, new_entries_start - data_end as usize);
                }
            }
            let entries_slice =
                unsafe { active.data.slice_unchecked(new_entries_start, entries_len) };
            let entries_crc32c = crc32c(&[entries_slice]);
            let trailer = FooterTrailer {
                entry_count,
                region_generation,
                data_end_offset: data_end,
                footer_start_offset: new_entries_start as u32,
                physical_record_count,
                entries_crc32c,
            };
            let encoded_trailer = trailer.encode().ok_or(StagingError::Invariant(
                "failed to encode warm-close trailer",
            ))?;
            // SAFETY: exclusive ownership established above.
            unsafe {
                active
                    .data
                    .write_bytes_at(used_offset - FOOTER_TRAILER_SIZE, &encoded_trailer);
            }
            (used_offset, footer_len, entry_count)
        };

        let span = make_span(
            region_id,
            u64::from(flushed_data_cursor),
            used_offset as u64,
            delta_live,
            max_seqno,
            footer_len,
        )?;
        let write_start = align_down_4k(flushed_data_cursor as usize);
        let segment = if used_offset > write_start {
            // SAFETY: exclusive ownership until I/O finishes.
            let buffer = unsafe {
                IoBuffer::for_shared_write(
                    Arc::clone(&active.data),
                    write_start,
                    used_offset - write_start,
                )
            }
            .map_err(|_| StagingError::Invariant("shared warm-close write buffer invalid"))?;
            Some(IoWriteSegment {
                start_offset: write_start as u64,
                end_offset: used_offset as u64,
                buffer,
            })
        } else {
            None
        };

        let mut state = lock_unpoisoned(&shard.state);
        state.in_flight = Some(InFlightFlush {
            span,
            mode: InFlightMode::WarmCloseSeal {
                slot_idx: active_idx,
            },
        });
        Ok(Some(StagedFlush {
            span,
            buffer: active,
            kind: FlushKind::WarmCloseSeal { segment },
            footer_base_offset: if physical_record_count == 0 {
                self.chunk_bytes
            } else {
                used_offset
            },
            publish_start_entry: publish_start,
            publish_end_entry: publish_end,
            reinsert_overrides,
            footerless_single,
        }))
    }

    pub fn finish_success(
        &self,
        span: RegionWriteSpan,
        buffer: Arc<MemTableBuffer>,
        tail_lease: Option<BufferLease>,
    ) -> Result<(), StagingError> {
        let shard = self
            .shards
            .get(span.shard_id)
            .ok_or(StagingError::InvalidShard)?;
        let mut state = lock_unpoisoned(&shard.state);
        let Some(in_flight) = state.in_flight.take() else {
            state.failed = true;
            return Err(StagingError::StaleReceipt);
        };
        if in_flight.span != span {
            state.failed = true;
            return Err(StagingError::StaleReceipt);
        }
        match in_flight.mode {
            InFlightMode::Partial {
                snapshot_data_end,
                snapshot_entry_count,
                snapshot_physical_record_count,
                used_tail_buffer,
            } => {
                drop(buffer);
                if used_tail_buffer {
                    let Some(lease) = tail_lease else {
                        state.failed = true;
                        return Err(StagingError::StaleReceipt);
                    };
                    state.tail_page_buffer = Some(lease);
                }
                state.cursor.flushed_data_cursor = snapshot_data_end;
                state.cursor.flushed_entry_count = snapshot_entry_count;
                state.cursor.flushed_physical_record_count = snapshot_physical_record_count;
            }
            InFlightMode::FullSeal { slot_idx } => {
                if !Arc::ptr_eq(&buffer, &shard.slots[slot_idx].buffer) {
                    state.failed = true;
                    return Err(StagingError::StaleReceipt);
                }
                drop(buffer);
                if state.spare_slot.is_some() {
                    state.failed = true;
                    return Err(StagingError::Invariant(
                        "staging completion found occupied spare buffer",
                    ));
                }
                // Detach from lookup_word first, then transition lifecycle to
                // DRAINING with SeqCst Dekker ordering before checking readers.
                // If readers are still active, return immediately without
                // spinning; the last `SlotReadGuard::drop` completes reset and
                // returns `spare_slot`.
                state.lookup_epoch = next_epoch(state.lookup_epoch);
                shard.lookup_word.0.store(
                    pack_lookup_word(state.lookup_epoch, state.active_slot, None),
                    Ordering::Release,
                );
                state.drain_targets[slot_idx] = DrainTarget::ReturnToSpare;
                shard.slots[slot_idx]
                    .lifecycle
                    .0
                    .store(SLOT_LIFECYCLE_DRAINING, Ordering::SeqCst);
                if shard.slots[slot_idx].total_readers_seqcst() == 0 {
                    let _ = complete_return_to_spare_locked(shard, &mut state, slot_idx)?;
                }
            }
            InFlightMode::WarmCloseSeal { slot_idx } => {
                if !Arc::ptr_eq(&buffer, &shard.slots[slot_idx].buffer) {
                    state.failed = true;
                    return Err(StagingError::StaleReceipt);
                }
                drop(buffer);
                // A preempted reader that loaded the pre-detach `lookup_word`
                // may briefly pulse `reader_stripes` (`0 -> 1 -> 0`) before
                // observing `DRAINING` and dropping its guard. Wait via
                // `slot_drained` until any transient probe exits before
                // verifying ownership and resetting the slot.
                state.drain_targets[slot_idx] = DrainTarget::WarmCloseWait;
                while shard.slots[slot_idx].total_readers_seqcst() != 0 {
                    state = wait_unpoisoned(&shard.slot_drained, state);
                }
                state.drain_targets[slot_idx] = DrainTarget::None;

                let slot = &shard.slots[slot_idx];
                if Arc::strong_count(&slot.buffer) != 1 || Arc::strong_count(&slot.buffer.data) != 1
                {
                    state.failed = true;
                    return Err(StagingError::Invariant(
                        "warm-close staging buffer still referenced on completion",
                    ));
                }
                // SAFETY: `take_warm_close_seal` detached this slot and set
                // lifecycle to `DRAINING`, all readers (including any transient
                // pre-detach probes) have exited with SeqCst ordering, and both
                // strong counts are confirmed 1.
                unsafe {
                    slot.buffer.reset_exclusive();
                }
                slot.lifecycle
                    .0
                    .store(SLOT_LIFECYCLE_LIVE, Ordering::SeqCst);
                state.active_slot = Some(slot_idx);
                state.lookup_epoch = next_epoch(state.lookup_epoch);
                shard.lookup_word.0.store(
                    pack_lookup_word(state.lookup_epoch, Some(slot_idx), None),
                    Ordering::Release,
                );
            }
        }
        if state.failed {
            Err(StagingError::Failed)
        } else if state.closed {
            Err(StagingError::Closed)
        } else {
            Ok(())
        }
    }

    pub fn finish_failure(
        &self,
        span: RegionWriteSpan,
        tail_lease: Option<BufferLease>,
    ) -> Result<(), StagingError> {
        let shard = self
            .shards
            .get(span.shard_id)
            .ok_or(StagingError::InvalidShard)?;
        let mut state = lock_unpoisoned(&shard.state);
        state.failed = true;
        state.lookup_epoch = next_epoch(state.lookup_epoch);
        shard.lookup_word.0.store(
            pack_lookup_word(state.lookup_epoch, state.active_slot, None),
            Ordering::Release,
        );
        if let Some(in_flight) = state.in_flight.take() {
            if let InFlightMode::FullSeal { slot_idx } = in_flight.mode {
                shard.slots[slot_idx]
                    .lifecycle
                    .0
                    .store(SLOT_LIFECYCLE_DRAINING, Ordering::SeqCst);
            }
            if in_flight.span == span
                && let Some(lease) = tail_lease
            {
                state.tail_page_buffer = Some(lease);
            }
        }
        shard.slot_drained.notify_all();
        Ok(())
    }

    pub fn close(&self) {
        for shard in &self.shards {
            let mut state = lock_unpoisoned(&shard.state);
            state.closed = true;
        }
    }

    fn validate_reservation(&self, receipt: RegionAppendReservation) -> Result<(), StagingError> {
        let end = reservation_end(receipt).ok_or(StagingError::StaleReceipt)?;
        if receipt.seqno == 0
            || receipt.record_bytes == 0
            || !receipt.record_bytes.is_multiple_of(RECORD_ALIGNMENT)
            || !receipt.offset.is_multiple_of(RECORD_ALIGNMENT)
            || end > self.region_size
        {
            return Err(StagingError::StaleReceipt);
        }
        Ok(())
    }
}

#[inline]
fn memtable_bucket(hash: u64, bucket_shift: u32) -> usize {
    let mixed = hash ^ hash.rotate_right(32);
    (mixed.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> bucket_shift) as usize
}

#[inline]
fn footer_entry_offset(base_offset: usize, entry_idx: u32) -> Option<usize> {
    let entry_slot = (entry_idx as usize).checked_add(1)?;
    let offset_from_end = entry_slot
        .checked_mul(FOOTER_ENTRY_SIZE)?
        .checked_add(FOOTER_TRAILER_SIZE)?;
    base_offset.checked_sub(offset_from_end)
}

#[inline]
const fn align_down_4k(value: usize) -> usize {
    value & !(DIRECT_IO_ALIGNMENT - 1)
}

#[inline]
const fn align_up_4k(value: usize) -> usize {
    (value + DIRECT_IO_ALIGNMENT - 1) & !(DIRECT_IO_ALIGNMENT - 1)
}

fn validate_volatile_record<'a>(
    record: &'a [u8],
    hash: u64,
    key: &[u8],
) -> Option<(&'a [u8], u64)> {
    let header = RecordHeader::decode(record.get(..RECORD_HEADER_SIZE)?)?;
    if header.key_hash != hash {
        return None;
    }
    let key_len = usize::from(header.key_len);
    let value_len = header.value_len as usize;
    let key_end = RECORD_HEADER_SIZE.checked_add(key_len)?;
    let payload_end = key_end.checked_add(value_len)?;
    if payload_end > record.len() {
        return None;
    }
    if &record[RECORD_HEADER_SIZE..key_end] != key {
        return None;
    }
    if crc32c(&[&record[RECORD_HEADER_SIZE..payload_end]]) != header.payload_crc {
        return None;
    }
    Some((&record[key_end..payload_end], header.seqno))
}

fn complete_return_to_spare_locked(
    shard: &ShardStaging,
    state: &mut ShardState,
    slot_idx: usize,
) -> Result<Option<SpareReadyNotifier>, StagingError> {
    let slot = &shard.slots[slot_idx];
    if Arc::strong_count(&slot.buffer) != 1 || Arc::strong_count(&slot.buffer.data) != 1 {
        state.failed = true;
        return Err(StagingError::Invariant(
            "staging buffer still referenced after readers drained",
        ));
    }
    // SAFETY: `slot_idx` was detached from `lookup_word`, its lifecycle is
    // `DRAINING`, all 64 reader stripes summed to 0 under SeqCst Dekker
    // ordering, and both `slot.buffer` and `slot.buffer.data` have sole
    // strong ownership (strong_count == 1).
    unsafe {
        slot.buffer.reset_exclusive();
    }
    slot.lifecycle
        .0
        .store(SLOT_LIFECYCLE_SPARE_IDLE, Ordering::Release);
    state.drain_targets[slot_idx] = DrainTarget::None;
    if state.spare_slot.is_some() {
        state.failed = true;
        return Err(StagingError::Invariant(
            "staging completion found occupied spare buffer",
        ));
    }
    state.spare_slot = Some(slot_idx);
    shard.slot_drained.notify_all();
    Ok(shard.spare_ready_notify.get().cloned())
}

fn try_complete_slot_drain(shard: &ShardStaging, slot_idx: usize) {
    let notify = {
        let mut state = lock_unpoisoned(&shard.state);
        let target = state.drain_targets[slot_idx];
        if target == DrainTarget::None {
            return;
        }
        let slot = &shard.slots[slot_idx];
        if slot.lifecycle.0.load(Ordering::SeqCst) != SLOT_LIFECYCLE_DRAINING {
            return;
        }
        if slot.total_readers_seqcst() != 0 {
            return;
        }
        match target {
            DrainTarget::None => return,
            DrainTarget::WarmCloseWait => {
                shard.slot_drained.notify_all();
                None
            }
            DrainTarget::ReturnToSpare => {
                match complete_return_to_spare_locked(shard, &mut state, slot_idx) {
                    Ok(notify) => notify,
                    Err(_) => {
                        shard.slot_drained.notify_all();
                        None
                    }
                }
            }
        }
    };
    if let Some(notify) = notify {
        notify();
    }
}

fn wait_unpoisoned<'a, T>(condvar: &Condvar, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
    condvar
        .wait(guard)
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn ensure_open(state: &ShardState) -> Result<(), StagingError> {
    if state.failed {
        Err(StagingError::Failed)
    } else if state.closed {
        Err(StagingError::Closed)
    } else {
        Ok(())
    }
}

fn reservation_end(receipt: RegionAppendReservation) -> Option<u64> {
    u64::from(receipt.offset).checked_add(u64::from(receipt.record_bytes))
}

fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    use super::*;
    use crate::managed_memory::ManagedMemoryLimits;
    use crate::region::record::codec::RecordPayload;
    use crate::region::record::codec::encode_value_into_hashed;
    use crate::region::record::codec::hash_key;
    use crate::region::record::codec::required_record_bytes;

    fn managed_memory(memory_limit_bytes: usize) -> ManagedMemory {
        ManagedMemory::try_new(ManagedMemoryLimits {
            memory_limit_bytes,
            reserved_memory_bytes: 0,
        })
        .unwrap()
    }

    #[test]
    fn two_ended_memtable_supports_volatile_lookup_tombstones_and_full_seal() {
        let region_bytes = 64 * 1024;
        let managed = managed_memory(4 * 1024 * 1024);
        let staging =
            AppendStaging::try_new(1, region_bytes, region_bytes as u64, &managed).unwrap();
        assert_eq!(
            managed.snapshot().current_bytes,
            2 * (region_bytes
                + memtable_buckets_bytes(region_bytes)
                + reader_stripes_bytes_per_slot())
                + BUFFER_ALIGNMENT
        );

        let key = b"alpha";
        let hash = hash_key(1, key);
        let val1 = b"first-value";
        let len1 = required_record_bytes(key.len(), val1.len()).unwrap();
        let receipt1 = RegionAppendReservation {
            shard_id: 0,
            region_id: 1,
            region_created_seqno: 1,
            offset: 0,
            record_bytes: len1,
            seqno: 10,
        };
        let payload1 = RecordPayload::new(key, val1);
        staging
            .encode_reserved(receipt1, hash, None, |dst| {
                encode_value_into_hashed(dst, receipt1, hash, len1, &payload1)
            })
            .unwrap();

        assert_eq!(
            staging.lookup_volatile(0, hash, key, |v, s| (v.to_vec(), s)),
            VolatileLookup::Hit((val1.to_vec(), 10))
        );

        // Overwrite with newer value; volatile lookup must return newest.
        let val2 = b"second-value-longer";
        let len2 = required_record_bytes(key.len(), val2.len()).unwrap();
        let receipt2 = RegionAppendReservation {
            shard_id: 0,
            region_id: 1,
            region_created_seqno: 1,
            offset: len1,
            record_bytes: len2,
            seqno: 11,
        };
        let payload2 = RecordPayload::new(key, val2);
        staging
            .encode_reserved(receipt2, hash, None, |dst| {
                encode_value_into_hashed(dst, receipt2, hash, len2, &payload2)
            })
            .unwrap();
        assert_eq!(
            staging.lookup_volatile(0, hash, key, |v, s| (v.to_vec(), s)),
            VolatileLookup::Hit((val2.to_vec(), 11))
        );

        // Append tombstone; volatile lookup must return Deleted.
        assert!(matches!(
            staging.append_tombstone(0, hash, 1, 1, 12).unwrap(),
            TombstoneAppend::Appended { .. }
        ));
        assert_eq!(
            staging.lookup_volatile(0, hash, key, |v, s| (v.to_vec(), s)),
            VolatileLookup::Deleted
        );

        // Full seal writes FooterTrailer at end of region_bytes and moves active -> flushing.
        let job = staging
            .take_full_seal(0, |region_id, start, end, live, max_seqno, footer_len| {
                Ok(RegionWriteSpan {
                    shard_id: 0,
                    region_id,
                    start_offset: start,
                    end_offset: end,
                    record_count: live,
                    max_seqno,
                    footer_len,
                    seal: true,
                })
            })
            .unwrap()
            .unwrap();
        assert_eq!(job.span.end_offset, region_bytes as u64);
        assert_eq!(job.span.footer_len, 3 * 16 + 64);
        assert_eq!(job.publish_start_entry, 0);
        assert_eq!(job.publish_end_entry, 3);
        let FlushKind::FullSeal {
            segment: Some(segment),
        } = job.kind
        else {
            panic!("expected full seal segment");
        };
        let bytes = segment.buffer.as_slice().unwrap();
        let trailer = FooterTrailer::decode(&bytes[region_bytes - 64..]).unwrap();
        assert_eq!(trailer.entry_count, 3);
        assert_eq!(trailer.physical_record_count, 2);
        assert_eq!(trailer.data_end_offset, len1 + len2);
        assert_eq!(
            trailer.footer_start_offset as usize,
            region_bytes - 64 - 3 * 16
        );
        // While flushing, volatile lookup still sees Deleted via `flushing` slot.
        assert_eq!(
            staging.lookup_volatile(0, hash, key, |v, s| (v.to_vec(), s)),
            VolatileLookup::Deleted
        );
        job.buffer.advance_flushed_entry_count(3);
        drop(segment);
        staging.finish_success(job.span, job.buffer, None).unwrap();
        assert_eq!(
            staging.lookup_volatile(0, hash, key, |v, s| (v.to_vec(), s)),
            VolatileLookup::Miss
        );
    }

    #[test]
    fn single_record_full_region_is_admitted_footerless() {
        let region_bytes = 4096;
        let managed = managed_memory(4 * 1024 * 1024);
        let staging =
            AppendStaging::try_new(1, region_bytes, region_bytes as u64, &managed).unwrap();
        let key = b"full";
        let value = vec![0x5a; region_bytes - RECORD_HEADER_SIZE - key.len()];
        let record_len = required_record_bytes(key.len(), value.len()).unwrap();
        assert_eq!(record_len as usize, region_bytes);
        assert_eq!(
            staging.preflight_append(0, record_len).unwrap(),
            StageAppend::Appended {
                previous_bytes: 0,
                current_bytes: region_bytes,
                footerless_full: true,
            }
        );
        let hash = hash_key(1, key);
        let receipt = RegionAppendReservation {
            shard_id: 0,
            region_id: 1,
            region_created_seqno: 1,
            offset: 0,
            record_bytes: record_len,
            seqno: 5,
        };
        let payload = RecordPayload::new(key, &value);
        staging
            .encode_reserved(receipt, hash, None, |dst| {
                encode_value_into_hashed(dst, receipt, hash, record_len, &payload)
            })
            .unwrap();
        assert_eq!(
            staging.lookup_volatile(0, hash, key, |v, s| (v.to_vec(), s)),
            VolatileLookup::Hit((value, 5))
        );
        assert_eq!(
            staging.preflight_append(0, 64).unwrap(),
            StageAppend::NeedsSeal
        );
    }

    #[test]
    fn tombstone_only_warm_close_seal_uses_full_chunk_footer_base() {
        let region_bytes = 64 * 1024;
        let managed = managed_memory(4 * 1024 * 1024);
        let staging =
            AppendStaging::try_new(1, region_bytes, region_bytes as u64, &managed).unwrap();

        let key = b"deleted-after-seal";
        let hash = hash_key(7, key);
        let len = required_record_bytes(key.len(), 8).unwrap();
        let receipt = RegionAppendReservation {
            shard_id: 0,
            region_id: 1,
            region_created_seqno: 1,
            offset: 0,
            record_bytes: len,
            seqno: 10,
        };
        let payload = RecordPayload::new(key, b"12345678");
        staging
            .encode_reserved(receipt, hash, None, |dst| {
                encode_value_into_hashed(dst, receipt, hash, len, &payload)
            })
            .unwrap();

        // FullSeal moves region 1 to `flushing` and installs empty `spare` as `active`.
        let seal_job = staging
            .take_full_seal(0, |region_id, start, end, live, max_seqno, footer_len| {
                Ok(RegionWriteSpan {
                    shard_id: 0,
                    region_id,
                    start_offset: start,
                    end_offset: end,
                    record_count: live,
                    max_seqno,
                    footer_len,
                    seal: true,
                })
            })
            .unwrap()
            .unwrap();

        // Delete lands while `flushing` is active, placing a tombstone in the
        // otherwise empty `active` MemTable (physical_record_count == 0).
        assert!(matches!(
            staging.append_tombstone(0, hash, 2, 2, 11).unwrap(),
            TombstoneAppend::Appended { .. }
        ));
        assert_eq!(
            staging.lookup_volatile(0, hash, key, |v, s| (v.to_vec(), s)),
            VolatileLookup::Deleted
        );

        // Finish FullSeal, then run WarmCloseSeal on the tombstone-only active Region.
        drop(seal_job.kind);
        staging
            .finish_success(seal_job.span, seal_job.buffer, None)
            .unwrap();

        let warm_job = staging
            .take_warm_close_seal(0, |region_id, start, end, live, max_seqno, footer_len| {
                assert_eq!(region_id, 2);
                assert_eq!(start, 0);
                assert_eq!(end, 0);
                assert_eq!(live, 0);
                assert_eq!(footer_len, 0);
                Ok(RegionWriteSpan {
                    shard_id: 0,
                    region_id,
                    start_offset: start,
                    end_offset: end,
                    record_count: live,
                    max_seqno,
                    footer_len,
                    seal: true,
                })
            })
            .unwrap()
            .unwrap();
        assert_eq!(warm_job.footer_base_offset, region_bytes);
        assert_eq!(warm_job.publish_start_entry, 0);
        assert_eq!(warm_job.publish_end_entry, 1);
        let decoded = warm_job
            .buffer
            .entry_at(warm_job.footer_base_offset, 0)
            .expect("tombstone entry must decode from chunk_bytes base");
        assert_eq!(decoded.key_hash, hash);
        assert!(decoded.is_tombstone());
        staging
            .finish_success(warm_job.span, warm_job.buffer, None)
            .unwrap();
    }

    #[test]
    fn completion_fences_stale_receipts_and_write_failure_is_sticky() {
        let region_bytes = 64 * 1024;
        let managed = managed_memory(8 * 1024 * 1024);
        let staging =
            AppendStaging::try_new(1, region_bytes, region_bytes as u64, &managed).unwrap();
        let key = b"fence";
        let hash = hash_key(1, key);
        let len = required_record_bytes(key.len(), 8).unwrap();
        let receipt = RegionAppendReservation {
            shard_id: 0,
            region_id: 1,
            region_created_seqno: 1,
            offset: 0,
            record_bytes: len,
            seqno: 11,
        };
        // Encoder returning a mismatched location is rejected as StaleReceipt.
        let wrong_location = IndexEntry {
            location: PackedLocation::new(9, 0, len).unwrap(),
        };
        assert_eq!(
            staging.encode_reserved(receipt, hash, None, |target| {
                target.fill(0x22);
                Ok::<IndexEntry, ()>(wrong_location)
            }),
            Err(StagingEncodeError::Staging(StagingError::StaleReceipt))
        );

        let payload = RecordPayload::new(key, b"12345678");
        staging
            .encode_reserved(receipt, hash, None, |target| {
                encode_value_into_hashed(target, receipt, hash, len, &payload)
            })
            .unwrap();
        let job = staging
            .take_partial_flush(0, |region_id, start, end, live, max_seqno| {
                Ok(RegionWriteSpan {
                    shard_id: 0,
                    region_id,
                    start_offset: start,
                    end_offset: end,
                    record_count: live,
                    max_seqno,
                    footer_len: 0,
                    seal: false,
                })
            })
            .unwrap()
            .unwrap();
        let mut stale = job.span;
        stale.max_seqno += 1;
        let FlushKind::Partial {
            tail_page: Some(tail_seg),
            ..
        } = job.kind
        else {
            panic!("expected partial tail segment");
        };
        let tail_lease = tail_seg.buffer.into_lease();
        assert_eq!(
            staging.finish_success(stale, job.buffer, Some(tail_lease)),
            Err(StagingError::StaleReceipt)
        );
        let later = RegionAppendReservation {
            shard_id: 0,
            region_id: 1,
            region_created_seqno: 1,
            offset: len,
            record_bytes: len,
            seqno: 12,
        };
        assert_eq!(
            staging.encode_reserved(later, hash, None, |target| {
                encode_value_into_hashed(target, later, hash, len, &payload)
            }),
            Err(StagingEncodeError::Staging(StagingError::Failed))
        );

        // Write failure with a quarantined/unreturned tail lease is sticky.
        let other = AppendStaging::try_new(1, region_bytes, region_bytes as u64, &managed).unwrap();
        other
            .encode_reserved(receipt, hash, None, |target| {
                encode_value_into_hashed(target, receipt, hash, len, &payload)
            })
            .unwrap();
        let job = other
            .take_partial_flush(0, |region_id, start, end, live, max_seqno| {
                Ok(RegionWriteSpan {
                    shard_id: 0,
                    region_id,
                    start_offset: start,
                    end_offset: end,
                    record_count: live,
                    max_seqno,
                    footer_len: 0,
                    seal: false,
                })
            })
            .unwrap()
            .unwrap();
        drop(job.kind);
        drop(job.buffer);
        other.finish_failure(job.span, None).unwrap();
        assert_eq!(
            other.encode_reserved(later, hash, None, |target| {
                encode_value_into_hashed(target, later, hash, len, &payload)
            }),
            Err(StagingEncodeError::Staging(StagingError::Failed))
        );
    }

    #[test]
    fn memtable_buckets_scale_with_region_size_and_match_reservation() {
        for (region_bytes, expected_buckets) in [
            (0_usize, 256),
            (4 * 1024, 256),
            (512 * 1024, 256),
            (1024 * 1024, 256),
            (2 * 1024 * 1024, 512),
            (4 * 1024 * 1024, 1024),
            (16 * 1024 * 1024, 4096),
            (24 * 1024 * 1024, 8192),
            (32 * 1024 * 1024, 8192),
            (64 * 1024 * 1024, 16_384),
            (128 * 1024 * 1024, 32_768),
            (256 * 1024 * 1024, 65_536),
            (512 * 1024 * 1024, 65_536),
        ] {
            assert_eq!(
                memtable_buckets_for_region(region_bytes),
                expected_buckets,
                "region_bytes={region_bytes}"
            );
            assert_eq!(
                memtable_buckets_bytes(region_bytes),
                expected_buckets * size_of::<AtomicU32>(),
                "region_bytes={region_bytes}"
            );
        }
        assert_eq!(memtable_buckets_bytes(32 * 1024 * 1024), 32 * 1024);

        for (shards, region_bytes, expected_buckets) in [
            (1_usize, 64 * 1024_usize, 256_usize),
            (2, 2 * 1024 * 1024, 512),
        ] {
            let expected_reservation = shards
                * (2 * (region_bytes + expected_buckets * 4 + reader_stripes_bytes_per_slot())
                    + BUFFER_ALIGNMENT);
            assert_eq!(
                AppendStaging::reservation_bytes(shards, region_bytes),
                Some(expected_reservation)
            );
            let managed = managed_memory(expected_reservation);
            let staging =
                AppendStaging::try_new(shards, region_bytes, region_bytes as u64, &managed)
                    .unwrap();
            assert_eq!(managed.snapshot().current_bytes, expected_reservation);

            let key = b"scaled-bucket-key";
            let hash = hash_key(11, key);
            let val = b"scaled-bucket-value";
            let len = required_record_bytes(key.len(), val.len()).unwrap();
            let receipt = RegionAppendReservation {
                shard_id: 0,
                region_id: 1,
                region_created_seqno: 1,
                offset: 0,
                record_bytes: len,
                seqno: 1,
            };
            let payload = RecordPayload::new(key, val);
            staging
                .encode_reserved(receipt, hash, None, |dst| {
                    encode_value_into_hashed(dst, receipt, hash, len, &payload)
                })
                .unwrap();
            assert_eq!(
                staging.lookup_volatile(0, hash, key, |v, s| (v.to_vec(), s)),
                VolatileLookup::Hit((val.to_vec(), 1))
            );
        }
    }

    #[test]
    fn reused_memtable_buffer_zeroes_gap_and_padding_without_full_reset_zeroing() {
        let region_bytes = 64 * 1024;
        let managed = managed_memory(4 * 1024 * 1024);
        let staging =
            AppendStaging::try_new(1, region_bytes, region_bytes as u64, &managed).unwrap();

        let make_span = |region_id, start, end, live, max_seqno, footer_len| {
            Ok(RegionWriteSpan {
                shard_id: 0,
                region_id,
                start_offset: start,
                end_offset: end,
                record_count: live,
                max_seqno,
                footer_len,
                seal: true,
            })
        };

        // Rounds 1 & 2: fill both double-buffered MemTables with `0xAB` and
        // recycle them through `FullSeal` -> `reset_exclusive`.
        let fill_key = b"dirty";
        let fill_val = vec![0xAB_u8; region_bytes - 96 - RECORD_HEADER_SIZE - fill_key.len()];
        let fill_len = required_record_bytes(fill_key.len(), fill_val.len()).unwrap();
        assert_eq!(fill_len as usize, region_bytes - 96);
        let fill_payload = RecordPayload::new(fill_key, &fill_val);
        for round in 1_u32..=2 {
            let hash = hash_key(u64::from(round), fill_key);
            let receipt = RegionAppendReservation {
                shard_id: 0,
                region_id: round,
                region_created_seqno: u64::from(round),
                offset: 0,
                record_bytes: fill_len,
                seqno: u64::from(round) * 10,
            };
            staging
                .encode_reserved(receipt, hash, None, |dst| {
                    encode_value_into_hashed(dst, receipt, hash, fill_len, &fill_payload)
                })
                .unwrap();
            let job = staging.take_full_seal(0, make_span).unwrap().unwrap();
            drop(job.kind);
            staging.finish_success(job.span, job.buffer, None).unwrap();
        }

        // Round 3 (`FullSeal` on reused dirty buffer A): write two small
        // unaligned records and assert gap + record padding are 100% zeroed.
        let small_key = b"k1";
        let small_val = b"abcde";
        let small_len = required_record_bytes(small_key.len(), small_val.len()).unwrap();
        let small_payload_end = RECORD_HEADER_SIZE + small_key.len() + small_val.len();
        assert!(small_payload_end < small_len as usize);
        let small_payload = RecordPayload::new(small_key, small_val);
        for idx in 0_u32..2 {
            let hash = hash_key(100 + u64::from(idx), small_key);
            let receipt = RegionAppendReservation {
                shard_id: 0,
                region_id: 3,
                region_created_seqno: 3,
                offset: idx * small_len,
                record_bytes: small_len,
                seqno: 30 + u64::from(idx),
            };
            staging
                .encode_reserved(receipt, hash, None, |dst| {
                    encode_value_into_hashed(dst, receipt, hash, small_len, &small_payload)
                })
                .unwrap();
        }
        let full_job = staging.take_full_seal(0, make_span).unwrap().unwrap();
        let FlushKind::FullSeal {
            segment: Some(segment),
        } = full_job.kind
        else {
            panic!("expected full seal segment");
        };
        let bytes = segment.buffer.as_slice().unwrap();
        let trailer = FooterTrailer::decode(&bytes[region_bytes - FOOTER_TRAILER_SIZE..]).unwrap();
        assert_eq!(trailer.data_end_offset, 2 * small_len);
        assert!(trailer.footer_start_offset > trailer.data_end_offset);
        assert!(
            bytes[trailer.data_end_offset as usize..trailer.footer_start_offset as usize]
                .iter()
                .all(|&b| b == 0),
            "FullSeal gap [data_end..footer_start] leaked stale bytes"
        );
        for idx in 0_usize..2 {
            let rec_start = idx * small_len as usize;
            assert!(
                bytes[rec_start + small_payload_end..rec_start + small_len as usize]
                    .iter()
                    .all(|&b| b == 0),
                "FullSeal record {idx} alignment padding leaked stale bytes"
            );
        }
        drop(segment);
        staging
            .finish_success(full_job.span, full_job.buffer, None)
            .unwrap();

        // Round 4 (`WarmCloseSeal` on reused dirty buffer B): write one small
        // unaligned record and assert gap + record padding are 100% zeroed.
        let receipt = RegionAppendReservation {
            shard_id: 0,
            region_id: 4,
            region_created_seqno: 4,
            offset: 0,
            record_bytes: small_len,
            seqno: 40,
        };
        staging
            .encode_reserved(receipt, hash_key(200, small_key), None, |dst| {
                encode_value_into_hashed(
                    dst,
                    receipt,
                    hash_key(200, small_key),
                    small_len,
                    &small_payload,
                )
            })
            .unwrap();
        let warm_job = staging.take_warm_close_seal(0, make_span).unwrap().unwrap();
        let FlushKind::WarmCloseSeal {
            segment: Some(warm_seg),
        } = warm_job.kind
        else {
            panic!("expected warm close seal segment");
        };
        let warm_bytes = warm_seg.buffer.as_slice().unwrap();
        let warm_trailer =
            FooterTrailer::decode(&warm_bytes[warm_bytes.len() - FOOTER_TRAILER_SIZE..]).unwrap();
        assert_eq!(warm_trailer.data_end_offset, small_len);
        assert!(warm_trailer.footer_start_offset > warm_trailer.data_end_offset);
        assert!(
            warm_bytes
                [warm_trailer.data_end_offset as usize..warm_trailer.footer_start_offset as usize]
                .iter()
                .all(|&b| b == 0),
            "WarmCloseSeal gap [data_end..footer_start] leaked stale bytes"
        );
        assert!(
            warm_bytes[small_payload_end..small_len as usize]
                .iter()
                .all(|&b| b == 0),
            "WarmCloseSeal record alignment padding leaked stale bytes"
        );
        drop(warm_seg);
        staging
            .finish_success(warm_job.span, warm_job.buffer, None)
            .unwrap();
    }

    #[test]
    fn slow_reader_does_not_block_full_seal_finish_and_restores_spare_asynchronously() {
        let region_bytes = 64 * 1024;
        let managed = managed_memory(4 * 1024 * 1024);
        let staging = Arc::new(
            AppendStaging::try_new(1, region_bytes, region_bytes as u64, &managed).unwrap(),
        );
        let spare_notified = Arc::new(AtomicUsize::new(0));
        {
            let notified = Arc::clone(&spare_notified);
            staging.set_spare_ready_notifier(
                0,
                Arc::new(move || {
                    notified.fetch_add(1, Ordering::SeqCst);
                }),
            );
        }

        let make_span = |region_id, start, end, live, max_seqno, footer_len| {
            Ok(RegionWriteSpan {
                shard_id: 0,
                region_id,
                start_offset: start,
                end_offset: end,
                record_count: live,
                max_seqno,
                footer_len,
                seal: true,
            })
        };

        let key1 = b"slow-reader-key-1";
        let val1 = b"slow-reader-value-1";
        let hash1 = hash_key(1, key1);
        let len1 = required_record_bytes(key1.len(), val1.len()).unwrap();
        let receipt1 = RegionAppendReservation {
            shard_id: 0,
            region_id: 1,
            region_created_seqno: 1,
            offset: 0,
            record_bytes: len1,
            seqno: 10,
        };
        let payload1 = RecordPayload::new(key1, val1);
        staging
            .encode_reserved(receipt1, hash1, None, |dst| {
                encode_value_into_hashed(dst, receipt1, hash1, len1, &payload1)
            })
            .unwrap();

        // Seal slot 0 -> moves to `flushing`; slot 1 becomes `active`.
        let seal1 = staging.take_full_seal(0, make_span).unwrap().unwrap();
        drop(seal1.kind);

        // Spawn a reader that enters slot 0 (`flushing`) and blocks inside
        // `on_hit` until explicitly released via channel.
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let reader_staging = Arc::clone(&staging);
        let reader = thread::spawn(move || {
            reader_staging.lookup_volatile(0, hash1, key1, |value, seqno| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                (value.to_vec(), seqno)
            })
        });

        entered_rx.recv().unwrap();

        // `finish_success` must detach slot 0 and return immediately without
        // waiting on the blocked reader (blocking here would deadlock before
        // `release_tx.send(())`).
        staging
            .finish_success(seal1.span, seal1.buffer, None)
            .unwrap();
        assert_eq!(spare_notified.load(Ordering::SeqCst), 0);

        // Detached slot 0 is no longer visible via volatile lookup, while new
        // writes into slot 1 (`active`) continue normally.
        assert_eq!(
            staging.lookup_volatile(0, hash1, key1, |v, s| (v.to_vec(), s)),
            VolatileLookup::Miss
        );
        let key2 = b"next-active-key-2";
        let val2 = b"next-active-value-2";
        let hash2 = hash_key(1, key2);
        let len2 = required_record_bytes(key2.len(), val2.len()).unwrap();
        let receipt2 = RegionAppendReservation {
            shard_id: 0,
            region_id: 2,
            region_created_seqno: 2,
            offset: 0,
            record_bytes: len2,
            seqno: 20,
        };
        let payload2 = RecordPayload::new(key2, val2);
        staging
            .encode_reserved(receipt2, hash2, None, |dst| {
                encode_value_into_hashed(dst, receipt2, hash2, len2, &payload2)
            })
            .unwrap();
        assert_eq!(
            staging.lookup_volatile(0, hash2, key2, |v, s| (v.to_vec(), s)),
            VolatileLookup::Hit((val2.to_vec(), 20))
        );

        // Next rotation sees `WouldBlock` until the slow reader releases slot 0.
        assert!(matches!(
            staging.take_full_seal(0, make_span),
            Err(StagingError::WouldBlock)
        ));

        // Release the slow reader; once it exits, slot 0 must be reset and
        // returned to `spare_slot` and trigger the spare-ready notifier.
        release_tx.send(()).unwrap();
        assert_eq!(
            reader.join().unwrap(),
            VolatileLookup::Hit((val1.to_vec(), 10))
        );
        assert_eq!(spare_notified.load(Ordering::SeqCst), 1);

        // Rotation now succeeds immediately using the recycled slot 0.
        let seal2 = staging.take_full_seal(0, make_span).unwrap().unwrap();
        drop(seal2.kind);
        staging
            .finish_success(seal2.span, seal2.buffer, None)
            .unwrap();
    }

    #[test]
    fn warm_close_seal_waits_via_condvar_for_active_reader_and_transient_probe() {
        let region_bytes = 64 * 1024;
        let managed = managed_memory(4 * 1024 * 1024);
        let staging = Arc::new(
            AppendStaging::try_new(1, region_bytes, region_bytes as u64, &managed).unwrap(),
        );

        let key = b"warm-close-reader-key";
        let val = b"warm-close-reader-value";
        let hash = hash_key(9, key);
        let len = required_record_bytes(key.len(), val.len()).unwrap();
        let receipt = RegionAppendReservation {
            shard_id: 0,
            region_id: 1,
            region_created_seqno: 1,
            offset: 0,
            record_bytes: len,
            seqno: 7,
        };
        let payload = RecordPayload::new(key, val);
        staging
            .encode_reserved(receipt, hash, None, |dst| {
                encode_value_into_hashed(dst, receipt, hash, len, &payload)
            })
            .unwrap();

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let reader_staging = Arc::clone(&staging);
        let reader = thread::spawn(move || {
            reader_staging.lookup_volatile(0, hash, key, |value, seqno| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                (value.to_vec(), seqno)
            })
        });
        entered_rx.recv().unwrap();

        let closer_staging = Arc::clone(&staging);
        let closer = thread::spawn(move || {
            closer_staging
                .take_warm_close_seal(0, |region_id, start, end, live, max_seqno, footer_len| {
                    Ok(RegionWriteSpan {
                        shard_id: 0,
                        region_id,
                        start_offset: start,
                        end_offset: end,
                        record_count: live,
                        max_seqno,
                        footer_len,
                        seal: true,
                    })
                })
                .unwrap()
                .unwrap()
        });

        // Deterministically wait until `take_warm_close_seal` detaches slot 0
        // and enters `DRAINING` before releasing the active reader.
        while staging.shards[0].slots[0]
            .lifecycle
            .0
            .load(Ordering::SeqCst)
            != SLOT_LIFECYCLE_DRAINING
        {
            thread::yield_now();
        }
        assert_eq!(
            staging.lookup_volatile(0, hash, key, |v, s| (v.to_vec(), s)),
            VolatileLookup::Miss
        );
        release_tx.send(()).unwrap();

        let warm = closer.join().unwrap();
        assert_eq!(
            reader.join().unwrap(),
            VolatileLookup::Hit((val.to_vec(), 7))
        );
        let decoded = warm
            .buffer
            .entry_at(warm.footer_base_offset, 0)
            .expect("warm-close footer entry must remain intact");
        assert_eq!(decoded.key_hash, hash);
        drop(warm.kind);

        // Simulate a late preempted reader that loaded the pre-detach
        // `lookup_word` and briefly pulses `reader_stripes` (`0 -> 1 -> 0`)
        // during `finish_success(WarmCloseSeal)`.
        let probe_stripe = 3_usize;
        staging.shards[0].slots[0].reader_stripes[probe_stripe]
            .0
            .fetch_add(1, Ordering::SeqCst);
        let (finish_done_tx, finish_done_rx) = mpsc::channel();
        let finish_staging = Arc::clone(&staging);
        let finisher = thread::spawn(move || {
            finish_staging
                .finish_success(warm.span, warm.buffer, None)
                .unwrap();
            finish_done_tx.send(()).unwrap();
        });

        // Wait until `finish_success` enters the `WarmCloseWait` drain loop.
        loop {
            let waiting = {
                let state = lock_unpoisoned(&staging.shards[0].state);
                state.drain_targets[0] == DrainTarget::WarmCloseWait
            };
            if waiting {
                break;
            }
            thread::yield_now();
        }
        assert!(finish_done_rx.try_recv().is_err());

        // Drop the simulated transient probe guard (`1 -> 0`) and confirm
        // `finish_success(WarmCloseSeal)` wakes and completes cleanly.
        drop(SlotReadGuard {
            shard: &staging.shards[0],
            slot_idx: 0,
            stripe: probe_stripe,
        });
        finish_done_rx.recv().unwrap();
        finisher.join().unwrap();
    }

    #[test]
    fn concurrent_volatile_lookups_survive_rapid_rotations_and_async_drains() {
        let region_bytes = 64 * 1024;
        let managed = managed_memory(4 * 1024 * 1024);
        let staging = Arc::new(
            AppendStaging::try_new(1, region_bytes, region_bytes as u64, &managed).unwrap(),
        );
        let done = Arc::new(AtomicBool::new(false));
        let start = Arc::new(Barrier::new(9));

        let keys: Vec<Vec<u8>> = (0..16_u32)
            .map(|i| format!("rot-key-{i:02}").into_bytes())
            .collect();
        let hashes: Vec<u64> = keys.iter().map(|k| hash_key(42, k)).collect();

        let mut readers = Vec::new();
        for tid in 0..8_usize {
            let staging = Arc::clone(&staging);
            let done = Arc::clone(&done);
            let start = Arc::clone(&start);
            let keys = keys.clone();
            let hashes = hashes.clone();
            readers.push(thread::spawn(move || {
                start.wait();
                let mut iter = 0_usize;
                while !done.load(Ordering::Relaxed) {
                    let idx = (tid + iter) % keys.len();
                    let k = &keys[idx];
                    let h = hashes[idx];
                    let res = staging.lookup_volatile(0, h, k, |value, seqno| {
                        // Occasionally hold the guard briefly to exercise the
                        // asynchronous slow-reader drain path.
                        if tid == 0 && iter.is_multiple_of(512) {
                            thread::sleep(Duration::from_micros(200));
                        }
                        assert_eq!(value.len(), 16);
                        let encoded_idx = u32::from_le_bytes(value[0..4].try_into().unwrap());
                        let encoded_seq = u64::from_le_bytes(value[8..16].try_into().unwrap());
                        assert_eq!(encoded_idx as usize, idx);
                        assert_eq!(encoded_seq, seqno);
                        seqno
                    });
                    if let VolatileLookup::Hit(seqno) = res {
                        assert!(seqno > 0);
                    }
                    iter += 1;
                }
            }));
        }

        let make_span = |region_id, start_off, end_off, live, max_seqno, footer_len| {
            Ok(RegionWriteSpan {
                shard_id: 0,
                region_id,
                start_offset: start_off,
                end_offset: end_off,
                record_count: live,
                max_seqno,
                footer_len,
                seal: true,
            })
        };

        start.wait();
        let mut seqno = 1_u64;
        for round in 1_u32..=60 {
            let mut offset = 0_u32;
            for (idx, (key, &hash)) in keys.iter().zip(&hashes).enumerate() {
                let mut val = [0_u8; 16];
                val[0..4].copy_from_slice(&(idx as u32).to_le_bytes());
                val[8..16].copy_from_slice(&seqno.to_le_bytes());
                let len = required_record_bytes(key.len(), val.len()).unwrap();
                let receipt = RegionAppendReservation {
                    shard_id: 0,
                    region_id: round,
                    region_created_seqno: u64::from(round),
                    offset,
                    record_bytes: len,
                    seqno,
                };
                let payload = RecordPayload::new(key, &val);
                staging
                    .encode_reserved(receipt, hash, None, |dst| {
                        encode_value_into_hashed(dst, receipt, hash, len, &payload)
                    })
                    .unwrap();
                offset += len;
                seqno += 1;
            }
            let seal = loop {
                match staging.take_full_seal(0, make_span) {
                    Ok(Some(job)) => break job,
                    Err(StagingError::WouldBlock) => {
                        thread::sleep(Duration::from_micros(50));
                    }
                    other => panic!("unexpected take_full_seal result: {:?}", other.err()),
                }
            };
            drop(seal.kind);
            staging
                .finish_success(seal.span, seal.buffer, None)
                .unwrap();
        }

        done.store(true, Ordering::Relaxed);
        for reader in readers {
            reader.join().unwrap();
        }
    }

    #[test]
    fn consecutive_same_hash_tombstones_coalesce_at_bucket_head() {
        let region_bytes = 64 * 1024;
        let managed = managed_memory(4 * 1024 * 1024);
        let staging =
            AppendStaging::try_new(1, region_bytes, region_bytes as u64, &managed).unwrap();
        let hash = hash_key(1, b"coalesced-del");

        for seqno in 1_u64..=200 {
            let outcome = staging
                .force_append_tombstone(0, hash, 1, 1, seqno)
                .unwrap();
            assert!(!matches!(
                outcome,
                TombstoneAppend::NotNeeded | TombstoneAppend::NeedsSeal
            ));
        }

        let snap = staging.shard_fill_snapshot(0).unwrap().unwrap();
        assert_eq!(
            snap.records, 1,
            "consecutive same-hash tombstones must coalesce in place at bucket head"
        );
        assert_eq!(
            staging.lookup_volatile(0, hash, b"coalesced-del", |v, s| (v.to_vec(), s)),
            VolatileLookup::Deleted
        );
    }
}
