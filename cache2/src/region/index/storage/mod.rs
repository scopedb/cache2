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

//! Stable, demand-paged anonymous storage for the Region fixed-size index.
//!
//! The runtime index deliberately does not persist a Rust structure. Every
//! slot is encoded field-by-field in little-endian order, and every 4 KiB page
//! carries an independently verifiable header and CRC32C. Both Unix and Windows
//! reserve anonymous virtual memory (`MAP_PRIVATE | MAP_ANON` on Unix, private
//! heap on Windows) with zero file-backed VMAs, so disk I/O errors or image
//! truncation never trigger `SIGBUS`. Warm recovery loads and validates 4 KiB
//! pages on demand through positioned `pread`, while a striped condvar table
//! eliminates concurrent `PageBusy` miss storms.

use std::array;
use std::cell::UnsafeCell;
use std::error;
use std::fmt;
use std::fs::File;
use std::io;
use std::io::Write;
#[cfg(test)]
use std::panic;
#[cfg(test)]
use std::panic::AssertUnwindSafe;
use std::ptr;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::RwLock;
use std::sync::RwLockReadGuard;
use std::sync::RwLockWriteGuard;
use std::sync::TryLockError;
use std::sync::TryLockResult;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::thread;
use std::thread::JoinHandle;
use std::time::Duration;
use std::time::Instant;

use crate::codec::put_u32;
#[cfg(test)]
use crate::io::file::PositionedIo;
use crate::io::file::advise_file_dontneed;
#[cfg(test)]
use crate::io::file::read_exact_at;
use crate::io::file::read_exact_file_at;
use crate::managed_memory::CACHE_THREAD_STACK_BYTES;
use crate::region::index::packed::INDEX_CANDIDATES;
use crate::region::index::packed::IndexEntry;
use crate::region::index::packed::MAX_INDEX_PARTITIONS;
use crate::region::index::packed::PackedLocation;
use crate::region::index::packed::PackedLocationError;
use crate::region::index::packed::index_partition_for;
use crate::region::index::packed::record_size_class_upper_bound;
use crate::region::index::storage::backing::Backing;
use crate::region::index::storage::page_format::INDEX_IMAGE_PAGE_HEADER_SIZE;
use crate::region::index::storage::page_format::INDEX_IMAGE_PAGE_SIZE;
use crate::region::index::storage::page_format::INDEX_IMAGE_SLOT_SIZE;
use crate::region::index::storage::page_format::INDEX_IMAGE_SLOTS_PER_PAGE;
use crate::region::index::storage::page_format::PAGE_CHECKSUM_OFFSET;
use crate::region::index::storage::page_format::encode_page_header;
use crate::region::index::storage::page_format::page_checksum;
use crate::region::index::storage::page_format::validate_page_header;
use crate::region::record::RECORD_ALIGNMENT;

pub mod page_format;

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[path = "mmap.rs"]
mod backing;

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
#[path = "heap.rs"]
mod backing;

pub const ANONYMOUS_INDEX_BACKING_NAME: &str = backing::ANONYMOUS_BACKING_NAME;
pub const WARM_INDEX_BACKING_NAME: &str = backing::WARM_BACKING_NAME;
pub const INDEX_COPY_ON_WRITE: bool = backing::COPY_ON_WRITE;
pub const WARM_INDEX_RECOVERY_FAILURE_REASON: &str = backing::WARM_RECOVERY_FAILURE_REASON;

/// Upper bound for one underlying warm-image write.
///
/// Page encoding remains independently checksummed at 4 KiB, but warm close
/// accumulates those pages into a sequential MiB-sized write so a large index
/// does not issue one positioned syscall per page.
pub const WARM_IMAGE_WRITE_BATCH_BYTES: usize = 1024 * 1024;

// Page states track source-image validation. Partition locks publish runtime
// mutations, and warm close regenerates every page and its checksum.
const PAGE_STATE_UNCHECKED: u8 = 0;
const PAGE_STATE_VALIDATING: u8 = 1;
const PAGE_STATE_VALID: u8 = 2;
const PAGE_STATE_REJECTED: u8 = 3;
const IMAGE_STATE_USABLE: u8 = 0;
const IMAGE_STATE_REJECTED: u8 = 1;
const PAGE_WAIT_BUCKETS: usize = 64;
const PAGE_LOAD_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const WARM_BATCH_PAGES: usize = WARM_IMAGE_WRITE_BATCH_BYTES / INDEX_IMAGE_PAGE_SIZE;

const _: () = assert!(WARM_IMAGE_WRITE_BATCH_BYTES.is_multiple_of(INDEX_IMAGE_PAGE_SIZE));
const _: () = assert!(PAGE_WAIT_BUCKETS.is_power_of_two());

struct PageWaitBucket {
    lock: Mutex<()>,
    condvar: Condvar,
}

impl PageWaitBucket {
    const fn new() -> Self {
        Self {
            lock: Mutex::new(()),
            condvar: Condvar::new(),
        }
    }
}

trait IndexPageSource: Send + Sync {
    fn read_exact_at(&self, buffer: &mut [u8], file_offset: u64) -> io::Result<()>;

    fn advise_dontneed(&self, _file_offset: u64, _len: usize) {}
}

impl IndexPageSource for File {
    fn read_exact_at(&self, buffer: &mut [u8], file_offset: u64) -> io::Result<()> {
        read_exact_file_at(self, buffer, file_offset)
    }

    fn advise_dontneed(&self, file_offset: u64, len: usize) {
        advise_file_dontneed(self, file_offset, len);
    }
}

#[cfg(test)]
struct PositionedIoPageSource(Arc<dyn PositionedIo>);

#[cfg(test)]
impl IndexPageSource for PositionedIoPageSource {
    fn read_exact_at(&self, buffer: &mut [u8], file_offset: u64) -> io::Result<()> {
        read_exact_at(self.0.as_ref(), buffer, file_offset)
    }
}

struct WarmerStop {
    stopped: AtomicBool,
    lock: Mutex<bool>,
    condvar: Condvar,
}

impl WarmerStop {
    fn new() -> Self {
        Self {
            stopped: AtomicBool::new(false),
            lock: Mutex::new(false),
            condvar: Condvar::new(),
        }
    }

    fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    fn signal(&self) {
        self.stopped.store(true, Ordering::Release);
        let mut stopped = self
            .lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *stopped = true;
        self.condvar.notify_all();
    }

    fn wait_interruptible(&self, duration: Duration) -> bool {
        if duration.is_zero() {
            return self.is_stopped();
        }
        let Some(deadline) = Instant::now().checked_add(duration) else {
            return self.is_stopped();
        };
        let mut stopped = self
            .lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while !*stopped {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            let (next, timeout) = self
                .condvar
                .wait_timeout(stopped, remaining)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            stopped = next;
            if timeout.timed_out() {
                return *stopped;
            }
        }
        true
    }
}

struct IndexWarmerHandle {
    stop: Arc<WarmerStop>,
    thread: Option<JoinHandle<()>>,
}

impl IndexWarmerHandle {
    fn stop_and_join(&mut self) {
        self.stop.signal();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for IndexWarmerHandle {
    fn drop(&mut self) {
        self.stop_and_join();
    }
}

/// Returns the canonical directory after checking v1 recovery counter bounds.
/// Does not allocate the index mapping or slot storage.
pub fn validated_index_partition_ranges(
    slot_count: usize,
) -> Result<Box<[IndexPartitionRange]>, IndexStorageError> {
    let ranges = canonical_index_partition_ranges(slot_count)?;
    if ranges
        .iter()
        .any(|range| range.slot_count > u32::MAX as usize)
    {
        return Err(IndexStorageError::InvalidArgument(
            "index partition exceeds the v1 recovery counter",
        ));
    }
    Ok(ranges)
}

fn validated_index_image_layout(slot_count: usize) -> Result<ImageLayout, IndexStorageError> {
    if slot_count < INDEX_CANDIDATES {
        return Err(IndexStorageError::InvalidArgument(
            "partitioned index storage requires at least 4 buckets",
        ));
    }
    ImageLayout::new(slot_count)
}

/// One canonical, page-aligned partition of the index image.
///
/// Ordinals are global to the complete image. Every physical 4 KiB page is
/// owned by exactly one range, so a partition lock also owns every slot byte and
/// lazy-validation state it can mutate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IndexPartitionRange {
    pub partition_id: usize,
    pub first_page: usize,
    pub page_count: usize,
    pub first_slot: usize,
    pub slot_count: usize,
}

impl IndexPartitionRange {
    fn global_slot(&self, slot: usize) -> Result<usize, IndexStorageError> {
        if slot >= self.slot_count {
            return Err(IndexStorageError::SlotOutOfBounds {
                slot,
                slot_count: self.slot_count,
            });
        }
        self.first_slot
            .checked_add(slot)
            .ok_or(IndexStorageError::SizeOverflow)
    }
}

/// Builds the stable page-balanced partition directory for one slot capacity.
///
/// The partition count is the greatest usable power of two bounded by the physical
/// page count and [`MAX_INDEX_PARTITIONS`]. Extra pages are assigned to the final
/// partitions so the partially filled final image page stays with a larger range.
/// If that range would still contain fewer than four buckets, the partition count is
/// halved until every range is a valid bounded-probe table.
pub fn canonical_index_partition_ranges(
    slot_count: usize,
) -> Result<Box<[IndexPartitionRange]>, IndexStorageError> {
    let layout = validated_index_image_layout(slot_count)?;
    let maximum = layout.page_count.min(MAX_INDEX_PARTITIONS);
    let mut partition_count = greatest_power_of_two(maximum);
    while partition_count > 1
        && final_partition_slots(slot_count, layout.page_count, partition_count)? < INDEX_CANDIDATES
    {
        partition_count /= 2;
    }

    let base_pages = layout.page_count / partition_count;
    let extra_pages = layout.page_count % partition_count;
    let first_extra = partition_count - extra_pages;
    let mut ranges = try_vec(partition_count, "canonical index partition directory")?;
    let mut first_page = 0_usize;
    for partition_id in 0..partition_count {
        let page_count = base_pages + usize::from(partition_id >= first_extra);
        let first_slot = first_page
            .checked_mul(INDEX_IMAGE_SLOTS_PER_PAGE)
            .ok_or(IndexStorageError::SizeOverflow)?;
        let range_capacity = page_count
            .checked_mul(INDEX_IMAGE_SLOTS_PER_PAGE)
            .ok_or(IndexStorageError::SizeOverflow)?;
        let slots_remaining = slot_count
            .checked_sub(first_slot)
            .ok_or(IndexStorageError::SizeOverflow)?;
        let range_slot_count = slots_remaining.min(range_capacity);
        if page_count == 0 || range_slot_count < INDEX_CANDIDATES {
            return Err(IndexStorageError::InvalidArgument(
                "canonical index partition contains fewer than 4 buckets",
            ));
        }
        ranges.push(IndexPartitionRange {
            partition_id,
            first_page,
            page_count,
            first_slot,
            slot_count: range_slot_count,
        });
        first_page = first_page
            .checked_add(page_count)
            .ok_or(IndexStorageError::SizeOverflow)?;
    }
    debug_assert_eq!(first_page, layout.page_count);
    debug_assert_eq!(
        ranges
            .last()
            .and_then(|range| range.first_slot.checked_add(range.slot_count)),
        Some(slot_count)
    );
    Ok(ranges.into_boxed_slice())
}

fn greatest_power_of_two(limit: usize) -> usize {
    debug_assert!(limit != 0);
    1_usize << (usize::BITS - 1 - limit.leading_zeros())
}

fn final_partition_slots(
    slot_count: usize,
    page_count: usize,
    partition_count: usize,
) -> Result<usize, IndexStorageError> {
    let base_pages = page_count / partition_count;
    let extra_pages = page_count % partition_count;
    let final_pages = base_pages + usize::from(extra_pages != 0);
    let first_page = page_count
        .checked_sub(final_pages)
        .ok_or(IndexStorageError::SizeOverflow)?;
    let first_slot = first_page
        .checked_mul(INDEX_IMAGE_SLOTS_PER_PAGE)
        .ok_or(IndexStorageError::SizeOverflow)?;
    slot_count
        .checked_sub(first_slot)
        .ok_or(IndexStorageError::SizeOverflow)
}

/// Encoded 8-byte representation of one index image bucket.
///
/// Zero represents an empty bucket; non-zero encodes a value bucket in
/// little-endian bit layout via [`Self::encode`] and [`Self::decode`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IndexSlot(u64);

const SLOT_REGION_BITS: u32 = 20;
const SLOT_OFFSET_BITS: u32 = 20;
const SLOT_SIZE_CLASS_BITS: u32 = 8;
const SLOT_FINGERPRINT_BITS: u32 = 14;
const SLOT_DISPLACEMENT_BITS: u32 = 2;

const SLOT_REGION_SHIFT: u32 = 0;
const SLOT_OFFSET_SHIFT: u32 = SLOT_REGION_SHIFT + SLOT_REGION_BITS;
const SLOT_SIZE_CLASS_SHIFT: u32 = SLOT_OFFSET_SHIFT + SLOT_OFFSET_BITS;
const SLOT_FINGERPRINT_SHIFT: u32 = SLOT_SIZE_CLASS_SHIFT + SLOT_SIZE_CLASS_BITS;
const SLOT_DISPLACEMENT_SHIFT: u32 = SLOT_FINGERPRINT_SHIFT + SLOT_FINGERPRINT_BITS;

const SLOT_REGION_MASK: u64 = (1_u64 << SLOT_REGION_BITS) - 1;
const SLOT_OFFSET_MASK: u64 = (1_u64 << SLOT_OFFSET_BITS) - 1;
const SLOT_SIZE_CLASS_MASK: u64 = (1_u64 << SLOT_SIZE_CLASS_BITS) - 1;
const SLOT_FINGERPRINT_MASK: u64 = (1_u64 << SLOT_FINGERPRINT_BITS) - 1;
const SLOT_DISPLACEMENT_MASK: u64 = (1_u64 << SLOT_DISPLACEMENT_BITS) - 1;

const _: () = assert!(SLOT_DISPLACEMENT_SHIFT + SLOT_DISPLACEMENT_BITS == u64::BITS);
const _: () = assert!((1 << SLOT_DISPLACEMENT_BITS) == INDEX_CANDIDATES);

/// Typed runtime meaning of one canonical index image bucket.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IndexSlotState {
    Empty,
    Value {
        fingerprint: u16,
        displacement: u8,
        entry: IndexEntry,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IndexSlotSemanticError {
    NonCanonicalMarker,
    InvalidLocation(PackedLocationError),
}

impl fmt::Display for IndexSlotSemanticError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NonCanonicalMarker => {
                formatter.write_str("bucket is neither Empty nor a valid value")
            }
            Self::InvalidLocation(error) => write!(formatter, "invalid packed location: {error}"),
        }
    }
}

impl IndexSlot {
    pub const EMPTY: Self = Self(0);

    pub fn from_state(state: IndexSlotState) -> Self {
        match state {
            IndexSlotState::Empty => Self::EMPTY,
            IndexSlotState::Value {
                fingerprint,
                displacement,
                entry,
            } => {
                let location = entry.location;
                let offset_units = u64::from(location.offset() / RECORD_ALIGNMENT);
                Self(
                    u64::from(location.region_id())
                        | (offset_units << SLOT_OFFSET_SHIFT)
                        | (u64::from(location.index_size_class()) << SLOT_SIZE_CLASS_SHIFT)
                        | ((u64::from(fingerprint) & SLOT_FINGERPRINT_MASK)
                            << SLOT_FINGERPRINT_SHIFT)
                        | ((u64::from(displacement) & SLOT_DISPLACEMENT_MASK)
                            << SLOT_DISPLACEMENT_SHIFT),
                )
            }
        }
    }

    pub fn encode(self, output: &mut [u8; INDEX_IMAGE_SLOT_SIZE]) {
        output.copy_from_slice(&self.0.to_le_bytes());
    }

    pub fn decode(input: &[u8; INDEX_IMAGE_SLOT_SIZE]) -> Self {
        Self(u64::from_le_bytes(*input))
    }

    pub fn runtime_state(self) -> Result<IndexSlotState, IndexSlotSemanticError> {
        if self.0 == 0 {
            return Ok(IndexSlotState::Empty);
        }
        let size_class = ((self.0 >> SLOT_SIZE_CLASS_SHIFT) & SLOT_SIZE_CLASS_MASK) as u8;
        let record_len = record_size_class_upper_bound(size_class)
            .ok_or(IndexSlotSemanticError::NonCanonicalMarker)?;
        let region_id = ((self.0 >> SLOT_REGION_SHIFT) & SLOT_REGION_MASK) as u32;
        let offset_units = ((self.0 >> SLOT_OFFSET_SHIFT) & SLOT_OFFSET_MASK) as u32;
        let offset = offset_units * RECORD_ALIGNMENT;
        let location = PackedLocation::new(region_id, offset, record_len)
            .map_err(IndexSlotSemanticError::InvalidLocation)?;
        Ok(IndexSlotState::Value {
            fingerprint: ((self.0 >> SLOT_FINGERPRINT_SHIFT) & SLOT_FINGERPRINT_MASK) as u16,
            displacement: ((self.0 >> SLOT_DISPLACEMENT_SHIFT) & SLOT_DISPLACEMENT_MASK) as u8,
            entry: IndexEntry { location },
        })
    }

    const fn is_value(self) -> bool {
        self.0 != 0
    }
}

/// Identity carried by every self-checking index page in one recovery image.
///
/// `image_tag` is the stable non-zero 64-bit tag derived by the recovery-image
/// owner. Together with a non-reused generation it prevents a page from an
/// older image being accepted merely because its physical position matches.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IndexImageBinding {
    pub generation: u64,
    pub image_tag: u64,
}

impl IndexImageBinding {
    const fn is_valid(self) -> bool {
        self.generation != 0 && self.image_tag != 0
    }
}

/// Populated-bucket count carried by clean recovery metadata.
///
/// Clean recovery metadata validates this count before passing it to
/// [`PartitionedIndexStorage::map_private`], avoiding an O(slot-count) startup
/// scan.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct IndexPhysicalStats {
    pub value: u64,
}

impl IndexPhysicalStats {
    fn is_valid_for(self, slot_count: usize) -> bool {
        u64::try_from(slot_count).is_ok_and(|slot_count| self.value <= slot_count)
    }

    fn updated(self, old_present: bool, new_present: bool, slot_count: usize) -> Option<Self> {
        let value = match (old_present, new_present) {
            (false, true) => self.value.checked_add(1)?,
            (true, false) => self.value.checked_sub(1)?,
            _ => self.value,
        };
        let next = Self { value };
        next.is_valid_for(slot_count).then_some(next)
    }
}

/// The lazy validation state of one physical image page.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageValidationState {
    Unchecked,
    Validating,
    Valid,
    Rejected,
}

/// Why a recovered index image page was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CorruptPageReason {
    InvalidMagic,
    UnsupportedVersion { actual: u16 },
    InvalidHeaderSize { actual: u16 },
    InvalidSlotSize { actual: u16 },
    InvalidSlotsPerPage { actual: u16 },
    WrongPageIndex { expected: u64, actual: u64 },
    WrongFirstSlot { expected: u64, actual: u64 },
    WrongValidSlotCount { expected: u32, actual: u32 },
    UnsupportedFlags { actual: u32 },
    WrongGeneration { expected: u64, actual: u64 },
    WrongImageTag { expected: u64, actual: u64 },
    ReservedBytesNonZero,
    ChecksumMismatch { stored: u32, computed: u32 },
    PreviouslyRejected,
}

impl fmt::Display for CorruptPageReason {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::InvalidMagic => formatter.write_str("invalid page magic"),
            Self::UnsupportedVersion { actual } => {
                write!(formatter, "unsupported page format version {actual}")
            }
            Self::InvalidHeaderSize { actual } => {
                write!(formatter, "invalid page header size {actual}")
            }
            Self::InvalidSlotSize { actual } => {
                write!(formatter, "invalid index slot size {actual}")
            }
            Self::InvalidSlotsPerPage { actual } => {
                write!(formatter, "invalid slots-per-page value {actual}")
            }
            Self::WrongPageIndex { expected, actual } => write!(
                formatter,
                "page index mismatch: expected {expected}, found {actual}"
            ),
            Self::WrongFirstSlot { expected, actual } => write!(
                formatter,
                "first-slot mismatch: expected {expected}, found {actual}"
            ),
            Self::WrongValidSlotCount { expected, actual } => write!(
                formatter,
                "valid-slot count mismatch: expected {expected}, found {actual}"
            ),
            Self::UnsupportedFlags { actual } => {
                write!(formatter, "unsupported page flags {actual:#x}")
            }
            Self::WrongGeneration { expected, actual } => write!(
                formatter,
                "page generation mismatch: expected {expected}, found {actual}"
            ),
            Self::WrongImageTag { expected, actual } => write!(
                formatter,
                "page image tag mismatch: expected {expected:#018x}, found {actual:#018x}"
            ),
            Self::ReservedBytesNonZero => formatter.write_str("reserved page bytes are non-zero"),
            Self::ChecksumMismatch { stored, computed } => write!(
                formatter,
                "page checksum mismatch: stored {stored:#010x}, computed {computed:#010x}"
            ),
            Self::PreviouslyRejected => {
                formatter.write_str("page was rejected on an earlier touch")
            }
        }
    }
}

#[derive(Debug)]
pub enum IndexStorageError {
    Closed,
    Io(io::Error),
    InvalidArgument(&'static str),
    InvalidSlot(IndexSlotSemanticError),
    SizeOverflow,
    SlotOutOfBounds {
        slot: usize,
        slot_count: usize,
    },
    PageOutOfBounds {
        page: usize,
        page_count: usize,
    },
    PageBusy {
        page_index: usize,
    },
    PartitionBusy {
        partition_id: usize,
    },
    PartitionPoisoned {
        partition_id: usize,
    },
    CorruptPage {
        page_index: usize,
        reason: CorruptPageReason,
    },
    CorruptSlot {
        slot_index: usize,
        reason: IndexSlotSemanticError,
    },
    InvalidPhysicalStats,
}

impl fmt::Display for IndexStorageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => formatter.write_str("index storage is closed"),
            Self::Io(error) => write!(formatter, "index storage I/O failed: {error}"),
            Self::InvalidArgument(message) => formatter.write_str(message),
            Self::InvalidSlot(reason) => write!(formatter, "invalid index slot: {reason}"),
            Self::SizeOverflow => {
                formatter.write_str("index image size overflows the address space")
            }
            Self::SlotOutOfBounds { slot, slot_count } => {
                write!(formatter, "index slot {slot} is outside {slot_count} slots")
            }
            Self::PageOutOfBounds { page, page_count } => {
                write!(formatter, "index page {page} is outside {page_count} pages")
            }
            Self::PageBusy { page_index } => {
                write!(formatter, "index page {page_index} is being validated")
            }
            Self::PartitionBusy { partition_id } => {
                write!(formatter, "index partition {partition_id} is being mutated")
            }
            Self::PartitionPoisoned { partition_id } => {
                write!(formatter, "index partition {partition_id} is poisoned")
            }
            Self::CorruptPage { page_index, reason } => {
                write!(formatter, "index page {page_index} is corrupt: {reason}")
            }
            Self::CorruptSlot { slot_index, reason } => {
                write!(formatter, "index slot {slot_index} is corrupt: {reason}")
            }
            Self::InvalidPhysicalStats => {
                formatter.write_str("index physical slot counts are inconsistent")
            }
        }
    }
}

impl error::Error for IndexStorageError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Closed
            | Self::InvalidArgument(_)
            | Self::InvalidSlot(_)
            | Self::SizeOverflow
            | Self::SlotOutOfBounds { .. }
            | Self::PageOutOfBounds { .. }
            | Self::PageBusy { .. }
            | Self::PartitionBusy { .. }
            | Self::PartitionPoisoned { .. }
            | Self::CorruptPage { .. }
            | Self::CorruptSlot { .. }
            | Self::InvalidPhysicalStats => None,
        }
    }
}

impl From<io::Error> for IndexStorageError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WarmImageStats {
    pub bytes_written: u64,
    pub physical_stats: IndexPhysicalStats,
}

/// Fixed-capacity bytes backing one canonical index partition.
///
/// Anonymous storage uses a zero-filled private mapping and treats its pages
/// as valid without materializing page headers. File-backed storage validates
/// each source page only when a slot on that page is first read or mutated.
/// Callers must freeze mutations while [`PartitionedIndexStorage::write_warm_image`] runs.
struct IndexStorage {
    core: Option<Arc<IndexStorageCore>>,
    range: IndexPartitionRange,
    physical_stats: IndexPhysicalStats,
}

impl IndexStorage {
    fn core(&self) -> Result<&IndexStorageCore, IndexStorageError> {
        self.core.as_deref().ok_or(IndexStorageError::Closed)
    }

    const fn physical_stats(&self) -> IndexPhysicalStats {
        self.physical_stats
    }

    fn state_at(&self, slot: usize) -> Result<IndexSlotState, IndexStorageError> {
        let global_slot = self.global_slot(slot)?;
        let core = self.core()?;
        let (page, offset) = core.slot_address(global_slot)?;
        core.ensure_page_valid(page)?;
        let state = core.decode_at(offset).runtime_state().map_err(|reason| {
            core.reject_image();
            IndexStorageError::CorruptSlot {
                slot_index: global_slot,
                reason,
            }
        })?;
        core.ensure_image_usable(page)?;
        Ok(state)
    }

    fn replace_observed_state(
        &mut self,
        slot: usize,
        previous: IndexSlotState,
        state: IndexSlotState,
    ) -> Result<(), IndexStorageError> {
        // The exclusive partition guard keeps the state observed by the probe
        // stable, so updating its physical count needs no second slot decode.
        let global_slot = self.global_slot(slot)?;
        let previous_present = matches!(previous, IndexSlotState::Value { .. });
        let value = IndexSlot::from_state(state);
        let next_stats = self
            .physical_stats
            .updated(previous_present, value.is_value(), self.range.slot_count)
            .ok_or(IndexStorageError::InvalidPhysicalStats)?;
        self.core()?.write_slot(global_slot, value)?;
        self.physical_stats = next_stats;
        Ok(())
    }

    /// Emits checksummed pages into a caller-owned batching boundary.
    ///
    /// `PartitionedIndexStorage` uses this directly so one MiB batch can span
    /// canonical partition boundaries while all partition read guards stay frozen.
    fn write_warm_image_pages<W>(
        &self,
        writer: &mut W,
        binding: IndexImageBinding,
    ) -> Result<WarmImageStats, IndexStorageError>
    where
        W: Write + ?Sized,
    {
        if !binding.is_valid() {
            return Err(IndexStorageError::InvalidArgument(
                "warm index image binding must be non-zero",
            ));
        }
        let core = self.core()?;
        core.ensure_image_usable(self.range.first_page)?;
        let mut output = [0_u8; INDEX_IMAGE_PAGE_SIZE];
        let mut emitted = IndexPhysicalStats::default();
        for local_page in 0..self.range.page_count {
            let page = self.range.first_page + local_page;
            core.ensure_page_valid(page)?;
            output.fill(0);
            let first_slot = page * INDEX_IMAGE_SLOTS_PER_PAGE;
            let valid_slots = core.valid_slots_in_page(page);
            encode_page_header(&mut output, page, first_slot, valid_slots, binding);

            for slot_in_page in 0..valid_slots {
                let value = core.decode_at(slot_offset(page, slot_in_page));
                value
                    .runtime_state()
                    .map_err(IndexStorageError::InvalidSlot)?;
                if value.is_value() {
                    emitted.value += 1;
                }
                let target_offset = slot_offset(0, slot_in_page);
                let target: &mut [u8; INDEX_IMAGE_SLOT_SIZE] = (&mut output
                    [target_offset..target_offset + INDEX_IMAGE_SLOT_SIZE])
                    .try_into()
                    .expect("fixed index slot range has the encoded slot size");
                value.encode(target);
            }

            let checksum = page_checksum(&output);
            put_u32(&mut output, PAGE_CHECKSUM_OFFSET, checksum);
            writer.write_all(&output)?;
        }

        if emitted != self.physical_stats {
            return Err(IndexStorageError::InvalidPhysicalStats);
        }

        let bytes_written = (self.range.page_count * INDEX_IMAGE_PAGE_SIZE) as u64;
        Ok(WarmImageStats {
            bytes_written,
            physical_stats: emitted,
        })
    }

    fn global_slot(&self, slot: usize) -> Result<usize, IndexStorageError> {
        self.range.global_slot(slot)
    }
}

struct PageValidatingGuard<'a> {
    core: &'a IndexStorageCore,
    page: usize,
    disarmed: bool,
}

impl<'a> PageValidatingGuard<'a> {
    const fn new(core: &'a IndexStorageCore, page: usize) -> Self {
        Self {
            core,
            page,
            disarmed: false,
        }
    }

    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for PageValidatingGuard<'_> {
    fn drop(&mut self) {
        if !self.disarmed {
            self.core.mark_page_rejected(self.page);
        }
    }
}

struct IndexStorageCore {
    backing: UnsafeCell<Backing>,
    data_pointer: *mut u8,
    slot_count: usize,
    page_count: usize,
    expected_binding: Option<IndexImageBinding>,
    source_offset: u64,
    source: RwLock<Option<Arc<dyn IndexPageSource>>>,
    image_state: AtomicU8,
    page_states: Box<[AtomicU8]>,
    validated_pages: AtomicUsize,
    waiters: Box<[PageWaitBucket; PAGE_WAIT_BUCKETS]>,
}

impl IndexStorageCore {
    /// Creates a lazily allocated, zero-filled runtime image.
    fn anonymous(slot_count: usize) -> Result<Arc<Self>, IndexStorageError> {
        let layout = ImageLayout::new(slot_count)?;
        let backing = Backing::anonymous(layout.image_len)?;
        let page_states = allocate_page_states(layout.page_count, PAGE_STATE_VALID)?;
        Self::with_backing(
            backing,
            slot_count,
            layout.page_count,
            None,
            0,
            None,
            page_states,
            layout.page_count,
        )
    }

    /// Reserves anonymous virtual memory for a recovered index image and loads
    /// pages on demand through positioned `pread`.
    ///
    /// Opening checks only range bounds and clones a read-only handle to the
    /// image file. It never maps the file directly, eliminating kernel `SIGBUS`
    /// on disk I/O errors or external truncation, and performs no O(slot-count)
    /// startup scan.
    fn map_private(
        file: &File,
        file_offset: u64,
        slot_count: usize,
        expected_binding: IndexImageBinding,
    ) -> Result<Arc<Self>, IndexStorageError> {
        if !expected_binding.is_valid() {
            return Err(IndexStorageError::InvalidArgument(
                "mapped index image binding must be non-zero",
            ));
        }
        if !file_offset.is_multiple_of(INDEX_IMAGE_PAGE_SIZE as u64) {
            return Err(IndexStorageError::InvalidArgument(
                "index image file offset must be 4 KiB aligned",
            ));
        }
        let layout = ImageLayout::new(slot_count)?;
        let required_len = file_offset
            .checked_add(layout.image_len as u64)
            .ok_or(IndexStorageError::SizeOverflow)?;
        if file.metadata()?.len() < required_len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "index image range extends past the end of the file",
            )
            .into());
        }
        let cloned = file.try_clone()?;
        Self::from_source(Arc::new(cloned), file_offset, slot_count, expected_binding)
    }

    fn from_source(
        source: Arc<dyn IndexPageSource>,
        file_offset: u64,
        slot_count: usize,
        expected_binding: IndexImageBinding,
    ) -> Result<Arc<Self>, IndexStorageError> {
        if !expected_binding.is_valid() {
            return Err(IndexStorageError::InvalidArgument(
                "mapped index image binding must be non-zero",
            ));
        }
        if !file_offset.is_multiple_of(INDEX_IMAGE_PAGE_SIZE as u64) {
            return Err(IndexStorageError::InvalidArgument(
                "index image file offset must be 4 KiB aligned",
            ));
        }
        let layout = ImageLayout::new(slot_count)?;
        let _required_len = file_offset
            .checked_add(layout.image_len as u64)
            .ok_or(IndexStorageError::SizeOverflow)?;

        let backing = Backing::anonymous(layout.image_len)?;
        let page_states = allocate_page_states(layout.page_count, PAGE_STATE_UNCHECKED)?;
        Self::with_backing(
            backing,
            slot_count,
            layout.page_count,
            Some(expected_binding),
            file_offset,
            Some(source),
            page_states,
            0,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "internal single-call constructor for stationary Arc initialization"
    )]
    fn with_backing(
        backing: Backing,
        slot_count: usize,
        page_count: usize,
        expected_binding: Option<IndexImageBinding>,
        source_offset: u64,
        source: Option<Arc<dyn IndexPageSource>>,
        page_states: Box<[AtomicU8]>,
        initial_validated: usize,
    ) -> Result<Arc<Self>, IndexStorageError> {
        let waiters = Box::new(array::from_fn(|_| PageWaitBucket::new()));
        let mut core = Arc::new(Self {
            backing: UnsafeCell::new(backing),
            data_pointer: ptr::null_mut(),
            slot_count,
            page_count,
            expected_binding,
            source_offset,
            source: RwLock::new(source),
            image_state: AtomicU8::new(IMAGE_STATE_USABLE),
            page_states,
            validated_pages: AtomicUsize::new(initial_validated),
            waiters,
        });
        let storage = Arc::get_mut(&mut core).expect("fresh index storage is uniquely owned");
        // Derive `data_pointer` only after `backing` is stationary inside its
        // final `Arc` allocation.
        storage.data_pointer = storage.backing.get_mut().as_mut_ptr();
        Ok(core)
    }

    #[cfg(test)]
    fn has_open_source(&self) -> bool {
        self.source
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_some()
    }

    fn clone_source(&self) -> Option<Arc<dyn IndexPageSource>> {
        self.source
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .map(Arc::clone)
    }

    fn close_source(&self) {
        let mut guard = self
            .source
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = None;
    }

    fn notify_page_waiters(&self, page: usize) {
        let bucket = &self.waiters[page & (PAGE_WAIT_BUCKETS - 1)];
        let _guard = bucket
            .lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        bucket.condvar.notify_all();
    }

    fn mark_page_validated(&self, page: usize) {
        let state = &self.page_states[page];
        state.store(PAGE_STATE_VALID, Ordering::Release);
        self.notify_page_waiters(page);
        if self.validated_pages.fetch_add(1, Ordering::AcqRel) + 1 == self.page_count {
            self.close_source();
        }
    }

    fn mark_page_rejected(&self, page: usize) {
        self.reject_image();
        self.page_states[page].store(PAGE_STATE_REJECTED, Ordering::Release);
        self.notify_page_waiters(page);
    }

    #[cfg(test)]
    fn page_validation_state(&self, page: usize) -> Result<PageValidationState, IndexStorageError> {
        let state = self
            .page_states
            .get(page)
            .ok_or(IndexStorageError::PageOutOfBounds {
                page,
                page_count: self.page_count,
            })?;
        if self.image_is_rejected() {
            return Ok(PageValidationState::Rejected);
        }
        Ok(match state.load(Ordering::Acquire) {
            PAGE_STATE_UNCHECKED => PageValidationState::Unchecked,
            PAGE_STATE_VALIDATING => PageValidationState::Validating,
            PAGE_STATE_VALID => PageValidationState::Valid,
            PAGE_STATE_REJECTED => PageValidationState::Rejected,
            _ => PageValidationState::Rejected,
        })
    }

    #[cfg(test)]
    fn read_slot(&self, slot: usize) -> Result<IndexSlot, IndexStorageError> {
        let (page, offset) = self.slot_address(slot)?;
        self.ensure_page_valid(page)?;
        let value = self.decode_at(offset);
        self.ensure_image_usable(page)?;
        Ok(value)
    }

    fn write_slot(&self, slot: usize, value: IndexSlot) -> Result<(), IndexStorageError> {
        let (page, offset) = self.slot_address(slot)?;
        self.ensure_page_valid(page)?;
        let mut encoded = [0_u8; INDEX_IMAGE_SLOT_SIZE];
        value.encode(&mut encoded);
        // SAFETY: callers can reach this method only through one non-Clone
        // `IndexStorage` range while holding its exclusive partition lock or `&mut`
        // owner. Canonical ranges never overlap, `ensure_page_valid` guarantees
        // the page is `PAGE_STATE_VALID` (so demand/warmer page installs never
        // touch it again), and `offset` addresses one complete slot inside that
        // range.
        unsafe {
            ptr::copy_nonoverlapping(
                encoded.as_ptr(),
                self.data_mut_ptr().add(offset),
                INDEX_IMAGE_SLOT_SIZE,
            );
        }
        self.ensure_image_usable(page)
    }

    fn slot_address(&self, slot: usize) -> Result<(usize, usize), IndexStorageError> {
        if slot >= self.slot_count {
            return Err(IndexStorageError::SlotOutOfBounds {
                slot,
                slot_count: self.slot_count,
            });
        }
        let page = slot / INDEX_IMAGE_SLOTS_PER_PAGE;
        let slot_in_page = slot % INDEX_IMAGE_SLOTS_PER_PAGE;
        Ok((page, slot_offset(page, slot_in_page)))
    }

    fn ensure_page_valid(&self, page: usize) -> Result<(), IndexStorageError> {
        let Some(state) = self.page_states.get(page) else {
            return Err(IndexStorageError::PageOutOfBounds {
                page,
                page_count: self.page_count,
            });
        };
        if state.load(Ordering::Acquire) == PAGE_STATE_VALID {
            return self.ensure_image_usable(page);
        }
        loop {
            self.ensure_image_usable(page)?;
            match state.load(Ordering::Acquire) {
                PAGE_STATE_VALID => return Ok(()),
                PAGE_STATE_REJECTED => {
                    return Err(IndexStorageError::CorruptPage {
                        page_index: page,
                        reason: CorruptPageReason::PreviouslyRejected,
                    });
                }
                PAGE_STATE_UNCHECKED => {
                    if state
                        .compare_exchange(
                            PAGE_STATE_UNCHECKED,
                            PAGE_STATE_VALIDATING,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_err()
                    {
                        continue;
                    }
                    let mut guard = PageValidatingGuard::new(self, page);
                    let result = self.load_and_validate_page(page);
                    match result {
                        Ok(()) => {
                            self.mark_page_validated(page);
                            guard.disarm();
                            self.ensure_image_usable(page)?;
                            return Ok(());
                        }
                        Err(error) => {
                            self.mark_page_rejected(page);
                            guard.disarm();
                            return Err(error);
                        }
                    }
                }
                PAGE_STATE_VALIDATING => {
                    self.wait_for_page_validation(page, state)?;
                }
                _ => {
                    self.mark_page_rejected(page);
                    return Err(IndexStorageError::CorruptPage {
                        page_index: page,
                        reason: CorruptPageReason::PreviouslyRejected,
                    });
                }
            }
        }
    }

    fn wait_for_page_validation(
        &self,
        page: usize,
        state: &AtomicU8,
    ) -> Result<(), IndexStorageError> {
        let bucket = &self.waiters[page & (PAGE_WAIT_BUCKETS - 1)];
        let Some(deadline) = Instant::now().checked_add(PAGE_LOAD_WAIT_TIMEOUT) else {
            return Err(IndexStorageError::PageBusy { page_index: page });
        };
        let mut guard = bucket
            .lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while state.load(Ordering::Acquire) == PAGE_STATE_VALIDATING && !self.image_is_rejected() {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return Err(IndexStorageError::PageBusy { page_index: page });
            };
            let (next, timeout) = bucket
                .condvar
                .wait_timeout(guard, remaining)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard = next;
            if timeout.timed_out()
                && state.load(Ordering::Acquire) == PAGE_STATE_VALIDATING
                && !self.image_is_rejected()
            {
                return Err(IndexStorageError::PageBusy { page_index: page });
            }
        }
        Ok(())
    }

    fn load_and_validate_page(&self, page_index: usize) -> Result<(), IndexStorageError> {
        let source = self.clone_source().ok_or_else(|| {
            IndexStorageError::Io(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "index image source is closed before page validation",
            ))
        })?;
        let file_offset = self
            .source_offset
            .checked_add(
                u64::try_from(page_index)
                    .ok()
                    .and_then(|page| page.checked_mul(INDEX_IMAGE_PAGE_SIZE as u64))
                    .ok_or(IndexStorageError::SizeOverflow)?,
            )
            .ok_or(IndexStorageError::SizeOverflow)?;
        let mut scratch = [0_u8; INDEX_IMAGE_PAGE_SIZE];
        source.read_exact_at(&mut scratch, file_offset)?;
        source.advise_dontneed(file_offset, INDEX_IMAGE_PAGE_SIZE);
        self.validate_and_install_page(page_index, &scratch)
    }

    fn validate_and_install_page(
        &self,
        page_index: usize,
        page: &[u8; INDEX_IMAGE_PAGE_SIZE],
    ) -> Result<(), IndexStorageError> {
        let expected_binding = self
            .expected_binding
            .ok_or(IndexStorageError::InvalidArgument(
                "anonymous index page unexpectedly requires validation",
            ))?;
        let expected_first_slot = page_index * INDEX_IMAGE_SLOTS_PER_PAGE;
        let expected_valid_slots = self.valid_slots_in_page(page_index);
        validate_page_header(
            page,
            page_index,
            expected_first_slot,
            expected_valid_slots,
            expected_binding,
        )
        .map_err(|reason| IndexStorageError::CorruptPage { page_index, reason })?;

        for slot_in_page in 0..expected_valid_slots {
            let slot_index = expected_first_slot + slot_in_page;
            let offset = slot_offset(0, slot_in_page);
            let encoded: &[u8; INDEX_IMAGE_SLOT_SIZE] = page
                [offset..offset + INDEX_IMAGE_SLOT_SIZE]
                .try_into()
                .expect("validated index slot range has the fixed slot size");
            IndexSlot::decode(encoded)
                .runtime_state()
                .map_err(|reason| IndexStorageError::CorruptSlot { slot_index, reason })?;
        }

        let offset = page_index * INDEX_IMAGE_PAGE_SIZE;
        // SAFETY: only the single thread that won `CAS(UNCHECKED -> VALIDATING)`
        // reaches here, and no reader or writer touches bytes of `page_index`
        // until `PAGE_STATE_VALID` is published with `Release` ordering.
        // `offset + INDEX_IMAGE_PAGE_SIZE <= image_len` by construction.
        unsafe {
            ptr::copy_nonoverlapping(
                page.as_ptr(),
                self.data_mut_ptr().add(offset),
                INDEX_IMAGE_PAGE_SIZE,
            );
        }
        Ok(())
    }

    /// Installs one page prefetched by the background warmer without acquiring
    /// any partition lock. Returns `false` if the image became rejected.
    fn install_prefetched_page(
        &self,
        page_index: usize,
        page: &[u8; INDEX_IMAGE_PAGE_SIZE],
    ) -> bool {
        if self.image_is_rejected() {
            return false;
        }
        let state = &self.page_states[page_index];
        if state
            .compare_exchange(
                PAGE_STATE_UNCHECKED,
                PAGE_STATE_VALIDATING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return !self.image_is_rejected();
        }
        let mut guard = PageValidatingGuard::new(self, page_index);
        match self.validate_and_install_page(page_index, page) {
            Ok(()) => {
                self.mark_page_validated(page_index);
                guard.disarm();
                !self.image_is_rejected()
            }
            Err(_) => {
                self.mark_page_rejected(page_index);
                guard.disarm();
                false
            }
        }
    }

    fn image_is_rejected(&self) -> bool {
        self.image_state.load(Ordering::Acquire) == IMAGE_STATE_REJECTED
    }

    fn ensure_image_usable(&self, page_index: usize) -> Result<(), IndexStorageError> {
        if self.image_is_rejected() {
            return Err(IndexStorageError::CorruptPage {
                page_index,
                reason: CorruptPageReason::PreviouslyRejected,
            });
        }
        Ok(())
    }

    fn reject_image(&self) {
        self.image_state
            .store(IMAGE_STATE_REJECTED, Ordering::Release);
    }

    fn valid_slots_in_page(&self, page: usize) -> usize {
        let first = page * INDEX_IMAGE_SLOTS_PER_PAGE;
        self.slot_count
            .saturating_sub(first)
            .min(INDEX_IMAGE_SLOTS_PER_PAGE)
    }

    fn decode_at(&self, offset: usize) -> IndexSlot {
        let mut encoded = [0_u8; INDEX_IMAGE_SLOT_SIZE];
        // SAFETY: every caller supplies an offset computed for a complete slot
        // within the owned image mapping.
        unsafe {
            ptr::copy_nonoverlapping(
                self.data_ptr().add(offset),
                encoded.as_mut_ptr(),
                INDEX_IMAGE_SLOT_SIZE,
            );
        }
        IndexSlot::decode(&encoded)
    }

    fn data_ptr(&self) -> *const u8 {
        self.data_pointer.cast_const()
    }

    fn data_mut_ptr(&self) -> *mut u8 {
        self.data_pointer
    }
}

// `IndexStorageCore` owns one stable mapping shared by non-overlapping canonical
// ranges. Shared operations only validate/read; byte writes require the owning
// range's exclusive lock or `&mut IndexStorage`.
unsafe impl Send for IndexStorageCore {}
unsafe impl Sync for IndexStorageCore {}

const fn slot_offset(page: usize, slot_in_page: usize) -> usize {
    page * INDEX_IMAGE_PAGE_SIZE
        + INDEX_IMAGE_PAGE_HEADER_SIZE
        + slot_in_page * INDEX_IMAGE_SLOT_SIZE
}

/// Canonically sharded views over one anonymous or demand-paged index image.
///
/// Every view owns its physical counters and is protected by one range lock;
/// all views share a single anonymous backing allocation, page-validation
/// table, striped page-load waiters, and sticky image-health state. Both warm
/// open and cold open perform O(partitions) startup work without file-backed
/// VMAs.
pub struct PartitionedIndexStorage {
    slot_count: usize,
    ranges: Box<[IndexPartitionRange]>,
    partitions: Box<[RwLock<IndexStorage>]>,
    warmer: Mutex<Option<IndexWarmerHandle>>,
}

pub struct IndexPartitionReadGuard<'a> {
    guard: RwLockReadGuard<'a, IndexStorage>,
}

impl IndexPartitionReadGuard<'_> {
    pub fn slot_count(&self) -> usize {
        self.guard.range.slot_count
    }

    pub fn slot_state(&self, slot: usize) -> Result<IndexSlotState, IndexStorageError> {
        self.guard.state_at(slot)
    }

    pub fn global_slot(&self, slot: usize) -> Result<usize, IndexStorageError> {
        self.guard.global_slot(slot)
    }
}

pub struct IndexPartitionWriteGuard<'a> {
    guard: RwLockWriteGuard<'a, IndexStorage>,
}

impl IndexPartitionWriteGuard<'_> {
    pub fn slot_count(&self) -> usize {
        self.guard.range.slot_count
    }

    pub fn slot_state(&self, slot: usize) -> Result<IndexSlotState, IndexStorageError> {
        self.guard.state_at(slot)
    }

    pub fn global_slot(&self, slot: usize) -> Result<usize, IndexStorageError> {
        self.guard.global_slot(slot)
    }

    pub fn replace_observed(
        &mut self,
        slot: usize,
        previous: IndexSlotState,
        state: IndexSlotState,
    ) -> Result<(), IndexStorageError> {
        self.guard.replace_observed_state(slot, previous, state)
    }
}

impl PartitionedIndexStorage {
    pub fn anonymous(slot_count: usize) -> Result<Self, IndexStorageError> {
        let ranges = canonical_index_partition_ranges(slot_count)?;
        let core = IndexStorageCore::anonymous(slot_count)?;
        Self::from_core(ranges, core, None)
    }

    #[cfg(feature = "benchmarking")]
    pub fn anonymous_single_partition(slot_count: usize) -> Result<Self, IndexStorageError> {
        let layout = ImageLayout::new(slot_count)?;
        let mut ranges = try_vec(1, "benchmark index partition")?;
        ranges.push(IndexPartitionRange {
            partition_id: 0,
            first_page: 0,
            page_count: layout.page_count,
            first_slot: 0,
            slot_count,
        });
        let core = IndexStorageCore::anonymous(slot_count)?;
        Self::from_core(ranges.into_boxed_slice(), core, None)
    }

    pub fn map_private(
        file: &File,
        file_offset: u64,
        slot_count: usize,
        expected_binding: IndexImageBinding,
        partition_stats: &[IndexPhysicalStats],
    ) -> Result<Self, IndexStorageError> {
        let ranges = canonical_index_partition_ranges(slot_count)?;
        if partition_stats.len() != ranges.len()
            || ranges
                .iter()
                .zip(partition_stats)
                .any(|(range, stats)| !stats.is_valid_for(range.slot_count))
        {
            return Err(IndexStorageError::InvalidPhysicalStats);
        }
        let core = IndexStorageCore::map_private(file, file_offset, slot_count, expected_binding)?;
        Self::from_core(ranges, core, Some(partition_stats))
    }

    #[cfg(test)]
    pub fn map_private_io(
        source: Arc<dyn PositionedIo>,
        file_offset: u64,
        slot_count: usize,
        expected_binding: IndexImageBinding,
        partition_stats: &[IndexPhysicalStats],
    ) -> Result<Self, IndexStorageError> {
        let ranges = canonical_index_partition_ranges(slot_count)?;
        if partition_stats.len() != ranges.len()
            || ranges
                .iter()
                .zip(partition_stats)
                .any(|(range, stats)| !stats.is_valid_for(range.slot_count))
        {
            return Err(IndexStorageError::InvalidPhysicalStats);
        }
        let core = IndexStorageCore::from_source(
            Arc::new(PositionedIoPageSource(source)),
            file_offset,
            slot_count,
            expected_binding,
        )?;
        Self::from_core(ranges, core, Some(partition_stats))
    }

    pub const fn slot_count(&self) -> usize {
        self.slot_count
    }

    pub fn partition_count(&self) -> usize {
        self.partitions.len()
    }

    pub fn partition_ranges(&self) -> &[IndexPartitionRange] {
        &self.ranges
    }

    /// Starts one low-priority background thread that sequentially prefetches
    /// untouched pages from the recovered image in 1 MiB batches without
    /// acquiring partition locks, then closes the source file descriptor once
    /// all pages are valid.
    pub fn start_background_warmer(&self, max_bytes_per_second: u64) -> io::Result<()> {
        let core = {
            let first = self.partitions[0]
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            first.core.as_ref().map(Arc::downgrade)
        };
        let Some(core_weak) = core else {
            return Ok(());
        };
        let should_run = core_weak
            .upgrade()
            .is_some_and(|core| core.expected_binding.is_some() && core.clone_source().is_some());
        if !should_run {
            return Ok(());
        }
        let mut slot = self
            .warmer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if slot.is_some() {
            return Ok(());
        }
        let stop = Arc::new(WarmerStop::new());
        let worker_stop = Arc::clone(&stop);
        let thread = thread::Builder::new()
            .name("cache2-index-warmer".to_owned())
            .stack_size(CACHE_THREAD_STACK_BYTES)
            .spawn(move || run_index_warmer(core_weak, worker_stop, max_bytes_per_second))?;
        *slot = Some(IndexWarmerHandle {
            stop,
            thread: Some(thread),
        });
        Ok(())
    }

    /// Stops and joins any active background index warmer.
    pub fn stop_background_warmer(&self) {
        let handle = self
            .warmer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(mut handle) = handle {
            handle.stop_and_join();
        }
    }

    /// Releases the shared image after worker shutdown and any snapshot write.
    /// Each lock covers only index access. Queued and submitted reads already
    /// own their descriptors and do not hold a partition guard across I/O.
    pub fn release_backing(&self) {
        self.stop_background_warmer();
        for partition in &self.partitions {
            let mut storage = partition.write().unwrap_or_else(|error| error.into_inner());
            storage.core = None;
        }
    }

    /// Ensures a contiguous range of pages is loaded and validated without
    /// holding any partition lock.
    pub fn ensure_page_range_valid(
        &self,
        first_page: usize,
        page_count: usize,
    ) -> Result<(), IndexStorageError> {
        let core = {
            let partition = read_partition(&self.partitions[0], 0)?;
            Arc::clone(partition.core.as_ref().ok_or(IndexStorageError::Closed)?)
        };
        for page in first_page..first_page + page_count {
            core.ensure_page_valid(page)?;
        }
        Ok(())
    }

    /// Returns `true` if lazy validation or background prefetching has marked
    /// the recovered index image unusable.
    pub fn is_image_rejected(&self) -> bool {
        self.partitions[0]
            .read()
            .ok()
            .and_then(|partition| partition.core.as_ref().map(|core| core.image_is_rejected()))
            .unwrap_or(false)
    }

    /// Copies every raw page of one canonical partition atomically under a
    /// single shared partition read guard.
    ///
    /// Taking one read guard per partition guarantees an intra-partition
    /// cuckoo relocation can never be torn across chunks, eliminating
    /// duplicate or dropped slots even on multi-GiB indexes with >256 pages
    /// per partition.
    pub fn copy_full_partition_raw(
        &self,
        partition_id: usize,
        output: &mut [u8],
    ) -> Result<(), IndexStorageError> {
        let range = *self
            .ranges
            .get(partition_id)
            .ok_or(IndexStorageError::InvalidArgument(
                "partition id is out of bounds",
            ))?;
        let byte_len = range
            .page_count
            .checked_mul(INDEX_IMAGE_PAGE_SIZE)
            .ok_or(IndexStorageError::SizeOverflow)?;
        if output.len() != byte_len {
            return Err(IndexStorageError::InvalidArgument(
                "invalid partition snapshot buffer length",
            ));
        }
        let partition = read_partition(&self.partitions[partition_id], partition_id)?;
        let core = partition.core()?;
        let first_global_page = range.first_page;
        core.ensure_image_usable(first_global_page)?;
        for page in first_global_page..first_global_page + range.page_count {
            core.ensure_page_valid(page)?;
        }
        let byte_offset = first_global_page
            .checked_mul(INDEX_IMAGE_PAGE_SIZE)
            .ok_or(IndexStorageError::SizeOverflow)?;
        // SAFETY: `partition` holds a shared read guard covering the complete
        // canonical partition `first_global_page..first_global_page + range.page_count`,
        // every page in that range is `PAGE_STATE_VALID`, and
        // `byte_offset + byte_len` is inside the owned backing allocation.
        unsafe {
            ptr::copy_nonoverlapping(
                core.data_ptr().add(byte_offset),
                output.as_mut_ptr(),
                byte_len,
            );
        }
        core.ensure_image_usable(first_global_page)
    }

    /// Encodes a batch of raw copied index pages in place with fresh headers
    /// and CRC32C checksums outside any partition lock, returning the exact
    /// number of populated value slots emitted.
    pub fn encode_raw_pages_for_image(
        &self,
        first_global_page: usize,
        raw_pages: &mut [u8],
        binding: IndexImageBinding,
    ) -> Result<u64, IndexStorageError> {
        if !binding.is_valid() {
            return Err(IndexStorageError::InvalidArgument(
                "warm index image binding must be non-zero",
            ));
        }
        if !raw_pages.len().is_multiple_of(INDEX_IMAGE_PAGE_SIZE) {
            return Err(IndexStorageError::InvalidArgument(
                "raw index page batch must be page aligned",
            ));
        }
        let mut emitted_values = 0_u64;
        for (offset_pages, page) in raw_pages
            .as_chunks_mut::<INDEX_IMAGE_PAGE_SIZE>()
            .0
            .iter_mut()
            .enumerate()
        {
            let page_index = first_global_page + offset_pages;
            let first_slot = page_index * INDEX_IMAGE_SLOTS_PER_PAGE;
            let valid_slots = self
                .slot_count
                .saturating_sub(first_slot)
                .min(INDEX_IMAGE_SLOTS_PER_PAGE);
            page[..INDEX_IMAGE_PAGE_HEADER_SIZE].fill(0);
            encode_page_header(page, page_index, first_slot, valid_slots, binding);
            for slot_in_page in 0..valid_slots {
                let slot_off = slot_offset(0, slot_in_page);
                let encoded: &[u8; INDEX_IMAGE_SLOT_SIZE] = page
                    [slot_off..slot_off + INDEX_IMAGE_SLOT_SIZE]
                    .try_into()
                    .expect("fixed slot slice");
                let value = IndexSlot::decode(encoded);
                value
                    .runtime_state()
                    .map_err(IndexStorageError::InvalidSlot)?;
                if value.is_value() {
                    emitted_values += 1;
                }
            }
            let trailing_start = slot_offset(0, valid_slots);
            page[trailing_start..].fill(0);
            let checksum = page_checksum(page);
            put_u32(page, PAGE_CHECKSUM_OFFSET, checksum);
        }
        Ok(emitted_values)
    }

    #[cfg(test)]
    pub fn source_fd_open(&self) -> bool {
        self.partitions[0]
            .read()
            .ok()
            .and_then(|p| p.core.as_ref().map(|c| c.has_open_source()))
            .unwrap_or(false)
    }

    pub fn try_read_hash_partition(
        &self,
        hash: u64,
    ) -> Result<IndexPartitionReadGuard<'_>, IndexStorageError> {
        let partition = index_partition_for(hash, self.partitions.len());
        let guard = map_try_lock(self.partitions[partition].try_read(), partition)?;
        Ok(IndexPartitionReadGuard { guard })
    }

    pub fn write_hash_partition(
        &self,
        hash: u64,
    ) -> Result<IndexPartitionWriteGuard<'_>, IndexStorageError> {
        let partition = index_partition_for(hash, self.partitions.len());
        Ok(IndexPartitionWriteGuard {
            guard: write_partition(&self.partitions[partition], partition)?,
        })
    }

    pub fn try_write_hash_partition(
        &self,
        hash: u64,
    ) -> Result<IndexPartitionWriteGuard<'_>, IndexStorageError> {
        let partition = index_partition_for(hash, self.partitions.len());
        let guard = map_try_lock(self.partitions[partition].try_write(), partition)?;
        Ok(IndexPartitionWriteGuard { guard })
    }

    pub fn physical_stats(&self) -> Result<IndexPhysicalStats, IndexStorageError> {
        let mut value = 0_u64;
        for (partition_id, partition) in self.partitions.iter().enumerate() {
            value += read_partition(partition, partition_id)?
                .physical_stats()
                .value;
        }
        Ok(IndexPhysicalStats { value })
    }

    pub fn partition_stats(&self) -> Result<Box<[IndexPhysicalStats]>, IndexStorageError> {
        let mut stats = try_vec(self.partitions.len(), "index partition statistics")?;
        for (partition_id, partition) in self.partitions.iter().enumerate() {
            stats.push(read_partition(partition, partition_id)?.physical_stats());
        }
        Ok(stats.into_boxed_slice())
    }

    #[cfg(test)]
    pub fn read_slot(&self, slot: usize) -> Result<IndexSlot, IndexStorageError> {
        let (partition_id, local_slot) = self.partition_for_slot(slot)?;
        let partition = read_partition(&self.partitions[partition_id], partition_id)?;
        partition
            .core()?
            .read_slot(partition.global_slot(local_slot)?)
    }

    #[cfg(test)]
    pub fn write_slot(&self, slot: usize, value: IndexSlot) -> Result<(), IndexStorageError> {
        let (partition_id, local_slot) = self.partition_for_slot(slot)?;
        let mut partition = write_partition(&self.partitions[partition_id], partition_id)?;
        let global_slot = partition.global_slot(local_slot)?;
        value
            .runtime_state()
            .map_err(IndexStorageError::InvalidSlot)?;
        let old = partition.core()?.read_slot(global_slot)?;
        let next_stats = partition
            .physical_stats
            .updated(old.is_value(), value.is_value(), partition.range.slot_count)
            .ok_or(IndexStorageError::InvalidPhysicalStats)?;
        partition.core()?.write_slot(global_slot, value)?;
        partition.physical_stats = next_stats;
        Ok(())
    }

    #[cfg(test)]
    fn page_validation_state(&self, page: usize) -> Result<PageValidationState, IndexStorageError> {
        read_partition(&self.partitions[0], 0)?
            .core()?
            .page_validation_state(page)
    }

    /// Sequentially writes all canonical ranges in global page order.
    ///
    /// Every range read lock remains held for the complete emission, making
    /// the file one coherent index snapshot. The warm-close owner must still
    /// keep runtime mutation frozen until the matching metadata is published.
    pub fn write_warm_image<W>(
        &self,
        writer: &mut W,
        binding: IndexImageBinding,
    ) -> Result<WarmImageStats, IndexStorageError>
    where
        W: Write + ?Sized,
    {
        let mut frozen_partitions =
            try_vec(self.partitions.len(), "frozen index partition guards")?;
        for (partition_id, partition) in self.partitions.iter().enumerate() {
            frozen_partitions.push(read_partition(partition, partition_id)?);
        }

        let mut bytes_written = 0_u64;
        let mut value = 0_u64;
        let mut batch_writer = WarmImageBatchWriter::new(writer);
        for partition in &frozen_partitions {
            let written = partition.write_warm_image_pages(&mut batch_writer, binding)?;
            bytes_written += written.bytes_written;
            value += written.physical_stats.value;
        }
        batch_writer.finish()?;
        Ok(WarmImageStats {
            bytes_written,
            physical_stats: IndexPhysicalStats { value },
        })
    }

    fn from_core(
        ranges: Box<[IndexPartitionRange]>,
        core: Arc<IndexStorageCore>,
        partition_stats: Option<&[IndexPhysicalStats]>,
    ) -> Result<Self, IndexStorageError> {
        if ranges.is_empty() {
            return Err(IndexStorageError::InvalidArgument(
                "index partition directory must not be empty",
            ));
        }
        let slot_count = core.slot_count;
        let mut partitions = try_vec(ranges.len(), "index partition locks")?;
        for (index, range) in ranges.iter().copied().enumerate() {
            let physical_stats = partition_stats
                .map(|stats| stats[index])
                .unwrap_or_default();
            partitions.push(RwLock::new(IndexStorage {
                core: Some(Arc::clone(&core)),
                range,
                physical_stats,
            }));
        }
        Ok(Self {
            slot_count,
            ranges,
            partitions: partitions.into_boxed_slice(),
            warmer: Mutex::new(None),
        })
    }

    #[cfg(test)]
    fn partition_for_slot(&self, slot: usize) -> Result<(usize, usize), IndexStorageError> {
        if slot >= self.slot_count {
            return Err(IndexStorageError::SlotOutOfBounds {
                slot,
                slot_count: self.slot_count,
            });
        }
        let partition = self
            .ranges
            .partition_point(|range| range.first_slot + range.slot_count <= slot);
        let range = self
            .ranges
            .get(partition)
            .ok_or(IndexStorageError::SlotOutOfBounds {
                slot,
                slot_count: self.slot_count,
            })?;
        let local_slot = slot
            .checked_sub(range.first_slot)
            .ok_or(IndexStorageError::SizeOverflow)?;
        Ok((partition, local_slot))
    }

    #[cfg(test)]
    pub fn poison_hash_partition_for_test(&self, hash: u64) {
        let partition = index_partition_for(hash, self.partitions.len());
        let result = panic::catch_unwind(AssertUnwindSafe(|| {
            let _guard = self.partitions[partition].write().unwrap();
            panic!("poison index partition for test");
        }));
        assert!(result.is_err());
    }
}

impl Drop for PartitionedIndexStorage {
    fn drop(&mut self) {
        self.stop_background_warmer();
    }
}

fn run_index_warmer(
    core_weak: Weak<IndexStorageCore>,
    stop: Arc<WarmerStop>,
    max_bytes_per_second: u64,
) {
    let Ok(mut batch) = try_vec::<u8>(WARM_IMAGE_WRITE_BATCH_BYTES, "index warmer batch") else {
        return;
    };
    batch.resize(WARM_IMAGE_WRITE_BATCH_BYTES, 0);

    let mut page = 0_usize;
    loop {
        if stop.is_stopped() {
            return;
        }
        let Some(core) = core_weak.upgrade() else {
            return;
        };
        if core.image_is_rejected() || page >= core.page_count {
            return;
        }
        while page < core.page_count
            && core.page_states[page].load(Ordering::Acquire) != PAGE_STATE_UNCHECKED
        {
            page += 1;
        }
        if page >= core.page_count {
            return;
        }
        let run_start = page;
        let max_end = (run_start + WARM_BATCH_PAGES).min(core.page_count);
        let mut run_end = run_start + 1;
        while run_end < max_end
            && core.page_states[run_end].load(Ordering::Acquire) == PAGE_STATE_UNCHECKED
        {
            run_end += 1;
        }
        page = run_end;

        let Some(source) = core.clone_source() else {
            return;
        };
        let batch_pages = run_end - run_start;
        let batch_bytes = batch_pages * INDEX_IMAGE_PAGE_SIZE;
        let Some(file_offset) = core
            .source_offset
            .checked_add((run_start as u64).saturating_mul(INDEX_IMAGE_PAGE_SIZE as u64))
        else {
            return;
        };
        let started = Instant::now();
        if source
            .read_exact_at(&mut batch[..batch_bytes], file_offset)
            .is_err()
        {
            // Exit cleanly without hiding the I/O error: the next foreground
            // touch on an untouched page will hit `pread` directly and enter
            // miss-only with full error context.
            return;
        }
        source.advise_dontneed(file_offset, batch_bytes);

        for (offset_pages, page_array) in batch[..batch_bytes]
            .as_chunks::<INDEX_IMAGE_PAGE_SIZE>()
            .0
            .iter()
            .enumerate()
        {
            if stop.is_stopped() {
                return;
            }
            if !core.install_prefetched_page(run_start + offset_pages, page_array) {
                return;
            }
        }
        drop(core);

        if max_bytes_per_second > 0 {
            let target_ns = (batch_bytes as u128)
                .saturating_mul(1_000_000_000)
                .div_ceil(u128::from(max_bytes_per_second));
            let target = Duration::from_nanos(u64::try_from(target_ns).unwrap_or(u64::MAX));
            if let Some(remaining) = target.checked_sub(started.elapsed())
                && stop.wait_interruptible(remaining)
            {
                return;
            }
        }
    }
}

pub fn try_vec<T>(capacity: usize, label: &str) -> Result<Vec<T>, IndexStorageError> {
    let mut vec = Vec::new();
    vec.try_reserve_exact(capacity).map_err(|_| {
        IndexStorageError::Io(io::Error::new(
            io::ErrorKind::OutOfMemory,
            format!("unable to allocate {label}"),
        ))
    })?;
    Ok(vec)
}

fn map_try_lock<T>(result: TryLockResult<T>, partition_id: usize) -> Result<T, IndexStorageError> {
    match result {
        Ok(guard) => Ok(guard),
        Err(TryLockError::WouldBlock) => Err(IndexStorageError::PartitionBusy { partition_id }),
        Err(TryLockError::Poisoned(_)) => {
            Err(IndexStorageError::PartitionPoisoned { partition_id })
        }
    }
}

fn read_partition(
    lock: &RwLock<IndexStorage>,
    partition_id: usize,
) -> Result<RwLockReadGuard<'_, IndexStorage>, IndexStorageError> {
    lock.read()
        .map_err(|_| IndexStorageError::PartitionPoisoned { partition_id })
}

fn write_partition(
    lock: &RwLock<IndexStorage>,
    partition_id: usize,
) -> Result<RwLockWriteGuard<'_, IndexStorage>, IndexStorageError> {
    lock.write()
        .map_err(|_| IndexStorageError::PartitionPoisoned { partition_id })
}

/// Fixed-memory sequential write combiner used only while producing an
/// unpublished warm image.
///
/// The buffer is allocated lazily after the index writer validates the image
/// binding. Dropping this writer after an encoding error intentionally discards
/// an unflushed tail; the destination image is temporary and must never be
/// published after any error.
struct WarmImageBatchWriter<'a, W: Write + ?Sized> {
    inner: &'a mut W,
    buffer: Vec<u8>,
    used: usize,
}

impl<'a, W: Write + ?Sized> WarmImageBatchWriter<'a, W> {
    const fn new(inner: &'a mut W) -> Self {
        Self {
            inner,
            buffer: Vec::new(),
            used: 0,
        }
    }

    fn ensure_buffer(&mut self) -> io::Result<()> {
        if self.buffer.is_empty() {
            self.buffer
                .try_reserve_exact(WARM_IMAGE_WRITE_BATCH_BYTES)
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "unable to allocate warm index write batch",
                    )
                })?;
            self.buffer.resize(WARM_IMAGE_WRITE_BATCH_BYTES, 0);
        }
        Ok(())
    }

    fn flush_buffer(&mut self) -> io::Result<()> {
        if self.used != 0 {
            self.inner.write_all(&self.buffer[..self.used])?;
            self.used = 0;
        }
        Ok(())
    }

    fn finish(mut self) -> io::Result<()> {
        self.flush_buffer()
    }
}

impl<W: Write + ?Sized> Write for WarmImageBatchWriter<'_, W> {
    fn write(&mut self, mut input: &[u8]) -> io::Result<usize> {
        let input_len = input.len();
        if input_len == 0 {
            return Ok(0);
        }
        self.ensure_buffer()?;
        while !input.is_empty() {
            let available = WARM_IMAGE_WRITE_BATCH_BYTES - self.used;
            let copied = available.min(input.len());
            self.buffer[self.used..self.used + copied].copy_from_slice(&input[..copied]);
            self.used += copied;
            input = &input[copied..];
            if self.used == WARM_IMAGE_WRITE_BATCH_BYTES {
                self.flush_buffer()?;
            }
        }
        Ok(input_len)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flush_buffer()?;
        self.inner.flush()
    }
}

#[derive(Clone, Copy)]
struct ImageLayout {
    page_count: usize,
    image_len: usize,
}

impl ImageLayout {
    fn new(slot_count: usize) -> Result<Self, IndexStorageError> {
        if slot_count == 0 {
            return Err(IndexStorageError::InvalidArgument(
                "index storage requires at least one slot",
            ));
        }
        let page_count = slot_count
            .checked_add(INDEX_IMAGE_SLOTS_PER_PAGE - 1)
            .ok_or(IndexStorageError::SizeOverflow)?
            / INDEX_IMAGE_SLOTS_PER_PAGE;
        let image_len = page_count
            .checked_mul(INDEX_IMAGE_PAGE_SIZE)
            .ok_or(IndexStorageError::SizeOverflow)?;
        if image_len > isize::MAX as usize {
            return Err(IndexStorageError::SizeOverflow);
        }
        Ok(Self {
            page_count,
            image_len,
        })
    }
}

fn allocate_page_states(
    page_count: usize,
    initial: u8,
) -> Result<Box<[AtomicU8]>, IndexStorageError> {
    let mut states = try_vec(page_count, "index page validation bitmap")?;
    for _ in 0..page_count {
        states.push(AtomicU8::new(initial));
    }
    Ok(states.into_boxed_slice())
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::io::Seek;
    use std::io::SeekFrom;

    use super::*;
    use crate::cache::session::CacheSession;
    use crate::codec::put_u64;
    use crate::fixtures::TestDirectory;
    use crate::fixtures::TestFile;
    use crate::fixtures::assert_golden;
    use crate::fixtures::test_data_superblock;
    use crate::snapshot::StartupMode;

    const fn binding(generation: u64) -> IndexImageBinding {
        IndexImageBinding {
            generation,
            image_tag: 0x0102_0304_0506_0708,
        }
    }

    fn sample_slot(seed: u64) -> IndexSlot {
        let location = PackedLocation::new(
            (seed % 64) as u32,
            ((seed % 128) * u64::from(RECORD_ALIGNMENT)) as u32,
            32,
        )
        .unwrap();
        IndexSlot::from_state(IndexSlotState::Value {
            fingerprint: seed as u16 & 0x3fff,
            displacement: seed as u8 & 3,
            entry: IndexEntry { location },
        })
    }

    const PARTITIONED_SLOT_COUNT: usize = 1009;
    const FIRST_PARTITION_LAST_SLOT: usize = INDEX_IMAGE_SLOTS_PER_PAGE - 1;
    const SECOND_PARTITION_FIRST_SLOT: usize = INDEX_IMAGE_SLOTS_PER_PAGE;

    fn populated_partitioned_storage() -> (PartitionedIndexStorage, [IndexSlot; 3]) {
        let storage = PartitionedIndexStorage::anonymous(PARTITIONED_SLOT_COUNT).unwrap();
        let values = [sample_slot(1), sample_slot(2), sample_slot(3)];
        storage
            .write_slot(FIRST_PARTITION_LAST_SLOT, values[0])
            .unwrap();
        storage
            .write_slot(SECOND_PARTITION_FIRST_SLOT, values[1])
            .unwrap();
        storage
            .write_slot(PARTITIONED_SLOT_COUNT - 1, values[2])
            .unwrap();
        (storage, values)
    }

    #[test]
    fn closed_runtime_handles_do_not_pin_recovered_index_images() {
        let directory = TestDirectory::new("retained-index");
        let data = test_data_superblock(512 * 1024, 5);
        let open = || {
            CacheSession::for_test(directory.paths.clone(), data, PARTITIONED_SLOT_COUNT).unwrap()
        };
        open().close_warm().unwrap();

        for warm in [true, false] {
            let mut session = open();
            assert_eq!(session.startup(), StartupMode::Warm);
            let retained = session.runtime().unwrap().clone();
            let storage = retained.regions().index.storage();
            let backing = {
                let first = storage.partitions[0].read().unwrap();
                Arc::downgrade(first.core.as_ref().unwrap())
            };
            if warm {
                session.close_warm().unwrap();
            } else {
                session.close_fast().unwrap();
            }
            assert!(backing.upgrade().is_none());
            assert!(retained.regions().begin_point_read(0).is_none());
            assert!(retained.regions().is_healthy());
        }
    }

    #[test]
    fn canonical_partition_ranges_balance_pages_and_keep_a_usable_tail() {
        type RangeShape = (usize, usize, usize, usize);
        let cases: &[(usize, &[RangeShape])] = &[
            (8, &[(0, 1, 0, 8)]),
            (504, &[(0, 1, 0, 504)]),
            (505, &[(0, 2, 0, 505)]),
            (507, &[(0, 2, 0, 507)]),
            (508, &[(0, 1, 0, 504), (1, 1, 504, 4)]),
            (1008, &[(0, 1, 0, 504), (1, 1, 504, 504)]),
            (1009, &[(0, 1, 0, 504), (1, 2, 504, 505)]),
        ];

        for &(slot_count, expected) in cases {
            let ranges = canonical_index_partition_ranges(slot_count).unwrap();
            assert!(
                ranges
                    .iter()
                    .enumerate()
                    .all(|(partition_id, range)| range.partition_id == partition_id)
            );
            let actual: Vec<_> = ranges
                .iter()
                .map(|range| {
                    (
                        range.first_page,
                        range.page_count,
                        range.first_slot,
                        range.slot_count,
                    )
                })
                .collect();
            assert_eq!(actual, expected, "slot_count={slot_count}");
            assert!(actual.iter().all(|range| range.3 >= INDEX_CANDIDATES));
        }
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn index_slot_validation_honors_mapping_and_recovery_counter_bounds() {
        let recoverable_partition_slots = u32::MAX as usize - INDEX_IMAGE_SLOTS_PER_PAGE + 1;
        let recoverable_slot_count = recoverable_partition_slots
            .checked_mul(MAX_INDEX_PARTITIONS)
            .unwrap();
        let oversized_partition_slots = (u32::MAX as usize + 1)
            .checked_mul(MAX_INDEX_PARTITIONS)
            .unwrap();

        assert!(validated_index_partition_ranges(1_usize << 32).is_ok());
        assert!(validated_index_partition_ranges(recoverable_slot_count).is_ok());
        assert!(matches!(
            validated_index_partition_ranges(oversized_partition_slots),
            Err(IndexStorageError::InvalidArgument(
                "index partition exceeds the v1 recovery counter"
            ))
        ));
        assert!(matches!(
            validated_index_partition_ranges(usize::MAX),
            Err(IndexStorageError::SizeOverflow)
        ));
    }

    #[test]
    fn partitioned_storage_routes_boundary_slots_and_tracks_stats() {
        let (storage, values) = populated_partitioned_storage();
        assert_eq!(
            storage.read_slot(FIRST_PARTITION_LAST_SLOT).unwrap(),
            values[0]
        );
        assert_eq!(
            storage.read_slot(SECOND_PARTITION_FIRST_SLOT).unwrap(),
            values[1]
        );
        assert_eq!(
            storage.read_slot(PARTITIONED_SLOT_COUNT - 1).unwrap(),
            values[2]
        );

        let expected_partition_stats: Box<[IndexPhysicalStats]> = Box::new([
            IndexPhysicalStats { value: 1 },
            IndexPhysicalStats { value: 2 },
        ]);
        assert_eq!(storage.partition_stats().unwrap(), expected_partition_stats);
        assert_eq!(
            storage.physical_stats().unwrap(),
            IndexPhysicalStats { value: 3 }
        );

        storage
            .write_slot(FIRST_PARTITION_LAST_SLOT, IndexSlot::EMPTY)
            .unwrap();
        assert_eq!(
            storage.partition_stats().unwrap().as_ref(),
            &[IndexPhysicalStats::default(), expected_partition_stats[1]]
        );
    }

    #[test]
    fn partitioned_warm_image_round_trips_boundary_slots_and_stats() {
        const GENERATION: u64 = 113;

        let (source, values) = populated_partitioned_storage();
        let expected_partition_stats = source.partition_stats().unwrap();

        let test_file = TestFile::new("index-image");
        let mut file = test_file.create_new();
        let written = source
            .write_warm_image(&mut file, binding(GENERATION))
            .unwrap();
        assert_eq!(written.bytes_written, (3 * INDEX_IMAGE_PAGE_SIZE) as u64);
        assert_eq!(written.physical_stats, source.physical_stats().unwrap());
        file.sync_all().unwrap();

        let recovered = PartitionedIndexStorage::map_private(
            &file,
            0,
            PARTITIONED_SLOT_COUNT,
            binding(GENERATION),
            &expected_partition_stats,
        )
        .unwrap();
        assert_eq!(
            recovered.partition_stats().unwrap(),
            expected_partition_stats
        );
        assert_eq!(
            recovered.read_slot(FIRST_PARTITION_LAST_SLOT).unwrap(),
            values[0]
        );
        assert_eq!(
            recovered.read_slot(SECOND_PARTITION_FIRST_SLOT).unwrap(),
            values[1]
        );
        assert_eq!(
            recovered.read_slot(PARTITIONED_SLOT_COUNT - 1).unwrap(),
            values[2]
        );
    }

    #[test]
    fn poisoned_partition_is_never_read_written_or_persisted() {
        let storage = PartitionedIndexStorage::anonymous(8).unwrap();
        storage.poison_hash_partition_for_test(7);

        assert!(matches!(
            storage.try_read_hash_partition(7),
            Err(IndexStorageError::PartitionPoisoned { partition_id: 0 })
        ));
        assert!(matches!(
            storage.write_hash_partition(7),
            Err(IndexStorageError::PartitionPoisoned { partition_id: 0 })
        ));
        assert!(matches!(
            storage.physical_stats(),
            Err(IndexStorageError::PartitionPoisoned { partition_id: 0 })
        ));
        assert!(matches!(
            storage.partition_stats(),
            Err(IndexStorageError::PartitionPoisoned { partition_id: 0 })
        ));
        assert!(matches!(
            storage.write_warm_image(&mut Vec::new(), binding(1)),
            Err(IndexStorageError::PartitionPoisoned { partition_id: 0 })
        ));
    }

    #[test]
    fn partitioned_warm_image_aggregates_pages_into_bounded_mib_writes() {
        const PAGES_PER_BATCH: usize = WARM_IMAGE_WRITE_BATCH_BYTES / INDEX_IMAGE_PAGE_SIZE;
        const PAGE_COUNT: usize = PAGES_PER_BATCH * 3 + 7;
        const SLOT_COUNT: usize = PAGE_COUNT * INDEX_IMAGE_SLOTS_PER_PAGE;

        #[derive(Default)]
        struct CountingSink {
            calls: Vec<usize>,
            bytes: usize,
        }

        impl Write for CountingSink {
            fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
                self.calls.push(buffer.len());
                self.bytes += buffer.len();
                Ok(buffer.len())
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let source = PartitionedIndexStorage::anonymous(SLOT_COUNT).unwrap();
        assert!(
            source.partition_count() > 1,
            "test image must span canonical partitions"
        );
        let mut sink = CountingSink::default();
        let written = source.write_warm_image(&mut sink, binding(149)).unwrap();

        assert_eq!(written.bytes_written, sink.bytes as u64);
        assert_eq!(sink.bytes, PAGE_COUNT * INDEX_IMAGE_PAGE_SIZE);
        assert_eq!(
            sink.calls,
            [
                WARM_IMAGE_WRITE_BATCH_BYTES,
                WARM_IMAGE_WRITE_BATCH_BYTES,
                WARM_IMAGE_WRITE_BATCH_BYTES,
                7 * INDEX_IMAGE_PAGE_SIZE,
            ]
        );
        assert!(
            sink.calls.len() * 100 < PAGE_COUNT,
            "warm image writes must be aggregated far below one call per page"
        );
        assert!(
            sink.calls
                .iter()
                .all(|bytes| *bytes <= WARM_IMAGE_WRITE_BATCH_BYTES)
        );
    }

    #[test]
    fn corrupt_page_in_one_partition_rejects_every_partition() {
        const SLOT_COUNT: usize = INDEX_IMAGE_SLOTS_PER_PAGE * 2;
        const GENERATION: u64 = 127;

        let source = PartitionedIndexStorage::anonymous(SLOT_COUNT).unwrap();
        source.write_slot(0, sample_slot(1)).unwrap();
        source
            .write_slot(INDEX_IMAGE_SLOTS_PER_PAGE, sample_slot(2))
            .unwrap();
        let partition_stats = source.partition_stats().unwrap();
        let mut image = Vec::new();
        source
            .write_warm_image(&mut image, binding(GENERATION))
            .unwrap();
        image[INDEX_IMAGE_PAGE_SIZE + INDEX_IMAGE_PAGE_HEADER_SIZE + 7] ^= 0x80;

        let test_file = TestFile::new("index-image");
        let mut file = test_file.create_new();
        file.write_all(&image).unwrap();
        file.sync_all().unwrap();
        let recovered = PartitionedIndexStorage::map_private(
            &file,
            0,
            SLOT_COUNT,
            binding(GENERATION),
            &partition_stats,
        )
        .unwrap();

        assert_eq!(recovered.read_slot(0).unwrap(), sample_slot(1));
        assert!(matches!(
            recovered.read_slot(INDEX_IMAGE_SLOTS_PER_PAGE),
            Err(IndexStorageError::CorruptPage {
                page_index: 1,
                reason: CorruptPageReason::ChecksumMismatch { .. }
            })
        ));
        assert!(matches!(
            recovered.read_slot(0),
            Err(IndexStorageError::CorruptPage {
                page_index: 0,
                reason: CorruptPageReason::PreviouslyRejected
            })
        ));
        assert!(matches!(
            recovered.write_slot(0, sample_slot(3)),
            Err(IndexStorageError::CorruptPage {
                page_index: 0,
                reason: CorruptPageReason::PreviouslyRejected
            })
        ));
    }

    #[test]
    fn crc_valid_semantic_slot_corruption_rejects_the_complete_image() {
        const SLOT_COUNT: usize = INDEX_IMAGE_SLOTS_PER_PAGE;
        const GENERATION: u64 = 131;

        let source = PartitionedIndexStorage::anonymous(SLOT_COUNT).unwrap();
        let mut image = Vec::new();
        source
            .write_warm_image(&mut image, binding(GENERATION))
            .unwrap();
        let page: &mut [u8; INDEX_IMAGE_PAGE_SIZE] = image.as_mut_slice().try_into().unwrap();
        put_u64(page, INDEX_IMAGE_PAGE_HEADER_SIZE, 1);
        let checksum = page_checksum(page);
        put_u32(page, PAGE_CHECKSUM_OFFSET, checksum);

        let test_file = TestFile::new("index-image");
        let mut file = test_file.create_new();
        file.write_all(&image).unwrap();
        file.sync_all().unwrap();
        let recovered = PartitionedIndexStorage::map_private(
            &file,
            0,
            SLOT_COUNT,
            binding(GENERATION),
            &[IndexPhysicalStats::default()],
        )
        .unwrap();

        assert!(matches!(
            recovered.read_slot(0),
            Err(IndexStorageError::CorruptSlot {
                slot_index: 0,
                reason: IndexSlotSemanticError::NonCanonicalMarker
            })
        ));
        assert!(matches!(
            recovered.read_slot(1),
            Err(IndexStorageError::CorruptPage {
                page_index: 0,
                reason: CorruptPageReason::PreviouslyRejected
            })
        ));
    }

    #[test]
    fn slot_codec_quantizes_only_the_record_length() {
        let exact = PackedLocation::new(0x54321, 0x12340, 1056).unwrap();
        let state = IndexSlotState::Value {
            fingerprint: 0x2345,
            displacement: 2,
            entry: IndexEntry { location: exact },
        };
        let slot = IndexSlot::from_state(state);
        let mut encoded = [0_u8; INDEX_IMAGE_SLOT_SIZE];
        slot.encode(&mut encoded);
        assert_eq!(encoded, [0x21, 0x43, 0xa5, 0x91, 0x00, 0x21, 0x45, 0xa3]);

        let IndexSlotState::Value {
            fingerprint,
            displacement,
            entry,
        } = IndexSlot::decode(&encoded).runtime_state().unwrap()
        else {
            panic!("non-empty slot must decode as a value");
        };
        assert_eq!(fingerprint, 0x2345);
        assert_eq!(displacement, 2);
        assert_eq!(entry.location.region_id(), exact.region_id());
        assert_eq!(entry.location.offset(), exact.offset());
        assert_eq!(entry.location.record_len(), 1120);
        assert!(entry.location.index_equivalent(exact));
    }

    #[test]
    fn index_page_matches_committed_golden_bytes() {
        let source = PartitionedIndexStorage::anonymous(INDEX_IMAGE_SLOTS_PER_PAGE).unwrap();
        let location = PackedLocation::new(0x54321, 0x12340, 1056).unwrap();
        source
            .write_slot(
                0,
                IndexSlot::from_state(IndexSlotState::Value {
                    fingerprint: 0x2345,
                    displacement: 2,
                    entry: IndexEntry { location },
                }),
            )
            .unwrap();
        let mut encoded = Vec::new();
        source
            .write_warm_image(&mut encoded, binding(0x1122_3344_5566_7788))
            .unwrap();
        assert_golden(&encoded, include_str!("format_v1/index_page.golden"));
    }

    #[test]
    fn warm_writer_rejects_counter_drift_while_emitting_the_image() {
        let storage = PartitionedIndexStorage::anonymous(8).unwrap();
        storage.partitions[0].write().unwrap().physical_stats.value = 1;

        assert!(matches!(
            storage.write_warm_image(&mut Vec::new(), binding(1)),
            Err(IndexStorageError::InvalidPhysicalStats)
        ));
    }

    #[test]
    fn mapped_physical_stats_must_fit_the_slot_capacity() {
        let test_file = TestFile::new("index-image");
        let file = test_file.create_new();
        assert!(matches!(
            PartitionedIndexStorage::map_private(
                &file,
                0,
                4,
                binding(1),
                &[IndexPhysicalStats { value: 5 }],
            ),
            Err(IndexStorageError::InvalidPhysicalStats)
        ));
    }

    #[test]
    fn mapped_image_rejects_unaligned_offset_and_zero_binding() {
        const PREFIX: usize = INDEX_IMAGE_PAGE_SIZE;

        let source = PartitionedIndexStorage::anonymous(4).unwrap();
        let stats = source.partition_stats().unwrap();
        let test_file = TestFile::new("index-image");
        let mut file = test_file.create_new();
        file.set_len(PREFIX as u64).unwrap();
        file.seek(SeekFrom::Start(PREFIX as u64)).unwrap();
        source.write_warm_image(&mut file, binding(47)).unwrap();
        file.sync_all().unwrap();

        assert!(matches!(
            PartitionedIndexStorage::map_private(
                &file,
                (PREFIX + 1) as u64,
                4,
                binding(47),
                &stats
            ),
            Err(IndexStorageError::InvalidArgument(
                "index image file offset must be 4 KiB aligned"
            ))
        ));
        assert!(matches!(
            PartitionedIndexStorage::map_private(
                &file,
                PREFIX as u64,
                4,
                IndexImageBinding {
                    generation: 0,
                    image_tag: 1
                },
                &stats
            ),
            Err(IndexStorageError::InvalidArgument(
                "mapped index image binding must be non-zero"
            ))
        ));
    }

    #[test]
    fn mapped_warm_image_validates_lazily_and_is_copy_on_write() {
        const SLOT_COUNT: usize = INDEX_IMAGE_SLOTS_PER_PAGE + 3;
        const GENERATION: u64 = 47;
        const PREFIX: usize = INDEX_IMAGE_PAGE_SIZE;

        let source = PartitionedIndexStorage::anonymous(SLOT_COUNT).unwrap();
        source.write_slot(0, sample_slot(1)).unwrap();
        source
            .write_slot(INDEX_IMAGE_SLOTS_PER_PAGE + 2, sample_slot(2))
            .unwrap();
        let source_stats = source.partition_stats().unwrap();

        let test_file = TestFile::new("index-image");
        let mut file = test_file.create_new();
        file.set_len(PREFIX as u64).unwrap();
        file.seek(SeekFrom::Start(PREFIX as u64)).unwrap();
        source
            .write_warm_image(&mut file, binding(GENERATION))
            .unwrap();
        file.sync_all().unwrap();

        let recovered = PartitionedIndexStorage::map_private(
            &file,
            PREFIX as u64,
            SLOT_COUNT,
            binding(GENERATION),
            &source_stats,
        )
        .unwrap();
        assert_eq!(recovered.partition_stats().unwrap(), source_stats);
        assert_eq!(
            recovered.page_validation_state(0).unwrap(),
            PageValidationState::Unchecked
        );
        let expected = sample_slot(1);
        assert_eq!(recovered.read_slot(0).unwrap(), expected);
        assert_eq!(
            recovered.page_validation_state(0).unwrap(),
            PageValidationState::Valid
        );

        let private_value = sample_slot(3);
        recovered.write_slot(0, private_value).unwrap();
        assert_eq!(recovered.read_slot(0).unwrap(), private_value);
        drop(recovered);

        file.seek(SeekFrom::Start(
            (PREFIX + INDEX_IMAGE_PAGE_HEADER_SIZE) as u64,
        ))
        .unwrap();
        let mut encoded = [0_u8; INDEX_IMAGE_SLOT_SIZE];
        file.read_exact(&mut encoded).unwrap();
        assert_eq!(IndexSlot::decode(&encoded), expected);
    }

    #[test]
    fn image_binding_is_checked_on_first_page_touch() {
        let source = PartitionedIndexStorage::anonymous(4).unwrap();
        assert!(matches!(
            source.write_warm_image(
                &mut Vec::new(),
                IndexImageBinding {
                    generation: 0,
                    image_tag: 1
                }
            ),
            Err(IndexStorageError::InvalidArgument(
                "warm index image binding must be non-zero"
            ))
        ));
        let mut image = Vec::new();
        source.write_warm_image(&mut image, binding(7)).unwrap();
        let test_file = TestFile::new("index-image");
        let mut file = test_file.create_new();
        file.write_all(&image).unwrap();
        file.sync_all().unwrap();

        let recovered = PartitionedIndexStorage::map_private(
            &file,
            0,
            4,
            binding(8),
            &[IndexPhysicalStats::default()],
        )
        .unwrap();
        assert_eq!(
            recovered.page_validation_state(0).unwrap(),
            PageValidationState::Unchecked
        );
        assert!(matches!(
            recovered.read_slot(0),
            Err(IndexStorageError::CorruptPage {
                page_index: 0,
                reason: CorruptPageReason::WrongGeneration {
                    expected: 8,
                    actual: 7
                }
            })
        ));

        let recovered = PartitionedIndexStorage::map_private(
            &file,
            0,
            4,
            IndexImageBinding {
                generation: 7,
                image_tag: binding(7).image_tag ^ 1,
            },
            &[IndexPhysicalStats::default()],
        )
        .unwrap();
        assert!(matches!(
            recovered.read_slot(0),
            Err(IndexStorageError::CorruptPage {
                page_index: 0,
                reason: CorruptPageReason::WrongImageTag { .. }
            })
        ));
    }

    #[test]
    fn demand_paged_index_handles_eio_and_truncation_without_sigbus() {
        use crate::io::file::WritePoint;

        struct FailingPageIo {
            bytes: Vec<u8>,
            fail_offset: u64,
        }

        impl PositionedIo for FailingPageIo {
            fn read_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
                if offset == self.fail_offset {
                    #[cfg(unix)]
                    return Err(io::Error::from_raw_os_error(libc::EIO));
                    #[cfg(not(unix))]
                    return Err(io::Error::other("injected read EIO"));
                }
                let start = usize::try_from(offset).unwrap_or(self.bytes.len());
                if start >= self.bytes.len() {
                    return Ok(0);
                }
                let count = buffer.len().min(self.bytes.len() - start);
                buffer[..count].copy_from_slice(&self.bytes[start..start + count]);
                Ok(count)
            }

            fn write_at(
                &self,
                _point: WritePoint,
                _buffer: &[u8],
                _offset: u64,
            ) -> io::Result<usize> {
                Err(io::Error::other("read-only"))
            }
        }

        const SLOT_COUNT: usize = INDEX_IMAGE_SLOTS_PER_PAGE * 2;
        let source = PartitionedIndexStorage::anonymous(SLOT_COUNT).unwrap();
        source.write_slot(0, sample_slot(11)).unwrap();
        source
            .write_slot(INDEX_IMAGE_SLOTS_PER_PAGE, sample_slot(22))
            .unwrap();
        let stats = source.partition_stats().unwrap();
        let mut image = Vec::new();
        source.write_warm_image(&mut image, binding(31)).unwrap();

        // Case 1: Truncating the backing file to 0 bytes after warm open never
        // causes SIGBUS; touching an untouched page returns UnexpectedEof cleanly.
        let test_file = TestFile::new("zero-sigbus-truncate");
        let mut file = test_file.create_new();
        file.write_all(&image).unwrap();
        file.sync_all().unwrap();
        let recovered =
            PartitionedIndexStorage::map_private(&file, 0, SLOT_COUNT, binding(31), &stats)
                .unwrap();
        file.set_len(0).unwrap();
        file.sync_all().unwrap();
        assert!(matches!(
            recovered.read_slot(0),
            Err(IndexStorageError::Io(ref error)) if error.kind() == io::ErrorKind::UnexpectedEof
        ));
        assert!(matches!(
            recovered.read_slot(INDEX_IMAGE_SLOTS_PER_PAGE),
            Err(IndexStorageError::CorruptPage {
                reason: CorruptPageReason::PreviouslyRejected,
                ..
            })
        ));

        // Case 2: Injected disk EIO on pread returns IndexStorageError::Io cleanly.
        let io_source: Arc<dyn PositionedIo> = Arc::new(FailingPageIo {
            bytes: image,
            fail_offset: INDEX_IMAGE_PAGE_SIZE as u64,
        });
        let recovered =
            PartitionedIndexStorage::map_private_io(io_source, 0, SLOT_COUNT, binding(31), &stats)
                .unwrap();
        assert_eq!(recovered.read_slot(0).unwrap(), sample_slot(11));
        assert!(matches!(
            recovered.read_slot(INDEX_IMAGE_SLOTS_PER_PAGE),
            Err(IndexStorageError::Io(_))
        ));
        assert!(matches!(
            recovered.read_slot(0),
            Err(IndexStorageError::CorruptPage {
                reason: CorruptPageReason::PreviouslyRejected,
                ..
            })
        ));
    }

    #[test]
    fn concurrent_readers_and_writers_wait_cleanly_without_page_busy_storm() {
        use std::sync::Barrier;

        use crate::io::file::WritePoint;

        struct DelayedPageIo {
            bytes: Vec<u8>,
            delay: Duration,
        }

        impl PositionedIo for DelayedPageIo {
            fn read_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
                thread::sleep(self.delay);
                let start = usize::try_from(offset).unwrap_or(self.bytes.len());
                if start >= self.bytes.len() {
                    return Ok(0);
                }
                let count = buffer.len().min(self.bytes.len() - start);
                buffer[..count].copy_from_slice(&self.bytes[start..start + count]);
                Ok(count)
            }

            fn write_at(
                &self,
                _point: WritePoint,
                _buffer: &[u8],
                _offset: u64,
            ) -> io::Result<usize> {
                Err(io::Error::other("read-only"))
            }
        }

        const SLOT_COUNT: usize = INDEX_IMAGE_SLOTS_PER_PAGE * 4;
        let source = PartitionedIndexStorage::anonymous(SLOT_COUNT).unwrap();
        for page in 0..4 {
            source
                .write_slot(
                    page * INDEX_IMAGE_SLOTS_PER_PAGE,
                    sample_slot(page as u64 + 1),
                )
                .unwrap();
        }
        let stats = source.partition_stats().unwrap();
        let mut image = Vec::new();
        source.write_warm_image(&mut image, binding(41)).unwrap();

        let delayed: Arc<dyn PositionedIo> = Arc::new(DelayedPageIo {
            bytes: image,
            delay: Duration::from_millis(15),
        });
        let recovered = Arc::new(
            PartitionedIndexStorage::map_private_io(delayed, 0, SLOT_COUNT, binding(41), &stats)
                .unwrap(),
        );

        let thread_count = 12;
        let barrier = Arc::new(Barrier::new(thread_count));
        let mut handles = Vec::new();
        for tid in 0..thread_count {
            let storage = Arc::clone(&recovered);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                for page in 0..4 {
                    let base = page * INDEX_IMAGE_SLOTS_PER_PAGE;
                    if tid % 4 == 0 {
                        // Writer touches an untouched page while readers race on it.
                        let write_slot = base + 1 + tid;
                        storage
                            .write_slot(write_slot, sample_slot(100 + tid as u64))
                            .expect("concurrent writer must wait cleanly without PageBusy");
                    } else {
                        let observed = storage
                            .read_slot(base)
                            .expect("concurrent reader must wait cleanly without PageBusy");
                        assert_eq!(observed, sample_slot(page as u64 + 1));
                    }
                }
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        assert!(!recovered.source_fd_open());
    }

    #[test]
    fn background_index_warmer_validates_pages_and_closes_source_fd() {
        const SLOT_COUNT: usize = INDEX_IMAGE_SLOTS_PER_PAGE * 6;
        let source = PartitionedIndexStorage::anonymous(SLOT_COUNT).unwrap();
        for page in 0..6 {
            source
                .write_slot(
                    page * INDEX_IMAGE_SLOTS_PER_PAGE + 3,
                    sample_slot(page as u64 + 10),
                )
                .unwrap();
        }
        let stats = source.partition_stats().unwrap();
        let test_file = TestFile::new("index-warmer");
        let mut file = test_file.create_new();
        source.write_warm_image(&mut file, binding(53)).unwrap();
        file.sync_all().unwrap();

        let recovered =
            PartitionedIndexStorage::map_private(&file, 0, SLOT_COUNT, binding(53), &stats)
                .unwrap();
        assert!(recovered.source_fd_open());
        for page in 0..6 {
            assert_eq!(
                recovered.page_validation_state(page).unwrap(),
                PageValidationState::Unchecked
            );
        }

        recovered.start_background_warmer(256 << 20).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while recovered.source_fd_open() {
            assert!(
                Instant::now() < deadline,
                "background warmer did not finish validating all pages and closing fd"
            );
            thread::sleep(Duration::from_millis(5));
        }

        for page in 0..6 {
            assert_eq!(
                recovered.page_validation_state(page).unwrap(),
                PageValidationState::Valid
            );
            assert_eq!(
                recovered
                    .read_slot(page * INDEX_IMAGE_SLOTS_PER_PAGE + 3)
                    .unwrap(),
                sample_slot(page as u64 + 10)
            );
        }
        recovered.release_backing();
    }

    #[test]
    fn copy_full_partition_raw_is_atomic_across_multi_chunk_partition() {
        use std::sync::atomic::AtomicBool;

        const PAGES: usize = 300;
        const SLOT_COUNT: usize = PAGES * INDEX_IMAGE_SLOTS_PER_PAGE;
        let range = IndexPartitionRange {
            partition_id: 0,
            first_page: 0,
            page_count: PAGES,
            first_slot: 0,
            slot_count: SLOT_COUNT,
        };
        let core = IndexStorageCore::anonymous(SLOT_COUNT).unwrap();
        let storage = Arc::new(
            PartitionedIndexStorage::from_core(vec![range].into_boxed_slice(), core, None).unwrap(),
        );
        let slot_a = 0;
        let slot_b = (PAGES - 1) * INDEX_IMAGE_SLOTS_PER_PAGE;
        let entry = sample_slot(777);
        let entry_state = entry.runtime_state().unwrap();
        storage.write_slot(slot_a, entry).unwrap();

        let done = Arc::new(AtomicBool::new(false));
        let writer_storage = Arc::clone(&storage);
        let writer_done = Arc::clone(&done);
        let writer = thread::spawn(move || {
            let mut at_a = true;
            while !writer_done.load(Ordering::Acquire) {
                let mut guard = writer_storage.write_hash_partition(0).unwrap();
                if at_a {
                    guard
                        .replace_observed(slot_a, entry_state, IndexSlotState::Empty)
                        .unwrap();
                    guard
                        .replace_observed(slot_b, IndexSlotState::Empty, entry_state)
                        .unwrap();
                } else {
                    guard
                        .replace_observed(slot_b, entry_state, IndexSlotState::Empty)
                        .unwrap();
                    guard
                        .replace_observed(slot_a, IndexSlotState::Empty, entry_state)
                        .unwrap();
                }
                at_a = !at_a;
            }
        });

        let mut raw_buf = vec![0_u8; PAGES * INDEX_IMAGE_PAGE_SIZE];
        for _ in 0..200 {
            storage.copy_full_partition_raw(0, &mut raw_buf).unwrap();
            let mut found = 0_usize;
            for page in 0..PAGES {
                let page_slice =
                    &raw_buf[page * INDEX_IMAGE_PAGE_SIZE..(page + 1) * INDEX_IMAGE_PAGE_SIZE];
                for slot_in_page in 0..INDEX_IMAGE_SLOTS_PER_PAGE {
                    let offset =
                        INDEX_IMAGE_PAGE_HEADER_SIZE + slot_in_page * INDEX_IMAGE_SLOT_SIZE;
                    let slot = IndexSlot::decode(
                        page_slice[offset..offset + INDEX_IMAGE_SLOT_SIZE]
                            .try_into()
                            .unwrap(),
                    );
                    if slot != IndexSlot::EMPTY {
                        assert_eq!(slot, entry);
                        found += 1;
                    }
                }
            }
            assert_eq!(
                found, 1,
                "atomic partition snapshot must never duplicate or drop a relocated cuckoo slot"
            );
        }

        done.store(true, Ordering::Release);
        writer.join().unwrap();
    }

    #[test]
    fn panic_during_page_validation_marks_page_rejected_and_wakes_waiters_immediately() {
        use std::panic;
        use std::sync::mpsc;

        use crate::io::file::WritePoint;

        struct PanickingPageIo {
            entered: Mutex<Option<mpsc::Sender<()>>>,
        }

        impl PositionedIo for PanickingPageIo {
            fn read_at(&self, _buffer: &mut [u8], _offset: u64) -> io::Result<usize> {
                if let Some(tx) = self.entered.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                // Give the concurrent waiter thread time to park on the striped condvar.
                thread::sleep(Duration::from_millis(25));
                panic!("simulated panic during page validation");
            }

            fn write_at(
                &self,
                _point: WritePoint,
                _buffer: &[u8],
                _offset: u64,
            ) -> io::Result<usize> {
                Err(io::Error::other("read-only"))
            }
        }

        const SLOT_COUNT: usize = INDEX_IMAGE_SLOTS_PER_PAGE;
        let source = PartitionedIndexStorage::anonymous(SLOT_COUNT).unwrap();
        source.write_slot(0, sample_slot(1)).unwrap();
        let stats = source.partition_stats().unwrap();

        let (entered_tx, entered_rx) = mpsc::channel();
        let panicking: Arc<dyn PositionedIo> = Arc::new(PanickingPageIo {
            entered: Mutex::new(Some(entered_tx)),
        });
        let recovered = Arc::new(
            PartitionedIndexStorage::map_private_io(panicking, 0, SLOT_COUNT, binding(81), &stats)
                .unwrap(),
        );

        let panicker_storage = Arc::clone(&recovered);
        let panicker = thread::spawn(move || {
            let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                let _ = panicker_storage.read_slot(0);
            }));
            assert!(outcome.is_err());
        });

        entered_rx.recv().unwrap();
        let started = Instant::now();
        let waiter_result = recovered.read_slot(1);
        let elapsed = started.elapsed();
        panicker.join().unwrap();

        assert!(
            elapsed < Duration::from_secs(1),
            "waiter must wake immediately when PageValidatingGuard drops on panic, took {elapsed:?}"
        );
        assert!(matches!(
            waiter_result,
            Err(IndexStorageError::CorruptPage {
                reason: CorruptPageReason::PreviouslyRejected,
                ..
            })
        ));
        assert!(recovered.is_image_rejected());
        assert_eq!(
            recovered.page_validation_state(0).unwrap(),
            PageValidationState::Rejected
        );
    }
}
