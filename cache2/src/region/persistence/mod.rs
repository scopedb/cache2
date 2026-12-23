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

//! File ownership, restart recovery, and durable Region image publication.

use std::fmt;
use std::fs::File;
use std::io;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use crate::config::runtime::IoMode;
use crate::io::file::DataFileHandles;
use crate::io::file::PositionedIo;
use crate::io::file::StorageFile;
use crate::io::file::SyncMode;
use crate::io::file::SyncPoint;
use crate::io::file::WritePoint;
use crate::io::file::read_at_bounded;
use crate::io::file::read_exact_at;
use crate::io::file::write_all_at;
use crate::io::fs::FileSystem;
use crate::io::fs::OsFileSystem;
use crate::io::fs::parent_directory;
use crate::region::FrozenRegionStore;
use crate::region::RegionHealthLatch;
use crate::region::RegionStore;
use crate::region::empty_partition_metadata;
use crate::region::guarded_index_result;
use crate::region::index::packed::MAX_INDEX_PARTITIONS;
use crate::region::index::storage::ANONYMOUS_INDEX_BACKING_NAME;
use crate::region::index::storage::IndexImageBinding;
use crate::region::index::storage::PartitionedIndexStorage;
use crate::region::index::storage::WARM_INDEX_BACKING_NAME;
use crate::region::index::storage::WARM_INDEX_RECOVERY_FAILURE_REASON;
use crate::region::index::storage::canonical_index_partition_ranges;
use crate::region::index_storage_io_error;
use crate::region::metadata_partition_stats;
use crate::region::metadata_partition_stats_match;
use crate::region::persistence::checkpoint::DynFileSystem;
use crate::region::persistence::checkpoint::FileSystemAdapter;
use crate::region::persistence::checkpoint::JournalCoordinatorConfig;
use crate::region::persistence::checkpoint::write_compacted_journal;
use crate::region::recovery::DataSuperblock;
use crate::region::recovery::DataSuperblockProbe;
use crate::region::recovery::IMAGE_SLOT_COUNT;
use crate::region::recovery::ImageBinding;
use crate::region::recovery::PersistentId;
use crate::region::recovery::RECOVERY_IMAGE_INDEX_OFFSET;
use crate::region::recovery::RECOVERY_PAGE_SIZE;
use crate::region::recovery::RecoveryImageHeader;
use crate::region::recovery::RecoveryImageHeaderProbe;
use crate::region::recovery::STATE_FILE_SIZE;
use crate::region::recovery::STATE_SLOT_COUNT;
use crate::region::recovery::SelectedState;
use crate::region::recovery::SessionState;
use crate::region::recovery::StateBinding;
use crate::region::recovery::StatePageWrite;
use crate::region::recovery::StateRecord;
use crate::region::recovery::StateSelectionError;
use crate::region::recovery::clean_image_matches;
use crate::region::recovery::journal::JournalReplay;
use crate::region::recovery::journal::SEQNO_LEASE_STRIDE;
use crate::region::recovery::journal::replay_journal_bytes;
use crate::region::recovery::latest_state;
use crate::region::recovery::metadata::RegionMetadata;
use crate::region::recovery::metadata::RegionMetadataError;
use crate::region::recovery::metadata::RegionMetadataRecord;
use crate::region::recovery::metadata::RegionMetadataRoot;
use crate::region::recovery::metadata::RegionState;
use crate::region::recovery::metadata::region_metadata_encoded_len;
use crate::region::recovery::prepare_next_state;
use crate::region::recovery::prepare_running_barrier;
use crate::region::recovery::recovery_image_index_len;
use crate::region::recovery::running_image_matches;
use crate::region::region_metadata_io_error;
use crate::snapshot::StartupMode;

mod checkpoint;
pub use self::checkpoint::CheckpointStop;
pub use self::checkpoint::JournalCoordinator;

#[cfg(test)]
mod tests;

/// Shared shard count for compact concrete-file fixtures.
#[cfg(test)]
const REGION_SHARDS: u32 = 4;

/// Paths to the data file and its state, A/B recovery image, and journal sidecars.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RegionPaths {
    pub data: PathBuf,
    pub state: PathBuf,
    pub image: PathBuf,
    pub journal: PathBuf,
}

impl RegionPaths {
    pub fn new(
        data: impl Into<PathBuf>,
        state: impl Into<PathBuf>,
        image: impl Into<PathBuf>,
    ) -> Self {
        let data = data.into();
        let journal = append_suffix(&data, ".journal");
        Self {
            data,
            state: state.into(),
            image: image.into(),
            journal,
        }
    }

    pub fn image_slot_path(&self, slot: u8) -> PathBuf {
        debug_assert!(usize::from(slot) < IMAGE_SLOT_COUNT);
        append_suffix(&self.image, if slot == 0 { ".0" } else { ".1" })
    }

    pub fn image_temp_path(&self, slot: u8) -> PathBuf {
        append_suffix(&self.image_slot_path(slot), ".next")
    }

    pub fn journal_slot_path(&self, slot: u8) -> PathBuf {
        debug_assert!(usize::from(slot) < IMAGE_SLOT_COUNT);
        append_suffix(&self.journal, if slot == 0 { ".0" } else { ".1" })
    }

    pub fn journal_temp_path(&self, slot: u8) -> PathBuf {
        append_suffix(&self.journal_slot_path(slot), ".next")
    }
}

struct RecoveryImage {
    file: File,
    header: RecoveryImageHeader,
    metadata: RegionMetadata,
}

struct CrashRecoveryImage {
    image: RecoveryImage,
    journal: JournalReplay,
}

enum InspectOutcome {
    FreshCold,
    ExistingCold,
    WarmClean(Box<RecoveryImage>),
    WarmCrash(Box<CrashRecoveryImage>),
}

struct PendingJournalBootstrap {
    image: ImageBinding,
    durable_seqno_high_water: u64,
    tainted_carryover: Vec<u32>,
    activated_regions: Vec<u32>,
}

struct LockedFiles<F> {
    data: Arc<F>,
    state: Arc<F>,
}

pub struct PreparedClean {
    state: StatePageWrite,
    target_slot: u8,
    old_slot: Option<u8>,
    health: RegionHealthLatch,
}

/// Owns cache files and publishes the persistent state used by restart recovery.
pub struct RegionPersistence<F = OsFileSystem>
where
    F: FileSystem,
{
    paths: RegionPaths,
    /// Used when the data file is missing or empty. Existing files retain their
    /// on-disk identities and hash seeds while matching this geometry and
    /// storage-layout fingerprint.
    format_data: DataSuperblock,
    file_system: Arc<FileSystemAdapter<F>>,
    files: Option<LockedFiles<F::File>>,
    data: Option<DataSuperblock>,
    current_state: Option<SelectedState>,
    active_image: Option<ImageBinding>,
    pending_journal: Option<PendingJournalBootstrap>,
    coordinator: Option<Arc<JournalCoordinator>>,
    prepared_clean: Option<(u8, StateRecord)>,
    retain_lock: bool,
}

impl<F: FileSystem> RegionPersistence<F> {
    pub fn new(paths: RegionPaths, format_data: DataSuperblock, file_system: F) -> Self {
        Self {
            paths,
            format_data,
            file_system: Arc::new(FileSystemAdapter(file_system)),
            files: None,
            data: None,
            current_state: None,
            active_image: None,
            pending_journal: None,
            coordinator: None,
            prepared_clean: None,
            retain_lock: false,
        }
    }

    fn fs(&self) -> &F {
        &self.file_system.0
    }

    fn files(&self) -> io::Result<&LockedFiles<F::File>> {
        self.files
            .as_ref()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "cache files are not open"))
    }

    pub fn data_superblock(&self) -> io::Result<DataSuperblock> {
        self.data.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "data superblock was not inspected",
            )
        })
    }

    fn sync_from_coordinator(&mut self) {
        if let Some(coordinator) = &self.coordinator {
            self.current_state = coordinator.current_state();
            self.active_image = coordinator.active_image();
        }
    }

    fn log_cold_recovery(&self, reason: &'static str) {
        log::info!(
            target: "cache2::recovery",
            event = "cache_recovery_cold",
            path:% = self.paths.data.display(),
            image_path:% = self.paths.image.display(),
            reason;
            "cache recovery selected cold start"
        );
    }

    fn log_cold_recovery_error(
        &self,
        reason: &'static str,
        index_slots: usize,
        index_mapping_bytes: u64,
        error: &impl fmt::Display,
    ) {
        log::warn!(
            target: "cache2::recovery",
            event = "cache_recovery_cold",
            path:% = self.paths.data.display(),
            image_path:% = self.paths.image.display(),
            reason,
            index_backing = WARM_INDEX_BACKING_NAME,
            index_slots,
            index_mapping_bytes,
            error:% = error;
            "warm index recovery failed; cache recovery selected cold start"
        );
    }

    fn log_append_shards_rebind_planned(&self, previous: u32, current: u32) {
        log::info!(
            target: "cache2::recovery",
            event = "cache_append_shards_rebind_planned",
            path:% = self.paths.data.display(),
            previous_append_shards = previous,
            append_shards = current,
            reused_active_regions = previous.min(current),
            activated_free_regions = current.saturating_sub(previous),
            sealed_active_regions = previous.saturating_sub(current);
            "warm recovery planned append shard rebind"
        );
    }

    fn cold_recovery(&self, reason: &'static str, reset_files: bool) -> io::Result<InspectOutcome> {
        self.log_cold_recovery(reason);
        Ok(if reset_files {
            InspectOutcome::ExistingCold
        } else {
            InspectOutcome::FreshCold
        })
    }

    /// Acquire exclusive ownership of the data and state files before inspection.
    pub fn acquire_exclusive(&mut self, io_mode: IoMode) -> io::Result<()> {
        if self.files.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "cache files are already locked",
            ));
        }
        let all_paths = [
            &self.paths.data,
            &self.paths.state,
            &self.paths.image,
            &self.paths.journal,
            &self.paths.image_slot_path(0),
            &self.paths.image_slot_path(1),
            &self.paths.image_temp_path(0),
            &self.paths.image_temp_path(1),
            &self.paths.journal_slot_path(0),
            &self.paths.journal_slot_path(1),
            &self.paths.journal_temp_path(0),
            &self.paths.journal_temp_path(1),
            &append_suffix(&self.paths.journal, ".next"),
            &recovery_temporary_path(&self.paths.image),
        ];
        for (index, left) in all_paths.iter().enumerate() {
            for right in &all_paths[index + 1..] {
                if left == right {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "cache data/state/image/journal paths must be distinct",
                    ));
                }
            }
        }
        let parent = parent_directory(&self.paths.data);
        if all_paths
            .iter()
            .any(|path| parent_directory(path) != parent)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cache data/state/image/journal files must share one directory",
            ));
        }

        let data = self.fs().open(&self.paths.data, true, io_mode)?;
        data.try_lock_exclusive()?;
        let state = match self.fs().open(&self.paths.state, true, IoMode::Buffered) {
            Ok(state) => state,
            Err(error) => {
                let _ = data.unlock();
                return Err(error);
            }
        };
        let aliases_data = match data.is_same_file(&state) {
            Ok(aliases_data) => aliases_data,
            Err(error) => {
                let _ = data.unlock();
                return Err(error);
            }
        };
        if aliases_data {
            let _ = data.unlock();
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cache data and state paths resolve to the same file",
            ));
        }
        if let Err(error) = state.try_lock_exclusive() {
            let _ = data.unlock();
            return Err(error);
        }
        self.files = Some(LockedFiles {
            data: Arc::new(data),
            state: Arc::new(state),
        });
        Ok(())
    }

    pub fn open_regions(
        &mut self,
        index_slots: usize,
        append_shards: u32,
    ) -> io::Result<(RegionStore, StartupMode)> {
        match self.inspect_recovery(index_slots)? {
            InspectOutcome::FreshCold => Ok((
                self.cold_regions(index_slots, append_shards, false)?,
                StartupMode::Cold,
            )),
            InspectOutcome::ExistingCold => Ok((
                self.cold_regions(index_slots, append_shards, true)?,
                StartupMode::Cold,
            )),
            InspectOutcome::WarmClean(image) => {
                match self.recover_clean_regions(*image, index_slots, append_shards)? {
                    Some(regions) => Ok((regions, StartupMode::Warm)),
                    None => Ok((
                        self.cold_regions(index_slots, append_shards, true)?,
                        StartupMode::Cold,
                    )),
                }
            }
            InspectOutcome::WarmCrash(crash) => {
                match self.recover_crash_regions(*crash, index_slots, append_shards)? {
                    Some(regions) => Ok((regions, StartupMode::Warm)),
                    None => Ok((
                        self.cold_regions(index_slots, append_shards, true)?,
                        StartupMode::Cold,
                    )),
                }
            }
        }
    }

    fn cleanup_temporary_files(&self) -> io::Result<()> {
        self.fs().remove_file(&self.paths.image_temp_path(0))?;
        self.fs().remove_file(&self.paths.image_temp_path(1))?;
        self.fs().remove_file(&self.paths.journal_temp_path(0))?;
        self.fs().remove_file(&self.paths.journal_temp_path(1))?;
        self.fs()
            .remove_file(&append_suffix(&self.paths.journal, ".next"))?;
        self.fs()
            .remove_file(&recovery_temporary_path(&self.paths.image))?;
        Ok(())
    }

    fn cleanup_all_recovery_files(&self) -> io::Result<()> {
        self.cleanup_temporary_files()?;
        self.fs().remove_file(&self.paths.image_slot_path(0))?;
        self.fs().remove_file(&self.paths.image_slot_path(1))?;
        self.fs().remove_file(&self.paths.journal_slot_path(0))?;
        self.fs().remove_file(&self.paths.journal_slot_path(1))?;
        self.fs().remove_file(&self.paths.image)?;
        self.fs().remove_file(&self.paths.journal)?;
        Ok(())
    }

    /// Return an eligible clean or crash-checkpoint image or select a cold
    /// start without scanning the full index or Region data extents.
    fn inspect_recovery(&mut self, index_slots: usize) -> io::Result<InspectOutcome> {
        self.prepared_clean = None;
        self.pending_journal = None;
        self.active_image = None;
        self.cleanup_temporary_files()?;

        let format_data = self.format_data;
        let (data, fresh, pages) = {
            let files = self.files()?;
            let (data, fresh) =
                inspect_or_format_data(files.data.as_ref(), files.state.as_ref(), format_data)?;
            let pages = read_state_pages(files.state.as_ref())?;
            (data, fresh, pages)
        };
        self.data = Some(data);

        let (recovery_state, state_rejection) = match latest_state([&pages[0], &pages[1]]) {
            Ok(Some(selected)) => (Some(selected), None),
            Ok(None) => (None, Some("no_valid_state")),
            Err(StateSelectionError::ConflictingGeneration(_)) => {
                (None, Some("state_generation_conflict"))
            }
            Err(StateSelectionError::UnsupportedVersion { .. }) => {
                (None, Some("state_version_unsupported"))
            }
        };
        // A conflicting same-generation pair is disposable cache state. Keep
        // the greatest decodable record only so RUNNING advances beyond it.
        self.current_state = select_state_for_fence(&pages);
        if fresh {
            return self.cold_recovery("fresh_data_file", false);
        }
        let Some(selected) = recovery_state else {
            return self.cold_recovery(state_rejection.unwrap_or("no_valid_state"), true);
        };
        if !selected.record.binding.matches_data(data) {
            return self.cold_recovery("state_data_mismatch", true);
        }

        match selected.record.state {
            SessionState::Empty => self.cold_recovery("empty_session", true),
            SessionState::Clean => {
                let Some(image_binding) = selected.record.binding.image else {
                    return self.cold_recovery("image_missing", true);
                };
                match self.load_and_validate_image(
                    selected.record,
                    data,
                    image_binding,
                    index_slots,
                    true,
                )? {
                    Ok(image) => Ok(InspectOutcome::WarmClean(Box::new(image))),
                    Err(reason) => self.cold_recovery(reason, true),
                }
            }
            SessionState::Running => {
                let Some(image_binding) = selected.record.binding.image else {
                    return self.cold_recovery("unclean_shutdown_no_checkpoint", true);
                };
                let image = match self.load_and_validate_image(
                    selected.record,
                    data,
                    image_binding,
                    index_slots,
                    false,
                )? {
                    Ok(image) => image,
                    Err(reason) => return self.cold_recovery(reason, true),
                };
                let journal_bytes = match self.read_journal_file(image_binding.slot)? {
                    Some(bytes) => bytes,
                    None => return self.cold_recovery("journal_missing", true),
                };
                let replay = match replay_journal_bytes(
                    &journal_bytes,
                    image.header.image_generation,
                    data.geometry.region_count,
                ) {
                    Ok(replay) => replay,
                    Err(_) => return self.cold_recovery("journal_invalid", true),
                };
                Ok(InspectOutcome::WarmCrash(Box::new(CrashRecoveryImage {
                    image,
                    journal: replay,
                })))
            }
        }
    }

    fn read_journal_file(&self, slot: u8) -> io::Result<Option<Vec<u8>>> {
        let journal =
            match self
                .fs()
                .open(&self.paths.journal_slot_path(slot), false, IoMode::Buffered)
            {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
                Err(error) => return Err(error),
            };
        {
            let files = self.files()?;
            if journal.is_same_file(files.data.as_ref())?
                || journal.is_same_file(files.state.as_ref())?
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "cache journal aliases the data or state file",
                ));
            }
        }
        let len = journal.len()?;
        let len_usize = usize::try_from(len).map_err(|_| {
            io::Error::new(
                io::ErrorKind::OutOfMemory,
                "journal file exceeds address space",
            )
        })?;
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(len_usize).map_err(|_| {
            io::Error::new(io::ErrorKind::OutOfMemory, "cannot allocate journal buffer")
        })?;
        bytes.resize(len_usize, 0);
        if len_usize != 0 {
            read_exact_at(&journal, &mut bytes, 0)?;
        }
        Ok(Some(bytes))
    }

    fn load_and_validate_image(
        &self,
        state_record: StateRecord,
        data: DataSuperblock,
        image_binding: ImageBinding,
        index_slots: usize,
        require_clean: bool,
    ) -> io::Result<Result<RecoveryImage, &'static str>> {
        let image_path = self.paths.image_slot_path(image_binding.slot);
        let image = match self.fs().open(&image_path, false, IoMode::Buffered) {
            Ok(image) => image,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(Err("image_missing"));
            }
            Err(error) => return Err(error),
        };
        {
            let files = self.files()?;
            if image.is_same_file(files.data.as_ref())?
                || image.is_same_file(files.state.as_ref())?
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "cache image aliases the data or state file",
                ));
            }
        }

        let actual_file_len = image.len()?;
        if actual_file_len < RECOVERY_PAGE_SIZE as u64 {
            return Ok(Err("image_truncated"));
        }
        let mut header_page = [0_u8; RECOVERY_PAGE_SIZE];
        if let Err(error) = read_exact_at(&image, &mut header_page, 0) {
            if error.kind() == io::ErrorKind::UnexpectedEof {
                return Ok(Err("image_truncated"));
            }
            return Err(error);
        }
        let header = match RecoveryImageHeader::probe(&header_page) {
            RecoveryImageHeaderProbe::Valid(header) => header,
            RecoveryImageHeaderProbe::Unsupported(_) => {
                return Ok(Err("image_version_unsupported"));
            }
            RecoveryImageHeaderProbe::Empty
            | RecoveryImageHeaderProbe::Corrupt
            | RecoveryImageHeaderProbe::Unrecognized
            | RecoveryImageHeaderProbe::Truncated => {
                return Ok(Err("image_header_invalid"));
            }
        };
        let expected_slots = u64::try_from(index_slots).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "index capacity does not fit u64",
            )
        })?;
        let matches = if require_clean {
            clean_image_matches(state_record, data, header, actual_file_len, expected_slots)
        } else {
            running_image_matches(state_record, data, header, actual_file_len, expected_slots)
        };
        if !matches {
            return Ok(Err("image_identity_or_layout_mismatch"));
        }
        let max_metadata_len =
            region_metadata_encoded_len(data.geometry.region_count, MAX_INDEX_PARTITIONS as u32)
                .ok_or_else(|| io::Error::other("Region metadata length overflow"))?;
        if header.region_table_len > max_metadata_len {
            return Ok(Err("metadata_too_large"));
        }

        let metadata_len = usize::try_from(header.region_table_len).map_err(|_| {
            io::Error::new(
                io::ErrorKind::OutOfMemory,
                "Region metadata exceeds this address space",
            )
        })?;
        let mut metadata_bytes = Vec::new();
        metadata_bytes
            .try_reserve_exact(metadata_len)
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "cannot allocate Region metadata",
                )
            })?;
        metadata_bytes.resize(metadata_len, 0);
        if let Err(error) = read_exact_at(&image, &mut metadata_bytes, header.region_table_offset) {
            if error.kind() == io::ErrorKind::UnexpectedEof {
                return Ok(Err("metadata_truncated"));
            }
            return Err(error);
        }
        let metadata = match RegionMetadata::decode_owned(metadata_bytes) {
            Ok(metadata) => metadata,
            Err(RegionMetadataError::UnsupportedVersion(_)) => {
                return Ok(Err("metadata_version_unsupported"));
            }
            Err(RegionMetadataError::Allocation) => {
                return Err(io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "cannot decode Region metadata",
                ));
            }
            Err(_) => return Ok(Err("metadata_invalid")),
        };
        if !metadata.matches_image(data, header) {
            return Ok(Err("metadata_identity_mismatch"));
        }
        if require_clean && metadata.root.reclaiming_region_count != 0 {
            return Ok(Err("metadata_invalid"));
        }
        let file = image.try_clone_mapping_file()?;
        Ok(Ok(RecoveryImage {
            file,
            header,
            metadata,
        }))
    }

    /// Discard stale recovery artifacts and construct an empty Region store.
    ///
    /// When the existing `.data` file already matches `data_file_len`, cold
    /// reset rotates `generation`, `data_identity`, and `hash_seed` in place
    /// without truncating or re-preallocating the multi-terabyte extent.
    fn cold_regions(
        &mut self,
        index_slots: usize,
        append_shards: u32,
        reset_files: bool,
    ) -> io::Result<RegionStore> {
        self.pending_journal = None;
        self.active_image = None;
        self.cleanup_all_recovery_files()?;
        let mut data = self.data_superblock()?;
        if reset_files {
            data = rotate_cold_superblock(data);
            let files = self.files()?;
            format_empty_data(files.data.as_ref(), files.state.as_ref(), data, true)?;
            self.data = Some(data);
            self.current_state = None;
        }
        let metadata = empty_region_metadata(data, index_slots, append_shards)?;
        let index = match PartitionedIndexStorage::anonymous(index_slots) {
            Ok(index) => index,
            Err(error) => {
                let index_mapping_bytes = u64::try_from(index_slots)
                    .ok()
                    .and_then(recovery_image_index_len)
                    .unwrap_or(0);
                log::error!(
                    target: "cache2::recovery",
                    event = "cache_index_backing_failed",
                    path:% = self.paths.data.display(),
                    index_backing = ANONYMOUS_INDEX_BACKING_NAME,
                    index_slots,
                    index_mapping_bytes,
                    error:% = error;
                    "anonymous index backing could not be created"
                );
                return Err(index_storage_io_error(error));
            }
        };
        RegionStore::from_recovery(index, metadata)
    }

    /// `Ok(None)` rejects the complete clean image and selects a cold start.
    fn recover_clean_regions(
        &mut self,
        mut image: RecoveryImage,
        index_slots: usize,
        append_shards: u32,
    ) -> io::Result<Option<RegionStore>> {
        let previous_append_shards = image.metadata.root.shard_count;
        if previous_append_shards != append_shards {
            let added_shards = append_shards.saturating_sub(previous_append_shards);
            if added_shards > image.metadata.root.free_region_count {
                self.log_cold_recovery("append_shards_rebind_insufficient_free_regions");
                return Ok(None);
            }
            if image.metadata.rebind_append_shards(append_shards).is_err() {
                self.log_cold_recovery("append_shards_rebind_invalid");
                return Ok(None);
            }
            self.log_append_shards_rebind_planned(previous_append_shards, append_shards);
        }
        let activated_regions: Vec<u32> = image
            .metadata
            .regions
            .iter()
            .enumerate()
            .filter_map(|(id, record)| (record.state == RegionState::Active).then_some(id as u32))
            .collect();
        let lease_hw = image
            .metadata
            .root
            .max_seqno
            .saturating_add(SEQNO_LEASE_STRIDE)
            .min(u64::MAX - 1);
        let image_binding = image.header.image_binding();
        let Some(regions) = self.build_recovered_store(image, index_slots)? else {
            return Ok(None);
        };
        self.pending_journal = Some(PendingJournalBootstrap {
            image: image_binding,
            durable_seqno_high_water: lease_hw,
            tainted_carryover: Vec::new(),
            activated_regions,
        });
        Ok(Some(regions))
    }

    /// `Ok(None)` rejects the crash checkpoint and selects a cold start.
    fn recover_crash_regions(
        &mut self,
        mut crash: CrashRecoveryImage,
        index_slots: usize,
        append_shards: u32,
    ) -> io::Result<Option<RegionStore>> {
        let (activated_regions, full_taint_set) = match crash.image.metadata.apply_crash_taint(
            &crash.journal.tainted_regions,
            crash.journal.max_seqno_high_water,
            append_shards,
        ) {
            Ok(result) => result,
            Err(_) => {
                self.log_cold_recovery("crash_taint_apply_failed");
                return Ok(None);
            }
        };
        let lease_hw = crash
            .image
            .metadata
            .root
            .max_seqno
            .saturating_add(SEQNO_LEASE_STRIDE)
            .min(u64::MAX - 1);
        let image_binding = crash.image.header.image_binding();
        let Some(regions) = self.build_recovered_store(crash.image, index_slots)? else {
            return Ok(None);
        };
        self.pending_journal = Some(PendingJournalBootstrap {
            image: image_binding,
            durable_seqno_high_water: lease_hw,
            tainted_carryover: full_taint_set,
            activated_regions,
        });
        Ok(Some(regions))
    }

    fn build_recovered_store(
        &self,
        image: RecoveryImage,
        index_slots: usize,
    ) -> io::Result<Option<RegionStore>> {
        let partition_stats = metadata_partition_stats(&image.metadata)?;
        let binding = index_image_binding(image.header);
        let index_mapping_bytes = image.header.index_len;
        let index = match PartitionedIndexStorage::map_private(
            &image.file,
            image.header.index_offset,
            index_slots,
            binding,
            &partition_stats,
        ) {
            Ok(index) => index,
            Err(error) => {
                self.log_cold_recovery_error(
                    WARM_INDEX_RECOVERY_FAILURE_REASON,
                    index_slots,
                    index_mapping_bytes,
                    &error,
                );
                return Ok(None);
            }
        };
        let regions = RegionStore::from_recovery(index, image.metadata)?;
        Ok(Some(regions))
    }

    /// Replace both state slots with durable `RUNNING` generations so a torn
    /// page cannot revive a previous `CLEAN` generation after Region reuse.
    ///
    /// For warm or crash-recovered opens, this first atomically writes and
    /// syncs the compacted `.journal` carrying `TaintedCarryover`, active
    /// Regions, and the monotonic seqno lease before publishing `RUNNING` with
    /// the bound checkpoint image.
    pub fn publish_running_and_start_journal(
        &mut self,
        regions: &RegionStore,
    ) -> io::Result<Arc<JournalCoordinator>> {
        self.prepared_clean = None;
        let data = self.data_superblock()?;
        let pending = self.pending_journal.take();

        let (active_image, journal_file, durable_hw, initial_journal_tainted) = match pending {
            Some(plan) => {
                let opened = write_compacted_journal(
                    self.file_system.as_ref(),
                    &self.paths,
                    plan.image.slot,
                    plan.image.generation,
                    plan.durable_seqno_high_water,
                    &plan.tainted_carryover,
                    &plan.activated_regions,
                )?;
                regions.set_durable_seqno_high_water(plan.durable_seqno_high_water)?;
                let mut tainted = plan.tainted_carryover;
                tainted.extend_from_slice(&plan.activated_regions);
                tainted.sort_unstable();
                tainted.dedup();
                (
                    Some(plan.image),
                    Some(opened),
                    plan.durable_seqno_high_water,
                    tainted,
                )
            }
            None => (None, None, u64::MAX - 1, Vec::new()),
        };

        let binding = StateBinding::from_data(data, active_image);
        let barrier = prepare_running_barrier(self.current_state, binding)
            .map_err(|_| io::Error::other("RUNNING generation cannot advance"))?;
        let state = &self.files()?.state;
        state.set_len(STATE_FILE_SIZE as u64)?;
        write_state_page(state.as_ref(), &barrier.first.page, barrier.first.offset())?;
        write_state_page(
            state.as_ref(),
            &barrier.second.page,
            barrier.second.offset(),
        )?;
        // One barrier covers both full-page writes. No operation can be
        // admitted before this method returns success.
        state.sync(SyncPoint::RunningState, SyncMode::Data)?;
        let selected = SelectedState {
            slot: barrier.second.slot,
            record: barrier.second.record,
        };
        self.current_state = Some(selected);
        self.active_image = active_image;

        let files = self.files()?;
        let data_file: Arc<dyn StorageFile> = files.data.clone();
        let state_file: Arc<dyn StorageFile> = files.state.clone();
        let fs: Arc<dyn DynFileSystem> = self.file_system.clone();
        let coordinator = Arc::new(JournalCoordinator::new(JournalCoordinatorConfig {
            paths: self.paths.clone(),
            data,
            data_file,
            state_file,
            fs,
            current_state: self.current_state,
            active_image: self.active_image,
            journal_file,
            durable_seqno_high_water: durable_hw,
            initial_journal_tainted,
        }));
        self.coordinator = Some(Arc::clone(&coordinator));
        regions.attach_journal(Arc::clone(&coordinator));
        Ok(coordinator)
    }

    #[cfg(test)]
    pub fn publish_running(&mut self) -> io::Result<()> {
        self.prepared_clean = None;
        let data = self.data_superblock()?;
        let binding = StateBinding::from_data(data, None);
        let barrier = prepare_running_barrier(self.current_state, binding)
            .map_err(|_| io::Error::other("RUNNING generation cannot advance"))?;
        let state = &self.files()?.state;
        state.set_len(STATE_FILE_SIZE as u64)?;
        write_state_page(state.as_ref(), &barrier.first.page, barrier.first.offset())?;
        write_state_page(
            state.as_ref(),
            &barrier.second.page,
            barrier.second.offset(),
        )?;
        state.sync(SyncPoint::RunningState, SyncMode::Data)?;
        self.current_state = Some(SelectedState {
            slot: barrier.second.slot,
            record: barrier.second.record,
        });
        Ok(())
    }

    pub fn clone_data_handles(&self) -> io::Result<DataFileHandles> {
        self.files()?.data.try_clone_data_handles()
    }

    /// Keep ownership with issued writes whose completion cannot be fenced.
    pub fn retain_data_lock(&mut self) {
        self.retain_lock = true;
    }

    /// Discards checkpoint and journal artifacts for `close_fast` / `Drop` so
    /// the next open starts empty.
    pub fn invalidate_for_fast_close(&mut self) -> io::Result<()> {
        self.sync_from_coordinator();
        if let Some(coordinator) = &self.coordinator {
            coordinator.close_journal_file();
        }
        let had_active_image = self.active_image.is_some();
        self.active_image = None;
        let cleanup_result = self.cleanup_all_recovery_files();
        if had_active_image && let Ok(files) = self.files() {
            let data = self.data_superblock()?;
            let binding = StateBinding::from_data(data, None);
            if let Ok(next) = prepare_next_state(self.current_state, SessionState::Empty, binding) {
                let _ = write_state_page(files.state.as_ref(), &next.page, next.offset())
                    .and_then(|()| files.state.sync(SyncPoint::RunningState, SyncMode::Data));
                self.current_state = Some(SelectedState {
                    slot: next.slot,
                    record: next.record,
                });
            }
        }
        cleanup_result
    }

    /// Make completed data and one complete quiescent image durable in the
    /// inactive A/B image slot.
    pub fn persist_frozen(&mut self, frozen: &FrozenRegionStore) -> io::Result<PreparedClean> {
        self.sync_from_coordinator();
        let health = &frozen.regions.health;
        health.require_healthy()?;
        let source_metadata = &frozen.metadata;
        source_metadata
            .validate()
            .map_err(region_metadata_io_error)?;
        let storage = frozen.regions.index.storage();
        let index_slots = u64::try_from(storage.slot_count()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "index capacity is too large")
        })?;
        let physical_stats = guarded_index_result(health, storage.physical_stats())?;
        let partition_stats = guarded_index_result(health, storage.partition_stats())?;
        if source_metadata.root.index_slots != index_slots
            || !metadata_partition_stats_match(source_metadata, &partition_stats)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "frozen index and Region metadata accounting disagree",
            ));
        }

        let data = self.data_superblock()?;
        let (target_slot, old_slot) = match self.active_image {
            Some(image) => (1 - image.slot, Some(image.slot)),
            None => (0, None),
        };
        let image_generation = match &self.coordinator {
            Some(coordinator) => coordinator.allocate_image_generation()?,
            None => {
                let state_gen = self.current_state.map_or(0, |s| s.record.generation);
                let active_gen = self.active_image.map_or(0, |img| img.generation);
                state_gen
                    .max(active_gen)
                    .checked_add(1)
                    .ok_or_else(|| io::Error::other("state generation is exhausted"))?
            }
        };
        let image_identity = derive_image_identity(data.data_identity, image_generation);
        let mut metadata = source_metadata.clone();
        metadata.root.image_identity = image_identity;
        metadata.root.image_generation = image_generation;
        let metadata_bytes = metadata.encode().map_err(region_metadata_io_error)?;
        let metadata_len = u64::try_from(metadata_bytes.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "Region metadata is too large")
        })?;
        let index_len = recovery_image_index_len(index_slots).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "invalid index image length")
        })?;
        let region_table_offset = RECOVERY_IMAGE_INDEX_OFFSET
            .checked_add(index_len)
            .ok_or_else(|| io::Error::other("image offset overflow"))?;
        let image_file_len = region_table_offset
            .checked_add(metadata_len)
            .ok_or_else(|| io::Error::other("image length overflow"))?;
        let header = RecoveryImageHeader {
            cache_uuid: data.cache_uuid,
            data_identity: data.data_identity,
            data_superblock_generation: data.generation,
            hash_seed: data.hash_seed,
            storage_fingerprint: data.storage_fingerprint,
            image_identity,
            image_generation,
            image_file_len,
            image_slot: target_slot,
            index_slots,
            index_offset: RECOVERY_IMAGE_INDEX_OFFSET,
            index_len,
            region_table_offset,
            region_table_len: metadata_len,
        };
        let header_page = header.encode().map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "invalid recovery image header")
        })?;
        let clean_state = prepare_next_state(
            self.current_state,
            SessionState::Clean,
            StateBinding::from_data(data, Some(header.image_binding())),
        )
        .map_err(|_| io::Error::other("CLEAN generation cannot advance"))?;

        self.files()?
            .data
            .sync(SyncPoint::WarmData, SyncMode::Data)?;

        let target_path = self.paths.image_slot_path(target_slot);
        let temporary = self.paths.image_temp_path(target_slot);
        // Remove any stale unreferenced inactive slot before allocating `.next`
        // so peak disk stays within `2 * image_len`.
        if target_path.exists() {
            self.fs().remove_file(&target_path)?;
        }
        self.fs().remove_file(&temporary)?;
        let mut renamed_target = false;
        let persisted = (|| {
            let image = self.fs().create_new(&temporary)?;
            image.set_len(image_file_len)?;
            write_all_at(&image, WritePoint::RecoveryImageHeader, &header_page, 0)?;
            let mut writer = PositionedIoWriter::new(
                &image,
                WritePoint::RecoveryImageIndex,
                RECOVERY_IMAGE_INDEX_OFFSET,
            );
            let written = guarded_index_result(
                health,
                storage.write_warm_image(&mut writer, index_image_binding(header)),
            )?;
            if written.bytes_written != index_len
                || written.physical_stats != physical_stats
                || writer.offset() != region_table_offset
            {
                return Err(io::Error::other(
                    "index writer produced inconsistent length or physical statistics",
                ));
            }
            write_all_at(
                &image,
                WritePoint::RecoveryImageMetadata,
                &metadata_bytes,
                region_table_offset,
            )?;
            image.sync(SyncPoint::RecoveryImage, SyncMode::Data)?;
            drop(image);
            health.require_healthy()?;
            self.fs().rename(&temporary, &target_path)?;
            renamed_target = true;
            self.fs().sync_parent(&target_path)?;
            health.require_healthy()
        })();
        if persisted.is_err() {
            let _ = self.fs().remove_file(&temporary);
            if renamed_target {
                let _ = self.fs().remove_file(&target_path);
            }
        }
        persisted?;
        self.prepared_clean = Some((clean_state.slot, clean_state.record));
        Ok(PreparedClean {
            state: clean_state,
            target_slot,
            old_slot,
            health: health.clone(),
        })
    }

    /// Publish `CLEAN` durably using the token returned after persistence.
    pub fn publish_clean(&mut self, prepared: PreparedClean) -> io::Result<()> {
        prepared.health.require_healthy()?;
        if self.prepared_clean.take() != Some((prepared.state.slot, prepared.state.record)) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "CLEAN token does not belong to this persistence session",
            ));
        }
        let data = self.data_superblock()?;
        if !prepared.state.record.binding.matches_data(data)
            || prepared.state.record.binding.image.is_none()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "CLEAN token no longer matches current data/state authority",
            ));
        }
        let target_path = self.paths.image_slot_path(prepared.target_slot);
        let state = &self.files()?.state;
        prepared.health.require_healthy()?;
        let published = write_state_page(
            state.as_ref(),
            &prepared.state.page,
            prepared.state.offset(),
        )
        .and_then(|()| state.sync(SyncPoint::CleanState, SyncMode::Data));
        if let Err(error) = published {
            // The CLEAN page may already be visible. While we still own both
            // locks, invalidate its image without masking the publication error.
            if let Err(cleanup) = self
                .fs()
                .remove_file(&target_path)
                .and_then(|()| self.fs().sync_parent(&target_path))
            {
                log::warn!(
                    target: "cache2::recovery",
                    event = "cache_image_cleanup_failed",
                    image_path:% = target_path.display(),
                    error:% = cleanup;
                    "could not confirm removal of the recovery image after CLEAN failed"
                );
            }
            return Err(error);
        }
        self.current_state = Some(SelectedState {
            slot: prepared.state.slot,
            record: prepared.state.record,
        });
        self.active_image = prepared.state.record.binding.image;
        if let Some(coordinator) = &self.coordinator {
            coordinator.close_journal_file();
        }
        // Quiescent CLEAN needs no journal and no previous A/B image slot.
        let _ = self.fs().remove_file(&self.paths.journal_slot_path(0));
        let _ = self.fs().remove_file(&self.paths.journal_slot_path(1));
        let _ = self.fs().remove_file(&self.paths.journal_temp_path(0));
        let _ = self.fs().remove_file(&self.paths.journal_temp_path(1));
        let _ = self.fs().remove_file(&self.paths.journal);
        let _ = self
            .fs()
            .remove_file(&append_suffix(&self.paths.journal, ".next"));
        if let Some(old_slot) = prepared.old_slot
            && old_slot != prepared.target_slot
        {
            let _ = self.fs().remove_file(&self.paths.image_slot_path(old_slot));
        }
        Ok(())
    }

    /// Release ownership, including during error unwinding after acquisition.
    pub fn release_exclusive(&mut self) -> io::Result<()> {
        self.prepared_clean = None;
        self.pending_journal = None;
        if let Some(coordinator) = self.coordinator.take() {
            coordinator.close_journal_file();
        }
        let Some(files) = self.files.take() else {
            return Ok(());
        };
        let state_result = files.state.unlock();
        let data_result = if self.retain_lock {
            Ok(())
        } else {
            files.data.unlock()
        };
        state_result.and(data_result)
    }
}

fn inspect_or_format_data<D, S>(
    file: &D,
    state: &S,
    format_data: DataSuperblock,
) -> io::Result<(DataSuperblock, bool)>
where
    D: StorageFile,
    S: StorageFile,
{
    let file_len = file.len()?;
    if file_len >= RECOVERY_PAGE_SIZE as u64 {
        let mut page = [0_u8; RECOVERY_PAGE_SIZE];
        read_exact_at(file, &mut page, 0)?;
        match DataSuperblock::probe(&page) {
            DataSuperblockProbe::Valid(data) => {
                if data.geometry != format_data.geometry
                    || data.storage_fingerprint != format_data.storage_fingerprint
                    || file_len != data.geometry.data_file_len
                {
                    let next = if file_len == format_data.geometry.data_file_len {
                        rotate_cold_superblock(DataSuperblock {
                            generation: data.generation,
                            data_identity: data.data_identity,
                            hash_seed: data.hash_seed,
                            ..format_data
                        })
                    } else {
                        format_data
                    };
                    format_empty_data(file, state, next, true)?;
                    return Ok((next, true));
                }
                match file.verify_preallocated(data.geometry.data_file_len) {
                    Ok(()) => return Ok((data, false)),
                    Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                        let next = rotate_cold_superblock(data);
                        format_empty_data(file, state, next, false)?;
                        return Ok((next, true));
                    }
                    Err(error) => return Err(error),
                }
            }
            DataSuperblockProbe::Unsupported(_)
            | DataSuperblockProbe::Empty
            | DataSuperblockProbe::Corrupt
            | DataSuperblockProbe::Unrecognized
            | DataSuperblockProbe::Truncated => {}
        }
    }

    let next = if file_len == format_data.geometry.data_file_len {
        rotate_cold_superblock(format_data)
    } else {
        format_data
    };
    format_empty_data(file, state, next, false)?;
    Ok((next, true))
}

/// Invalidates every old recovery authority before starting a cold session.
///
/// When the existing `.data` file already holds a valid superblock and has
/// verified physical extent allocation matching `data_file_len`, this performs
/// a zero-truncate cold reset: skipping `set_len(0)` and `preallocate` and
/// only writing + `fdatasync`ing the 4 KiB superblock with a bumped
/// `generation`, fresh `data_identity`, and rotated `hash_seed`.
fn format_empty_data<D, S>(
    file: &D,
    state: &S,
    format_data: DataSuperblock,
    has_valid_superblock: bool,
) -> io::Result<()>
where
    D: StorageFile,
    S: StorageFile,
{
    let encoded = format_data
        .encode()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid data format"))?;
    // Reject unsupported file attributes (such as NTFS compression or sparse
    // flags) before mutating existing state or data extents.
    file.verify_supported_attributes()?;
    state.set_len(0)?;
    state.sync(SyncPoint::StateReset, SyncMode::Data)?;

    let existing_len = file.len()?;
    if has_valid_superblock
        && existing_len == format_data.geometry.data_file_len
        && file
            .verify_preallocated(format_data.geometry.data_file_len)
            .is_ok()
    {
        write_all_at(file, WritePoint::DataSuperblock, &encoded, 0)?;
        file.sync(SyncPoint::FormatData, SyncMode::Data)?;
        return Ok(());
    }

    file.set_len(0)?;
    file.sync(SyncPoint::FormatTruncate, SyncMode::All)?;
    // Establish the complete extent once. Runtime shard writes then remain
    // positioned and sequential within Regions instead of allocating blocks
    // on the latency-sensitive path or discovering ENOSPC after admission.
    file.preallocate(format_data.geometry.data_file_len)?;
    write_all_at(file, WritePoint::DataSuperblock, &encoded, 0)?;
    file.sync(SyncPoint::FormatData, SyncMode::All)?;
    Ok(())
}

fn rotate_cold_superblock(previous: DataSuperblock) -> DataSuperblock {
    static COLD_RESET_COUNTER: AtomicU64 = AtomicU64::new(1);
    let counter = COLD_RESET_COUNTER.fetch_add(1, Ordering::Relaxed);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let generation = previous.generation.checked_add(1).unwrap_or(1);
    let mix = mix_u64(
        previous.hash_seed ^ generation.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ counter ^ now,
    );
    let hash_seed = if mix == previous.hash_seed {
        mix ^ 0xa076_1d64_78bd_642f
    } else {
        mix
    };
    let prev_id = previous.data_identity.to_bytes();
    let left = u64::from_le_bytes(prev_id[..8].try_into().expect("fixed identity half"));
    let right = u64::from_le_bytes(prev_id[8..].try_into().expect("fixed identity half"));
    let mut next_id = [0_u8; 16];
    next_id[..8].copy_from_slice(&mix_u64(left ^ hash_seed ^ generation).to_le_bytes());
    next_id[8..].copy_from_slice(&mix_u64(right ^ counter ^ 0x517c_c1b7_2722_0a95).to_le_bytes());
    let data_identity = PersistentId::from_bytes(next_id)
        .filter(|id| *id != previous.data_identity)
        .unwrap_or_else(|| {
            let mut fallback = prev_id;
            fallback[0] ^= 0xff;
            if fallback == [0; 16] {
                fallback[1] = 1;
            }
            PersistentId::from_bytes(fallback).expect("flipped persistent id is non-zero")
        });
    DataSuperblock {
        generation,
        data_identity,
        hash_seed,
        ..previous
    }
}

fn mix_u64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn read_state_pages<B>(file: &B) -> io::Result<[[u8; RECOVERY_PAGE_SIZE]; STATE_SLOT_COUNT]>
where
    B: PositionedIo,
{
    let mut pages = [[0_u8; RECOVERY_PAGE_SIZE]; STATE_SLOT_COUNT];
    for (slot, page) in pages.iter_mut().enumerate() {
        let mut filled = 0;
        while filled < page.len() {
            let offset = (slot * RECOVERY_PAGE_SIZE + filled) as u64;
            match read_at_bounded(file, &mut page[filled..], offset) {
                Ok(0) => return Ok(pages),
                Ok(read) => filled += read,
                Err(error) => return Err(error),
            }
        }
    }
    Ok(pages)
}

/// Select a usable authority for recovery and, on conflicting equal
/// generations, still retain a greatest-generation page so the two-slot
/// RUNNING overwrite advances beyond every prior valid record.
fn select_state_for_fence(
    pages: &[[u8; RECOVERY_PAGE_SIZE]; STATE_SLOT_COUNT],
) -> Option<SelectedState> {
    if let Ok(selected) = latest_state([&pages[0], &pages[1]]) {
        return selected;
    }
    pages
        .iter()
        .enumerate()
        .filter_map(|(slot, page)| {
            StateRecord::decode(page).map(|record| SelectedState {
                slot: slot as u8,
                record,
            })
        })
        .max_by_key(|selected| (selected.record.generation, selected.slot))
}

fn write_state_page(
    file: &dyn PositionedIo,
    page: &[u8; RECOVERY_PAGE_SIZE],
    offset: u64,
) -> io::Result<()> {
    write_all_at(file, WritePoint::State, page, offset)
}

fn empty_region_metadata(
    data: DataSuperblock,
    index_slots: usize,
    append_shards: u32,
) -> io::Result<RegionMetadata> {
    if append_shards == 0 || data.geometry.region_count <= append_shards {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cache requires one Active Region per shard plus one spare",
        ));
    }
    let partition_ranges =
        canonical_index_partition_ranges(index_slots).map_err(index_storage_io_error)?;
    let index_slots = u64::try_from(index_slots)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "index is too large"))?;
    let index_len = recovery_image_index_len(index_slots)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid index length"))?;
    let index_page_count = index_len / RECOVERY_PAGE_SIZE as u64;

    let region_count = data.geometry.region_count as usize;
    let mut regions = Vec::new();
    regions
        .try_reserve_exact(region_count)
        .map_err(|_| io::Error::new(io::ErrorKind::OutOfMemory, "cannot allocate Region table"))?;
    let mut free_ordinal = 0_u32;
    for region_id in 0..data.geometry.region_count {
        let active = region_id < append_shards;
        let queue_ordinal = if active {
            region_id
        } else {
            let ordinal = free_ordinal;
            free_ordinal = free_ordinal
                .checked_add(1)
                .ok_or_else(|| io::Error::other("free Region ordinal overflow"))?;
            ordinal
        };
        regions.push(RegionMetadataRecord {
            state: if active {
                RegionState::Active
            } else {
                RegionState::Free
            },
            queue_ordinal,
            created_seqno: if active { u64::from(region_id) + 1 } else { 0 },
            durable_used_offset: 0,
            physical_record_count: 0,
        });
    }
    let partitions = empty_partition_metadata(&partition_ranges)?;
    let metadata = RegionMetadata {
        root: RegionMetadataRoot {
            cache_uuid: data.cache_uuid,
            data_identity: data.data_identity,
            data_superblock_generation: data.generation,
            image_identity: data.data_identity,
            image_generation: 1,
            storage_fingerprint: data.storage_fingerprint,
            index_slots,
            index_page_count,
            region_size: data.geometry.region_size,
            region_count: data.geometry.region_count,
            partition_count: u32::try_from(partition_ranges.len()).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "too many index partitions")
            })?,
            shard_count: append_shards,
            max_seqno: u64::from(append_shards),
            free_region_count: data.geometry.region_count - append_shards,
            active_region_count: append_shards,
            sealed_region_count: 0,
            reclaiming_region_count: 0,
        },
        regions: regions.into_boxed_slice(),
        partitions,
    };
    metadata.validate().map_err(region_metadata_io_error)?;
    Ok(metadata)
}

fn derive_image_identity(data_identity: PersistentId, generation: u64) -> PersistentId {
    let bytes = data_identity.to_bytes();
    let left = u64::from_le_bytes(bytes[..8].try_into().expect("fixed identity half"));
    let right = u64::from_le_bytes(bytes[8..].try_into().expect("fixed identity half"));
    let mut image = [0_u8; 16];
    image[..8].copy_from_slice(&generation.to_le_bytes());
    image[8..].copy_from_slice(&(left ^ right ^ 0x9e37_79b9_7f4a_7c15).to_le_bytes());
    PersistentId::from_bytes(image).expect("non-zero generation makes image identity non-zero")
}

fn index_image_binding(header: RecoveryImageHeader) -> IndexImageBinding {
    let bytes = header.image_identity.to_bytes();
    let left = u64::from_le_bytes(bytes[..8].try_into().expect("fixed identity half"));
    let right = u64::from_le_bytes(bytes[8..].try_into().expect("fixed identity half"));
    let mixed = left ^ right.rotate_left(17);
    IndexImageBinding {
        generation: header.image_generation,
        image_tag: if mixed == 0 {
            0xa076_1d64_78bd_642f
        } else {
            mixed
        },
    }
}

fn append_suffix(base: &Path, suffix: &str) -> PathBuf {
    let mut path = base.as_os_str().to_os_string();
    path.push(suffix);
    PathBuf::from(path)
}

fn recovery_temporary_path(image: &Path) -> PathBuf {
    append_suffix(image, ".next")
}

struct PositionedIoWriter<'a, B: PositionedIo + ?Sized> {
    file: &'a B,
    point: WritePoint,
    offset: u64,
}

impl<'a, B: PositionedIo + ?Sized> PositionedIoWriter<'a, B> {
    const fn new(file: &'a B, point: WritePoint, offset: u64) -> Self {
        Self {
            file,
            point,
            offset,
        }
    }

    const fn offset(&self) -> u64 {
        self.offset
    }
}

impl<B: PositionedIo + ?Sized> Write for PositionedIoWriter<'_, B> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let written = self.file.write_at(self.point, buffer, self.offset)?;
        self.offset = self
            .offset
            .checked_add(written as u64)
            .ok_or_else(|| io::Error::other("image writer offset overflow"))?;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
