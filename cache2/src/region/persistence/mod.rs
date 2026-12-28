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

use crate::checksum::crc32c;
use crate::config::CacheConfig;
use crate::config::StorageLayout;
use crate::config::runtime::IoMode;
use crate::io::file::DIRECT_IO_ALIGNMENT;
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
use crate::managed_memory::ManagedMemory;
use crate::managed_memory::ManagedMemoryLimits;
use crate::region::FrozenRegionStore;
use crate::region::RegionHealthLatch;
use crate::region::RegionStore;
use crate::region::empty_partition_metadata;
use crate::region::footer::FOOTER_ENTRY_SIZE;
use crate::region::footer::FOOTER_TRAILER_SIZE;
use crate::region::footer::FooterTrailer;
use crate::region::guarded_index_result;
use crate::region::index::packed::MAX_INDEX_PARTITIONS;
use crate::region::index::storage::ANONYMOUS_INDEX_BACKING_NAME;
use crate::region::index::storage::INDEX_COPY_ON_WRITE;
use crate::region::index::storage::IndexImageBinding;
use crate::region::index::storage::IndexStorageError;
use crate::region::index::storage::PartitionedIndexStorage;
use crate::region::index::storage::WARM_INDEX_BACKING_NAME;
use crate::region::index::storage::WARM_INDEX_RECOVERY_FAILURE_REASON;
use crate::region::index::storage::canonical_index_partition_ranges;
use crate::region::index_storage_io_error;
use crate::region::manager::warm_append_shards;
use crate::region::metadata_partition_stats;
use crate::region::metadata_partition_stats_match;
use crate::region::record::MIN_ENCODED_RECORD_SIZE;
use crate::region::recovery::DATA_MAGIC;
use crate::region::recovery::DataSuperblock;
use crate::region::recovery::DataSuperblockProbe;
use crate::region::recovery::IMAGE_MAGIC;
use crate::region::recovery::PersistentId;
use crate::region::recovery::RECOVERY_IMAGE_INDEX_OFFSET;
use crate::region::recovery::RECOVERY_PAGE_SIZE;
use crate::region::recovery::RecoveryImageHeader;
use crate::region::recovery::RecoveryImageHeaderProbe;
use crate::region::recovery::STATE_FILE_SIZE;
use crate::region::recovery::STATE_MAGIC;
use crate::region::recovery::STATE_SLOT_COUNT;
use crate::region::recovery::SelectedState;
use crate::region::recovery::SessionState;
use crate::region::recovery::StateBinding;
use crate::region::recovery::StatePageWrite;
use crate::region::recovery::StateRecord;
use crate::region::recovery::StateSelectionError;
use crate::region::recovery::clean_image_matches;
use crate::region::recovery::is_legacy_image_version;
use crate::region::recovery::is_legacy_recovery_version;
use crate::region::recovery::latest_state;
use crate::region::recovery::metadata::RegionMetadata;
use crate::region::recovery::metadata::RegionMetadataError;
use crate::region::recovery::metadata::RegionMetadataRecord;
use crate::region::recovery::metadata::RegionMetadataRoot;
use crate::region::recovery::metadata::RegionState;
use crate::region::recovery::metadata::is_legacy_metadata_version;
use crate::region::recovery::metadata::region_metadata_encoded_len;
use crate::region::recovery::prepare_next_state;
use crate::region::recovery::prepare_running_barrier;
use crate::region::recovery::recovery_image_index_len;
use crate::region::region_metadata_io_error;
use crate::region::region_mutation_io_error;
use crate::region::staging::AppendStaging;
use crate::region::staging_io_error;
use crate::snapshot::StartupMode;

#[cfg(test)]
mod tests;

/// Shared shard count for compact concrete-file fixtures.
#[cfg(test)]
const REGION_SHARDS: u32 = 4;

/// Paths to the data file and its state and recovery-image sidecars.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RegionPaths {
    pub data: PathBuf,
    pub state: PathBuf,
    pub image: PathBuf,
}

impl RegionPaths {
    pub fn new(
        data: impl Into<PathBuf>,
        state: impl Into<PathBuf>,
        image: impl Into<PathBuf>,
    ) -> Self {
        Self {
            data: data.into(),
            state: state.into(),
            image: image.into(),
        }
    }
}

struct RecoveryImage {
    config: CacheConfig,
    file: File,
    header: RecoveryImageHeader,
    metadata: RegionMetadata,
}

enum InspectOutcome {
    FreshCold,
    ExistingCold,
    Warm(Box<RecoveryImage>),
}

/// The runtime must use the same layout and reservations as the restored Regions.
pub struct OpenedRegions {
    pub config: CacheConfig,
    pub regions: RegionStore,
    pub managed_memory: ManagedMemory,
    pub staging: AppendStaging,
    pub startup: StartupMode,
}

impl OpenedRegions {
    fn new(
        config: CacheConfig,
        mut regions: RegionStore,
        startup: StartupMode,
    ) -> io::Result<Self> {
        let managed_memory = ManagedMemory::try_new(ManagedMemoryLimits {
            memory_limit_bytes: config.runtime().managed_memory_limit_bytes,
            reserved_memory_bytes: config.reserved_memory_bytes(),
        })?;
        let region_size = config.storage().region_size_bytes();
        let region_bytes = usize::try_from(region_size)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "Region size is too large"))?;
        let staging = AppendStaging::try_new(
            config.runtime().append_shards as usize,
            region_bytes,
            region_size,
            &managed_memory,
        )?;
        regions.set_cache_policy(config.runtime().cache_policy);
        Ok(Self {
            config,
            regions,
            managed_memory,
            staging,
            startup,
        })
    }
}

struct LockedFiles<F> {
    initial_probe: DataSuperblockProbe,
    initial_state: Result<Option<SelectedState>, StateSelectionError>,
    data: F,
    state: F,
    image: Option<F>,
}

pub struct PreparedClean {
    state: StatePageWrite,
    health: RegionHealthLatch,
}

/// Owns cache files and publishes the persistent state used by restart recovery.
pub struct RegionPersistence<F = OsFileSystem>
where
    F: FileSystem,
{
    paths: RegionPaths,
    /// Creation layout for new files and cold starts. Planned opens can
    /// recover a different layout from a validated clean image.
    format_data: DataSuperblock,
    file_system: F,
    files: Option<LockedFiles<F::File>>,
    data: Option<DataSuperblock>,
    current_state: Option<SelectedState>,
    prepared_clean: Option<(u8, StateRecord)>,
    retain_lock: bool,
}

impl<F: FileSystem> RegionPersistence<F> {
    pub fn new(paths: RegionPaths, format_data: DataSuperblock, file_system: F) -> Self {
        Self {
            paths,
            format_data,
            file_system,
            files: None,
            data: None,
            current_state: None,
            prepared_clean: None,
            retain_lock: false,
        }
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

    /// Validates all existing file roles under exclusive locks before creating,
    /// truncating, or removing anything. No handles escape on failure.
    pub fn acquire_exclusive(&mut self, io_mode: IoMode) -> io::Result<()> {
        if self.files.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "cache files are already locked",
            ));
        }
        if self.paths.data == self.paths.state
            || self.paths.data == self.paths.image
            || self.paths.state == self.paths.image
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cache data/state/image paths must be distinct",
            ));
        }
        if parent_directory(&self.paths.data) != parent_directory(&self.paths.state)
            || parent_directory(&self.paths.data) != parent_directory(&self.paths.image)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cache data/state/image files must share one directory",
            ));
        }
        let temporary = recovery_temporary_path(&self.paths.image);
        if temporary == self.paths.data
            || temporary == self.paths.state
            || temporary == self.paths.image
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cache recovery temporary path collides with a cache file",
            ));
        }
        let data = self.file_system.open_existing(&self.paths.data, io_mode)?;
        let initial_probe = if let Some(file) = &data {
            file.try_lock_exclusive()?;
            probe_data_file(file)?
        } else {
            DataSuperblockProbe::Empty
        };
        let state = self
            .file_system
            .open_existing(&self.paths.state, IoMode::Buffered)?;
        let (initial_state, fence) = if let Some(file) = &state {
            if let Some(data) = &data
                && data.is_same_file(file)?
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "cache data and state paths resolve to the same file",
                ));
            }
            file.try_lock_exclusive()?;
            let pages = checked_state_pages(file)?;
            // Even a same-generation conflict needs a fence beyond both slots.
            (
                latest_state([&pages[0], &pages[1]]),
                select_state_for_fence(&pages),
            )
        } else {
            (Ok(None), None)
        };
        let image = self.lock_image(&self.paths.image)?;
        let stale = self.lock_image(&temporary)?;

        let data = match data {
            Some(data) => data,
            None => self.file_system.create_locked(&self.paths.data, io_mode)?,
        };
        let state = match state {
            Some(state) => state,
            None => self
                .file_system
                .create_locked(&self.paths.state, IoMode::Buffered)?,
        };
        if let Some(stale) = stale {
            self.file_system.remove_owned(&temporary, &stale)?;
        }
        self.current_state = fence;
        self.files = Some(LockedFiles {
            initial_probe,
            initial_state,
            data,
            state,
            image,
        });
        Ok(())
    }

    fn lock_image(&self, path: &Path) -> io::Result<Option<F::File>> {
        let Some(file) = self.file_system.open_existing(path, IoMode::Buffered)? else {
            return Ok(None);
        };
        file.try_lock_exclusive()?;
        if !is_image_file(&file)? {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("file is not a cache2 recovery image: {}", path.display()),
            ));
        }
        Ok(Some(file))
    }

    pub fn open_regions(&mut self, config: CacheConfig) -> io::Result<OpenedRegions> {
        let reset_files = match self.inspect_recovery(&config)? {
            InspectOutcome::FreshCold => false,
            InspectOutcome::ExistingCold => true,
            InspectOutcome::Warm(image) => {
                if let Some((regions, recovered)) = self.recover_regions(*image)? {
                    let mut opened = OpenedRegions::new(recovered, regions, StartupMode::Warm)?;
                    if restore_active_memtables(
                        &self.files()?.data,
                        self.data_superblock()?,
                        &mut opened.regions,
                        &mut opened.staging,
                    )? {
                        return Ok(opened);
                    }
                    self.log_cold_recovery("active_region_footer_invalid");
                    // Drop every partially restored shard and its reservation before
                    // allocating the empty cache, even at the minimum memory limit.
                }
                true
            }
        };
        if config.is_planned() {
            self.data = Some(self.format_data);
        }
        let regions = self.cold_regions(
            config.storage().index_slots(),
            config.runtime().append_shards,
            reset_files,
        )?;
        OpenedRegions::new(config, regions, StartupMode::Cold)
    }

    /// Return an eligible clean image or select a cold start without scanning
    /// the full index or Region data extents.
    fn inspect_recovery(&mut self, config: &CacheConfig) -> io::Result<InspectOutcome> {
        self.prepared_clean = None;
        let files = self.files()?;
        let data_outcome = inspect_or_format_data(files, self.format_data, config.is_planned())?;
        let initial_state = files.initial_state;
        let (data, formatted_cold_reason) = match data_outcome {
            DataInspectOutcome::ExistingValid(data) => (data, None),
            DataInspectOutcome::FormattedFresh(data) => (data, Some("fresh_data_file")),
            DataInspectOutcome::FormattedCold { data, reason } => (data, Some(reason)),
        };
        self.data = Some(data);

        if let Some(reason) = formatted_cold_reason {
            self.current_state = None;
            return self.cold_recovery(reason, false);
        }
        let (recovery_state, state_rejection) = match initial_state {
            Ok(Some(selected)) => (Some(selected), None),
            Ok(None) => (None, Some("no_valid_state")),
            Err(StateSelectionError::ConflictingGeneration(_)) => {
                (None, Some("state_generation_conflict"))
            }
            Err(StateSelectionError::UnsupportedVersion { version, .. }) => (
                None,
                Some(if is_legacy_recovery_version(version) {
                    "legacy_format_dropped"
                } else {
                    "state_version_unsupported"
                }),
            ),
        };
        let Some(selected) = recovery_state else {
            return self.cold_recovery(state_rejection.unwrap_or("no_valid_state"), true);
        };
        if selected.record.state != SessionState::Clean {
            return self.cold_recovery("unclean_shutdown", true);
        }
        if !selected.record.binding.matches_data(data) {
            return self.cold_recovery("state_data_mismatch", true);
        }

        let Some(image) = &self.files()?.image else {
            return self.cold_recovery("image_missing", true);
        };
        let actual_file_len = image.len()?;
        if actual_file_len < RECOVERY_PAGE_SIZE as u64 {
            return self.cold_recovery("image_truncated", true);
        }
        let mut header_page = [0_u8; RECOVERY_PAGE_SIZE];
        if !read_recovery_bytes(image, &mut header_page, 0)? {
            return self.cold_recovery("image_truncated", true);
        }
        let header = match RecoveryImageHeader::probe(&header_page) {
            RecoveryImageHeaderProbe::Valid(header) => header,
            RecoveryImageHeaderProbe::Unsupported(version) => {
                let reason = if is_legacy_image_version(version) {
                    "legacy_format_dropped"
                } else {
                    "image_version_unsupported"
                };
                return self.cold_recovery(reason, true);
            }
            RecoveryImageHeaderProbe::Empty
            | RecoveryImageHeaderProbe::Corrupt
            | RecoveryImageHeaderProbe::Unrecognized
            | RecoveryImageHeaderProbe::Truncated => {
                return self.cold_recovery("image_header_invalid", true);
            }
        };
        let storage = if config.is_planned() {
            match saved_layout(data, header.index_slots) {
                Ok(layout) => layout,
                Err(error) if error.kind() == io::ErrorKind::InvalidInput => {
                    return self.cold_recovery("image_identity_or_layout_mismatch", true);
                }
                Err(error) => return Err(error),
            }
        } else {
            config.storage().clone()
        };
        let expected_slots = u64::try_from(storage.index_slots()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "index capacity does not fit u64",
            )
        })?;
        if !clean_image_matches(
            selected.record,
            data,
            header,
            actual_file_len,
            expected_slots,
        ) {
            return self.cold_recovery("image_identity_or_layout_mismatch", true);
        }
        let max_metadata_len =
            region_metadata_encoded_len(data.geometry.region_count, MAX_INDEX_PARTITIONS as u32)
                .ok_or_else(|| io::Error::other("Region metadata length overflow"))?;
        if header.region_table_len > max_metadata_len {
            return self.cold_recovery("metadata_too_large", true);
        }

        // The saved Region count can be much larger than the creation
        // candidate. Account for its recovery scratch before allocating it.
        let mut recovered = config.fit_existing(&storage, u32::MAX)?;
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
        if !read_recovery_bytes(image, &mut metadata_bytes, header.region_table_offset)? {
            return self.cold_recovery("metadata_truncated", true);
        }
        let metadata = match RegionMetadata::decode_owned(metadata_bytes) {
            Ok(metadata) => metadata,
            Err(error) => {
                let reason = metadata_rejection_reason(error, "metadata_invalid")?;
                return self.cold_recovery(reason, true);
            }
        };
        if !metadata.matches_image(data, header) {
            return self.cold_recovery("metadata_identity_mismatch", true);
        }
        if config.is_planned() {
            let requested = recovered.runtime().append_shards;
            let available = warm_append_shards(&metadata.root, requested);
            if available < requested {
                recovered = config.fit_existing(&storage, available)?;
            }
        }
        let file = image.try_clone_mapping_file()?;
        Ok(InspectOutcome::Warm(Box::new(RecoveryImage {
            config: recovered,
            file,
            header,
            metadata,
        })))
    }

    /// Discard stale recovery artifacts and construct an empty Region store.
    fn cold_regions(
        &mut self,
        index_slots: usize,
        append_shards: u32,
        reset_files: bool,
    ) -> io::Result<RegionStore> {
        let files = self.files.as_mut().expect("locked cache files");
        if let Some(image) = files.image.take() {
            self.file_system.remove_owned(&self.paths.image, &image)?;
        }
        let data = self.data_superblock()?;
        if reset_files {
            let files = self.files()?;
            format_empty_data(&files.data, &files.state, data)?;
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

    /// `Ok(None)` rejects the complete image and selects a cold start.
    fn recover_regions(
        &mut self,
        mut image: RecoveryImage,
    ) -> io::Result<Option<(RegionStore, CacheConfig)>> {
        let index_slots = image.config.storage().index_slots();
        let append_shards = image.config.runtime().append_shards;
        let previous_append_shards = image.metadata.root.shard_count;
        if previous_append_shards != append_shards {
            let added_shards = append_shards.saturating_sub(previous_append_shards);
            if added_shards > image.metadata.root.free_region_count {
                self.log_cold_recovery("append_shards_rebind_insufficient_free_regions");
                return Ok(None);
            }
            if let Err(error) = image.metadata.rebind_append_shards(append_shards) {
                let reason = metadata_rejection_reason(error, "append_shards_rebind_invalid")?;
                self.log_cold_recovery(reason);
                return Ok(None);
            }
            self.log_append_shards_rebind_planned(previous_append_shards, append_shards);
        }
        let partition_stats = metadata_partition_stats(&image.metadata)?;
        let binding = index_image_binding(image.header);
        let index_mapping_bytes = if INDEX_COPY_ON_WRITE {
            image
                .header
                .index_offset
                .saturating_add(image.header.index_len)
        } else {
            image.header.index_len
        };
        let index = match PartitionedIndexStorage::map_private(
            &image.file,
            image.header.index_offset,
            index_slots,
            binding,
            &partition_stats,
        ) {
            Ok(index) => index,
            // A failed mapping or allocation says nothing about the CLEAN
            // image. Only a short image read is evidence of truncation.
            Err(IndexStorageError::Io(error)) if error.kind() != io::ErrorKind::UnexpectedEof => {
                return Err(error);
            }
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
        Ok(Some((regions, image.config)))
    }

    /// Replace both state slots with durable `RUNNING` generations so a torn
    /// page cannot revive a previous `CLEAN` generation after Region reuse.
    pub fn publish_running(&mut self) -> io::Result<()> {
        self.prepared_clean = None;
        let binding = StateBinding::from_data(self.data_superblock()?, None);
        let barrier = prepare_running_barrier(self.current_state, binding)
            .map_err(|_| io::Error::other("RUNNING generation cannot advance"))?;
        let state = &self.files()?.state;
        state.set_len(STATE_FILE_SIZE as u64)?;
        write_state_page(state, &barrier.first.page, barrier.first.offset())?;
        write_state_page(state, &barrier.second.page, barrier.second.offset())?;
        // One barrier covers both full-page writes. No operation can be
        // admitted before this method returns success.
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

    /// Make completed data and one complete image durable.
    pub fn persist_frozen(&mut self, frozen: &FrozenRegionStore) -> io::Result<PreparedClean> {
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
        let image_generation = next_state_generation(self.current_state)?;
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

        self.verify_publication_inputs(data, index_slots)?;
        let temporary = recovery_temporary_path(&self.paths.image);
        // A leftover temporary image was disposed of at open. Never clean up
        // another owner's file when exclusive creation fails.
        let image = self
            .file_system
            .create_locked(&temporary, IoMode::Buffered)?;
        let persisted = (|| {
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
            health.require_healthy()?;
            self.install_image(&temporary, &image)?;
            self.file_system.sync_parent(&self.paths.image)?;
            health.require_healthy()
        })();
        if persisted.is_err() {
            let _ = self.file_system.remove_owned(&temporary, &image);
        }
        persisted?;
        self.files.as_mut().expect("locked cache files").image = Some(image);
        self.prepared_clean = Some((clean_state.slot, clean_state.record));
        Ok(PreparedClean {
            state: clean_state,
            health: health.clone(),
        })
    }

    fn verify_publication_inputs(&self, data: DataSuperblock, index_slots: u64) -> io::Result<()> {
        let files = self.files()?;
        let pages = read_state_pages(&files.state)?;
        if files.state.len()? != STATE_FILE_SIZE as u64
            || latest_state([&pages[0], &pages[1]]) != Ok(self.current_state)
        {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "cache state changed while the cache was open",
            ));
        }
        // A truncated image may no longer back the mapped index. Recheck the
        // original CLEAN binding before reading pages to build its replacement.
        if let Some(previous) = &files.image {
            let len = previous.len()?;
            let mut header = [0; RECOVERY_PAGE_SIZE];
            let prefix = &mut header[..len.min(RECOVERY_PAGE_SIZE as u64) as usize];
            read_exact_at(previous, prefix, 0)?;
            if !matches!(
                (files.initial_state, RecoveryImageHeader::probe(prefix)),
                (Ok(Some(state)), RecoveryImageHeaderProbe::Valid(header))
                    if clean_image_matches(state.record, data, header, len, index_slots)
            ) {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "cache image changed while the cache was open",
                ));
            }
        }
        Ok(())
    }

    fn install_image(&mut self, temporary: &Path, image: &F::File) -> io::Result<()> {
        let files = self.files.as_mut().expect("locked cache files");
        let path = &self.paths.image;
        self.file_system
            .require_same_file(&self.paths.data, &files.data)?;
        self.file_system
            .require_same_file(&self.paths.state, &files.state)?;
        self.file_system.require_same_file(temporary, image)?;
        let previous = files.image.take();
        if let Some(previous) = &previous {
            self.file_system.require_same_file(path, previous)?;
        }
        let replace = previous.is_some();
        // Windows has already copied the index. Release the destination
        // handle before asking MoveFileExW to replace that file.
        #[cfg(windows)]
        drop(previous);
        // A previously missing destination may now be another cache's data
        // file. Install exclusively in that case.
        self.file_system.install(temporary, path, replace)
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
        let files = self.files()?;
        let state = &files.state;
        let image = files.image.as_ref().expect("prepared recovery image");
        self.file_system
            .require_same_file(&self.paths.image, image)?;
        prepared.health.require_healthy()?;
        let published = write_state_page(state, &prepared.state.page, prepared.state.offset())
            .and_then(|()| state.sync(SyncPoint::CleanState, SyncMode::Data));
        if let Err(error) = published {
            // The CLEAN page may already be visible. While we still own both
            // locks, invalidate its image without masking the publication error.
            if let Err(cleanup) = self
                .file_system
                .remove_owned(&self.paths.image, image)
                .and_then(|()| self.file_system.sync_parent(&self.paths.image))
            {
                log::warn!(
                    target: "cache2::recovery",
                    event = "cache_image_cleanup_failed",
                    image_path:% = self.paths.image.display(),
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
        Ok(())
    }

    /// Release ownership, including during error unwinding after acquisition.
    pub fn release_exclusive(&mut self) -> io::Result<()> {
        self.prepared_clean = None;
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

enum DataInspectOutcome {
    ExistingValid(DataSuperblock),
    FormattedFresh(DataSuperblock),
    FormattedCold {
        data: DataSuperblock,
        reason: &'static str,
    },
}

fn foreign_data_file() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "data file is not a cache2 data file",
    )
}

// Reject foreign files before creating sidecars. Only a zero prefix needs
// further reads to distinguish interrupted preallocation from unrelated data.
fn probe_data_file<D: StorageFile>(file: &D) -> io::Result<DataSuperblockProbe> {
    let file_len = file.len()?;
    let mut page = [0_u8; RECOVERY_PAGE_SIZE];
    let prefix_len = file_len.min(RECOVERY_PAGE_SIZE as u64) as usize;
    let prefix = &mut page[..prefix_len];
    read_exact_at(file, prefix, 0)?;
    if prefix.starts_with(&DATA_MAGIC) {
        return Ok(DataSuperblock::probe(prefix));
    }
    if !is_blank(file, prefix, file_len)? {
        return Err(foreign_data_file());
    }
    Ok(DataSuperblockProbe::Empty)
}

fn is_image_file(file: &impl StorageFile) -> io::Result<bool> {
    let len = file.len()?;
    let mut prefix = [0; IMAGE_MAGIC.len()];
    let prefix = &mut prefix[..len.min(IMAGE_MAGIC.len() as u64) as usize];
    read_exact_at(file, prefix, 0)?;
    Ok(prefix == IMAGE_MAGIC || is_blank(file, prefix, len)?)
}

// Preallocation may precede the very first header write. Check all remaining
// bytes in bounded chunks before treating a zero prefix as a blank file.
fn is_blank(file: &impl StorageFile, prefix: &[u8], file_len: u64) -> io::Result<bool> {
    if prefix.iter().any(|byte| *byte != 0) {
        return Ok(false);
    }
    let mut offset = prefix.len() as u64;
    if offset < file_len {
        let capacity = (file_len - offset).min(64 * 1024) as usize;
        let mut buffer = Vec::new();
        buffer.try_reserve_exact(capacity).map_err(|_| {
            io::Error::new(
                io::ErrorKind::OutOfMemory,
                "cannot allocate cache file probe buffer",
            )
        })?;
        buffer.resize(capacity, 0);
        while offset < file_len {
            let len = (file_len - offset).min(buffer.len() as u64) as usize;
            read_exact_at(file, &mut buffer[..len], offset)?;
            if buffer[..len].iter().any(|byte| *byte != 0) {
                return Ok(false);
            }
            offset += len as u64;
        }
    }
    Ok(true)
}

// A matching image binding alone does not establish the layout. Recompute
// the fingerprint from the validated geometry and the saved slot count.
fn saved_layout(data: DataSuperblock, index_slots: u64) -> io::Result<StorageLayout> {
    let geometry = data.geometry;
    let index_slots = usize::try_from(index_slots).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "saved index capacity is too large",
        )
    })?;
    let layout = StorageLayout::new(
        geometry.region_size * u64::from(geometry.region_count),
        geometry.region_size,
        index_slots,
    )?;
    if layout.geometry() != geometry || layout.fingerprint() != data.storage_fingerprint {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "saved storage fingerprint mismatch",
        ));
    }
    Ok(layout)
}

fn inspect_or_format_data<D: StorageFile>(
    files: &LockedFiles<D>,
    format_data: DataSuperblock,
    planned: bool,
) -> io::Result<DataInspectOutcome> {
    let file = &files.data;
    let state = &files.state;
    match files.initial_probe {
        DataSuperblockProbe::Empty => {
            format_empty_data(file, state, format_data)?;
            Ok(DataInspectOutcome::FormattedFresh(format_data))
        }
        DataSuperblockProbe::Valid(data) => {
            if (!planned
                && (data.geometry != format_data.geometry
                    || data.storage_fingerprint != format_data.storage_fingerprint))
                || data.hash_seed != format_data.hash_seed
                || file.len()? != data.geometry.data_file_len
            {
                format_empty_data(file, state, format_data)?;
                return Ok(DataInspectOutcome::FormattedCold {
                    data: format_data,
                    reason: "data_layout_mismatch",
                });
            }
            file.verify_preallocated(data.geometry.data_file_len)?;
            Ok(DataInspectOutcome::ExistingValid(data))
        }
        DataSuperblockProbe::Unsupported(version) => {
            format_empty_data(file, state, format_data)?;
            let reason = if is_legacy_recovery_version(version) {
                "legacy_format_dropped"
            } else {
                "data_version_unsupported"
            };
            Ok(DataInspectOutcome::FormattedCold {
                data: format_data,
                reason,
            })
        }
        DataSuperblockProbe::Unrecognized => Err(foreign_data_file()),
        DataSuperblockProbe::Truncated | DataSuperblockProbe::Corrupt => {
            format_empty_data(file, state, format_data)?;
            Ok(DataInspectOutcome::FormattedCold {
                data: format_data,
                reason: if files.initial_probe == DataSuperblockProbe::Truncated {
                    "data_superblock_truncated"
                } else {
                    "data_superblock_corrupt"
                },
            })
        }
    }
}

/// Only a short read invalidates a recovery extent. Other I/O failures
/// abort this open and leave the image available for another attempt.
fn read_recovery_bytes(file: &dyn PositionedIo, bytes: &mut [u8], offset: u64) -> io::Result<bool> {
    match read_exact_at(file, bytes, offset) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(false),
        Err(error) => Err(error),
    }
}

/// Decoding and rebinding both allocate scratch space to validate the
/// recovered queues. A failed allocation gives no reason to discard them.
fn metadata_rejection_reason(
    error: RegionMetadataError,
    invalid: &'static str,
) -> io::Result<&'static str> {
    match error {
        RegionMetadataError::Allocation => Err(region_metadata_io_error(error)),
        RegionMetadataError::UnsupportedVersion(version) => {
            Ok(if is_legacy_metadata_version(version) {
                "legacy_format_dropped"
            } else {
                "metadata_version_unsupported"
            })
        }
        RegionMetadataError::InvalidLength
        | RegionMetadataError::InvalidMagic
        | RegionMetadataError::ChecksumMismatch
        | RegionMetadataError::InvalidField(_)
        | RegionMetadataError::ArithmeticOverflow => Ok(invalid),
    }
}

/// Restores each Active Region directly into its reserved MemTable. Nothing
/// is shared with workers until all footers and partial pages have validated.
fn restore_active_memtables(
    data_file: &dyn PositionedIo,
    data: DataSuperblock,
    regions: &mut RegionStore,
    staging: &mut AppendStaging,
) -> io::Result<bool> {
    let manager = regions.manager.state.get_mut().expect("new Region manager");
    for shard_id in 0..manager.active_regions().len() {
        let region_id = manager.active_regions()[shard_id];
        let record = manager.regions()[region_id as usize];
        if record.completed_used == 0 || record.footer_len == 0 {
            continue;
        }
        let footer_len = u64::from(record.footer_len);
        let Some(footer_start) = record.completed_used.checked_sub(footer_len) else {
            return Ok(false);
        };
        let Some(footer_abs) = data
            .geometry
            .span_offset(region_id, footer_start, footer_len)
        else {
            return Ok(false);
        };
        let buffer = staging
            .recovery_buffer(shard_id)
            .map_err(staging_io_error)?;
        // A compact warm-close footer may be before the end of its extent.
        // In memory the entries always grow down from the end of the Region.
        let Some(offset) = buffer.len().checked_sub(record.footer_len as usize) else {
            return Ok(false);
        };
        let footer = &mut buffer[offset..];
        if !read_recovery_bytes(data_file, footer, footer_abs)? {
            return Ok(false);
        }
        let Some((entries, trailer_bytes)) = footer.split_last_chunk::<FOOTER_TRAILER_SIZE>()
        else {
            return Ok(false);
        };
        let Some(trailer) = FooterTrailer::decode(trailer_bytes) else {
            return Ok(false);
        };
        if trailer.region_generation != record.created_seqno
            || u64::from(trailer.footer_start_offset) != footer_start
            || trailer.footer_len() != Some(record.footer_len)
            || u64::from(trailer.physical_record_count) != record.physical_record_count
            || crc32c(&[entries]) != trailer.entries_crc32c
        {
            return Ok(false);
        }
        // Leave a full Region finalized so it rotates on the first append.
        let data_end = u64::from(trailer.data_end_offset);
        if data_end + MIN_ENCODED_RECORD_SIZE + footer_len + FOOTER_ENTRY_SIZE as u64
            > data.geometry.region_size
        {
            continue;
        }
        let tail_start = trailer.data_end_offset as usize & !(DIRECT_IO_ALIGNMENT - 1);
        let tail = &mut buffer[tail_start..trailer.data_end_offset as usize];
        if !tail.is_empty() {
            let Some(tail_abs) =
                data.geometry
                    .span_offset(region_id, tail_start as u64, tail.len() as u64)
            else {
                return Ok(false);
            };
            if !read_recovery_bytes(data_file, tail, tail_abs)? {
                return Ok(false);
            }
        }
        staging
            .restore_active(shard_id, region_id, trailer)
            .map_err(staging_io_error)?;
        manager
            .reopen_active_region(shard_id, region_id, data_end)
            .map_err(region_mutation_io_error)?;
    }
    Ok(true)
}

/// Invalidates every old recovery authority before discarding Region bytes.
/// Truncating the cold data extent prevents a later record-version domain from
/// ever matching stale bytes, without scanning the file or its old records.
fn format_empty_data<D, S>(file: &D, state: &S, format_data: DataSuperblock) -> io::Result<()>
where
    D: StorageFile,
    S: StorageFile,
{
    let encoded = format_data
        .encode()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid data format"))?;
    // Reject unsupported file attributes (such as NTFS compression or sparse
    // flags) before truncating existing state or data extents.
    file.verify_supported_attributes()?;
    state.set_len(0)?;
    state.sync(SyncPoint::StateReset, SyncMode::Data)?;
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

fn checked_state_pages(
    file: &impl StorageFile,
) -> io::Result<[[u8; RECOVERY_PAGE_SIZE]; STATE_SLOT_COUNT]> {
    let len = file.len()?;
    let pages = read_state_pages(file)?;
    // Either slot can be torn, including its magic. One recognizable slot
    // establishes the file role independently of generation and checksum.
    let recognized = pages.iter().enumerate().any(|(slot, page)| {
        len >= (slot * RECOVERY_PAGE_SIZE + STATE_MAGIC.len()) as u64
            && page.starts_with(&STATE_MAGIC)
    });
    if len > STATE_FILE_SIZE as u64 || (!recognized && pages.iter().flatten().any(|&b| b != 0)) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "file is not a cache2 state file",
        ));
    }
    Ok(pages)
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

fn write_state_page<B>(file: &B, page: &[u8; RECOVERY_PAGE_SIZE], offset: u64) -> io::Result<()>
where
    B: PositionedIo,
{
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
            footer_len: 0,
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
        },
        regions: regions.into_boxed_slice(),
        partitions,
    };
    metadata.validate().map_err(region_metadata_io_error)?;
    Ok(metadata)
}

fn next_state_generation(current: Option<SelectedState>) -> io::Result<u64> {
    current
        .map_or(Some(1), |selected| {
            selected.record.generation.checked_add(1)
        })
        .ok_or_else(|| io::Error::other("state generation is exhausted"))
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

fn recovery_temporary_path(image: &Path) -> PathBuf {
    let mut path = image.as_os_str().to_os_string();
    path.push(".next");
    PathBuf::from(path)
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
