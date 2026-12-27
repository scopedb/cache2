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

//! Owns one open cache session and orders restart recovery, execution, and close.
//!
//! RUNNING is durable before workers start. CLEAN is published only after
//! mutation quiescence and a durable recovery image. Every terminal path
//! releases file ownership unless an issued write still requires the lock.

use std::io;
use std::sync::Arc;

use crate::cache::runtime::CacheRuntime;
use crate::cache::runtime::ShutdownDisposition;
use crate::config::CacheConfig;
#[cfg(test)]
use crate::config::runtime::RuntimeOptions;
#[cfg(test)]
use crate::config::storage::cache_config;
use crate::io::fs::FileSystem;
use crate::io::fs::OsFileSystem;
use crate::managed_memory::ManagedMemory;
use crate::managed_memory::ManagedMemoryLimits;
#[cfg(test)]
use crate::region::RegionStore;
use crate::region::persistence::RegionPaths;
use crate::region::persistence::RegionPersistence;
use crate::region::recovery::DataSuperblock;
use crate::snapshot::StartupMode;

pub struct CacheSession<F: FileSystem = OsFileSystem> {
    persistence: RegionPersistence<F>,
    runtime: Option<CacheRuntime>,
    startup: StartupMode,
}

impl CacheSession {
    pub fn open(
        paths: RegionPaths,
        format_data: DataSuperblock,
        config: CacheConfig,
    ) -> io::Result<Self> {
        Self::open_with_file_system(paths, format_data, config, OsFileSystem)
    }

    #[cfg(test)]
    pub fn for_test(
        paths: RegionPaths,
        data: DataSuperblock,
        index_slots: usize,
    ) -> io::Result<Self> {
        Self::for_test_with_options(paths, data, index_slots, RuntimeOptions::default())
    }

    #[cfg(test)]
    pub fn for_test_with_options(
        paths: RegionPaths,
        data: DataSuperblock,
        index_slots: usize,
        options: RuntimeOptions,
    ) -> io::Result<Self> {
        Self::open(
            paths,
            data,
            cache_config(data.geometry, index_slots, options),
        )
    }
}

impl<F: FileSystem> CacheSession<F> {
    fn open_with_file_system(
        paths: RegionPaths,
        format_data: DataSuperblock,
        config: CacheConfig,
        file_system: F,
    ) -> io::Result<Self> {
        let index_slots = config.storage().index_slots();
        let append_shards = config.runtime().append_shards;
        let mut persistence = RegionPersistence::new(paths, format_data, file_system);
        persistence.acquire_exclusive(config.runtime().io_mode)?;

        let opened = (|| {
            let managed_memory = ManagedMemory::try_new(ManagedMemoryLimits {
                memory_limit_bytes: config.runtime().managed_memory_limit_bytes,
                reserved_memory_bytes: config.reserved_memory_bytes(),
            })?;
            let (mut regions, staging, startup) =
                persistence.open_regions(index_slots, append_shards, &managed_memory)?;
            regions.set_cache_policy(config.runtime().cache_policy);
            persistence.publish_running()?;
            let runtime = CacheRuntime::start(
                Arc::new(regions),
                persistence.data_superblock()?,
                persistence.clone_data_handles()?,
                config,
                managed_memory,
                staging,
            )?;
            Ok((runtime, startup))
        })();

        match opened {
            Ok((runtime, startup)) => Ok(Self {
                persistence,
                runtime: Some(runtime),
                startup,
            }),
            Err(error) => {
                let _ = persistence.release_exclusive();
                Err(error)
            }
        }
    }

    #[cfg(test)]
    pub fn for_test_with_file_system(
        paths: RegionPaths,
        data: DataSuperblock,
        index_slots: usize,
        file_system: F,
    ) -> io::Result<Self> {
        Self::for_test_with_file_system_and_options(
            paths,
            data,
            index_slots,
            RuntimeOptions::default(),
            file_system,
        )
    }

    #[cfg(test)]
    pub fn for_test_with_file_system_and_options(
        paths: RegionPaths,
        data: DataSuperblock,
        index_slots: usize,
        options: RuntimeOptions,
        file_system: F,
    ) -> io::Result<Self> {
        Self::open_with_file_system(
            paths,
            data,
            cache_config(data.geometry, index_slots, options),
            file_system,
        )
    }

    pub const fn startup(&self) -> StartupMode {
        self.startup
    }

    pub fn runtime(&self) -> io::Result<&CacheRuntime> {
        self.runtime.as_ref().ok_or_else(closed_error)
    }

    #[cfg(test)]
    pub fn regions(&self) -> io::Result<&RegionStore> {
        Ok(self.runtime()?.regions())
    }

    /// Stop without producing a recovery image. The next open starts empty.
    pub fn close_fast(&mut self) -> io::Result<()> {
        self.close(false)
    }

    /// Freeze and publish one complete warm-restart image.
    pub fn close_warm(&mut self) -> io::Result<()> {
        self.close(true)
    }

    fn close(&mut self, warm: bool) -> io::Result<()> {
        let Some(runtime) = self.runtime.take() else {
            return Ok(());
        };
        let regions = Arc::clone(runtime.regions());
        let result = (|| {
            let stopped = runtime.shutdown(warm);
            drop(runtime);
            match stopped {
                Ok(ShutdownDisposition::Quiescent) => {}
                Ok(ShutdownDisposition::UnfencedWrite) => {
                    self.persistence.retain_data_lock();
                    let message = if warm {
                        regions.enter_miss_only();
                        "I/O engine could not fence an issued write; CLEAN rejected"
                    } else {
                        "I/O engine could not fence an issued write; lock retained"
                    };
                    return Err(io::Error::other(message));
                }
                Err(error) => {
                    regions.enter_miss_only();
                    return Err(error);
                }
            }
            if warm {
                let frozen = Arc::clone(&regions).freeze()?;
                let prepared = self.persistence.persist_frozen(&frozen)?;
                self.persistence.publish_clean(prepared)?;
            }
            Ok(())
        })();
        regions.release_index_backing();
        let unlock = self.persistence.release_exclusive();
        result.and(unlock)
    }
}

impl<F: FileSystem> Drop for CacheSession<F> {
    fn drop(&mut self) {
        let _ = self.close_fast();
    }
}

fn closed_error() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "cache session is closed")
}
