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
            let (mut regions, startup) = persistence.open_regions(index_slots, append_shards)?;
            regions.set_cache_policy(config.runtime().cache_policy);
            let regions = Arc::new(regions);
            let coordinator = persistence.publish_running_and_start_journal(&regions)?;
            let checkpoint = config.runtime().checkpoint;
            if startup == StartupMode::Warm && checkpoint.enabled {
                regions.start_background_warmer(checkpoint.max_bytes_per_second)?;
            }
            let runtime = match CacheRuntime::start(
                Arc::clone(&regions),
                persistence.data_superblock()?,
                persistence.clone_data_handles()?,
                config,
                Some(coordinator),
            ) {
                Ok(runtime) => runtime,
                Err(error) => {
                    regions.release_index_backing();
                    return Err(error);
                }
            };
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
        Self::for_test_with_options_and_file_system(
            paths,
            data,
            index_slots,
            RuntimeOptions::default(),
            file_system,
        )
    }

    #[cfg(test)]
    pub fn for_test_with_options_and_file_system(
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

    #[cfg(test)]
    pub fn data_superblock(&self) -> io::Result<DataSuperblock> {
        self.persistence.data_superblock()
    }

    #[cfg(test)]
    pub fn checkpoint_now(&self) -> io::Result<bool> {
        self.runtime()?.checkpoint_now()
    }

    /// Simulates an abrupt `SIGKILL` / OOM termination without running
    /// `close_fast` or `close_warm`, leaving the on-disk `RUNNING` state,
    /// active A/B checkpoint image, and `.journal` intact while cleanly
    /// stopping in-process worker threads and releasing OS file locks.
    #[cfg(test)]
    pub fn crash_without_close(self) {
        self.crash_without_close_and_inspect(|_| {});
    }

    /// Like [`Self::crash_without_close`], but invokes `inspect` on the
    /// quiescent [`RegionStore`] after all workers have joined and before
    /// releasing index backing and OS file locks.
    #[cfg(test)]
    pub fn crash_without_close_and_inspect<R>(
        mut self,
        inspect: impl FnOnce(&RegionStore) -> R,
    ) -> R {
        let result = if let Some(runtime) = self.runtime.take() {
            let regions = Arc::clone(runtime.regions());
            let _ = runtime.shutdown();
            drop(runtime);
            let result = inspect(&regions);
            regions.release_index_backing();
            Some(result)
        } else {
            None
        };
        let _ = self.persistence.release_exclusive();
        result.expect("crash_without_close_and_inspect requires an open session")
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
            let stopped = runtime.shutdown();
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
                let warm_result = (|| -> io::Result<()> {
                    let frozen = Arc::clone(&regions).freeze()?;
                    let prepared = self.persistence.persist_frozen(&frozen)?;
                    self.persistence.publish_clean(prepared)?;
                    Ok(())
                })();
                if let Err(error) = warm_result {
                    if !regions.is_healthy() || regions.is_index_rejected() {
                        let _ = self.persistence.invalidate_for_fast_close();
                    }
                    return Err(error);
                }
            } else {
                self.persistence.invalidate_for_fast_close()?;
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
