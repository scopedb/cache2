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

use std::collections::BTreeMap;
#[cfg(unix)]
use std::env;
use std::fs;
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
#[cfg(unix)]
use std::process::Command;
#[cfg(unix)]
use std::process::Stdio;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use tokio::runtime::Builder;
use tokio::runtime::Handle;
#[cfg(windows)]
use windows_sys::Win32::Foundation::ERROR_INVALID_USER_BUFFER;
#[cfg(windows)]
use windows_sys::Win32::Foundation::ERROR_NOT_ENOUGH_QUOTA;

use super::*;
use crate::ErrorKind;
use crate::ErrorOperation;
use crate::IoEngineOptions;
use crate::IoOutcome;
use crate::IoRole;
use crate::StatsOptions;
use crate::cache::runtime::CacheRead;
use crate::cache::session::CacheSession;
use crate::config::runtime::CachePolicy;
use crate::config::runtime::MAX_WRITE_FLUSH_THRESHOLD_BYTES;
use crate::config::runtime::PosixIoOptions;
use crate::config::runtime::ReadAdmission;
use crate::config::runtime::RuntimeOptions;
use crate::error::from_io;
use crate::fixtures::TestDirectory;
use crate::fixtures::assert_pending;
use crate::fixtures::eventually_admitted;
use crate::io::background::BackgroundIoAttempt;
use crate::io::background::IoRecovery;
use crate::io::engine::CACHE_IO_COMPLETION_TIMEOUT;
use crate::io::engine::IoEngine;
use crate::io::file::DataFileHandles;
use crate::io::file::FileIdentity;
#[cfg(unix)]
use crate::io::file::MAX_INTERRUPTED_RETRIES;
use crate::io::file::read_exact_file_at;
use crate::io::file::testing::FaultAction;
use crate::io::file::testing::FaultEvent;
use crate::io::file::testing::FaultFile;
use crate::io::file::testing::FaultHandle;
#[cfg(unix)]
use crate::io::file::testing::kill_process;
use crate::io::file::write_all_file_at;
use crate::managed_memory::ManagedMemory;
use crate::managed_memory::ManagedMemoryLimits;
use crate::region::RegionRotation;
use crate::region::RegionStageValue;
use crate::region::index::packed::IndexEntry;
use crate::region::index::packed::PackedLocation;
use crate::region::index::storage::IndexSlot;
use crate::region::index::storage::IndexSlotState;
use crate::region::index::storage::page_format::INDEX_IMAGE_SLOTS_PER_PAGE;
use crate::region::manager::RegionManager;
use crate::region::manager::RegionReclaimReceipt;
use crate::region::manager::ReinsertBudget;
use crate::region::reader::ReadCandidate;
use crate::region::reader::ReadCompletion;
use crate::region::reader::ReadDesc;
use crate::region::reader::describe_read;
use crate::region::record::RECORD_ALIGNMENT;
use crate::region::record::RECORD_HEADER_SIZE;
use crate::region::record::RecordHeader;
use crate::region::record::codec::hash_key;
use crate::region::record::codec::required_record_bytes;
use crate::region::recovery::DATA_REGION_AREA_OFFSET;
use crate::region::recovery::DataGeometry;
use crate::region::recovery::PersistentId;
use crate::region::staging::AppendStaging;
use crate::region::staging::StagedRecord;
use crate::simulation::Simulation;
use crate::simulation::for_each_seed;
use crate::snapshot::CacheSnapshot;
use crate::snapshot::DetailedCacheSnapshot;
use crate::snapshot::StartupMode;

impl<F: FileSystem> CacheSession<F> {
    fn put_value(&self, key: &[u8], value: &[u8]) -> io::Result<u64> {
        self.runtime()?.put(key, value)
    }

    fn get_value(&self, key: &[u8]) -> io::Result<Option<CacheRead>> {
        self.runtime()?.get(key)
    }

    async fn get_value_async(
        &self,
        key: &[u8],
        tokio_handle: &Handle,
    ) -> io::Result<Option<CacheRead>> {
        self.runtime()?.get_async(key, tokio_handle, None).await
    }

    pub fn drain(&self) -> io::Result<()> {
        self.runtime()?.drain()
    }

    pub fn snapshot(&self) -> io::Result<CacheSnapshot> {
        Ok(self.runtime()?.snapshot())
    }

    pub fn detailed_snapshot(&self) -> io::Result<DetailedCacheSnapshot> {
        self.runtime()?.detailed_snapshot()
    }
}

#[cfg(unix)]
#[test]
fn state_page_reads_stop_after_the_interrupted_retry_budget() {
    let directory = TestDirectory::new("region");
    let (state, faults) = FaultFile::open(&directory.paths.state).unwrap();
    state.set_len(STATE_FILE_SIZE as u64).unwrap();
    faults.arm(FaultEvent::Read, 1, FaultAction::ErrorAlways(libc::EINTR));

    let error = read_state_pages(&state).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::Interrupted);
    assert_eq!(
        faults
            .events()
            .iter()
            .filter(|event| **event == FaultEvent::Read)
            .count(),
        MAX_INTERRUPTED_RETRIES + 1
    );
}

#[derive(Clone)]
struct FaultFileSystem {
    io: FaultHandle,
}

impl FaultFileSystem {
    fn new() -> (Self, FaultHandle) {
        let io = FaultHandle::default();
        (Self { io: io.clone() }, io)
    }
}

impl FileSystem for FaultFileSystem {
    type File = FaultFile;

    fn open(&self, path: &Path, create: bool, mode: IoMode) -> io::Result<Self::File> {
        let file = OsFileSystem.open(path, create, mode)?;
        Ok(FaultFile::with_handle(file, self.io.clone()))
    }

    fn create_new(&self, path: &Path) -> io::Result<Self::File> {
        FaultFile::create_new_buffered_with_handle(path, self.io.clone())
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        let is_slot_image = path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.ends_with(".image.0") || name.ends_with(".image.1"));
        if is_slot_image {
            return self
                .io
                .inject(FaultEvent::RemoveImage, || OsFileSystem.remove_file(path));
        }
        OsFileSystem.remove_file(path)
    }

    fn rename(&self, source: &Path, destination: &Path) -> io::Result<()> {
        self.io.inject(FaultEvent::Rename, || {
            OsFileSystem.rename(source, destination)
        })
    }

    fn sync_parent(&self, path: &Path) -> io::Result<()> {
        self.io
            .inject(FaultEvent::SyncParent, || OsFileSystem.sync_parent(path))
    }
}

fn persistent_id(byte: u8) -> PersistentId {
    PersistentId::from_bytes([byte; 16]).unwrap()
}

fn test_data_superblock_with_regions(region_count: u32) -> DataSuperblock {
    let region_size = 2 * RECOVERY_PAGE_SIZE as u64;
    DataSuperblock {
        generation: 1,
        cache_uuid: persistent_id(1),
        data_identity: persistent_id(2),
        geometry: DataGeometry {
            data_file_len: DataGeometry::expected_file_len(region_size, region_count).unwrap(),
            region_size,
            region_count,
        },
        hash_seed: 3,
        storage_fingerprint: 4,
    }
}

fn test_data_superblock() -> DataSuperblock {
    test_data_superblock_with_regions(REGION_SHARDS + 1)
}

fn data_path_superblock() -> DataSuperblock {
    let region_size = 8 * 1024 * 1024;
    DataSuperblock {
        geometry: DataGeometry {
            data_file_len: DataGeometry::expected_file_len(region_size, REGION_SHARDS + 1).unwrap(),
            region_size,
            region_count: REGION_SHARDS + 1,
        },
        ..test_data_superblock()
    }
}

fn data_path_memory() -> ManagedMemory {
    ManagedMemory::try_new(ManagedMemoryLimits {
        memory_limit_bytes: 32 * 1024 * 1024,
        reserved_memory_bytes: 0,
    })
    .unwrap()
}

#[cfg(unix)]
#[test]
#[ignore = "extended recovery qualification; run with `cargo test --package cache2 --lib --all-features -- --ignored`"]
fn external_process_kill_recovery_contract() {
    const CHILD_CASE: &str = "CACHE2_CRASH_CHILD_CASE";
    const CHILD_ROOT: &str = "CACHE2_CRASH_CHILD_ROOT";

    if let Ok(case) = env::var(CHILD_CASE) {
        let root = PathBuf::from(env::var_os(CHILD_ROOT).expect("child root is set"));
        let paths = RegionPaths::new(
            root.join("data"),
            root.join("state"),
            root.join("recovery.image"),
        );
        run_crash_child(&case, paths);
    }

    for (case, expect_clean) in [
        ("open", false),
        ("write", false),
        ("drain", false),
        ("warm-data", false),
        ("warm-image", false),
        ("clean-state", true),
    ] {
        let directory = TestDirectory::new("region");
        let data = data_path_superblock();
        let mut initial = CacheSession::for_test(directory.paths.clone(), data, 4096).unwrap();
        eventually_admitted(|| initial.put_value(b"survivor", b"old"));
        initial.drain().unwrap();
        initial.close_warm().unwrap();

        let status = Command::new(env::current_exe().unwrap())
            .arg("--exact")
            .arg("region::persistence::tests::external_process_kill_recovery_contract")
            .arg("--ignored")
            .arg("--nocapture")
            .env(CHILD_CASE, case)
            .env(CHILD_ROOT, &directory.root)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert_eq!(
            status.signal(),
            Some(9),
            "crash case {case} did not SIGKILL"
        );

        let mut reopened = CacheSession::for_test(directory.paths.clone(), data, 4096).unwrap();
        assert_eq!(reopened.startup(), StartupMode::Warm, "{case}");
        if expect_clean {
            assert_eq!(
                reopened.get_value(b"survivor").unwrap().unwrap().value(),
                b"old",
                "{case}",
            );
        } else {
            // Crash recovery resets Active Regions from the previous image
            // while preserving all untouched Sealed Regions.
            assert!(reopened.get_value(b"survivor").unwrap().is_none(), "{case}");
        }
        reopened.close_fast().unwrap();
    }
}

#[cfg(unix)]
fn run_crash_child(case: &str, paths: RegionPaths) -> ! {
    let data = data_path_superblock();
    match case {
        "open" => {
            let _store = CacheSession::for_test(paths, data, 4096).unwrap();
            kill_process();
        }
        "write" | "drain" => {
            let session = CacheSession::for_test(paths, data, 4096).unwrap();
            eventually_admitted(|| session.put_value(b"replacement", b"new"));
            if case == "drain" {
                session.drain().unwrap();
            }
            kill_process();
        }
        "warm-data" | "warm-image" | "clean-state" => {
            let (file_system, faults) = FaultFileSystem::new();
            let mut session =
                CacheSession::for_test_with_file_system(paths, data, 4096, file_system).unwrap();
            let point = match case {
                "warm-data" => SyncPoint::WarmData,
                "warm-image" => SyncPoint::RecoveryImage,
                "clean-state" => SyncPoint::CleanState,
                _ => unreachable!(),
            };
            faults.arm(FaultEvent::Sync(point), 1, FaultAction::KillAfter);
            let _ = session.close_warm();
            panic!("crash fault did not terminate the child");
        }
        _ => panic!("unknown crash child case: {case}"),
    }
}

fn production_data_superblock(region_size: u64) -> DataSuperblock {
    let region_count = REGION_SHARDS + 1;
    DataSuperblock {
        generation: 1,
        cache_uuid: persistent_id(21),
        data_identity: persistent_id(22),
        geometry: DataGeometry {
            data_file_len: DataGeometry::expected_file_len(region_size, region_count).unwrap(),
            region_size,
            region_count,
        },
        hash_seed: 23,
        storage_fingerprint: 24,
    }
}

fn key_for_shard(data: DataSuperblock, shard: u64, ordinal: u64) -> Vec<u8> {
    for attempt in 0_u64..10_000 {
        let key = format!("shard-{shard}-object-{ordinal}-{attempt}").into_bytes();
        if hash_key(data.hash_seed, &key) % u64::from(REGION_SHARDS) == shard {
            return key;
        }
    }
    panic!("could not find a deterministic key for shard {shard}");
}

#[test]
fn configured_read_wait_is_bounded_and_cancel_safe() {
    let directory = TestDirectory::new("region");
    let data = production_data_superblock(512 * 1024);
    let runtime_options = RuntimeOptions {
        io_engine: IoEngineOptions::Posix(PosixIoOptions {
            read_workers: 2,
            write_workers: 4,
            reclaim_workers: 1,
        }),
        l1_capacity_bytes: 0,
        stats: StatsOptions {
            activity_counters: true,
            ..Default::default()
        },
        read_admission: ReadAdmission::Wait {
            timeout: Duration::from_millis(30),
            max_waiters: Some(1),
        },
        ..RuntimeOptions::default()
    };
    let mut session =
        CacheSession::for_test_with_options(directory.paths.clone(), data, 4096, runtime_options)
            .unwrap();
    let tokio_runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap();
    eventually_admitted(|| session.put_value(b"queued-read", b"local-value"));
    session.drain().unwrap();
    let runtime = session.runtime().unwrap().clone();
    let mut slots: Vec<_> = (0..2)
        .map(|_| runtime.reserve_read_slot_for_test())
        .collect();
    tokio_runtime.block_on(async {
        let mut cancelled =
            Box::pin(session.get_value_async(b"queued-read", tokio_runtime.handle()));
        assert_pending(
            cancelled.as_mut(),
            "saturated read must enter the wait queue",
        )
        .await;
        drop(cancelled);
    });
    let value = tokio_runtime.block_on(async {
        let mut waiting = Box::pin(session.get_value_async(b"queued-read", tokio_runtime.handle()));
        assert_pending(
            waiting.as_mut(),
            "a cancelled read must release its wait-queue permit",
        )
        .await;
        drop(slots.pop().unwrap());
        waiting.await.unwrap().unwrap()
    });
    drop(slots);
    assert_eq!(value.value(), b"local-value");
    drop(value);
    let blocked: Vec<_> = (0..2)
        .map(|_| runtime.reserve_read_slot_for_test())
        .collect();
    tokio_runtime.block_on(async {
        let mut waiting = Box::pin(session.get_value_async(b"queued-read", tokio_runtime.handle()));
        assert_pending(
            waiting.as_mut(),
            "saturated read must enter the bounded wait queue",
        )
        .await;
        let queue_full = match session
            .get_value_async(b"queued-read", tokio_runtime.handle())
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("a second saturated read must not enter a full wait queue"),
        };
        assert_eq!(queue_full.kind(), io::ErrorKind::WouldBlock);
        let timed_out = match waiting.await {
            Err(error) => error,
            Ok(_) => panic!("a queued read must honor its configured deadline"),
        };
        assert_eq!(timed_out.kind(), io::ErrorKind::TimedOut);
    });
    drop(blocked);
    let snapshot = session.snapshot().unwrap();
    assert_eq!(snapshot.l2_read_overloads, 2);
    assert!(snapshot.l2_read_wait_ns > 0);
    session.close_fast().unwrap();
}

#[tokio::test]
async fn queued_read_can_follow_a_recycled_region_once() {
    for cache_policy in [CachePolicy::LowLatency, CachePolicy::HighHitRate] {
        let directory = TestDirectory::new("queued-reuse");
        let data = test_data_superblock_with_regions(4);
        let options = RuntimeOptions {
            append_shards: 1,
            cache_policy,
            l1_capacity_bytes: 0,
            io_engine: IoEngineOptions::Posix(PosixIoOptions {
                read_workers: 1,
                ..PosixIoOptions::default()
            }),
            read_admission: ReadAdmission::Wait {
                timeout: Duration::from_secs(5),
                max_waiters: Some(1),
            },
            stats: StatsOptions {
                activity_counters: true,
                io_latency: true,
                ..Default::default()
            },
            ..RuntimeOptions::default()
        };
        let mut session =
            CacheSession::for_test_with_options(directory.paths.clone(), data, 64, options)
                .unwrap();
        let runtime = session.runtime().unwrap();
        let key = b"recycled";
        let fill = |version| {
            let value = [version; 6000];
            eventually_admitted(|| runtime.put_l2(key, &value));
            runtime.drain().unwrap();
        };
        fill(0);
        let held = runtime.reserve_read_slot_for_test();
        let handle = Handle::current();
        let mut waiting = Box::pin(runtime.get_async(key, &handle, None));
        assert_pending(waiting.as_mut(), "read must capture its original candidate").await;

        // Each record occupies a separate Region. Turn over the entire FIFO
        // while the descriptor is queued so the first read sees reused bytes.
        for version in 1..=6 {
            fill(version);
        }
        drop(held);
        let result = waiting.await.unwrap();
        let snapshot = runtime.snapshot();
        let reads = runtime
            .stats_recorder()
            .io_snapshot()
            .into_iter()
            .find(|row| row.role == IoRole::Read && row.outcome == IoOutcome::Completed)
            .unwrap()
            .latency
            .count;
        if cache_policy == CachePolicy::HighHitRate {
            assert_eq!(result.unwrap().value(), &[6; 6000]);
            assert_eq!(reads, 2);
        } else {
            assert!(result.is_none());
            assert_eq!(reads, 1);
        }
        assert_eq!(snapshot.l1_misses, 1);
        assert_eq!(snapshot.l2_hits + snapshot.l2_misses, 1);
        session.close_fast().unwrap();
    }
}

#[test]
fn queued_l2_read_does_not_pin_warm_close() {
    let directory = TestDirectory::new("region");
    let data = production_data_superblock(512 * 1024);
    let runtime_options = RuntimeOptions {
        io_engine: IoEngineOptions::Posix(PosixIoOptions {
            read_workers: 1,
            write_workers: 4,
            reclaim_workers: 1,
        }),
        l1_capacity_bytes: 0,
        read_admission: ReadAdmission::Wait {
            timeout: Duration::from_secs(1),
            max_waiters: None,
        },
        ..RuntimeOptions::default()
    };
    let mut session = CacheSession::for_test_with_options(
        directory.paths.clone(),
        data,
        4096,
        runtime_options.clone(),
    )
    .unwrap();
    let tokio_runtime = Builder::new_current_thread().enable_time().build().unwrap();
    eventually_admitted(|| session.put_value(b"queued-close", b"value"));
    session.drain().unwrap();
    let runtime = session.runtime().unwrap().clone();
    let slot = runtime.reserve_read_slot_for_test();

    tokio_runtime.block_on(async {
        let mut waiting =
            Box::pin(runtime.get_async(b"queued-close", tokio_runtime.handle(), None));
        assert_pending(waiting.as_mut(), "saturated read must enter the wait queue").await;

        session.close_warm().unwrap();
        drop(slot);
        let error = match waiting.await {
            Ok(_) => panic!("queued read must stop after warm close"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
    });

    let mut reopened =
        CacheSession::for_test_with_options(directory.paths.clone(), data, 4096, runtime_options)
            .unwrap();
    assert_eq!(reopened.startup(), StartupMode::Warm);
    reopened.close_fast().unwrap();
}

#[test]
fn cache_runtime_reads_mixed_chunks_rotates_and_warm_recovers() {
    let directory = TestDirectory::new("region");
    let data = production_data_superblock(512 * 1024);
    let runtime_options = RuntimeOptions {
        l1_capacity_bytes: 0,
        stats: StatsOptions {
            activity_counters: true,
            ..Default::default()
        },
        ..RuntimeOptions::default()
    };
    let mut session =
        CacheSession::for_test_with_options(directory.paths.clone(), data, 4096, runtime_options)
            .unwrap();

    let mixed = [16 * 1024, 64 * 1024, 128 * 1024, 256 * 1024];
    let mut expected = Vec::new();
    for (ordinal, size) in mixed.into_iter().enumerate() {
        let key = key_for_shard(data, ordinal as u64, ordinal as u64);
        let value = vec![(ordinal as u8) + 1; size];
        eventually_admitted(|| session.put_value(&key, &value));
        expected.push((key, value));
    }
    session.drain().unwrap();
    for (key, value) in &expected {
        assert_eq!(session.get_value(key).unwrap().unwrap().value(), value);
        assert_eq!(session.get_value(key).unwrap().unwrap().value(), value);
    }

    // A 256 KiB record leaves insufficient room for another same-shard
    // record in this test geometry. Repeated writes therefore consume the
    // free Region and then exercise reclaim-before-reuse. With one spare
    // Region, only the newest same-shard record is guaranteed to survive.
    let rotation_value = vec![0xa5; 256 * 1024];
    let mut recent = Vec::new();
    let rotations_before = session.detailed_snapshot().unwrap().region.rotations;
    for ordinal in 0..32 {
        let key = key_for_shard(data, 0, 100 + ordinal);
        eventually_admitted(|| session.put_value(&key, &rotation_value));
        session.drain().unwrap();
        recent.push(key);
    }
    assert_eq!(
        session.detailed_snapshot().unwrap().region.rotations - rotations_before,
        31,
        "one full-Region signal must cause exactly one rotation"
    );
    for key in recent.iter().rev().take(1) {
        assert_eq!(
            session.get_value(key).unwrap().unwrap().value(),
            rotation_value
        );
    }

    let retained_hits: Vec<_> = (0..129)
        .map(|_| session.get_value(recent.last().unwrap()).unwrap().unwrap())
        .collect();
    assert!(
        retained_hits
            .iter()
            .all(|hit| hit.value() == rotation_value)
    );
    assert!(
        session.get_value(b"definite-index-miss").unwrap().is_none(),
        "an index miss must not acquire a retained-hit buffer"
    );

    // Retained zero-copy hits own their transient aligned allocations, but
    // cannot pin the runtime operation barrier or prevent a warm shutdown.
    let runtime = session.runtime().unwrap().clone();
    session.close_warm().unwrap();
    // Returning a Region to the free queue precedes its counter updates.
    // Join the workers before comparing independently sampled counters.
    let detailed = runtime.detailed_snapshot().unwrap();
    drop(runtime);
    assert_eq!(detailed.region.reclaiming_region_count, 0);
    assert!(detailed.summary.region_rotations > 0);
    let reclaim = detailed.summary.reclaim;
    assert!(reclaim.regions > 0);
    assert!(reclaim.bytes_read > 0);
    assert!(reclaim.records_scanned > 0);
    assert!(reclaim.index_entries_removed <= reclaim.records_scanned);
    // The explicit drain may fence the optional reinsertion before its
    // reclaimer enters the mutation gate. Heat classification must still
    // offer the candidate, while either admission or a bounded skip is a
    // valid best-effort outcome.
    assert!(
        reclaim.reinsert_records + reclaim.reinsert_skipped > 0,
        "{reclaim:?}"
    );
    assert_eq!(reclaim.reinsert_bytes == 0, reclaim.reinsert_records == 0);
    assert!(reclaim.reinsert_bytes.saturating_mul(8) <= reclaim.bytes_read);
    assert_eq!(retained_hits[0].value(), rotation_value);
    drop(retained_hits);
    let mut recovered = CacheSession::for_test(directory.paths.clone(), data, 4096).unwrap();
    assert_eq!(recovered.startup(), StartupMode::Warm);
    assert_eq!(
        recovered
            .get_value(recent.last().unwrap())
            .unwrap()
            .unwrap()
            .value(),
        rotation_value
    );
    recovered.close_fast().unwrap();
}

#[test]
fn poisoned_runtime_gates_stop_workers_and_reject_warm_close() {
    for case in ["shard", "index"] {
        let directory = TestDirectory::new("region");
        let data = production_data_superblock(512 * 1024);
        let runtime_options = RuntimeOptions {
            io_engine: IoEngineOptions::Posix(PosixIoOptions {
                read_workers: 1,
                write_workers: 1,
                reclaim_workers: 1,
            }),
            l1_capacity_bytes: 0,
            managed_memory_limit_bytes: 32 * 1024 * 1024,
            write_flush_threshold_bytes: 128 * 1024,
            ..RuntimeOptions::default()
        };
        let mut session = CacheSession::for_test_with_options(
            directory.paths.clone(),
            data,
            4096,
            runtime_options.clone(),
        )
        .unwrap();

        let runtime = session.regions().unwrap();
        match case {
            "shard" => session.runtime().unwrap().poison_append_worker_for_test(0),
            "index" => runtime.index.storage().poison_hash_partition_for_test(0),
            _ => unreachable!(),
        }
        let error = session.close_warm().unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{case}");

        let mut reopened = CacheSession::for_test_with_options(
            directory.paths.clone(),
            data,
            4096,
            runtime_options,
        )
        .unwrap();
        assert_eq!(reopened.startup(), StartupMode::Cold, "{case}");
        reopened.close_fast().unwrap();
    }
}

#[test]
fn fresh_metadata_assigns_four_active_shards_and_a_free_victim() {
    let data = test_data_superblock();
    let metadata = empty_region_metadata(data, 64, REGION_SHARDS).unwrap();
    let shards = usize::try_from(REGION_SHARDS).unwrap();

    assert_eq!(metadata.root.shard_count, REGION_SHARDS);
    assert_eq!(metadata.root.active_region_count, REGION_SHARDS);
    assert_eq!(metadata.root.free_region_count, 1);
    assert_eq!(metadata.root.max_seqno, u64::from(REGION_SHARDS));
    for shard_id in 0..REGION_SHARDS {
        let region = metadata.regions[usize::try_from(shard_id).unwrap()];
        assert_eq!(region.state, RegionState::Active);
        assert_eq!(region.queue_ordinal, shard_id);
        assert_eq!(region.created_seqno, u64::from(shard_id) + 1);
    }
    let free = metadata.regions[shards];
    assert_eq!(free.state, RegionState::Free);
    assert_eq!(free.queue_ordinal, 0);

    let manager = RegionManager::from_metadata(metadata).unwrap();
    assert_eq!(manager.active_regions(), &[0, 1, 2, 3]);
    assert_eq!(
        manager.free_regions().iter().copied().collect::<Vec<_>>(),
        vec![4]
    );
    assert_eq!(manager.next_seqno(), 5);
}

#[test]
fn four_tib_region_metadata_round_trips_into_runtime_authority() {
    const CAPACITY_BYTES: u64 = 4 * 1024 * 1024 * 1024 * 1024;
    const INDEX_SLOTS: usize = 512 * 1024 * 1024;
    const REGION_SIZE: u64 = 32 * 1024 * 1024;
    const REGION_COUNT: u32 = (CAPACITY_BYTES / REGION_SIZE) as u32;

    let mut data = test_data_superblock_with_regions(REGION_COUNT);
    data.geometry.region_size = REGION_SIZE;
    data.geometry.data_file_len =
        DataGeometry::expected_file_len(REGION_SIZE, REGION_COUNT).unwrap();
    let metadata = empty_region_metadata(data, INDEX_SLOTS, REGION_SHARDS).unwrap();
    let encoded = metadata.encode().unwrap();
    assert_eq!(encoded.len() as u64, metadata.encoded_len().unwrap());

    let recovered = RegionMetadata::decode(&encoded).unwrap();
    let manager = RegionManager::from_metadata(recovered).unwrap();
    let snapshot = manager.region_snapshot().unwrap();
    assert_eq!(snapshot.capacity_bytes, CAPACITY_BYTES);
    assert_eq!(snapshot.active_region_count, REGION_SHARDS);
    assert_eq!(snapshot.free_region_count, REGION_COUNT - REGION_SHARDS);
    assert_eq!(snapshot.sealed_region_count, 0);
    assert_eq!(manager.next_seqno(), u64::from(REGION_SHARDS) + 1);
}

fn foreground_stage_fixture() -> (DataSuperblock, Arc<RegionStore>, AppendStaging) {
    let data = data_path_superblock();
    let regions = RegionStore::from_recovery(
        PartitionedIndexStorage::anonymous(64).unwrap(),
        empty_region_metadata(data, 64, REGION_SHARDS).unwrap(),
    )
    .unwrap();
    let managed_memory = data_path_memory();
    let staging = AppendStaging::try_new(
        1,
        MAX_WRITE_FLUSH_THRESHOLD_BYTES,
        data.geometry.region_size,
        &managed_memory,
    )
    .unwrap();
    (data, Arc::new(regions), staging)
}

#[test]
fn persistent_index_contention_is_a_bounded_miss_without_disabling_reads() {
    let (_, mut regions, _staging) = foreground_stage_fixture();
    Arc::get_mut(&mut regions)
        .unwrap()
        .set_cache_policy(CachePolicy::HighHitRate);
    let hash = 23;
    let entry = IndexEntry {
        location: PackedLocation::new(0, 0, 64).unwrap(),
    };
    regions.index.upsert(hash, entry).unwrap();
    let held = regions.index.storage().write_hash_partition(hash).unwrap();
    assert!(regions.begin_point_read(hash).is_none());
    drop(held);
    assert_eq!(regions.begin_point_read(hash).unwrap().entry, entry);
}

#[test]
fn foreground_stage_bypasses_busy_manager_without_consuming_a_sequence() {
    let (data, regions, staging) = foreground_stage_fixture();
    let manager = regions.manager.state.lock().unwrap();
    let next_seqno = manager.next_seqno();
    let hash = hash_key(data.hash_seed, b"key");
    let record_bytes = required_record_bytes(b"key".len(), b"value".len()).unwrap();

    assert_eq!(
        regions
            .try_stage_value(&staging, 0, hash, record_bytes, b"key", b"value")
            .unwrap(),
        RegionStageValue::Contended
    );
    assert_eq!(manager.next_seqno(), next_seqno);
}

#[test]
fn foreground_stage_rejects_busy_shard_without_reserving_then_stages_once() {
    let (data, regions, staging) = foreground_stage_fixture();
    let next_seqno = regions.manager.state.lock().unwrap().next_seqno();
    let mutation = regions.append_gates[0].lock().unwrap();
    let hash = hash_key(data.hash_seed, b"key");
    let record_bytes = required_record_bytes(b"key".len(), b"value".len()).unwrap();
    let (sender, receiver) = mpsc::sync_channel(1);
    let writer_regions = Arc::clone(&regions);
    let writer = thread::spawn(move || {
        let result =
            writer_regions.try_stage_value(&staging, 0, hash, record_bytes, b"key", b"value");
        sender.send((result, staging)).unwrap();
    });

    let early = receiver.recv_timeout(Duration::from_secs(1));
    drop(mutation);
    writer.join().unwrap();
    let (result, staging) = early.expect("a busy shard must reject without waiting for its lock");
    assert!(matches!(result.unwrap(), RegionStageValue::Contended));
    assert_eq!(
        regions.manager.state.lock().unwrap().next_seqno(),
        next_seqno
    );
    assert!(staging.shard_fill_snapshot(0).unwrap().is_none());

    let staged = regions
        .try_stage_value(&staging, 0, hash, record_bytes, b"key", b"value")
        .unwrap();
    assert!(matches!(
        staged,
        RegionStageValue::Staged { seqno, .. } if seqno == next_seqno
    ));
    assert_eq!(
        regions.manager.state.lock().unwrap().next_seqno(),
        next_seqno + 1
    );
}

#[test]
fn completed_record_publication_does_not_enter_region_manager() {
    let data = data_path_superblock();
    let regions = RegionStore::from_recovery(
        PartitionedIndexStorage::anonymous(64).unwrap(),
        empty_region_metadata(data, 64, REGION_SHARDS).unwrap(),
    )
    .unwrap();
    let regions = Arc::new(regions);
    let manager = regions.manager.state.lock().unwrap();
    let record = StagedRecord::new(
        7,
        IndexEntry {
            location: PackedLocation::new(0, 0, 64).unwrap(),
        },
        1,
    );
    let (sender, receiver) = mpsc::sync_channel(1);
    let publisher_regions = Arc::clone(&regions);
    let publisher = thread::spawn(move || {
        sender
            .send(publisher_regions.publish_completed_records(&[record]))
            .unwrap();
    });

    let published = receiver.recv_timeout(Duration::from_secs(1));
    drop(manager);
    publisher.join().unwrap();
    published.unwrap().unwrap();
    assert_eq!(regions.lookup_snapshot(7), Some(record.entry()));
}

#[test]
fn completed_owned_span_publishes_index_without_a_steady_state_sync() {
    let data = data_path_superblock();
    let index_slots = INDEX_IMAGE_SLOTS_PER_PAGE * 4;
    let regions = RegionStore::from_recovery(
        PartitionedIndexStorage::anonymous(index_slots).unwrap(),
        empty_region_metadata(data, index_slots, REGION_SHARDS).unwrap(),
    )
    .unwrap();
    let managed_memory = data_path_memory();
    let staging = AppendStaging::try_new(
        1,
        MAX_WRITE_FLUSH_THRESHOLD_BYTES,
        data.geometry.region_size,
        &managed_memory,
    )
    .unwrap();
    let directory = TestDirectory::new("region");
    let (file, faults) = FaultFile::open(&directory.paths.data).unwrap();
    file.set_len(data.geometry.data_file_len).unwrap();
    let engine = IoEngine::for_test(Arc::new(file), 2).unwrap();
    let value = vec![0x5a; 16 * 1024];
    let mut first = None;
    let mut last = None;
    let mut staged_records = 0_u64;
    loop {
        let key = format!("file/chunk/{staged_records:04}");
        let hash = hash_key(data.hash_seed, key.as_bytes());
        let record_bytes = required_record_bytes(key.len(), value.len()).unwrap();
        match regions
            .try_stage_value(&staging, 0, hash, record_bytes, key.as_bytes(), &value)
            .unwrap()
        {
            RegionStageValue::Staged { seqno, .. } => {
                if first.is_none() {
                    first = Some((key.clone(), hash, seqno));
                }
                last = Some((key, hash, seqno));
                staged_records += 1;
            }
            RegionStageValue::NeedsFlush => break,
            outcome => panic!("unexpected staging outcome: {outcome:?}"),
        }
    }
    let (first_key, first_hash, _first_seqno) =
        first.expect("4 MiB span must contain target-size records");
    let (last_key, last_hash, last_seqno) = last.expect("4 MiB span must retain its final record");
    assert!(staged_records > 240);
    assert_eq!(regions.lookup_snapshot(first_hash), None);

    let published = regions
        .flush_staging_shard(
            &staging,
            &engine,
            0,
            BackgroundIoAttempt::new(&IoRecovery::new(Some(Duration::ZERO)), None),
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        (published.end_offset - published.start_offset) % RECOVERY_PAGE_SIZE as u64,
        0
    );
    let Some(entry) = regions.lookup_snapshot(first_hash) else {
        panic!("completed first record must be published");
    };
    let first_exact = PackedLocation::new(
        entry.location.region_id(),
        entry.location.offset(),
        required_record_bytes(first_key.len(), value.len()).unwrap(),
    )
    .unwrap();
    assert!(entry.location.index_equivalent(first_exact));
    assert_ne!(entry.location.record_len() % RECOVERY_PAGE_SIZE as u32, 0);
    let Some(last_entry) = regions.lookup_snapshot(last_hash) else {
        panic!("completed final record must be published");
    };
    assert!(
        last_entry.location.record_len()
            > required_record_bytes(last_key.len(), value.len()).unwrap()
    );
    let last_exact_len =
        u32::try_from(published.end_offset - u64::from(last_entry.location.offset())).unwrap();
    let last_exact = PackedLocation::new(
        last_entry.location.region_id(),
        last_entry.location.offset(),
        last_exact_len,
    )
    .unwrap();
    assert!(last_entry.location.index_equivalent(last_exact));
    let read = regions
        .begin_point_read(first_hash)
        .expect("completed entry must yield a Region read candidate");
    assert_eq!(read.entry, entry);

    let last_read = regions
        .begin_point_read(last_hash)
        .expect("completed final entry must yield a Region read candidate");
    let read_buffer_bytes = describe_read(data.geometry, last_hash, last_read, true)
        .unwrap()
        .read_len;
    let memory_before_read = managed_memory.snapshot().current_bytes;
    let hit = regions
        .read_value(
            &engine,
            managed_memory.try_read_buffer(read_buffer_bytes).unwrap(),
            data.hash_seed,
            last_key.as_bytes(),
        )
        .unwrap()
        .expect("completed record must validate as a disk hit");
    assert_eq!(hit.value(), value);
    assert_eq!(hit.seqno(), last_seqno);
    drop(hit);
    assert_eq!(managed_memory.snapshot().current_bytes, memory_before_read);

    assert_eq!(
        faults.events(),
        vec![FaultEvent::Write(WritePoint::Record), FaultEvent::Read]
    );
    assert_eq!(engine.stats().requests.requests_submitted, 2);
    assert_eq!(engine.stats().requests.requests_succeeded, 2);
    engine.shutdown().unwrap();
}

#[test]
fn reclaim_validates_payload_before_staging_and_counts_rewrites() {
    let key = b"retained-reclaim";
    for (value_len, corrupt_byte, payload_eligible, budget_skips) in [
        (16 * 1024 + 7, None, true, 0),
        (16 * 1024 + 7, Some(0), false, 0),
        (16 * 1024 + 7, Some(key.len()), false, 0),
        (64 * 1024, None, false, 1),
        (64 * 1024, Some(key.len()), false, 0),
    ] {
        // Exercise each payload with an accepting, rejecting, and disabled sink.
        for (budget, sink_accepts) in [
            (ReinsertBudget::Standard, true),
            (ReinsertBudget::Expanded, true),
            (ReinsertBudget::Standard, false),
            (ReinsertBudget::Disabled, false),
        ] {
            let accepting_reinserts = budget != ReinsertBudget::Disabled;
            let expanded = budget == ReinsertBudget::Expanded;
            let payload_eligible = payload_eligible || (expanded && corrupt_byte.is_none());
            let budget_skips = if expanded { 0 } else { budget_skips };
            let reinserted = accepting_reinserts && sink_accepts && payload_eligible;
            let (data, regions, staging) = foreground_stage_fixture();
            let value = vec![0xa7; value_len];
            let cold_key = b"cold-reclaim";
            let cold_value = vec![0x31; 224 * 1024];
            let cold_len =
                required_record_bytes(cold_key.len(), cold_value.len()).unwrap() as usize;
            let rewrite_bytes = required_record_bytes(key.len(), value.len()).unwrap();
            let used = (cold_len + rewrite_bytes as usize).next_multiple_of(RECOVERY_PAGE_SIZE);
            let mut bytes = vec![0_u8; used];
            // Model an already-read source prefix. Region selection and release are
            // covered separately; this test exercises scanning through staged I/O.
            let receipt = RegionReclaimReceipt {
                region_id: 1,
                created_seqno: 2,
                used_offset: used as u64,
                physical_record_count: 2,
            };
            for (offset, length, key, value, seqno) in [
                (0, cold_len, &cold_key[..], &cold_value[..], 2),
                (cold_len, used - cold_len, &key[..], &value[..], 3),
            ] {
                let payload = [key, value].concat();
                let header = RecordHeader {
                    key_len: key.len() as u16,
                    value_len: value.len() as u32,
                    seqno,
                    key_hash: hash_key(data.hash_seed, key),
                    payload_crc: crc_fast::crc32_iscsi(&payload),
                    region_generation: receipt.created_seqno,
                    record_len: length as u32,
                };
                bytes[offset..offset + RECORD_HEADER_SIZE].copy_from_slice(&header.encode());
                bytes[offset + RECORD_HEADER_SIZE..offset + RECORD_HEADER_SIZE + payload.len()]
                    .copy_from_slice(&payload);
                regions
                    .index
                    .upsert(
                        header.key_hash,
                        IndexEntry {
                            location: PackedLocation::new(
                                receipt.region_id,
                                offset as u32,
                                length as u32,
                            )
                            .unwrap(),
                        },
                    )
                    .unwrap();
            }
            let hash = hash_key(data.hash_seed, key);
            assert!(regions.begin_point_read(hash).is_some());
            assert!(regions.begin_point_read(hash).is_some());
            let previous = regions.lookup_snapshot(hash);
            if let Some(corrupt_byte) = corrupt_byte {
                bytes[cold_len + RECORD_HEADER_SIZE + corrupt_byte] ^= 1;
            }
            let mut offered = 0;
            let stats = regions
                .scan_reclaim(receipt, &bytes, budget, |record| {
                    offered += 1;
                    assert!(
                        payload_eligible,
                        "invalid or over-budget payload reached staging"
                    );
                    if !sink_accepts {
                        return Ok(false);
                    }
                    assert!(matches!(
                        regions.try_stage_reinsert(&staging, 0, record)?,
                        RegionStageValue::Staged { seqno, .. } if seqno > 3
                    ));
                    Ok(true)
                })
                .unwrap();
            assert_eq!(
                offered,
                usize::from(accepting_reinserts && payload_eligible)
            );
            assert_eq!(stats.bytes_read, receipt.used_offset);
            assert_eq!(stats.records_scanned, 2);
            assert_eq!(stats.records_removed, 2 - u64::from(reinserted));
            assert_eq!(stats.reinsert_records, u64::from(reinserted));
            assert_eq!(
                stats.reinsert_bytes,
                u64::from(reinserted) * u64::from(rewrite_bytes)
            );
            assert_eq!(stats.reinsert_skipped, u64::from(!reinserted));
            assert_eq!(stats.reinsert_budget_skipped, budget_skips);
            if !reinserted {
                assert_eq!(regions.lookup_snapshot(hash), None);
                assert!(staging.shard_fill_snapshot(0).unwrap().is_none());
                continue;
            }
            assert_eq!(regions.lookup_snapshot(hash), previous);
            assert!(
                used - cold_len > rewrite_bytes as usize,
                "source has flush padding"
            );
            // Destroy the source before I/O: staging must own the validated bytes.
            bytes.fill(0xcc);
            drop(bytes);
            let directory = TestDirectory::new("region");
            let (file, _) = FaultFile::open(&directory.paths.data).unwrap();
            file.set_len(data.geometry.data_file_len).unwrap();
            let engine = IoEngine::for_test(Arc::new(file), 1).unwrap();
            regions
                .flush_staging_shard(
                    &staging,
                    &engine,
                    0,
                    BackgroundIoAttempt::new(&IoRecovery::new(Some(Duration::ZERO)), None),
                )
                .unwrap()
                .unwrap();
            let current = regions.begin_point_read(hash).unwrap();
            assert_ne!(current.region_generation, receipt.created_seqno);
            let desc = describe_read(data.geometry, hash, current, false).unwrap();
            let memory = data_path_memory();
            let hit = regions
                .read_value_from_desc(
                    &engine,
                    engine.try_reserve_read().unwrap(),
                    memory.try_read_buffer(desc.read_len).unwrap(),
                    desc,
                    key,
                )
                .unwrap()
                .unwrap();
            assert_eq!(hit.value(), value);
            assert_eq!(hit.seqno(), 3);
            engine.shutdown().unwrap();
        }
    }
}

#[test]
fn read_availability_errors_do_not_latch_miss_only() {
    let data = data_path_superblock();
    let regions = RegionStore::from_recovery(
        PartitionedIndexStorage::anonymous(64).unwrap(),
        empty_region_metadata(data, 64, REGION_SHARDS).unwrap(),
    )
    .unwrap();
    let entry = IndexEntry {
        location: PackedLocation::new(0, 0, 64).unwrap(),
    };

    for kind in [
        io::ErrorKind::OutOfMemory,
        io::ErrorKind::WouldBlock,
        io::ErrorKind::TimedOut,
        io::ErrorKind::Interrupted,
        io::ErrorKind::BrokenPipe,
    ] {
        let completion = ReadCompletion {
            desc: ReadDesc {
                hash: 7,
                entry,
                region_generation: 1,
                absolute: DATA_REGION_AREA_OFFSET,
                read_len: 64,
                record_range: 0..64,
            },
            result: Err(io::Error::new(kind, "injected read availability error")),
        };
        let Err(error) = regions.finish_value_read(completion, b"key") else {
            panic!("injected read availability error unexpectedly succeeded");
        };
        assert_eq!(error.kind(), kind);
        assert!(regions.is_healthy(), "{kind:?}");
    }
}

#[test]
fn same_hash_candidate_requires_full_key() {
    let data = data_path_superblock();
    let regions = RegionStore::from_recovery(
        PartitionedIndexStorage::anonymous(64).unwrap(),
        empty_region_metadata(data, 64, REGION_SHARDS).unwrap(),
    )
    .unwrap();
    let managed_memory = data_path_memory();
    let staging = AppendStaging::try_new(
        1,
        MAX_WRITE_FLUSH_THRESHOLD_BYTES,
        data.geometry.region_size,
        &managed_memory,
    )
    .unwrap();
    let directory = TestDirectory::new("region");
    let (file, _) = FaultFile::open(&directory.paths.data).unwrap();
    file.set_len(data.geometry.data_file_len).unwrap();
    let engine = IoEngine::for_test(Arc::new(file), 1).unwrap();
    let owner_key = b"collision-owner";
    let foreign_key = b"collision-foreign";
    let value = b"owner-value-must-not-leak";
    let owner_hash = hash_key(data.hash_seed, owner_key);
    let owner_record_bytes = required_record_bytes(owner_key.len(), value.len()).unwrap();
    let RegionStageValue::Staged { .. } = regions
        .try_stage_value(
            &staging,
            0,
            owner_hash,
            owner_record_bytes,
            owner_key,
            value,
        )
        .unwrap()
    else {
        panic!("collision owner must stage");
    };
    regions
        .flush_staging_shard(
            &staging,
            &engine,
            0,
            BackgroundIoAttempt::new(&IoRecovery::new(Some(Duration::ZERO)), None),
        )
        .unwrap()
        .expect("collision owner must publish");

    let Some(entry) = regions.lookup_snapshot(owner_hash) else {
        panic!("collision owner must be indexed after publication");
    };
    let read_buffer_bytes =
        (entry.location.record_len() as usize).div_ceil(RECOVERY_PAGE_SIZE) * RECOVERY_PAGE_SIZE;
    let memory_before_read = managed_memory.snapshot().current_bytes;
    let read_buffer = managed_memory.try_read_buffer(read_buffer_bytes).unwrap();
    let entry = regions
        .begin_point_read(owner_hash)
        .expect("hash lookup must return the collision candidate");
    let desc = describe_read(data.geometry, owner_hash, entry, true).unwrap();

    // Supplying a different key after the hash lookup precisely models a
    // 64-bit collision at the L2 record-validation boundary.
    assert!(
        regions
            .read_value_from_desc(
                &engine,
                engine.try_reserve_read().unwrap(),
                read_buffer,
                desc,
                foreign_key,
            )
            .unwrap()
            .is_none()
    );
    assert!(regions.health.is_healthy());
    assert_eq!(managed_memory.snapshot().current_bytes, memory_before_read);

    let current = regions
        .begin_point_read(owner_hash)
        .expect("owner remains indexed");
    let stale_generation = ReadCandidate {
        region_generation: current.region_generation + 1,
        ..current
    };
    let stale_desc = describe_read(data.geometry, owner_hash, stale_generation, true).unwrap();
    assert!(
        regions
            .read_value_from_desc(
                &engine,
                engine.try_reserve_read().unwrap(),
                managed_memory.try_read_buffer(read_buffer_bytes).unwrap(),
                stale_desc,
                owner_key,
            )
            .unwrap()
            .is_none()
    );

    let wrong_length_location = PackedLocation::new(
        current.entry.location.region_id(),
        current.entry.location.offset(),
        current.entry.location.record_len() + RECORD_ALIGNMENT,
    )
    .unwrap();
    let wrong_length = ReadCandidate {
        entry: IndexEntry {
            location: wrong_length_location,
        },
        ..current
    };
    let wrong_length_desc = describe_read(data.geometry, owner_hash, wrong_length, true).unwrap();
    let wrong_length_read_bytes = wrong_length_desc.read_len;
    assert!(
        regions
            .read_value_from_desc(
                &engine,
                engine.try_reserve_read().unwrap(),
                managed_memory
                    .try_read_buffer(wrong_length_read_bytes)
                    .unwrap(),
                wrong_length_desc,
                owner_key,
            )
            .unwrap()
            .is_none()
    );

    let hit = regions
        .read_value(
            &engine,
            managed_memory.try_read_buffer(read_buffer_bytes).unwrap(),
            data.hash_seed,
            owner_key,
        )
        .unwrap()
        .expect("the owning full key must still hit");
    assert_eq!(hit.value(), value);
    drop(hit);
    assert_eq!(managed_memory.snapshot().current_bytes, memory_before_read);
    engine.shutdown().unwrap();
}

#[test]
fn seeded_overwrites_validate_reordered_and_damaged_read_completions() {
    #[derive(Clone, Copy, Debug)]
    enum Event {
        Overwrite(u64),
        Deliver(u64, Delivery),
    }

    #[derive(Clone, Copy, Debug)]
    enum Delivery {
        Validate,
        Corrupt,
        Cancel,
        Timeout,
    }

    const ROUNDS: usize = 32;
    for_each_seed("region_reads", &[0, 42, u64::MAX], |seed| {
        let (data, regions, staging) = foreground_stage_fixture();
        let directory = TestDirectory::new("region");
        let (file, faults) = FaultFile::open(&directory.paths.data).unwrap();
        file.set_len(data.geometry.data_file_len).unwrap();
        let engine = IoEngine::for_test(Arc::new(file), 1).unwrap();
        let memory = data_path_memory();
        let key = b"hot";
        let hash = hash_key(data.hash_seed, key);
        let mut pending = BTreeMap::new();
        let mut sim = Simulation::new(2 * ROUNDS);
        for round in 0..ROUNDS as u64 {
            sim.after(Duration::from_millis(round), Event::Overwrite(round));
        }
        sim.run(|clock, event| match event {
            Event::Overwrite(round) => {
                let len = 1 + seed.fork("size").child(round).index(8192);
                let value = vec![round as u8; len];
                let bytes = required_record_bytes(key.len(), len).unwrap();
                let RegionStageValue::Staged { seqno, .. } = regions
                    .try_stage_value(&staging, 0, hash, bytes, key, &value)
                    .unwrap()
                else {
                    panic!("overwrite must stage");
                };
                let short = 1 + seed
                    .fork("fragment")
                    .child(round)
                    .index(RECOVERY_PAGE_SIZE - 1);
                faults.arm(
                    FaultEvent::Write(WritePoint::Record),
                    1,
                    FaultAction::Short(short),
                );
                regions
                    .flush_staging_shard(
                        &staging,
                        &engine,
                        0,
                        BackgroundIoAttempt::new(&IoRecovery::new(Some(Duration::ZERO)), None),
                    )
                    .unwrap()
                    .unwrap();
                faults.assert_triggered();

                let candidate = regions.begin_point_read(hash).unwrap();
                let desc = describe_read(data.geometry, hash, candidate, true).unwrap();
                let payload = desc.record_range.start + RECORD_HEADER_SIZE + key.len();
                // Rotate each group independently so every seed exercises every outcome.
                let outcomes = [
                    Delivery::Validate,
                    Delivery::Corrupt,
                    Delivery::Cancel,
                    Delivery::Timeout,
                ];
                let shift = seed
                    .fork("faults")
                    .child(round / outcomes.len() as u64)
                    .index(outcomes.len());
                let delivery = outcomes[(round as usize + shift) % outcomes.len()];
                let second = match delivery {
                    Delivery::Corrupt => Some(FaultAction::FlipBit(
                        seed.fork("damage").child(round).index(len),
                    )),
                    Delivery::Timeout => Some(FaultAction::Timeout),
                    _ => None,
                };
                let first = (FaultEvent::Read, 1, FaultAction::Short(payload));
                faults.arm_many(
                    [
                        Some(first),
                        second.map(|action| (FaultEvent::Read, 2, action)),
                    ]
                    .into_iter()
                    .flatten(),
                );
                let buffer = memory.try_read_buffer(desc.read_len).unwrap();
                let read = regions
                    .submit_value_read(
                        &engine,
                        engine.try_reserve_read().unwrap(),
                        buffer,
                        desc,
                        CACHE_IO_COMPLETION_TIMEOUT,
                    )
                    .unwrap();
                // Fence the physical request before rearming the shared file.
                // Only delivery to the validator runs on the logical clock.
                let completion = read.wait(&engine);
                faults.assert_triggered();
                pending.insert(round, (completion, seqno, value));
                let delay = seed.fork("latency").child(round).0 % 12;
                clock.after(
                    Duration::from_millis(delay),
                    Event::Deliver(round, delivery),
                );
            }
            Event::Deliver(round, delivery) => {
                let (completion, seqno, value) = pending.remove(&round).unwrap();
                match delivery {
                    Delivery::Cancel => drop(completion.result.unwrap()),
                    Delivery::Timeout => {
                        let Err(error) = regions.finish_value_read(completion, key) else {
                            panic!("timed-out read succeeded");
                        };
                        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
                    }
                    Delivery::Corrupt => assert!(
                        regions
                            .finish_value_read(completion, key)
                            .unwrap()
                            .is_none()
                    ),
                    Delivery::Validate => {
                        let hit = regions.finish_value_read(completion, key).unwrap().unwrap();
                        assert_eq!(hit.seqno(), seqno);
                        assert_eq!(hit.value(), value);
                    }
                }
                assert!(regions.is_healthy());
            }
        });
        assert!(pending.is_empty());
        assert_eq!(memory.snapshot().current_bytes, 0);
        engine.shutdown().unwrap();
    });
}

#[test]
fn failed_span_write_never_publishes_and_latches_miss_only() {
    let data = data_path_superblock();
    let regions = RegionStore::from_recovery(
        PartitionedIndexStorage::anonymous(64).unwrap(),
        empty_region_metadata(data, 64, REGION_SHARDS).unwrap(),
    )
    .unwrap();
    let managed_memory = data_path_memory();
    let staging = AppendStaging::try_new(
        1,
        MAX_WRITE_FLUSH_THRESHOLD_BYTES,
        data.geometry.region_size,
        &managed_memory,
    )
    .unwrap();
    let directory = TestDirectory::new("region");
    let (file, faults) = FaultFile::open(&directory.paths.data).unwrap();
    file.set_len(data.geometry.data_file_len).unwrap();
    let engine = IoEngine::for_test(Arc::new(file), 1).unwrap();
    let hash = hash_key(data.hash_seed, b"key");
    let record_bytes = required_record_bytes(b"key".len(), 16 * 1024).unwrap();
    let RegionStageValue::Staged { .. } = regions
        .try_stage_value(&staging, 0, hash, record_bytes, b"key", &[7; 16 * 1024])
        .unwrap()
    else {
        panic!("value must stage before the injected write failure");
    };
    faults.arm(
        FaultEvent::Write(WritePoint::Record),
        1,
        FaultAction::ErrorAlways(5),
    );

    assert_eq!(
        regions
            .flush_staging_shard(
                &staging,
                &engine,
                0,
                BackgroundIoAttempt::new(&IoRecovery::new(Some(Duration::ZERO)), None,)
            )
            .unwrap_err()
            .raw_os_error(),
        Some(5)
    );
    assert!(!regions.health.is_healthy());
    assert_eq!(regions.lookup_snapshot(hash), None);
    assert_eq!(regions.index.lookup_raw(hash).unwrap(), None);
    assert_eq!(
        regions.manager.state.lock().unwrap().regions()[0].completed_used,
        0
    );
    engine.shutdown().unwrap();
}

#[test]
fn rotation_is_committed_without_a_metadata_io_boundary() {
    let data = data_path_superblock();
    let regions = RegionStore::from_recovery(
        PartitionedIndexStorage::anonymous(64).unwrap(),
        empty_region_metadata(data, 64, REGION_SHARDS).unwrap(),
    )
    .unwrap();
    regions
        .manager
        .state
        .lock()
        .unwrap()
        .request_rotation_for_test(0)
        .unwrap();

    assert_eq!(regions.rotate_shard(0).unwrap(), RegionRotation::Rotated);
    assert_eq!(regions.rotate_shard(0).unwrap(), RegionRotation::Idle);
    assert!(regions.health.is_healthy());
    let manager = regions.manager.lock().unwrap();
    assert_eq!(manager.active_regions()[0], REGION_SHARDS);
    assert_eq!(manager.sealed_regions().back(), Some(&0));
}

fn assert_no_runtime_data_write_during_startup(events: &[FaultEvent]) {
    let running_sync = events
        .iter()
        .rposition(|event| *event == FaultEvent::Sync(SyncPoint::RunningState))
        .expect("startup must make RUNNING durable");
    assert!(
        events[running_sync + 1..]
            .iter()
            .all(|event| !matches!(event, FaultEvent::Write(_))),
        "startup must not materialize recovery-only Region state in the data file"
    );
}

#[test]
fn fresh_and_dirty_startup_do_not_write_runtime_region_metadata() {
    let directory = TestDirectory::new("region");
    let index_slots = 8;
    let data = test_data_superblock();

    let (fresh_file_system, fresh_io) = FaultFileSystem::new();
    let mut fresh = CacheSession::for_test_with_file_system(
        directory.paths.clone(),
        data,
        index_slots,
        fresh_file_system,
    )
    .unwrap();
    assert_eq!(fresh.startup(), StartupMode::Cold);
    assert_no_runtime_data_write_during_startup(&fresh_io.events());
    fresh.close_fast().unwrap();

    let (dirty_file_system, dirty_io) = FaultFileSystem::new();
    let mut dirty = CacheSession::for_test_with_file_system(
        directory.paths.clone(),
        data,
        index_slots,
        dirty_file_system,
    )
    .unwrap();
    assert_eq!(dirty.startup(), StartupMode::Cold);
    assert_no_runtime_data_write_during_startup(&dirty_io.events());
    dirty.close_fast().unwrap();
}

fn publish_custom_clean_image(
    directory: &TestDirectory,
    index_slots: usize,
    data: DataSuperblock,
    metadata: RegionMetadata,
) {
    let mut persistence = RegionPersistence::new(directory.paths.clone(), data, OsFileSystem);
    persistence.acquire_exclusive(IoMode::Buffered).unwrap();
    assert!(matches!(
        persistence.inspect_recovery(index_slots).unwrap(),
        InspectOutcome::FreshCold
    ));
    let regions = Arc::new(
        RegionStore::from_recovery(
            PartitionedIndexStorage::anonymous(index_slots).unwrap(),
            metadata,
        )
        .unwrap(),
    );
    persistence.publish_running().unwrap();
    let frozen = regions.freeze().unwrap();
    let prepared = persistence.persist_frozen(&frozen).unwrap();
    persistence.publish_clean(prepared).unwrap();
    persistence.release_exclusive().unwrap();
}

#[test]
fn clean_image_rebinds_a_different_append_shard_topology() {
    let directory = TestDirectory::new("region");
    let index_slots = 8;
    let data = test_data_superblock();

    let metadata = empty_region_metadata(data, index_slots, 1).unwrap();
    publish_custom_clean_image(&directory, index_slots, data, metadata);

    let mut reopened = CacheSession::for_test(directory.paths.clone(), data, index_slots).unwrap();
    assert_eq!(reopened.startup(), StartupMode::Warm);
    let manager = reopened.regions().unwrap().manager.lock().unwrap();
    assert_eq!(manager.active_regions(), &[0, 2, 3, 4]);
    assert_eq!(manager.free_regions().len(), 1);
    drop(manager);
    reopened.close_warm().unwrap();

    let mut stable = CacheSession::for_test(directory.paths.clone(), data, index_slots).unwrap();
    assert_eq!(stable.startup(), StartupMode::Warm);
    assert_eq!(
        stable
            .regions()
            .unwrap()
            .manager
            .lock()
            .unwrap()
            .active_regions(),
        &[0, 2, 3, 4]
    );
    stable.close_fast().unwrap();
}

#[test]
fn append_shard_growth_without_free_regions_cold_starts_safely() {
    let directory = TestDirectory::new("region");
    let index_slots = 8;
    let data = test_data_superblock();
    let mut metadata = empty_region_metadata(data, index_slots, 1).unwrap();
    for (ordinal, region) in metadata.regions[1..4].iter_mut().enumerate() {
        region.state = RegionState::Sealed;
        region.queue_ordinal = u32::try_from(ordinal).unwrap();
        region.created_seqno = u64::try_from(ordinal + 2).unwrap();
    }
    metadata.regions[4].queue_ordinal = 0;
    metadata.root.max_seqno = 4;
    metadata.root.free_region_count = 1;
    metadata.root.sealed_region_count = 3;
    metadata.validate().unwrap();
    publish_custom_clean_image(&directory, index_slots, data, metadata);

    let mut reopened = CacheSession::for_test(directory.paths.clone(), data, index_slots).unwrap();
    assert_eq!(reopened.startup(), StartupMode::Cold);
    let manager = reopened.regions().unwrap().manager.lock().unwrap();
    assert_eq!(manager.active_regions(), &[0, 1, 2, 3]);
    assert_eq!(manager.free_regions().len(), 1);
    drop(manager);
    reopened.close_fast().unwrap();
}

#[test]
fn dirty_cold_start_rotates_identity_without_truncating_matching_extent() {
    let directory = TestDirectory::new("region");
    let index_slots = 8;
    let data = test_data_superblock();
    let mut first = CacheSession::for_test(directory.paths.clone(), data, index_slots).unwrap();
    let first_superblock = first.data_superblock().unwrap();
    first.close_fast().unwrap();

    let stale_offset = 2 * RECOVERY_PAGE_SIZE as u64;
    let file = File::options()
        .read(true)
        .write(true)
        .open(&directory.paths.data)
        .unwrap();
    write_all_file_at(&file, b"stale-record", stale_offset).unwrap();
    file.sync_data().unwrap();
    drop(file);

    let (file_system, faults) = FaultFileSystem::new();
    let mut cold = CacheSession::for_test_with_file_system(
        directory.paths.clone(),
        data,
        index_slots,
        file_system,
    )
    .unwrap();
    assert_eq!(cold.startup(), StartupMode::Cold);
    assert!(
        !faults
            .events()
            .contains(&FaultEvent::Sync(SyncPoint::FormatTruncate)),
        "matching-geometry cold reset must skip ftruncate(0) and preallocate"
    );
    let second_superblock = cold.data_superblock().unwrap();
    assert_eq!(
        second_superblock.generation,
        first_superblock.generation + 1
    );
    assert_ne!(
        second_superblock.data_identity,
        first_superblock.data_identity
    );
    assert_ne!(second_superblock.hash_seed, first_superblock.hash_seed);
    assert!(
        cold.runtime()
            .unwrap()
            .get(b"stale-record")
            .unwrap()
            .is_none()
    );
    cold.close_fast().unwrap();
}

#[test]
fn dropping_a_warm_runtime_releases_ownership_and_reopens_cold() {
    let directory = TestDirectory::new("region");
    let data = test_data_superblock();
    let mut initial = CacheSession::for_test(directory.paths.clone(), data, 8).unwrap();
    initial.close_warm().unwrap();

    let recovered = CacheSession::for_test(directory.paths.clone(), data, 8).unwrap();
    assert_eq!(recovered.startup(), StartupMode::Warm);
    drop(recovered);

    let mut cold = CacheSession::for_test(directory.paths.clone(), data, 8).unwrap();
    assert_eq!(cold.startup(), StartupMode::Cold);
    cold.close_fast().unwrap();
}

#[test]
fn complete_warm_image_maps_without_rebuilding_index_slots() {
    let directory = TestDirectory::new("region");
    let index_slots = INDEX_IMAGE_SLOTS_PER_PAGE + 8;
    let data = test_data_superblock_with_regions(REGION_SHARDS + 1);
    let value = IndexSlot::from_state(IndexSlotState::Value {
        fingerprint: 7,
        displacement: 0,
        entry: IndexEntry {
            location: PackedLocation::new(0, 0, 32).unwrap(),
        },
    });

    let mut first = CacheSession::for_test(directory.paths.clone(), data, index_slots).unwrap();
    let runtime = first.regions().unwrap();
    assert_eq!(runtime.index.storage().partition_count(), 2);
    runtime
        .index
        .storage()
        .write_slot(index_slots - 1, value)
        .unwrap();
    first.close_warm().unwrap();
    assert!(directory.paths.image_slot_path(0).exists());
    first.close_warm().unwrap();
    first.close_fast().unwrap();
    assert_eq!(
        first.regions().err().unwrap().kind(),
        io::ErrorKind::BrokenPipe
    );
    drop(first);

    let mut recovered = CacheSession::for_test(directory.paths.clone(), data, index_slots).unwrap();
    assert_eq!(recovered.startup(), StartupMode::Warm);
    let recovered_runtime = recovered.regions().unwrap();
    assert_eq!(recovered_runtime.index.storage().partition_count(), 2);
    assert_eq!(
        recovered_runtime
            .index
            .storage()
            .read_slot(index_slots - 1)
            .unwrap(),
        value
    );
    recovered.close_fast().unwrap();
}

#[test]
fn corrupt_region_metadata_rejects_the_complete_clean_image() {
    let directory = TestDirectory::new("region");
    let index_slots = 130;
    let data = test_data_superblock_with_regions(REGION_SHARDS + 1);
    let mut first = CacheSession::for_test(directory.paths.clone(), data, index_slots).unwrap();
    first.close_warm().unwrap();

    let image = File::options()
        .read(true)
        .write(true)
        .open(directory.paths.image_slot_path(0))
        .unwrap();
    let mut page = [0_u8; RECOVERY_PAGE_SIZE];
    read_exact_file_at(&image, &mut page, 0).unwrap();
    let RecoveryImageHeaderProbe::Valid(header) = RecoveryImageHeader::probe(&page) else {
        panic!("warm recovery image header must be valid");
    };
    write_all_file_at(&image, &[0x5a], header.region_table_offset + 100).unwrap();
    image.sync_data().unwrap();
    drop(image);

    let mut rejected = CacheSession::for_test(directory.paths.clone(), data, index_slots).unwrap();
    assert_eq!(rejected.startup(), StartupMode::Cold);
    assert_eq!(rejected.regions().unwrap().lookup_snapshot(0), None);
    rejected.close_fast().unwrap();
}

#[test]
fn one_corrupt_lazy_index_page_rejects_all_pages() {
    let directory = TestDirectory::new("region");
    let index_slots = INDEX_IMAGE_SLOTS_PER_PAGE + 8;
    let data = test_data_superblock_with_regions(REGION_SHARDS + 1);
    let options = RuntimeOptions {
        checkpoint: crate::config::runtime::CheckpointOptions::disabled(),
        ..RuntimeOptions::default()
    };
    let mut first = CacheSession::for_test_with_options(
        directory.paths.clone(),
        data,
        index_slots,
        options.clone(),
    )
    .unwrap();
    first.close_warm().unwrap();

    let image = File::options()
        .read(true)
        .write(true)
        .open(directory.paths.image_slot_path(0))
        .unwrap();
    write_all_file_at(
        &image,
        &[0x5a],
        RECOVERY_IMAGE_INDEX_OFFSET + RECOVERY_PAGE_SIZE as u64 + 100,
    )
    .unwrap();
    image.sync_data().unwrap();
    drop(image);

    let mut recovered = CacheSession::for_test_with_options(
        directory.paths.clone(),
        data,
        index_slots,
        options.clone(),
    )
    .unwrap();
    assert_eq!(recovered.startup(), StartupMode::Warm);
    let runtime = recovered.regions().unwrap();
    assert_eq!(runtime.lookup_snapshot(0), None);
    assert!(runtime.health.is_healthy());
    assert_eq!(runtime.lookup_snapshot(1), None);
    assert!(!runtime.health.is_healthy());
    assert_eq!(runtime.lookup_snapshot(1), None);
    assert_eq!(runtime.lookup_snapshot(0), None);
    assert!(recovered.close_warm().is_err());

    let mut cold =
        CacheSession::for_test_with_options(directory.paths.clone(), data, index_slots, options)
            .unwrap();
    assert_eq!(cold.startup(), StartupMode::Cold);
    assert_eq!(cold.regions().unwrap().lookup_snapshot(1), None);
    cold.close_fast().unwrap();
}

#[test]
#[ignore = "extended recovery qualification; run with `cargo test --package cache2 --lib --all-features -- --ignored`"]
fn every_prepublication_failure_leaves_no_selectable_clean_state() {
    for_each_seed("warm_publication", &[42], |seed| {
        let error = FaultAction::Error(5);
        let torn = FaultAction::Torn {
            bytes: 1 + seed.fork("tear").index(256),
            raw_os_error: 5,
        };
        let header = FaultEvent::Write(WritePoint::RecoveryImageHeader);
        for (event, action) in [
            (FaultEvent::Sync(SyncPoint::WarmData), error),
            (header, torn),
            (FaultEvent::Write(WritePoint::RecoveryImageIndex), error),
            (FaultEvent::Write(WritePoint::RecoveryImageMetadata), torn),
            (FaultEvent::Sync(SyncPoint::RecoveryImage), error),
            (FaultEvent::Rename, error),
            (FaultEvent::SyncParent, error),
            (FaultEvent::Write(WritePoint::State), torn),
        ] {
            let directory = TestDirectory::new("region");
            let data = test_data_superblock();
            let (file_system, faults) = FaultFileSystem::new();
            let mut session = CacheSession::for_test_with_file_system(
                directory.paths.clone(),
                data,
                8,
                file_system,
            )
            .unwrap();
            if event == FaultEvent::Sync(SyncPoint::WarmData) {
                faults.arm(event, 1, action);
            } else {
                // The first header fragment succeeds before a later failure.
                let bytes = 1 + seed.fork("fragment").index(RECOVERY_PAGE_SIZE / 2);
                faults.arm_many([
                    (header, 1, FaultAction::Short(bytes)),
                    (event, if event == header { 2 } else { 1 }, action),
                ]);
            }
            assert_eq!(
                session.close_warm().unwrap_err().raw_os_error(),
                Some(5),
                "{event:?}"
            );
            faults.assert_triggered();
            let mut reopened = CacheSession::for_test(directory.paths.clone(), data, 8).unwrap();
            assert_eq!(reopened.startup(), StartupMode::Cold, "{event:?}");
            reopened.close_fast().unwrap();
        }
    });
}

#[test]
fn concrete_running_barrier_failures_abort_before_runtime_start() {
    let cases = [
        (
            FaultEvent::Write(WritePoint::State),
            1,
            FaultAction::Error(5),
        ),
        (
            FaultEvent::Write(WritePoint::State),
            2,
            FaultAction::Torn {
                bytes: 128,
                raw_os_error: 5,
            },
        ),
        (
            FaultEvent::Sync(SyncPoint::RunningState),
            1,
            FaultAction::Error(5),
        ),
    ];

    for (case, (event, occurrence, action)) in cases.into_iter().enumerate() {
        let directory = TestDirectory::new("region");
        let index_slots = 8;
        let data = test_data_superblock();
        let (file_system, faults) = FaultFileSystem::new();
        faults.arm(event, occurrence, action);
        let opened = CacheSession::for_test_with_file_system(
            directory.paths.clone(),
            data,
            index_slots,
            file_system,
        );
        assert!(opened.is_err(), "RUNNING barrier case {case}");
        faults.assert_triggered();
        assert!(
            !faults.events().contains(&FaultEvent::CloneDataHandles),
            "runtime paths must not be requested before RUNNING is durable"
        );

        let mut cold = CacheSession::for_test(directory.paths.clone(), data, index_slots).unwrap();
        assert!(matches!(cold.startup(), StartupMode::Cold));
        cold.close_fast().unwrap();
    }
}

#[test]
fn runtime_file_failure_after_running_releases_ownership_and_reopens_cold() {
    let directory = TestDirectory::new("region");
    let data = test_data_superblock();
    let (file_system, faults) = FaultFileSystem::new();
    faults.arm(FaultEvent::CloneDataHandles, 1, FaultAction::Error(5));
    let opened =
        CacheSession::for_test_with_file_system(directory.paths.clone(), data, 8, file_system);
    assert_eq!(opened.err().unwrap().raw_os_error(), Some(5));
    assert!(faults.events().contains(&FaultEvent::CloneDataHandles));
    assert!(
        faults
            .events()
            .contains(&FaultEvent::Sync(SyncPoint::RunningState))
    );

    let mut cold = CacheSession::for_test(directory.paths.clone(), data, 8).unwrap();
    assert_eq!(cold.startup(), StartupMode::Cold);
    cold.close_fast().unwrap();
}

#[test]
fn clean_failure_preserves_the_original_error_and_reopens_only_an_intact_image() {
    let sync = FaultEvent::Sync(SyncPoint::CleanState);
    for (event, cleanup_error, expected) in [
        (sync, None, StartupMode::Cold),
        (sync, Some((FaultEvent::RemoveImage, 1)), StartupMode::Warm),
        (sync, Some((FaultEvent::SyncParent, 2)), StartupMode::Cold),
        (FaultEvent::Unlock, None, StartupMode::Warm),
    ] {
        let directory = TestDirectory::new("region");
        let data = test_data_superblock();
        let (file_system, faults) = FaultFileSystem::new();
        let mut session =
            CacheSession::for_test_with_file_system(directory.paths.clone(), data, 8, file_system)
                .unwrap();
        let runtime = session.runtime().unwrap();
        eventually_admitted(|| runtime.put_l2(b"key", b"value"));
        runtime.drain().unwrap();
        let primary = (event, 1, FaultAction::Error(1234));
        let cleanup = cleanup_error.map(|(point, nth)| (point, nth, FaultAction::Error(5)));
        faults.arm_many([Some(primary), cleanup].into_iter().flatten());
        assert_eq!(session.close_warm().unwrap_err().raw_os_error(), Some(1234));
        faults.assert_triggered();

        let mut reopened = CacheSession::for_test(directory.paths.clone(), data, 8).unwrap();
        assert_eq!(reopened.startup(), expected);
        let value = reopened.get_value(b"key").unwrap();
        match expected {
            StartupMode::Cold => assert!(value.is_none()),
            StartupMode::Warm => assert_eq!(value.unwrap().value(), b"value"),
        }
        reopened.close_fast().unwrap();
    }
}

#[test]
fn data_and_state_inode_alias_is_rejected_without_truncation() {
    let directory = TestDirectory::new("region");
    let index_slots = 8;
    let data = test_data_superblock();
    let marker = b"do-not-truncate";
    fs::write(&directory.paths.data, marker).unwrap();
    fs::hard_link(&directory.paths.data, &directory.paths.state).unwrap();

    let opened = CacheSession::for_test(directory.paths.clone(), data, index_slots);
    assert!(matches!(
        opened,
        Err(error) if error.kind() == io::ErrorKind::InvalidInput
    ));
    assert_eq!(fs::read(&directory.paths.data).unwrap(), marker);
}

#[test]
fn recovery_temporary_path_cannot_name_the_data_or_state_file() {
    let directory = TestDirectory::new("region");
    let marker = b"keep-data";
    let image = directory.root.join("recovery");
    let data_path = directory.root.join("recovery.next");
    fs::write(&data_path, marker).unwrap();
    let paths = RegionPaths::new(&data_path, directory.root.join("state"), image);

    let opened = CacheSession::for_test(
        paths,
        test_data_superblock_with_regions(REGION_SHARDS + 1),
        8,
    );
    assert!(matches!(
        opened,
        Err(error) if error.kind() == io::ErrorKind::InvalidInput
    ));
    assert_eq!(fs::read(data_path).unwrap(), marker);
}

#[test]
fn recovery_sidecars_must_share_one_directory() {
    let directory = TestDirectory::new("region");
    let other = directory.root.join("other");
    fs::create_dir(&other).unwrap();
    let paths = RegionPaths::new(
        directory.root.join("data"),
        other.join("state"),
        directory.root.join("image"),
    );
    let opened = CacheSession::for_test(paths, test_data_superblock(), 8);
    assert!(matches!(
        opened,
        Err(error) if error.kind() == io::ErrorKind::InvalidInput
    ));
    assert!(!directory.root.join("data").exists());
    assert!(!other.join("state").exists());
}

#[test]
fn state_sidecar_lock_prevents_cross_data_file_races() {
    let directory = TestDirectory::new("region");
    let index_slots = 8;
    let data = test_data_superblock();
    let mut first = CacheSession::for_test(directory.paths.clone(), data, index_slots).unwrap();

    let conflicting_files = RegionPaths::new(
        directory.root.join("other-data"),
        directory.paths.state.clone(),
        directory.root.join("other-image"),
    );
    let opened = CacheSession::for_test(conflicting_files, data, index_slots);
    assert!(opened.is_err());
    first.close_fast().unwrap();
}

#[test]
fn read_pressure_completion_preserves_region_health() {
    let (_, regions, _) = foreground_stage_fixture();
    let location = PackedLocation::new(0, 0, 64).unwrap();
    let entry = IndexEntry { location };
    let make_completion = |error: io::Error| ReadCompletion {
        desc: ReadDesc {
            hash: 0x1234,
            entry,
            region_generation: 1,
            absolute: 4096,
            read_len: 4096,
            record_range: 0..64,
        },
        result: Err(error),
    };

    #[cfg(not(windows))]
    let pressure_errors = vec![io::Error::new(io::ErrorKind::OutOfMemory, "oom")];
    #[cfg(windows)]
    let pressure_errors = vec![
        io::Error::new(io::ErrorKind::OutOfMemory, "oom"),
        io::Error::from_raw_os_error(ERROR_NOT_ENOUGH_QUOTA as i32),
        io::Error::from_raw_os_error(ERROR_INVALID_USER_BUFFER as i32),
    ];

    for error in pressure_errors {
        let raw_code = error.raw_os_error();
        let Err(returned) = regions.finish_value_read(make_completion(error), b"key") else {
            panic!("read pressure completion must return error");
        };
        assert_eq!(returned.raw_os_error(), raw_code);
        assert!(regions.health.require_healthy().is_ok());
        let classified = from_io(ErrorOperation::Get, returned);
        assert_eq!(classified.kind(), ErrorKind::Overloaded);
        assert_eq!(classified.raw_os_error(), raw_code);
    }

    let Err(fatal) =
        regions.finish_value_read(make_completion(io::Error::other("corrupt")), b"key")
    else {
        panic!("non-pressure completion must return error");
    };
    assert_eq!(fatal.kind(), io::ErrorKind::Other);
    assert!(regions.health.require_healthy().is_err());
}

#[test]
fn format_empty_data_checks_supported_attributes_before_truncating() {
    struct UnsupportedAttributesFile {
        set_len_calls: std::sync::atomic::AtomicUsize,
    }

    impl PositionedIo for UnsupportedAttributesFile {
        fn read_at(&self, _buffer: &mut [u8], _offset: u64) -> io::Result<usize> {
            Ok(0)
        }

        fn write_at(&self, _point: WritePoint, _buffer: &[u8], _offset: u64) -> io::Result<usize> {
            Err(io::Error::other("unexpected write"))
        }
    }

    impl StorageFile for UnsupportedAttributesFile {
        fn len(&self) -> io::Result<u64> {
            Ok(4096)
        }

        fn set_len(&self, _len: u64) -> io::Result<()> {
            self.set_len_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }

        fn verify_supported_attributes(&self) -> io::Result<()> {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "unsupported attributes",
            ))
        }

        fn sync(&self, _point: SyncPoint, _mode: SyncMode) -> io::Result<()> {
            Err(io::Error::other("unexpected sync"))
        }

        fn try_lock_exclusive(&self) -> io::Result<()> {
            Ok(())
        }

        fn unlock(&self) -> io::Result<()> {
            Ok(())
        }

        fn try_clone_mapping_file(&self) -> io::Result<std::fs::File> {
            Err(io::Error::other("unused"))
        }

        fn try_clone_data_handles(&self) -> io::Result<DataFileHandles> {
            Err(io::Error::other("unused"))
        }

        fn identity(&self) -> io::Result<FileIdentity> {
            Err(io::Error::other("unused"))
        }
    }

    let data = UnsupportedAttributesFile {
        set_len_calls: std::sync::atomic::AtomicUsize::new(0),
    };
    let state = UnsupportedAttributesFile {
        set_len_calls: std::sync::atomic::AtomicUsize::new(0),
    };

    let error = format_empty_data(&data, &state, test_data_superblock(), false).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::Unsupported);
    assert_eq!(
        data.set_len_calls.load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert_eq!(
        state
            .set_len_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
}

#[test]
fn scan_reclaim_skips_corrupt_tail_and_count_mismatch_without_failing() {
    let data = data_path_superblock();
    let regions = RegionStore::from_recovery(
        PartitionedIndexStorage::anonymous(64).unwrap(),
        empty_region_metadata(data, 64, 1).unwrap(),
    )
    .unwrap();
    let key = b"good-key";
    let value = b"good-value";
    let mut payload = Vec::new();
    payload.extend_from_slice(key);
    payload.extend_from_slice(value);
    let record_len = RecordHeader::aligned_len(key.len(), value.len()).unwrap();
    let valid_header = RecordHeader {
        key_len: key.len() as u16,
        value_len: value.len() as u32,
        seqno: 2,
        key_hash: hash_key(data.hash_seed, key),
        payload_crc: crc_fast::crc32_iscsi(&payload),
        region_generation: 1,
        record_len,
    };
    let mut valid_record = vec![0_u8; record_len as usize];
    valid_record[..RECORD_HEADER_SIZE].copy_from_slice(&valid_header.encode());
    valid_record[RECORD_HEADER_SIZE..RECORD_HEADER_SIZE + payload.len()].copy_from_slice(&payload);

    // 1) Corrupt second record header: scans first valid record, flags corrupt tail.
    let mut two_records = valid_record.clone();
    two_records.extend(vec![0xff_u8; record_len as usize]);
    let receipt = RegionReclaimReceipt {
        region_id: 0,
        created_seqno: 1,
        used_offset: two_records.len() as u64,
        physical_record_count: 2,
    };
    let stats = regions
        .scan_reclaim(receipt, &two_records, ReinsertBudget::Disabled, |_| {
            Ok(false)
        })
        .unwrap();
    assert!(stats.corrupt_region);
    assert_eq!(stats.records_scanned, 1);

    // 2) Mismatched region_generation on first record.
    let mut wrong_gen = valid_record.clone();
    let mut bad_header = valid_header;
    bad_header.region_generation = 99;
    wrong_gen[..RECORD_HEADER_SIZE].copy_from_slice(&bad_header.encode());
    let single_receipt = RegionReclaimReceipt {
        region_id: 0,
        created_seqno: 1,
        used_offset: wrong_gen.len() as u64,
        physical_record_count: 1,
    };
    let stats = regions
        .scan_reclaim(single_receipt, &wrong_gen, ReinsertBudget::Disabled, |_| {
            Ok(false)
        })
        .unwrap();
    assert!(stats.corrupt_region);
    assert_eq!(stats.records_scanned, 0);

    // 3) Record length crossing the sealed prefix.
    let mut overflow_len = valid_record.clone();
    let mut tall_header = valid_header;
    tall_header.record_len = record_len + 64;
    overflow_len[..RECORD_HEADER_SIZE].copy_from_slice(&tall_header.encode());
    let stats = regions
        .scan_reclaim(
            single_receipt,
            &overflow_len,
            ReinsertBudget::Disabled,
            |_| Ok(false),
        )
        .unwrap();
    assert!(stats.corrupt_region);
    assert_eq!(stats.records_scanned, 0);

    // 4) Valid record bytes, but physical_record_count disagrees.
    let mismatch_receipt = RegionReclaimReceipt {
        region_id: 0,
        created_seqno: 1,
        used_offset: valid_record.len() as u64,
        physical_record_count: 2,
    };
    let stats = regions
        .scan_reclaim(
            mismatch_receipt,
            &valid_record,
            ReinsertBudget::Disabled,
            |_| Ok(false),
        )
        .unwrap();
    assert!(stats.corrupt_region);
    assert_eq!(stats.records_scanned, 1);
}

#[test]
fn consecutive_corrupt_reclaim_regions_reset_on_clean_and_escalate_at_eight() {
    let data = data_path_superblock();
    let regions = RegionStore::from_recovery(
        PartitionedIndexStorage::anonymous(64).unwrap(),
        empty_region_metadata(data, 64, 1).unwrap(),
    )
    .unwrap();

    for _ in 0..7 {
        regions.record_reclaim_health(true);
        assert!(regions.is_healthy());
    }
    // One clean Region resets the consecutive counter.
    regions.record_reclaim_health(false);
    assert!(regions.is_healthy());

    for _ in 0..7 {
        regions.record_reclaim_health(true);
        assert!(regions.is_healthy());
    }
    regions.record_reclaim_health(true);
    assert!(!regions.is_healthy());
}

#[test]
fn zero_sigbus_on_image_truncation_transitions_cleanly_to_miss_only() {
    let directory = TestDirectory::new("zero-sigbus-cache");
    let data = test_data_superblock_with_regions(REGION_SHARDS + 2);
    let options = RuntimeOptions {
        l1_capacity_bytes: 0,
        checkpoint: crate::config::runtime::CheckpointOptions::disabled(),
        ..RuntimeOptions::default()
    };

    let mut initial = CacheSession::for_test_with_options(
        directory.paths.clone(),
        data,
        INDEX_IMAGE_SLOTS_PER_PAGE * 2,
        options.clone(),
    )
    .unwrap();
    eventually_admitted(|| initial.put_value(b"alpha", b"payload-alpha"));
    initial.drain().unwrap();
    initial.close_warm().unwrap();

    let image_path = directory.paths.image_slot_path(0);
    assert!(image_path.exists());

    let mut reopened = CacheSession::for_test_with_options(
        directory.paths.clone(),
        data,
        INDEX_IMAGE_SLOTS_PER_PAGE * 2,
        options,
    )
    .unwrap();
    assert_eq!(reopened.startup(), StartupMode::Warm);
    assert!(reopened.regions().unwrap().is_healthy());

    // Truncate the active image file to 0 bytes while the cache is open.
    // Because index pages use anonymous virtual memory + demand pread,
    // touching an untouched page must never raise SIGBUS.
    let truncated = File::options().write(true).open(&image_path).unwrap();
    truncated.set_len(0).unwrap();
    truncated.sync_all().unwrap();
    drop(truncated);

    assert!(reopened.get_value(b"alpha").unwrap().is_none());
    assert!(!reopened.regions().unwrap().is_healthy());
    assert!(reopened.close_warm().is_err());
}

#[test]
fn crash_recovery_with_torn_journal_and_double_crash_preserves_sealed_regions() {
    let directory = TestDirectory::new("crash-recovery-matrix");
    let region_size = 64 * 1024;
    let region_count = 16;
    let data = DataSuperblock {
        generation: 1,
        cache_uuid: persistent_id(41),
        data_identity: persistent_id(42),
        geometry: DataGeometry {
            data_file_len: DataGeometry::expected_file_len(region_size, region_count).unwrap(),
            region_size,
            region_count,
        },
        hash_seed: 43,
        storage_fingerprint: 44,
    };
    let options = RuntimeOptions {
        append_shards: 2,
        l1_capacity_bytes: 0,
        write_flush_threshold_bytes: 4 * 1024,
        checkpoint: crate::config::runtime::CheckpointOptions {
            enabled: true,
            interval: Duration::from_secs(300),
            rotation_threshold: 1024,
            max_bytes_per_second: 256 << 20,
        },
        ..RuntimeOptions::default()
    };

    let payload = vec![0xab_u8; 20 * 1024];

    // Phase 1: Populate enough values to rotate and seal several Regions.
    let session = CacheSession::for_test_with_options(
        directory.paths.clone(),
        data,
        INDEX_IMAGE_SLOTS_PER_PAGE * 2,
        options.clone(),
    )
    .unwrap();
    assert_eq!(session.startup(), StartupMode::Cold);

    let wait_reclaim_quiescent = |regions: &RegionStore| {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while regions.reclaim_needed().unwrap()
            || regions.region_snapshot().unwrap().reclaiming_region_count != 0
        {
            assert!(
                std::time::Instant::now() < deadline,
                "reclaim worker did not quiesce before snapshot"
            );
            thread::sleep(Duration::from_millis(2));
        }
    };

    let mut pre_ckpt_keys = Vec::new();
    for idx in 0_u32..24 {
        let key = format!("pre-ckpt-{idx:04}").into_bytes();
        let mut value = payload.clone();
        value[..4].copy_from_slice(&idx.to_le_bytes());
        eventually_admitted(|| session.put_value(&key, &value));
        pre_ckpt_keys.push((key, value));
    }
    session.drain().unwrap();
    wait_reclaim_quiescent(session.regions().unwrap());

    // Record which Regions are Sealed (with their exact generation) right before checkpoint.
    let sealed_before_ckpt: Vec<(u32, u64)> = {
        let mgr = session.regions().unwrap().lock_manager_for_test();
        mgr.sealed_regions()
            .iter()
            .copied()
            .map(|id| (id, mgr.regions()[id as usize].created_seqno))
            .collect()
    };
    assert!(
        sealed_before_ckpt.len() >= 4,
        "expected at least 4 sealed Regions before checkpoint, got {}",
        sealed_before_ckpt.len()
    );

    // Map each pre-checkpoint key to the Region it landed in.
    let mut key_regions = BTreeMap::new();
    for (key, _) in &pre_ckpt_keys {
        let hash = hash_key(session.data_superblock().unwrap().hash_seed, key);
        if let Some(candidate) = session.regions().unwrap().begin_point_read(hash) {
            key_regions.insert(key.clone(), candidate.entry.location.region_id());
        }
    }

    // Phase 2: Trigger non-blocking fuzzy checkpoint -> commits to .image.0.
    assert!(session.checkpoint_now().unwrap());
    assert!(directory.paths.image_slot_path(0).exists());
    assert!(directory.paths.journal_slot_path(0).exists());

    // Phase 3: Write and rotate MORE Regions (also triggering reclamation of
    // oldest Sealed Regions once free capacity runs low).
    let mut post_ckpt_keys = Vec::new();
    for idx in 0_u32..16 {
        let key = format!("post-ckpt-{idx:04}").into_bytes();
        let mut value = payload.clone();
        value[..4].copy_from_slice(&(1000 + idx).to_le_bytes());
        eventually_admitted(|| session.put_value(&key, &value));
        post_ckpt_keys.push((key, value));
    }
    session.drain().unwrap();
    wait_reclaim_quiescent(session.regions().unwrap());

    // Phase 4: Simulate SIGKILL, and snapshot which Regions remained truly
    // untouched Sealed vs reclaimed/reused AFTER all workers (including
    // reclaim_worker) have joined so no background reclaim can race the snapshot.
    let (untouched_sealed, reused_sealed): (Vec<u32>, Vec<u32>) = session
        .crash_without_close_and_inspect(|regions| {
            let mgr = regions.lock_manager_for_test();
            let untouched = sealed_before_ckpt
                .iter()
                .copied()
                .filter(|&(id, gen_before)| {
                    mgr.sealed_regions().contains(&id)
                        && mgr.regions()[id as usize].created_seqno == gen_before
                })
                .map(|(id, _)| id)
                .collect();
            let reused = sealed_before_ckpt
                .iter()
                .copied()
                .filter(|&(id, gen_before)| {
                    !mgr.sealed_regions().contains(&id)
                        || mgr.regions()[id as usize].created_seqno != gen_before
                })
                .map(|(id, _)| id)
                .collect();
            (untouched, reused)
        });
    assert!(
        !untouched_sealed.is_empty(),
        "expected at least one untouched sealed Region to survive crash"
    );
    assert!(
        !reused_sealed.is_empty(),
        "expected at least one sealed Region to be reclaimed/reused after checkpoint"
    );

    // Append 17 torn bytes to .journal.0.
    {
        let mut journal = File::options()
            .append(true)
            .open(directory.paths.journal_slot_path(0))
            .unwrap();
        journal
            .write_all(&[
                0x43, 0x52, 0x4a, 0x4c, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13,
            ])
            .unwrap();
        journal.sync_data().unwrap();
    }
    // Corrupt the lower-generation .state slot so only the latest RUNNING(C) survives.
    {
        let state_file = File::options()
            .read(true)
            .write(true)
            .open(&directory.paths.state)
            .unwrap();
        let mut s0 = [0_u8; RECOVERY_PAGE_SIZE];
        let mut s1 = [0_u8; RECOVERY_PAGE_SIZE];
        read_exact_file_at(&state_file, &mut s0, 0).unwrap();
        read_exact_file_at(&state_file, &mut s1, RECOVERY_PAGE_SIZE as u64).unwrap();
        let selected = latest_state([&s0, &s1]).unwrap().unwrap();
        let corrupt_slot = 1 - selected.slot;
        write_all_file_at(
            &state_file,
            &[0xff; 64],
            u64::from(corrupt_slot) * RECOVERY_PAGE_SIZE as u64,
        )
        .unwrap();
        state_file.sync_data().unwrap();
    }

    // Phase 5: Reopen #1 -> near-O(1) warm crash recovery!
    let reopened1 = CacheSession::for_test_with_options(
        directory.paths.clone(),
        data,
        INDEX_IMAGE_SLOTS_PER_PAGE * 2,
        options.clone(),
    )
    .unwrap();
    assert_eq!(reopened1.startup(), StartupMode::Warm);

    let mut surviving_sealed = Vec::new();
    for (key, expected_value) in &pre_ckpt_keys {
        if let Some(&region_id) = key_regions.get(key) {
            if untouched_sealed.contains(&region_id) {
                let got = reopened1
                    .get_value(key)
                    .unwrap()
                    .expect("untouched sealed Region key must hit after crash recovery");
                assert_eq!(got.value(), expected_value.as_slice());
                surviving_sealed.push((key.clone(), expected_value.clone()));
            } else if reused_sealed.contains(&region_id) {
                assert!(
                    reopened1.get_value(key).unwrap().is_none(),
                    "reclaimed/reused Region key must be tainted and return None after crash"
                );
            }
        }
    }
    assert!(
        !surviving_sealed.is_empty(),
        "must verify at least one surviving sealed key"
    );
    // Keys written after checkpoint C were in tainted Regions and must NOT hit.
    for (key, _) in &post_ckpt_keys {
        assert!(
            reopened1.get_value(key).unwrap().is_none(),
            "post-checkpoint tainted key must not survive crash"
        );
    }

    // Phase 6: Write wave 2 (rotating more Regions) WITHOUT checkpointing,
    // then simulate a second crash!
    let mut wave2_keys = Vec::new();
    let mut last_seqno_wave2 = 0_u64;
    for idx in 0_u32..8 {
        let key = format!("wave2-{idx:04}").into_bytes();
        let mut value = payload.clone();
        value[..4].copy_from_slice(&(2000 + idx).to_le_bytes());
        last_seqno_wave2 = eventually_admitted(|| reopened1.put_value(&key, &value));
        wave2_keys.push((key, value));
    }
    reopened1.drain().unwrap();
    reopened1.crash_without_close();

    // Phase 7: Reopen #2 -> Double-crash recovery (T1 U T2) with monotonic seqno!
    let mut reopened2 = CacheSession::for_test_with_options(
        directory.paths.clone(),
        data,
        INDEX_IMAGE_SLOTS_PER_PAGE * 2,
        options.clone(),
    )
    .unwrap();
    assert_eq!(reopened2.startup(), StartupMode::Warm);

    for (key, expected_value) in &surviving_sealed {
        let got = reopened2
            .get_value(key)
            .unwrap()
            .expect("untouched sealed key must still hit after 2nd crash");
        assert_eq!(got.value(), expected_value.as_slice());
    }
    for (key, _) in post_ckpt_keys.iter().chain(wave2_keys.iter()) {
        assert!(
            reopened2.get_value(key).unwrap().is_none(),
            "key from T1 U T2 must not produce a stale or wrong-key hit"
        );
    }

    let final_seqno = eventually_admitted(|| reopened2.put_value(b"final-key", b"final-val"));
    assert!(
        final_seqno > last_seqno_wave2,
        "seqno after 2nd crash ({final_seqno}) must be strictly greater than pre-crash seqno ({last_seqno_wave2})"
    );
    reopened2.drain().unwrap();
    reopened2.close_warm().unwrap();

    // After clean close_warm, .journal.{0,1} are removed and the opposite A/B slot (.image.1) is
    // active.
    assert!(!directory.paths.journal_slot_path(0).exists());
    assert!(!directory.paths.journal_slot_path(1).exists());
    assert!(directory.paths.image_slot_path(1).exists());

    // Phase 8: Reopen #3 -> Clean warm open!
    let mut reopened3 = CacheSession::for_test_with_options(
        directory.paths.clone(),
        data,
        INDEX_IMAGE_SLOTS_PER_PAGE * 2,
        options,
    )
    .unwrap();
    assert_eq!(reopened3.startup(), StartupMode::Warm);
    assert_eq!(
        reopened3.get_value(b"final-key").unwrap().unwrap().value(),
        b"final-val"
    );
    for (key, expected_value) in &surviving_sealed {
        assert_eq!(
            reopened3.get_value(key).unwrap().unwrap().value(),
            expected_value.as_slice()
        );
    }
    reopened3.close_fast().unwrap();
}

#[test]
fn zero_truncate_cold_reset_skips_truncate_and_preallocate_on_matching_geometry() {
    use std::sync::atomic::AtomicUsize;

    struct CountingStorageFile {
        inner: crate::io::file::CacheFile,
        set_len_calls: AtomicUsize,
        preallocate_calls: AtomicUsize,
    }

    impl PositionedIo for CountingStorageFile {
        fn read_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
            self.inner.read_at(buffer, offset)
        }

        fn write_at(&self, point: WritePoint, buffer: &[u8], offset: u64) -> io::Result<usize> {
            self.inner.write_at(point, buffer, offset)
        }
    }

    impl StorageFile for CountingStorageFile {
        fn len(&self) -> io::Result<u64> {
            self.inner.len()
        }

        fn set_len(&self, len: u64) -> io::Result<()> {
            self.set_len_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.set_len(len)
        }

        fn preallocate(&self, len: u64) -> io::Result<()> {
            self.preallocate_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.preallocate(len)
        }

        fn sync(&self, point: SyncPoint, mode: SyncMode) -> io::Result<()> {
            self.inner.sync(point, mode)
        }

        fn try_lock_exclusive(&self) -> io::Result<()> {
            self.inner.try_lock_exclusive()
        }

        fn unlock(&self) -> io::Result<()> {
            self.inner.unlock()
        }

        fn try_clone_mapping_file(&self) -> io::Result<File> {
            self.inner.try_clone_mapping_file()
        }

        fn try_clone_data_handles(&self) -> io::Result<DataFileHandles> {
            self.inner.try_clone_data_handles()
        }

        fn verify_preallocated(&self, len: u64) -> io::Result<()> {
            self.inner.verify_preallocated(len)
        }

        fn identity(&self) -> io::Result<FileIdentity> {
            self.inner.identity()
        }
    }

    let directory = TestDirectory::new("zero-truncate-reset");
    let superblock = test_data_superblock();
    let data_file = CountingStorageFile {
        inner: crate::io::file::CacheFile::open(&directory.paths.data).unwrap(),
        set_len_calls: AtomicUsize::new(0),
        preallocate_calls: AtomicUsize::new(0),
    };
    let state_file = crate::io::file::CacheFile::open(&directory.paths.state).unwrap();

    // First format on empty file: MUST call set_len(0) + preallocate(data_file_len).
    format_empty_data(&data_file, &state_file, superblock, false).unwrap();
    assert_eq!(
        data_file
            .set_len_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(
        data_file
            .preallocate_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );

    // Matching-geometry cold reset with valid superblock: MUST skip both set_len(0) and
    // preallocate!
    let rotated = rotate_cold_superblock(superblock);
    assert_eq!(rotated.generation, superblock.generation + 1);
    assert_ne!(rotated.data_identity, superblock.data_identity);
    assert_ne!(rotated.hash_seed, superblock.hash_seed);
    format_empty_data(&data_file, &state_file, rotated, true).unwrap();
    assert_eq!(
        data_file
            .set_len_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(
        data_file
            .preallocate_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );

    // Mismatched-geometry cold reset: MUST call set_len(0) + preallocate(new_len).
    let larger = test_data_superblock_with_regions(REGION_SHARDS + 3);
    format_empty_data(&data_file, &state_file, larger, true).unwrap();
    assert_eq!(
        data_file
            .set_len_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        2
    );
    assert_eq!(
        data_file
            .preallocate_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        2
    );
}

#[test]
fn checkpoint_step7_failure_preserves_old_ab_slot_and_latches_miss_only() {
    let directory = TestDirectory::new("checkpoint-step7-fail");
    let region_size = 8192_u64;
    let data = crate::fixtures::test_data_superblock(region_size, 8);
    let options = RuntimeOptions {
        append_shards: 1,
        l1_capacity_bytes: 0,
        checkpoint: crate::config::runtime::CheckpointOptions {
            enabled: true,
            interval: Duration::from_secs(3600),
            rotation_threshold: 100_000,
            max_bytes_per_second: 256 << 20,
        },
        io_engine: IoEngineOptions::Posix(PosixIoOptions {
            read_workers: 1,
            write_workers: 1,
            reclaim_workers: 1,
        }),
        ..RuntimeOptions::default()
    };
    let (file_system, faults) = FaultFileSystem::new();
    let session = CacheSession::for_test_with_options_and_file_system(
        directory.paths.clone(),
        data,
        INDEX_IMAGE_SLOTS_PER_PAGE * 2,
        options.clone(),
        file_system,
    )
    .unwrap();

    // Populate several Regions so Sealed Regions exist, then commit checkpoint #1
    // to slot 0 (.image.0 + .journal.0).
    let payload = vec![0x3a_u8; 3000];
    let mut keys = Vec::new();
    for idx in 0_u32..8 {
        let key = format!("step7-key-{idx:02}").into_bytes();
        let mut value = payload.clone();
        value[..4].copy_from_slice(&idx.to_le_bytes());
        eventually_admitted(|| session.put_value(&key, &value));
        keys.push((key, value));
    }
    session.drain().unwrap();
    assert!(session.checkpoint_now().unwrap());
    assert!(directory.paths.image_slot_path(0).exists());
    assert!(directory.paths.journal_slot_path(0).exists());

    let sealed_before: Vec<u32> = session
        .regions()
        .unwrap()
        .lock_manager_for_test()
        .sealed_regions()
        .iter()
        .copied()
        .collect();
    assert!(!sealed_before.is_empty());
    let mut surviving_keys = Vec::new();
    for (key, value) in &keys {
        let hash = hash_key(session.data_superblock().unwrap().hash_seed, key);
        if let Some(candidate) = session.regions().unwrap().begin_point_read(hash)
            && sealed_before.contains(&candidate.entry.location.region_id())
        {
            surviving_keys.push((key.clone(), value.clone()));
        }
    }
    assert!(!surviving_keys.is_empty());

    // First verify pre-Step-7 failure (RecoveryImage sync fails): leaves cache healthy
    // and advances image generation monotonically on the next attempt.
    faults.arm(
        FaultEvent::Sync(SyncPoint::RecoveryImage),
        1,
        FaultAction::Error(5),
    );
    let pre_step7_err = session.checkpoint_now().unwrap_err();
    assert_eq!(pre_step7_err.raw_os_error(), Some(5));
    assert!(session.regions().unwrap().is_healthy());
    assert!(!directory.paths.image_slot_path(1).exists());
    assert!(directory.paths.image_slot_path(0).exists());
    assert!(directory.paths.journal_slot_path(0).exists());

    // Now inject Step 7 state-sync failure after Step 6 wrote .journal.1.
    // The paired old slot (.image.0 + .journal.0) must remain completely intact,
    // and the live cache must fail-closed into MissOnly.
    faults.arm(
        FaultEvent::Sync(SyncPoint::RunningState),
        1,
        FaultAction::Error(5),
    );
    let step7_err = session.checkpoint_now().unwrap_err();
    assert_eq!(step7_err.raw_os_error(), Some(5));
    assert!(
        !session.regions().unwrap().is_healthy(),
        "Step 7 state sync failure must latch MissOnly fail-closed"
    );
    assert!(directory.paths.image_slot_path(0).exists());
    assert!(directory.paths.journal_slot_path(0).exists());
    assert!(directory.paths.journal_slot_path(1).exists());

    // Simulate crash right after Step 7 failed: reopen MUST recover Warm from C_old (.image.0 +
    // .journal.0).
    session.crash_without_close();
    let mut reopened = CacheSession::for_test_with_options(
        directory.paths.clone(),
        data,
        INDEX_IMAGE_SLOTS_PER_PAGE * 2,
        options,
    )
    .unwrap();
    assert_eq!(reopened.startup(), StartupMode::Warm);
    for (key, value) in &surviving_keys {
        let got = reopened
            .get_value(key)
            .unwrap()
            .expect("old checkpoint sealed key must survive Step 6/7 crash");
        assert_eq!(got.value(), value.as_slice());
    }
    reopened.close_fast().unwrap();
}

#[test]
fn journal_epoch_mismatch_re_fences_rotate_shard_and_begin_reclaim() {
    use std::sync::Mutex;

    type SyncHook = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

    struct HookJournalFile {
        inner: crate::io::file::CacheFile,
        on_sync: SyncHook,
    }

    impl PositionedIo for HookJournalFile {
        fn read_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
            self.inner.read_at(buffer, offset)
        }

        fn write_at(&self, point: WritePoint, buffer: &[u8], offset: u64) -> io::Result<usize> {
            self.inner.write_at(point, buffer, offset)
        }
    }

    impl StorageFile for HookJournalFile {
        fn len(&self) -> io::Result<u64> {
            self.inner.len()
        }

        fn set_len(&self, len: u64) -> io::Result<()> {
            self.inner.set_len(len)
        }

        fn preallocate(&self, len: u64) -> io::Result<()> {
            self.inner.preallocate(len)
        }

        fn verify_supported_attributes(&self) -> io::Result<()> {
            self.inner.verify_supported_attributes()
        }

        fn verify_preallocated(&self, len: u64) -> io::Result<()> {
            self.inner.verify_preallocated(len)
        }

        fn sync(&self, point: SyncPoint, mode: SyncMode) -> io::Result<()> {
            self.inner.sync(point, mode)?;
            if point == SyncPoint::Journal
                && let Some(hook) = self.on_sync.lock().unwrap().take()
            {
                hook();
            }
            Ok(())
        }

        fn try_lock_exclusive(&self) -> io::Result<()> {
            self.inner.try_lock_exclusive()
        }

        fn unlock(&self) -> io::Result<()> {
            self.inner.unlock()
        }

        fn try_clone_mapping_file(&self) -> io::Result<File> {
            self.inner.try_clone_mapping_file()
        }

        fn try_clone_data_handles(&self) -> io::Result<DataFileHandles> {
            self.inner.try_clone_data_handles()
        }

        fn identity(&self) -> io::Result<FileIdentity> {
            self.inner.identity()
        }
    }

    #[derive(Clone)]
    struct HookFileSystem {
        on_sync: SyncHook,
    }

    impl FileSystem for HookFileSystem {
        type File = HookJournalFile;

        fn open(&self, path: &Path, create: bool, mode: IoMode) -> io::Result<Self::File> {
            Ok(HookJournalFile {
                inner: OsFileSystem.open(path, create, mode)?,
                on_sync: Arc::clone(&self.on_sync),
            })
        }

        fn create_new(&self, path: &Path) -> io::Result<Self::File> {
            Ok(HookJournalFile {
                inner: OsFileSystem.create_new(path)?,
                on_sync: Arc::clone(&self.on_sync),
            })
        }

        fn remove_file(&self, path: &Path) -> io::Result<()> {
            OsFileSystem.remove_file(path)
        }

        fn rename(&self, source: &Path, destination: &Path) -> io::Result<()> {
            OsFileSystem.rename(source, destination)
        }

        fn sync_parent(&self, path: &Path) -> io::Result<()> {
            OsFileSystem.sync_parent(path)
        }
    }

    let directory = TestDirectory::new("journal-epoch-aba");
    let region_size = 8192_u64;
    let data = crate::fixtures::test_data_superblock(region_size, 4);
    let on_sync: SyncHook = Arc::new(Mutex::new(None));
    let mut persistence = RegionPersistence::new(
        directory.paths.clone(),
        data,
        HookFileSystem {
            on_sync: Arc::clone(&on_sync),
        },
    );
    persistence.acquire_exclusive(IoMode::Buffered).unwrap();
    let (regions, _) = persistence
        .open_regions(INDEX_IMAGE_SLOTS_PER_PAGE, 1)
        .unwrap();
    let regions = Arc::new(regions);
    let coordinator = persistence
        .publish_running_and_start_journal(&regions)
        .unwrap();
    let stop = CheckpointStop::new();
    assert!(
        coordinator
            .run_fuzzy_checkpoint(&regions, 256 << 20, &stop)
            .unwrap()
    );
    let epoch_before = regions.lock_manager_for_test().journal_epoch();
    {
        let mut mgr = regions.lock_manager_for_test();
        let receipt = mgr.reserve_append(0, 4096).unwrap();
        mgr.stage_reservation(receipt).unwrap();
        let span = mgr.seal_write_span(0).unwrap();
        mgr.complete_write_span(span).unwrap();
        assert!(mgr.request_rotation_for_append(0, 6000).unwrap());
    }

    let offset_before_rotate = coordinator.journal_offset();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    *on_sync.lock().unwrap() = Some(Box::new(move || {
        let _ = entered_tx.send(());
        let _ = release_rx.recv();
    }));

    let worker_regions = Arc::clone(&regions);
    let handle = thread::spawn(move || worker_regions.rotate_shard(0));
    entered_rx.recv().unwrap();
    {
        // Hold manager.lock() before releasing the journal sync so the worker
        // blocks right before its post-fence epoch check, then advance epoch.
        let mut mgr = regions.lock_manager_for_test();
        release_tx.send(()).unwrap();
        thread::sleep(Duration::from_millis(10));
        mgr.set_journal_epoch(epoch_before + 1);
        coordinator.reset_epoch_for_test(epoch_before + 1);
    }
    assert_eq!(handle.join().unwrap().unwrap(), RegionRotation::Rotated);
    assert_eq!(
        coordinator.journal_offset() - offset_before_rotate,
        (crate::region::recovery::journal::JOURNAL_RECORD_SIZE * 2) as u64,
        "rotate_shard must re-fence and append a second Activate record after epoch mismatch"
    );

    // Case 2: Preempt begin_reclaim between fence_begin_reclaim and manager.lock().
    // Seal Regions until Free == 0 so reclaim has a victim.
    {
        let mut mgr = regions.lock_manager_for_test();
        while mgr.peek_reclaim_victim().is_none() {
            let receipt = mgr.reserve_append(0, 4096).unwrap();
            mgr.stage_reservation(receipt).unwrap();
            let span = mgr.seal_write_span(0).unwrap();
            mgr.complete_write_span(span).unwrap();
            assert!(mgr.request_rotation_for_append(0, 6000).unwrap());
            let _ = mgr.rotate_shard(0).unwrap();
        }
    }
    let epoch_before_reclaim = regions.lock_manager_for_test().journal_epoch();
    coordinator.reset_epoch_for_test(epoch_before_reclaim);
    let offset_before_reclaim = coordinator.journal_offset();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    *on_sync.lock().unwrap() = Some(Box::new(move || {
        let _ = entered_tx.send(());
        let _ = release_rx.recv();
    }));

    let worker_regions = Arc::clone(&regions);
    let handle = thread::spawn(move || worker_regions.begin_reclaim());
    entered_rx.recv().unwrap();
    {
        let mut mgr = regions.lock_manager_for_test();
        release_tx.send(()).unwrap();
        thread::sleep(Duration::from_millis(10));
        mgr.set_journal_epoch(epoch_before_reclaim + 1);
        coordinator.reset_epoch_for_test(epoch_before_reclaim + 1);
    }
    assert!(handle.join().unwrap().unwrap().is_some());
    assert_eq!(
        coordinator.journal_offset() - offset_before_reclaim,
        (crate::region::recovery::journal::JOURNAL_RECORD_SIZE * 2) as u64,
        "begin_reclaim must re-fence and append a second BeginReclaim record after epoch mismatch"
    );

    regions.release_index_backing();
    persistence.release_exclusive().unwrap();
}

#[test]
fn mid_journal_corruption_falls_back_to_cold_while_zero_tail_recovers_warm() {
    let region_size = 8192_u64;
    let data = crate::fixtures::test_data_superblock(region_size, 8);
    let options = RuntimeOptions {
        append_shards: 1,
        l1_capacity_bytes: 0,
        checkpoint: crate::config::runtime::CheckpointOptions {
            enabled: true,
            interval: Duration::from_secs(3600),
            rotation_threshold: 100_000,
            max_bytes_per_second: 256 << 20,
        },
        io_engine: IoEngineOptions::Posix(PosixIoOptions {
            read_workers: 1,
            write_workers: 1,
            reclaim_workers: 1,
        }),
        ..RuntimeOptions::default()
    };

    for corrupt_mid in [false, true] {
        let directory = TestDirectory::new("mid-journal-corrupt");
        let session = CacheSession::for_test_with_options(
            directory.paths.clone(),
            data,
            INDEX_IMAGE_SLOTS_PER_PAGE * 2,
            options.clone(),
        )
        .unwrap();
        let payload = vec![0x5c_u8; 3000];
        for idx in 0_u32..8 {
            let key = format!("mj-key-{idx:02}").into_bytes();
            eventually_admitted(|| session.put_value(&key, &payload));
        }
        session.drain().unwrap();
        assert!(session.checkpoint_now().unwrap());
        // Write one more Region after checkpoint so `.journal.0` has >= 2 records.
        for idx in 8_u32..12 {
            let key = format!("mj-key-{idx:02}").into_bytes();
            eventually_admitted(|| session.put_value(&key, &payload));
        }
        session.drain().unwrap();
        session.crash_without_close();

        let journal_path = directory.paths.journal_slot_path(0);
        if corrupt_mid {
            // Corrupt a byte inside record 0 while subsequent valid records exist.
            let file = File::options()
                .read(true)
                .write(true)
                .open(&journal_path)
                .unwrap();
            assert!(
                file.metadata().unwrap().len()
                    >= (crate::region::recovery::journal::JOURNAL_RECORD_SIZE * 2) as u64
            );
            write_all_file_at(&file, &[0xff], 8).unwrap();
            file.sync_data().unwrap();
        } else {
            // Append an all-zero full record + torn partial tail.
            let mut file = File::options().append(true).open(&journal_path).unwrap();
            file.write_all(&[0_u8; 43]).unwrap();
            file.sync_data().unwrap();
        }

        let mut reopened = CacheSession::for_test_with_options(
            directory.paths.clone(),
            data,
            INDEX_IMAGE_SLOTS_PER_PAGE * 2,
            options.clone(),
        )
        .unwrap();
        let expected = if corrupt_mid {
            StartupMode::Cold
        } else {
            StartupMode::Warm
        };
        assert_eq!(reopened.startup(), expected);
        reopened.close_fast().unwrap();
    }
}

#[test]
fn journal_tainted_bitmap_deduplicates_repeated_region_transitions_within_epoch() {
    let directory = TestDirectory::new("journal-taint-dedup");
    let region_size = 8192_u64;
    let region_count = 4_u32;
    let data = crate::fixtures::test_data_superblock(region_size, region_count);
    let options = RuntimeOptions {
        append_shards: 1,
        l1_capacity_bytes: 0,
        checkpoint: crate::config::runtime::CheckpointOptions {
            enabled: true,
            interval: Duration::from_secs(3600),
            rotation_threshold: 100_000,
            max_bytes_per_second: 256 << 20,
        },
        io_engine: IoEngineOptions::Posix(PosixIoOptions {
            read_workers: 1,
            write_workers: 1,
            reclaim_workers: 1,
        }),
        ..RuntimeOptions::default()
    };
    let mut session = CacheSession::for_test_with_options(
        directory.paths.clone(),
        data,
        INDEX_IMAGE_SLOTS_PER_PAGE,
        options,
    )
    .unwrap();
    assert!(session.checkpoint_now().unwrap());
    let journal = Arc::clone(session.regions().unwrap().journal_for_test().unwrap());

    // Drive far more rotations than `region_count` within a single checkpoint epoch.
    let payload = vec![0x77_u8; 6000];
    for idx in 0_u32..24 {
        let key = format!("dedup-{idx:03}").into_bytes();
        eventually_admitted(|| session.put_value(&key, &payload));
        session.drain().unwrap();
    }

    let offset_after_turnover = journal.journal_offset();
    // Bounded strictly by at most one SeqnoLease + one record per Region in this epoch!
    let max_expected = (u64::from(region_count) + 1)
        * crate::region::recovery::journal::JOURNAL_RECORD_SIZE as u64;
    assert!(
        offset_after_turnover <= max_expected,
        "journal grew to {offset_after_turnover} bytes, exceeding deduplicated bound {max_expected}"
    );

    // Repeating fence_activate / fence_begin_reclaim on an already-tainted Region
    // must append zero bytes.
    let _ = journal.fence_activate(0, 1).unwrap();
    let _ = journal.fence_begin_reclaim(0).unwrap();
    assert_eq!(journal.journal_offset(), offset_after_turnover);
    session.close_fast().unwrap();
}

#[cfg(unix)]
#[test]
fn sparse_data_file_with_matching_length_still_preallocates_on_cold_reset() {
    use std::os::unix::fs::MetadataExt;

    let directory = TestDirectory::new("sparse-data-prealloc");
    // Use a 4 MiB extent so filesystems like macOS APFS that eagerly allocate
    // tiny extents still create a genuinely sparse tail on `set_len`.
    let data = crate::fixtures::test_data_superblock(1024 * 1024, 4);
    // Create a sparse `.data` file with a valid 4 KiB superblock at offset 0
    // and matching `data_file_len`, but zero physical blocks in the tail.
    {
        let file = File::create(&directory.paths.data).unwrap();
        let encoded = data.encode().unwrap();
        write_all_file_at(&file, &encoded, 0).unwrap();
        file.set_len(data.geometry.data_file_len).unwrap();
        file.sync_all().unwrap();
        let allocated = file.metadata().unwrap().blocks().saturating_mul(512);
        if allocated >= data.geometry.data_file_len {
            // Host filesystem eagerly allocates physical blocks on `set_len`;
            // sparse-extent cold-reset recovery cannot be triggered here.
            return;
        }
    }

    let options = RuntimeOptions {
        append_shards: 1,
        l1_capacity_bytes: 0,
        ..RuntimeOptions::default()
    };
    let mut session =
        CacheSession::for_test_with_options(directory.paths.clone(), data, 8, options).unwrap();
    assert_eq!(session.startup(), StartupMode::Cold);
    let allocated_after = fs::metadata(&directory.paths.data)
        .unwrap()
        .blocks()
        .saturating_mul(512);
    assert!(
        allocated_after >= data.geometry.data_file_len,
        "cold reset on sparse file must physically preallocate full extent ({allocated_after} >= {})",
        data.geometry.data_file_len
    );
    session.close_fast().unwrap();
}

#[test]
fn close_warm_invalidates_corrupt_image_discovered_during_freeze() {
    let directory = TestDirectory::new("close-warm-corrupt-invalidate");
    let data = test_data_superblock();
    let options = RuntimeOptions {
        append_shards: 1,
        l1_capacity_bytes: 0,
        checkpoint: crate::config::runtime::CheckpointOptions::disabled(),
        ..RuntimeOptions::default()
    };

    // Session 1: write keys and close_warm cleanly across 2 index pages.
    let mut session1 = CacheSession::for_test_with_options(
        directory.paths.clone(),
        data,
        INDEX_IMAGE_SLOTS_PER_PAGE * 2,
        options.clone(),
    )
    .unwrap();
    eventually_admitted(|| session1.put_value(b"k1", b"v1"));
    session1.drain().unwrap();
    session1.close_warm().unwrap();
    assert!(directory.paths.image_slot_path(0).exists());

    // Session 2: open Warm (warmer is disabled so index pages remain UNCHECKED),
    // corrupt page 1 on disk, then call close_warm().
    let mut session2 = CacheSession::for_test_with_options(
        directory.paths.clone(),
        data,
        INDEX_IMAGE_SLOTS_PER_PAGE * 2,
        options.clone(),
    )
    .unwrap();
    assert_eq!(session2.startup(), StartupMode::Warm);
    {
        let image = File::options()
            .write(true)
            .open(directory.paths.image_slot_path(0))
            .unwrap();
        let page1_offset = RECOVERY_IMAGE_INDEX_OFFSET + RECOVERY_PAGE_SIZE as u64;
        write_all_file_at(&image, &[0xff; 64], page1_offset).unwrap();
        image.sync_all().unwrap();
    }
    assert!(session2.close_warm().is_err());

    // Session 3: because close_warm invalidated the corrupt image, reopen must
    // cleanly start Cold instead of crash-looping on the corrupt image.
    let mut session3 = CacheSession::for_test_with_options(
        directory.paths.clone(),
        data,
        INDEX_IMAGE_SLOTS_PER_PAGE * 2,
        options,
    )
    .unwrap();
    assert_eq!(session3.startup(), StartupMode::Cold);
    session3.close_fast().unwrap();
}

#[test]
fn seqno_lease_io_failure_latches_miss_only_and_delete_still_evicts_l1() {
    let directory = TestDirectory::new("seqno-lease-io-fail");
    let data = crate::fixtures::test_data_superblock(8192, 6);
    let options = RuntimeOptions {
        append_shards: 1,
        l1_capacity_bytes: 256 * 1024,
        checkpoint: crate::config::runtime::CheckpointOptions {
            enabled: true,
            interval: Duration::from_secs(3600),
            rotation_threshold: 100_000,
            max_bytes_per_second: 256 << 20,
        },
        io_engine: IoEngineOptions::Posix(PosixIoOptions {
            read_workers: 1,
            write_workers: 1,
            reclaim_workers: 1,
        }),
        ..RuntimeOptions::default()
    };
    let (file_system, faults) = FaultFileSystem::new();
    let mut session = CacheSession::for_test_with_options_and_file_system(
        directory.paths.clone(),
        data,
        INDEX_IMAGE_SLOTS_PER_PAGE,
        options,
        file_system,
    )
    .unwrap();

    eventually_admitted(|| session.put_value(b"l1-survivor", b"cached-value"));
    session.drain().unwrap();
    assert!(session.checkpoint_now().unwrap());
    assert_eq!(
        session.get_value(b"l1-survivor").unwrap().unwrap().value(),
        b"cached-value"
    );

    // Exhaust the current seqno lease ceiling so the next allocate_seqno() inside
    // try_delete_value() must call journal.extend_seqno_lease(), and inject EIO.
    {
        let mut mgr = session.regions().unwrap().lock_manager_for_test();
        let current = mgr.current_next_seqno();
        let exhausted = current.saturating_sub(1);
        mgr.set_durable_seqno_high_water(exhausted);
        session
            .regions()
            .unwrap()
            .journal_for_test()
            .unwrap()
            .set_durable_seqno_high_water_for_test(exhausted);
    }
    faults.arm(
        FaultEvent::Sync(SyncPoint::Journal),
        1,
        FaultAction::Error(5),
    );

    let err = session
        .runtime()
        .unwrap()
        .delete(b"l1-survivor")
        .unwrap_err();
    assert_eq!(err.raw_os_error(), Some(5));
    assert!(
        !session.regions().unwrap().is_healthy(),
        "extend_seqno_lease I/O failure must latch MissOnly"
    );
    assert!(
        session.get_value(b"l1-survivor").unwrap().is_none(),
        "delete must still evict exact key from L1 even when seqno lease I/O fails"
    );
    session.close_fast().unwrap();
}
