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
use crate::config::runtime::PosixIoOptions;
use crate::config::runtime::ReadAdmission;
use crate::config::runtime::RuntimeOptions;
use crate::config::sizing::SizingOptions;
use crate::config::storage::KEY_HASH_SEED;
use crate::config::storage::cache_config;
use crate::error::from_io;
use crate::fixtures::TestDirectory;
use crate::fixtures::assert_pending;
use crate::fixtures::eventually_admitted;
use crate::io::background::BackgroundIoAttempt;
use crate::io::background::IoRecovery;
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
use crate::region::FlushMode;
use crate::region::RegionRotation;
use crate::region::RegionStageReinsert;
use crate::region::RegionStageValue;
use crate::region::ReinsertStageOutcome;
use crate::region::index::packed::IndexEntry;
use crate::region::index::packed::PackedLocation;
use crate::region::index::packed::index_partition_for;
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
use crate::region::staging::FooterlessSinglePublish;
use crate::region::staging::MemTableBuffer;
use crate::simulation::Simulation;
use crate::simulation::for_each_seed;
use crate::snapshot::CacheSnapshot;
use crate::snapshot::DetailedCacheSnapshot;
use crate::snapshot::StartupMode;

impl CacheSession {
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

    fn open_existing(&self, path: &Path, mode: IoMode) -> io::Result<Option<Self::File>> {
        Ok(OsFileSystem
            .open_existing(path, mode)?
            .map(|file| FaultFile::with_handle(file, self.io.clone())))
    }

    fn create_new(&self, path: &Path, mode: IoMode) -> io::Result<Self::File> {
        let file = OsFileSystem.create_new(path, mode)?;
        Ok(FaultFile::with_handle(file, self.io.clone()))
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        if path
            .extension()
            .is_some_and(|extension| extension == "image")
        {
            return self
                .io
                .inject(FaultEvent::RemoveImage, || OsFileSystem.remove_file(path));
        }
        OsFileSystem.remove_file(path)
    }

    fn install(&self, source: &Path, destination: &Path, replace: bool) -> io::Result<()> {
        self.io.inject(FaultEvent::Rename, || {
            OsFileSystem.install(source, destination, replace)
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
        if expect_clean {
            assert_eq!(reopened.startup(), StartupMode::Warm, "{case}");
            assert_eq!(
                reopened.get_value(b"survivor").unwrap().unwrap().value(),
                b"old",
                "{case}",
            );
        } else {
            assert_eq!(reopened.startup(), StartupMode::Cold, "{case}");
            assert!(reopened.get_value(b"survivor").unwrap().is_none(), "{case}",);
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
        data.geometry.region_size as usize,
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
    let location = PackedLocation::new(0, 0, 64).unwrap();
    let entry = IndexEntry { location };
    let buffer = Arc::new(MemTableBuffer::try_new_for_test(4096));
    let single = FooterlessSinglePublish {
        key_hash: 7,
        location,
        previous_location: None,
    };
    let (sender, receiver) = mpsc::sync_channel(1);
    let publisher_regions = Arc::clone(&regions);
    let publisher = thread::spawn(move || {
        sender
            .send(publisher_regions.publish_memtable_entries(
                0,
                &buffer,
                4096,
                0,
                1,
                &[],
                Some(single),
            ))
            .unwrap();
    });

    let published = receiver.recv_timeout(Duration::from_secs(1));
    drop(manager);
    publisher.join().unwrap();
    published.unwrap().unwrap();
    assert_eq!(regions.lookup_snapshot(7), Some(entry));
}

#[test]
fn outgoing_region_stays_pinned_until_the_last_index_update() {
    let data = test_data_superblock();
    let slots = 2 * INDEX_IMAGE_SLOTS_PER_PAGE;
    let regions = RegionStore::from_recovery(
        PartitionedIndexStorage::anonymous(slots).unwrap(),
        empty_region_metadata(data, slots, REGION_SHARDS).unwrap(),
    )
    .unwrap();
    let staging = AppendStaging::try_new(
        REGION_SHARDS as usize,
        data.geometry.region_size as usize,
        data.geometry.region_size,
        &data_path_memory(),
    )
    .unwrap();
    let directory = TestDirectory::new("seal-publication");
    let (file, _) = FaultFile::open(&directory.paths.data).unwrap();
    file.set_len(data.geometry.data_file_len).unwrap();
    let engine = IoEngine::for_test(Arc::new(file), 1).unwrap();
    let stage = |partition| {
        let (key, hash) = (0..100)
            .map(|i| key_for_shard(data, 0, i))
            .map(|key| {
                let hash = hash_key(data.hash_seed, &key);
                (key, hash)
            })
            .find(|(_, hash)| index_partition_for(*hash, 2) == partition)
            .unwrap();
        let len = required_record_bytes(key.len(), 1).unwrap();
        assert!(matches!(
            regions
                .try_stage_value(&staging, 0, hash, len, &key, b"v")
                .unwrap(),
            RegionStageValue::Staged { .. }
        ));
        hash
    };
    let first = stage(0);
    let last = stage(1);
    thread::scope(|scope| {
        // Let the first mapping become visible, but block the last one.
        let held = regions.index.storage().write_hash_partition(last).unwrap();
        let flush = scope.spawn(|| {
            regions.flush_staging_shard(
                &staging,
                &engine,
                0,
                FlushMode::FullSeal,
                BackgroundIoAttempt::new(&IoRecovery::new(None), None),
            )
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while regions.begin_point_read(first).is_none() {
            assert!(!flush.is_finished() && std::time::Instant::now() < deadline);
            thread::yield_now();
        }
        let early_victim = regions
            .manager
            .state
            .try_lock()
            .unwrap()
            .begin_reclaim()
            .unwrap();
        drop(held);
        let outcome = flush.join().unwrap().unwrap().unwrap();
        assert!(early_victim.is_none(), "reclaim overtook index publication");
        assert!(outcome.rotated && outcome.sealed_completed);
        let victim = regions.begin_reclaim().unwrap().unwrap();
        assert_eq!(victim.region_id, outcome.span.region_id);
        for hash in [first, last] {
            assert_eq!(
                regions.lookup_snapshot(hash).unwrap().location.region_id(),
                victim.region_id
            );
        }
    });
    engine.shutdown().unwrap();
}

#[test]
fn failed_footerless_publication_does_not_enqueue_the_outgoing_region() {
    let (data, regions, staging) = foreground_stage_fixture();
    let directory = TestDirectory::new("failed-footerless-publication");
    let (file, _) = FaultFile::open(&directory.paths.data).unwrap();
    file.set_len(data.geometry.data_file_len).unwrap();
    let engine = IoEngine::for_test(Arc::new(file), 1).unwrap();
    let key = key_for_shard(data, 0, 0);
    let hash = hash_key(data.hash_seed, &key);
    let value = vec![1; data.geometry.region_size as usize - RECORD_HEADER_SIZE - key.len()];
    let len = required_record_bytes(key.len(), value.len()).unwrap();
    assert!(matches!(
        regions
            .try_stage_value(&staging, 0, hash, len, &key, &value)
            .unwrap(),
        RegionStageValue::Staged { .. }
    ));
    regions.index.storage().poison_hash_partition_for_test(hash);
    regions
        .flush_staging_shard(
            &staging,
            &engine,
            0,
            FlushMode::FullSeal,
            BackgroundIoAttempt::new(&IoRecovery::new(None), None),
        )
        .unwrap_err();
    assert!(!regions.is_healthy());
    let mut manager = regions.manager.state.lock().unwrap();
    assert_ne!(manager.active_regions()[0], 0);
    assert!(manager.begin_reclaim().unwrap().is_none());
    drop(manager);
    engine.shutdown().unwrap();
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
        data.geometry.region_size as usize,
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
            RegionStageValue::NeedsRotation | RegionStageValue::NeedsFlush => break,
            outcome => panic!("unexpected staging outcome: {outcome:?}"),
        }
    }
    let (first_key, first_hash, _first_seqno) =
        first.expect("Region span must contain target-size records");
    let (last_key, last_hash, last_seqno) = last.expect("Region span must retain its final record");
    assert!(staged_records > 240);
    assert_eq!(regions.lookup_snapshot(first_hash), None);

    let published = regions
        .flush_staging_shard(
            &staging,
            &engine,
            0,
            FlushMode::FullSeal,
            BackgroundIoAttempt::new(&IoRecovery::new(Some(Duration::ZERO)), None),
        )
        .unwrap()
        .unwrap();
    assert_eq!(published.span.end_offset, data.geometry.region_size);
    assert!(published.span.footer_len >= 64);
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
    let last_exact = PackedLocation::new(
        last_entry.location.region_id(),
        last_entry.location.offset(),
        required_record_bytes(last_key.len(), value.len()).unwrap(),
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
                footer_len: 0,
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
                        return Ok(ReinsertStageOutcome::RejectedPressure);
                    }
                    assert!(matches!(
                        regions.try_stage_reinsert(&staging, record)?,
                        (
                            0,
                            RegionStageReinsert::Value(RegionStageValue::Staged { seqno, .. })
                        ) if seqno > 3
                    ));
                    Ok(ReinsertStageOutcome::Staged)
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
                    FlushMode::Partial,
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
        data.geometry.region_size as usize,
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
            FlushMode::Partial,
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
                        FlushMode::Partial,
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
                    .submit_value_read(&engine, engine.try_reserve_read().unwrap(), buffer, desc)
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
        data.geometry.region_size as usize,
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
                FlushMode::Partial,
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
    let config = cache_config(data.geometry, index_slots, RuntimeOptions::default());
    assert!(matches!(
        persistence.inspect_recovery(&config).unwrap(),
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
fn planned_shard_growth_preserves_the_reclaim_reserve() {
    let mut data = test_data_superblock();
    let storage = cache_config(data.geometry, 8, RuntimeOptions::default())
        .storage()
        .clone();
    data.hash_seed = KEY_HASH_SEED;
    data.storage_fingerprint = storage.fingerprint();

    let sizing = SizingOptions::new(64 << 20, 128 << 20)
        .avg_value_bytes(1024)
        .io_mode(IoMode::Buffered);
    let config = CacheConfig::plan(sizing).unwrap();
    assert!(config.runtime().append_shards > 2);
    let format = DataSuperblock {
        geometry: config.storage().geometry(),
        storage_fingerprint: config.storage().fingerprint(),
        ..data
    };
    // With five Regions and a sealed victim, growing from two writers to
    // three would consume a Free Region and start reclaim on an idle cache.
    for (initial, saved, expected) in [(4, 1, 1), (3, 2, 2), (2, 1, 2)] {
        let directory = TestDirectory::new("planned-shards");
        let mut metadata = empty_region_metadata(data, storage.index_slots(), initial).unwrap();
        metadata.rebind_append_shards(saved).unwrap();
        publish_custom_clean_image(&directory, storage.index_slots(), data, metadata);
        let mut reopened =
            CacheSession::open(directory.paths.clone(), format, config.clone()).unwrap();
        assert_eq!(reopened.startup(), StartupMode::Warm);
        let actual = reopened.runtime().unwrap().config();
        assert_eq!(actual.storage(), &storage);
        assert_eq!(actual.runtime().append_shards, expected);
        assert_eq!(
            reopened
                .detailed_snapshot()
                .unwrap()
                .region
                .sealed_region_count,
            initial - saved
        );
        reopened.close_fast().unwrap();
    }
}

#[test]
fn planned_recovery_verifies_the_saved_index_size_against_the_fingerprint() {
    let directory = TestDirectory::new("planned-fingerprint");
    let mut data = test_data_superblock();
    data.hash_seed = KEY_HASH_SEED;
    // The whole image agrees on eight slots, but its fingerprint is for sixteen.
    data.storage_fingerprint = cache_config(data.geometry, 16, RuntimeOptions::default())
        .storage()
        .fingerprint();
    let metadata = empty_region_metadata(data, 8, 1).unwrap();
    publish_custom_clean_image(&directory, 8, data, metadata);
    let sizing = SizingOptions::new(32 << 20, 32 << 20)
        .avg_value_bytes(1024)
        .io_mode(IoMode::Buffered);
    let config = CacheConfig::plan(sizing).unwrap();
    let format = DataSuperblock {
        geometry: config.storage().geometry(),
        storage_fingerprint: config.storage().fingerprint(),
        ..data
    };
    let mut reopened = CacheSession::open(directory.paths.clone(), format, config.clone()).unwrap();
    assert_eq!(reopened.startup(), StartupMode::Cold);
    assert_eq!(
        reopened.runtime().unwrap().config().storage(),
        config.storage()
    );
    reopened.close_fast().unwrap();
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
fn dirty_cold_start_discards_stale_region_bytes_without_scanning() {
    let directory = TestDirectory::new("region");
    let index_slots = 8;
    let data = test_data_superblock();
    let mut first = CacheSession::for_test(directory.paths.clone(), data, index_slots).unwrap();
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

    let mut cold = CacheSession::for_test(directory.paths.clone(), data, index_slots).unwrap();
    assert_eq!(cold.startup(), StartupMode::Cold);
    let mut observed = [0xff_u8; 12];
    let inspect = File::open(&directory.paths.data).unwrap();
    read_exact_file_at(&inspect, &mut observed, stale_offset).unwrap();
    drop(inspect);
    assert_eq!(observed, [0; 12]);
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
    let index_slots = 2 * INDEX_IMAGE_SLOTS_PER_PAGE + 8;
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
    assert!(directory.paths.image.exists());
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
fn warm_footer_and_tail_reads_use_only_reserved_memtables() {
    struct MemTableReads<'a> {
        file: &'a dyn PositionedIo,
        buffers: Vec<std::ops::Range<usize>>,
    }

    impl PositionedIo for MemTableReads<'_> {
        fn read_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
            let start = buffer.as_ptr().addr();
            assert!(
                self.buffers
                    .iter()
                    .any(|range| { start >= range.start && start + buffer.len() <= range.end }),
                "recovery read used an extra allocation"
            );
            self.file.read_at(buffer, offset)
        }

        fn write_at(&self, _: WritePoint, _: &[u8], _: u64) -> io::Result<usize> {
            panic!("restoring MemTables must not write the data file")
        }
    }

    let directory = TestDirectory::new("in-place-recovery");
    let data = production_data_superblock(64 * 1024);
    let mut first = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    for shard in 0..REGION_SHARDS {
        let key = key_for_shard(data, u64::from(shard), 0);
        // Build a multi-page footer in every shard, ending with a partial data page.
        for _ in 0..=RECOVERY_PAGE_SIZE / FOOTER_ENTRY_SIZE {
            eventually_admitted(|| first.put_value(&key, b"unaligned"));
        }
    }
    first.close_warm().unwrap();

    let mut persistence = RegionPersistence::new(directory.paths.clone(), data, OsFileSystem);
    persistence.acquire_exclusive(IoMode::Buffered).unwrap();
    let config = cache_config(data.geometry, 64, RuntimeOptions::default());
    let InspectOutcome::Warm(image) = persistence.inspect_recovery(&config).unwrap() else {
        panic!("expected a warm image");
    };
    let (mut regions, _) = persistence.recover_regions(*image).unwrap().unwrap();
    let shards = REGION_SHARDS as usize;
    for record in &regions.manager.lock().unwrap().regions()[..shards] {
        assert!(record.footer_len as usize > RECOVERY_PAGE_SIZE);
    }
    let size = data.geometry.region_size as usize;
    let limit = AppendStaging::reservation_bytes(shards, size).unwrap();
    let memory = ManagedMemory::try_new(ManagedMemoryLimits {
        memory_limit_bytes: limit,
        reserved_memory_bytes: 0,
    })
    .unwrap();
    let mut staging =
        AppendStaging::try_new(shards, size, data.geometry.region_size, &memory).unwrap();
    let reads = MemTableReads {
        file: &persistence.files().unwrap().data,
        buffers: (0..shards)
            .map(|id| {
                let start = staging.recovery_buffer(id).unwrap().as_ptr().addr();
                start..start + size
            })
            .collect(),
    };
    assert!(restore_active_memtables(&reads, data, &mut regions, &mut staging).unwrap());
    for record in &regions.manager.lock().unwrap().regions()[..shards] {
        assert_eq!(record.footer_len, 0);
        assert!(
            !record
                .completed_used
                .is_multiple_of(RECOVERY_PAGE_SIZE as u64)
        );
    }
    assert_eq!(memory.snapshot().peak_bytes, limit);
    persistence.release_exclusive().unwrap();
}

#[test]
fn invalid_last_footer_discards_all_restored_shards_at_the_memory_floor() {
    let directory = TestDirectory::new("discard-partial-recovery");
    let data = test_data_superblock();
    let mut options = RuntimeOptions {
        append_shards: REGION_SHARDS,
        l1_capacity_bytes: 0,
        ..RuntimeOptions::default()
    };
    options.managed_memory_limit_bytes =
        cache_config(data.geometry, 64, options.clone()).minimum_memory_bytes();
    let open = || {
        CacheSession::for_test_with_options(directory.paths.clone(), data, 64, options.clone())
            .unwrap()
    };
    let mut first = open();
    let keys: Vec<_> = (0..REGION_SHARDS)
        .map(|shard| key_for_shard(data, u64::from(shard), 0))
        .collect();
    for key in &keys {
        eventually_admitted(|| first.put_value(key, b"old"));
    }
    first.close_warm().unwrap();

    let file = File::options()
        .write(true)
        .open(&directory.paths.data)
        .unwrap();
    let offset = data
        .geometry
        .span_offset(REGION_SHARDS - 1, 0, data.geometry.region_size)
        .unwrap();
    write_all_file_at(&file, &vec![0; data.geometry.region_size as usize], offset).unwrap();
    file.sync_data().unwrap();
    drop(file);

    let mut cold = open();
    assert_eq!(cold.startup(), StartupMode::Cold);
    assert_eq!(
        cold.detailed_snapshot()
            .unwrap()
            .region
            .physical_record_count,
        0
    );
    for key in &keys {
        assert!(cold.get_value(key).unwrap().is_none());
        eventually_admitted(|| cold.put_value(key, b"new"));
    }
    cold.close_warm().unwrap();
    let mut recovered = open();
    assert_eq!(recovered.startup(), StartupMode::Warm);
    for key in &keys {
        assert_eq!(recovered.get_value(key).unwrap().unwrap().value(), b"new");
    }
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
        .open(&directory.paths.image)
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
    let index_slots = 2 * INDEX_IMAGE_SLOTS_PER_PAGE;
    let data = test_data_superblock_with_regions(REGION_SHARDS + 1);
    let mut first = CacheSession::for_test(directory.paths.clone(), data, index_slots).unwrap();
    first.close_warm().unwrap();

    let image = File::options()
        .read(true)
        .write(true)
        .open(&directory.paths.image)
        .unwrap();
    write_all_file_at(
        &image,
        &[0x5a],
        RECOVERY_IMAGE_INDEX_OFFSET + RECOVERY_PAGE_SIZE as u64 + 100,
    )
    .unwrap();
    image.sync_data().unwrap();
    drop(image);

    let mut recovered = CacheSession::for_test(directory.paths.clone(), data, index_slots).unwrap();
    assert_eq!(recovered.startup(), StartupMode::Warm);
    let runtime = recovered.regions().unwrap();
    assert_eq!(runtime.lookup_snapshot(0), None);
    assert!(runtime.health.is_healthy());
    assert_eq!(runtime.lookup_snapshot(1), None);
    assert!(!runtime.health.is_healthy());
    assert_eq!(runtime.lookup_snapshot(1), None);
    assert_eq!(runtime.lookup_snapshot(0), None);
    assert!(recovered.close_warm().is_err());

    let mut cold = CacheSession::for_test(directory.paths.clone(), data, index_slots).unwrap();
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
fn running_barrier_failures_abort_prepared_workers_and_release_ownership() {
    // An error before the first write preserves CLEAN. Once a RUNNING
    // generation has been written, the failed open must not roll it back.
    let cases = [
        (
            FaultEvent::Write(WritePoint::State),
            1,
            FaultAction::Error(5),
            StartupMode::Warm,
        ),
        (
            FaultEvent::Write(WritePoint::State),
            2,
            FaultAction::Torn {
                bytes: 128,
                raw_os_error: 5,
            },
            StartupMode::Cold,
        ),
        (
            FaultEvent::Sync(SyncPoint::RunningState),
            1,
            FaultAction::Error(5),
            StartupMode::Cold,
        ),
    ];

    for (event, occurrence, action, expected) in cases {
        let directory = TestDirectory::new("region");
        let index_slots = 8;
        let data = test_data_superblock();
        let mut first = CacheSession::for_test(directory.paths.clone(), data, index_slots).unwrap();
        eventually_admitted(|| first.put_value(b"key", b"value"));
        first.close_warm().unwrap();
        let before = fs::read(&directory.paths.data).unwrap();
        let (file_system, faults) = FaultFileSystem::new();
        faults.arm(event, occurrence, action);
        let opened = CacheSession::for_test_with_file_system(
            directory.paths.clone(),
            data,
            index_slots,
            file_system,
        );
        assert_eq!(opened.err().unwrap().raw_os_error(), Some(5));
        faults.assert_triggered();
        assert!(fs::read(&directory.paths.data).unwrap() == before);
        let mut retry = CacheSession::for_test(directory.paths.clone(), data, index_slots).unwrap();
        assert_eq!(retry.startup(), expected);
        if expected == StartupMode::Warm {
            assert_eq!(retry.get_value(b"key").unwrap().unwrap().value(), b"value");
        }
        retry.close_fast().unwrap();
    }
}

#[test]
fn metadata_validation_distinguishes_corruption_from_scratch_exhaustion() {
    assert!(
        metadata_rejection_reason(RegionMetadataError::ChecksumMismatch, "metadata_invalid")
            .is_ok()
    );
    let failure = metadata_rejection_reason(
        RegionMetadataError::Allocation,
        "append_shards_rebind_invalid",
    )
    .unwrap_err();
    let error = from_io(ErrorOperation::Open, failure);
    assert_eq!(error.kind(), ErrorKind::ResourceExhausted);
    assert!(!error.is_retryable());
}

#[test]
fn recovery_reads_and_handle_failures_preserve_the_clean_image_for_retry() {
    let directory = TestDirectory::new("region");
    let data = test_data_superblock();
    let mut session = CacheSession::for_test(directory.paths.clone(), data, 8).unwrap();
    eventually_admitted(|| session.put_value(b"key", b"value"));
    session.close_warm().unwrap();
    let state = fs::read(&directory.paths.state).unwrap();
    let image = fs::read(&directory.paths.image).unwrap();
    let (file_system, faults) = FaultFileSystem::new();
    let fail_open = |event, occurrence| {
        faults.arm(event, occurrence, FaultAction::Error(5));
        let opened = CacheSession::for_test_with_file_system(
            directory.paths.clone(),
            data,
            8,
            file_system.clone(),
        );
        faults.assert_triggered();
        assert_eq!(opened.err().unwrap().raw_os_error(), Some(5));
        assert!(fs::read(&directory.paths.state).unwrap() == state);
        assert!(fs::read(&directory.paths.image).unwrap() == image);
    };
    // Stop after restoring the Active Regions, then fail each read in
    // that recovery in turn without assuming a particular I/O count.
    fail_open(FaultEvent::CloneDataHandles, 1);
    let reads = faults
        .events()
        .iter()
        .filter(|event| **event == FaultEvent::Read)
        .count();
    assert!(reads > 0);
    for occurrence in 1..=reads {
        fail_open(FaultEvent::Read, occurrence);
    }
    let mut retry = CacheSession::for_test(directory.paths.clone(), data, 8).unwrap();
    assert_eq!(retry.startup(), StartupMode::Warm);
    assert_eq!(retry.get_value(b"key").unwrap().unwrap().value(), b"value");
    retry.close_fast().unwrap();
}

#[cfg(unix)]
#[test]
fn private_mapping_failure_does_not_reject_a_valid_image() {
    let directory = TestDirectory::new("region");
    let data = test_data_superblock();
    let mut session = CacheSession::for_test(directory.paths.clone(), data, 8).unwrap();
    eventually_admitted(|| session.put_value(b"key", b"value"));
    session.close_warm().unwrap();

    let mut persistence = RegionPersistence::new(directory.paths.clone(), data, OsFileSystem);
    persistence.acquire_exclusive(IoMode::Buffered).unwrap();
    let config = cache_config(data.geometry, 8, RuntimeOptions::default());
    let InspectOutcome::Warm(mut image) = persistence.inspect_recovery(&config).unwrap() else {
        panic!("expected a clean image");
    };
    // A write-only descriptor fails mmap without touching the image bytes.
    image.file = File::options()
        .write(true)
        .open(&directory.paths.image)
        .unwrap();
    let error = persistence
        .recover_regions(*image)
        .err()
        .expect("mapping must fail");
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    persistence.release_exclusive().unwrap();

    let mut retry = CacheSession::for_test(directory.paths.clone(), data, 8).unwrap();
    assert_eq!(retry.startup(), StartupMode::Warm);
    assert_eq!(retry.get_value(b"key").unwrap().unwrap().value(), b"value");
    retry.close_fast().unwrap();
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
fn failed_publication_cleanup_preserves_a_replacement_at_the_same_path() {
    let directory = TestDirectory::new("replaced-cleanup-target");
    let path = recovery_temporary_path(&directory.paths.image);
    let original = OsFileSystem.create_locked(&path, IoMode::Buffered).unwrap();
    fs::rename(&path, &directory.paths.image).unwrap();
    let marker = b"new owner";
    fs::write(&path, marker).unwrap();
    let error = OsFileSystem.remove_owned(&path, &original).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    assert_eq!(fs::read(path).unwrap(), marker);
}

#[test]
fn either_clean_slot_survives_a_torn_peer_and_interrupted_image_creation() {
    let directory = TestDirectory::new("torn-sidecars");
    let open =
        || CacheSession::for_test(directory.paths.clone(), test_data_superblock(), 64).unwrap();
    let mut first = open();
    first.put_value(b"kept", b"warm").unwrap();
    first.close_warm().unwrap();
    let temporary = recovery_temporary_path(&directory.paths.image);
    for slot in 0..STATE_SLOT_COUNT {
        let state = fs::read(&directory.paths.state).unwrap();
        let clean = state
            .as_chunks::<RECOVERY_PAGE_SIZE>()
            .0
            .iter()
            .find(|&page| {
                StateRecord::decode(page).is_some_and(|record| record.state == SessionState::Clean)
            })
            .unwrap();
        let mut torn = vec![0x55; STATE_FILE_SIZE];
        let offset = slot * RECOVERY_PAGE_SIZE;
        torn[offset..offset + RECOVERY_PAGE_SIZE].copy_from_slice(clean);
        fs::write(&directory.paths.state, torn).unwrap();
        if slot == 0 {
            fs::write(&temporary, vec![0; 3 * RECOVERY_PAGE_SIZE]).unwrap();
        } else {
            fs::write(&temporary, IMAGE_MAGIC).unwrap();
        }

        let mut recovered = open();
        assert_eq!(recovered.startup(), StartupMode::Warm);
        assert!(!temporary.exists());
        assert_eq!(
            recovered.get_value(b"kept").unwrap().unwrap().value(),
            b"warm"
        );
        recovered.close_warm().unwrap();
    }
}

#[test]
fn recognized_torn_image_and_corrupt_state_still_fall_back_cold() {
    for corrupt_state in [false, true] {
        let directory = TestDirectory::new("damaged-sidecars");
        let open =
            || CacheSession::for_test(directory.paths.clone(), test_data_superblock(), 64).unwrap();
        let mut first = open();
        first.close_warm().unwrap();
        if corrupt_state {
            let mut state = fs::read(&directory.paths.state).unwrap();
            for page in state.as_chunks_mut::<RECOVERY_PAGE_SIZE>().0 {
                page[RECOVERY_PAGE_SIZE - 1] ^= 1;
            }
            fs::write(&directory.paths.state, state).unwrap();
        } else {
            fs::write(&directory.paths.image, IMAGE_MAGIC).unwrap();
        }
        let mut recovered = open();
        assert_eq!(recovered.startup(), StartupMode::Cold);
        assert!(!directory.paths.image.exists());
        recovered.close_fast().unwrap();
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

    let error = format_empty_data(&data, &state, test_data_superblock()).unwrap_err();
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
fn legacy_v1_golden_fixtures_trigger_silent_cold_drop() {
    use crate::fixtures::sparse_golden;

    let v1_data = sparse_golden(include_str!("../recovery/format_v1/data_superblock.golden"));
    let v1_state = sparse_golden(include_str!("../recovery/format_v1/clean_state.golden"));
    let v1_image_header = sparse_golden(include_str!(
        "../recovery/format_v1/recovery_image_header.golden"
    ));

    // Verify v1 golden fixtures are recognized as legacy version 1, not corrupt or unrecognized.
    assert_eq!(
        DataSuperblock::probe(&v1_data),
        DataSuperblockProbe::Unsupported(1)
    );
    assert_eq!(
        StateRecord::probe(&v1_state),
        crate::region::recovery::StateSlotProbe::Unsupported(1)
    );
    assert_eq!(
        RecoveryImageHeader::probe(&v1_image_header),
        RecoveryImageHeaderProbe::Unsupported(1)
    );

    // Place actual v1 golden data/state/image files on disk and verify silent cold drop to v2.
    let directory = TestDirectory::new("legacy-v1-golden");
    let data = test_data_superblock();
    fs::write(&directory.paths.data, &v1_data).unwrap();
    let mut state_bytes = Vec::with_capacity(STATE_FILE_SIZE);
    state_bytes.extend_from_slice(&v1_state);
    state_bytes.extend_from_slice(&v1_state);
    fs::write(&directory.paths.state, &state_bytes).unwrap();
    fs::write(&directory.paths.image, &v1_image_header).unwrap();

    let mut session = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    assert_eq!(session.startup(), StartupMode::Cold);
    assert!(!directory.paths.image.exists());
    session.put_value(b"k", b"v").unwrap();
    session.close_warm().unwrap();

    let mut reopened = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    assert_eq!(reopened.startup(), StartupMode::Warm);
    assert_eq!(reopened.get_value(b"k").unwrap().unwrap().value(), b"v");
    reopened.close_fast().unwrap();
}

#[test]
fn cold_region_reclaim_performs_single_footer_read_and_zero_payload_reads() {
    let directory = TestDirectory::new("cold-reclaim-io-count");
    let region_size = 512 * 1024;
    let data = DataSuperblock {
        geometry: DataGeometry {
            data_file_len: DataGeometry::expected_file_len(region_size, 3).unwrap(),
            region_size,
            region_count: 3,
        },
        ..test_data_superblock()
    };
    let (file_system, faults) = FaultFileSystem::new();
    let options = RuntimeOptions {
        append_shards: 1,
        l1_capacity_bytes: 0,
        io_engine: IoEngineOptions::Posix(PosixIoOptions {
            read_workers: 1,
            write_workers: 1,
            reclaim_workers: 1,
        }),
        stats: StatsOptions {
            activity_counters: true,
            ..Default::default()
        },
        ..RuntimeOptions::default()
    };
    let mut session = CacheSession::for_test_with_file_system_and_options(
        directory.paths.clone(),
        data,
        4096,
        options,
        file_system,
    )
    .unwrap();
    let runtime = session.runtime().unwrap().clone();

    // Fill Region 0 completely with cold 16 KiB records (never read, so heat stays cold).
    let value = vec![0x44_u8; 16 * 1024];
    for idx in 0_u32..30 {
        let key = format!("cold-{idx:03}");
        eventually_admitted(|| runtime.put_l2(key.as_bytes(), &value));
    }
    // Push into Region 1 so Region 0 rotates and gets reclaimed.
    for idx in 30_u32..65 {
        let key = format!("cold-{idx:03}");
        eventually_admitted(|| runtime.put_l2(key.as_bytes(), &value));
    }
    runtime.drain().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while runtime.snapshot().reclaim.regions == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "cold Region reclaim did not complete"
        );
        thread::sleep(Duration::from_millis(5));
    }
    let snap = runtime.snapshot();
    assert!(snap.reclaim.regions >= 1);
    assert_eq!(snap.reclaim.reinsert_records, 0);
    // Cold reclaim must read ONLY the 4 KiB footer per reclaimed Region, NOT the
    // full 512 KiB Region payload!
    assert!(
        snap.reclaim.bytes_read <= snap.reclaim.regions * 8192,
        "expected footer-only reclaim bytes, got {} across {} regions",
        snap.reclaim.bytes_read,
        snap.reclaim.regions
    );
    let read_count = faults
        .events()
        .iter()
        .filter(|event| **event == FaultEvent::Read)
        .count();
    // Each cold Region reclaim performs exactly 1 footer read (plus startup state reads).
    assert!(
        read_count as u64 <= snap.reclaim.regions + 4,
        "expected 1 footer read per cold Region, observed {read_count} reads for {} reclaimed regions",
        snap.reclaim.regions
    );
    session.close_fast().unwrap();
}

#[test]
fn streamed_huge_footer_reclaims_cleanly_over_one_mib_footer() {
    // 8 MiB Region filled with 66,000 tiny 64B records produces a footer of
    // 66,000 * 16 + 64 = 1,056,064 bytes (> 1 MiB RECLAIM_BUFFER_MAX_BYTES),
    // exercising the streamed multi-chunk footer reclaim path.
    let directory = TestDirectory::new("streamed-huge-footer");
    let region_size = 8 * 1024 * 1024;
    let data = DataSuperblock {
        geometry: DataGeometry {
            data_file_len: DataGeometry::expected_file_len(region_size, 3).unwrap(),
            region_size,
            region_count: 3,
        },
        ..test_data_superblock()
    };
    let options = RuntimeOptions {
        append_shards: 1,
        l1_capacity_bytes: 0,
        managed_memory_limit_bytes: 64 * 1024 * 1024,
        io_engine: IoEngineOptions::Posix(PosixIoOptions {
            read_workers: 1,
            write_workers: 1,
            reclaim_workers: 1,
        }),
        stats: StatsOptions {
            activity_counters: true,
            ..Default::default()
        },
        ..RuntimeOptions::default()
    };
    let mut session =
        CacheSession::for_test_with_options(directory.paths.clone(), data, 262_144, options)
            .unwrap();
    let runtime = session.runtime().unwrap().clone();
    // Fill Region 0 completely with tiny 64B records (> 100,000 records, ~1.6 MiB footer).
    let mut count = 0_u32;
    while runtime.snapshot().region_rotations == 0 {
        let key = format!("t{count:06}");
        eventually_admitted(|| runtime.put_l2(key.as_bytes(), &[count as u8]));
        count += 1;
    }
    assert!(
        count > 66_000,
        "expected > 66,000 tiny records (> 1 MiB footer), staged {count}"
    );
    // Trigger reclaim of Region 0 by filling Region 1 with large 256 KiB values.
    let big = vec![0x99_u8; 256 * 1024];
    for idx in 0_u32..36 {
        let key = format!("big-{idx:03}");
        eventually_admitted(|| runtime.put_l2(key.as_bytes(), &big));
    }
    runtime.drain().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while runtime.snapshot().reclaim.regions == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "streamed huge-footer reclaim did not finish"
        );
        thread::sleep(Duration::from_millis(10));
    }
    let snap = runtime.snapshot();
    assert!(snap.reclaim.regions >= 1);
    assert!(snap.reclaim.records_scanned >= 66_000);
    session.close_fast().unwrap();
}

#[test]
fn ahead_reclaim_watermark_starts_proactively_and_wakes_immediately_on_shutdown() {
    // 128 Regions with 1 append shard: low_watermark = 1, ahead_extra = 128/64 = 2,
    // ahead_watermark = 3. Free drops below 3 while still > low_watermark = 1!
    let directory = TestDirectory::new("ahead-reclaim");
    let region_size = 16 * 1024;
    let region_count = 128_u32;
    let data = DataSuperblock {
        geometry: DataGeometry {
            data_file_len: DataGeometry::expected_file_len(region_size, region_count).unwrap(),
            region_size,
            region_count,
        },
        ..test_data_superblock()
    };
    let options = RuntimeOptions {
        append_shards: 1,
        l1_capacity_bytes: 0,
        fill_control: crate::FillControlOptions::Observe(crate::FillLimits::new(
            10 * 1024 * 1024,
            10_000,
        )),
        io_engine: IoEngineOptions::Posix(PosixIoOptions {
            read_workers: 1,
            write_workers: 1,
            reclaim_workers: 1,
        }),
        stats: StatsOptions {
            activity_counters: true,
            ..Default::default()
        },
        ..RuntimeOptions::default()
    };
    let mut session =
        CacheSession::for_test_with_options(directory.paths.clone(), data, 4096, options).unwrap();
    let runtime = session.runtime().unwrap().clone();
    // Write enough 12 KiB values to rotate 125 times so free_regions drops from 127 to 2
    // (strictly > low_watermark = 1, strictly < ahead_watermark = 3).
    let val = vec![0x55_u8; 12 * 1024];
    for idx in 0_u32..126 {
        let key = format!("ahead-{idx:04}");
        eventually_admitted(|| runtime.put_l2(key.as_bytes(), &val));
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while runtime.snapshot().reclaim.regions == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "ahead reclaim must start proactively above low_watermark"
        );
        thread::sleep(Duration::from_millis(5));
    }
    let snap = runtime.snapshot();
    assert!(snap.reclaim.regions >= 1);
    assert_eq!(snap.fill_control.pressure, crate::FillPressure::Healthy);

    // Shutdown must wake ahead pacing immediately without stalling.
    let close_started = std::time::Instant::now();
    session.close_fast().unwrap();
    assert!(
        close_started.elapsed() < Duration::from_secs(1),
        "close_fast stalled during ahead reclaim pacing: {:?}",
        close_started.elapsed()
    );
}

#[test]
fn guarded_canonical_reinsert_prevents_delete_resurrection_and_stale_put_l2_shadowing() {
    use crate::memory::MemoryLookup;
    use crate::memory::MemoryStore;
    use crate::region::DeleteOutcome;
    use crate::region::FlushMode;
    use crate::region::HotReclaimCandidate;
    use crate::region::RegionReclaimStats;
    use crate::region::ReinsertStageOutcome;
    use crate::region::staging::VolatileLookup;

    let region_size = 16 * 1024_u64;
    let region_count = 6_u32;
    let shard_count = 3_u32;
    let data = DataSuperblock {
        geometry: DataGeometry {
            data_file_len: DataGeometry::expected_file_len(region_size, region_count).unwrap(),
            region_size,
            region_count,
        },
        ..test_data_superblock()
    };
    let regions = Arc::new(
        RegionStore::from_recovery(
            PartitionedIndexStorage::anonymous(256).unwrap(),
            empty_region_metadata(data, 256, shard_count).unwrap(),
        )
        .unwrap(),
    );
    regions
        .configure_reclaim_workers(shard_count as usize)
        .unwrap();
    let managed_memory = data_path_memory();
    let staging = AppendStaging::try_new(
        shard_count as usize,
        region_size as usize,
        region_size,
        &managed_memory,
    )
    .unwrap();
    let l1_options = RuntimeOptions {
        l1_capacity_bytes: 1024 * 1024,
        l1_shards: 4,
        ..RuntimeOptions::default()
    };
    let memory = MemoryStore::for_runtime(&l1_options, 64).unwrap();
    let directory = TestDirectory::new("guarded-reinsert");
    let (file, _) = FaultFile::open(&directory.paths.data).unwrap();
    file.set_len(data.geometry.data_file_len).unwrap();
    let engine = IoEngine::for_test(Arc::new(file), 2).unwrap();
    let io_recovery = IoRecovery::new(None);

    // Pick four distinct keys routing to non-zero canonical shards where possible,
    // all initially written into one shard's Region so a single sealed Region holds
    // keys belonging to multiple canonical shards.
    let key_del_empty = b"reinsert-del-empty-active";
    let key_del_nonempty = b"reinsert-del-nonempty-active";
    let key_del_contended = b"reinsert-del-contended-index";
    let key_put_l2 = b"reinsert-put-l2-overwrite";
    let key_survivor = b"reinsert-hot-survivor";
    let keys: [&[u8]; 5] = [
        key_del_empty,
        key_del_nonempty,
        key_del_contended,
        key_put_l2,
        key_survivor,
    ];
    let old_val = vec![0xa1_u8; 512];
    let new_val = vec![0xb2_u8; 512];

    for key in keys {
        let hash = hash_key(data.hash_seed, key);
        let shard = regions.append_shard(hash);
        let rec_bytes = required_record_bytes(key.len(), old_val.len()).unwrap();
        let staged = regions
            .try_stage_value(&staging, shard, hash, rec_bytes, key, &old_val)
            .unwrap();
        let RegionStageValue::Staged { seqno, .. } = staged else {
            panic!("expected initial stage to succeed: {staged:?}");
        };
        assert!(memory.publish(hash, key, &old_val, seqno));
    }

    // Ensure all 3 shards participate in rotation so free_regions drops from 3
    // to 0 (< ahead_watermark = 3) and every sealed Region becomes reclaimable.
    for filler_idx in 0_u32..16 {
        let filler_key = format!("shard-cover-{filler_idx}");
        let hash = hash_key(data.hash_seed, filler_key.as_bytes());
        let shard = regions.append_shard(hash);
        if staging.shard_fill_snapshot(shard).unwrap().is_none() {
            let rec_bytes = required_record_bytes(filler_key.len(), old_val.len()).unwrap();
            let _ = regions
                .try_stage_value(
                    &staging,
                    shard,
                    hash,
                    rec_bytes,
                    filler_key.as_bytes(),
                    &old_val,
                )
                .unwrap();
        }
    }

    // Seal every touched shard so all five records live in durable sealed Regions
    // and volatile MemTables start clean.
    for shard in 0..shard_count as usize {
        if staging.shard_fill_snapshot(shard).unwrap().is_some() {
            regions
                .flush_staging_shard(
                    &staging,
                    &engine,
                    shard,
                    FlushMode::FullSeal,
                    BackgroundIoAttempt::new(&io_recovery, None),
                )
                .unwrap();
        }
    }

    // Touch every key twice in RegionIndex so reclaim classifies all five as hot
    // Reinsert candidates.
    for key in keys {
        let hash = hash_key(data.hash_seed, key);
        assert!(regions.begin_point_read(hash).is_some());
        assert!(regions.begin_point_read(hash).is_some());
    }

    // Collect every sealed Region receipt and prepare its footer entries in RAM,
    // pausing right after the disk read of `V_old` before `try_stage_reinsert`.
    let mut prepared_candidates: Vec<(
        crate::region::manager::RegionReclaimReceipt,
        HotReclaimCandidate,
        Vec<u8>,
    )> = Vec::new();
    while let Some(receipt) = regions.begin_reclaim().unwrap() {
        let region_abs = regions.reclaim_absolute(receipt).unwrap();
        let mut region_bytes = vec![0_u8; receipt.used_offset as usize];
        let inspect = File::open(&directory.paths.data).unwrap();
        read_exact_file_at(&inspect, &mut region_bytes, region_abs).unwrap();
        let footer_len = receipt.footer_len as usize;
        let footer_start = region_bytes.len() - footer_len;
        let entries_len = footer_len - crate::region::footer::FOOTER_TRAILER_SIZE;
        let trailer = crate::region::footer::FooterTrailer::decode(
            &region_bytes[footer_start + entries_len..],
        )
        .unwrap();
        let mut stats = RegionReclaimStats::default();
        let mut hot = Vec::new();
        regions
            .reclaim_prepare_footer_entries(
                receipt,
                &region_bytes[footer_start..footer_start + entries_len],
                trailer.data_end_offset,
                16,
                &mut stats,
                &mut hot,
            )
            .unwrap();
        for candidate in hot {
            let start = candidate.location.offset() as usize;
            let end = trailer.data_end_offset as usize;
            prepared_candidates.push((receipt, candidate, region_bytes[start..end].to_vec()));
        }
    }
    assert_eq!(prepared_candidates.len(), 5);

    // 1a) Empty `active` (`NotNeeded`) delete right before reinsert.
    let hash_del_empty = hash_key(data.hash_seed, key_del_empty);
    let shard_del_empty = regions.append_shard(hash_del_empty);
    assert!(
        staging
            .shard_fill_snapshot(shard_del_empty)
            .unwrap()
            .is_none()
    );
    let DeleteOutcome::Deleted {
        seqno: del_seq_1, ..
    } = regions.try_delete_value(&staging, hash_del_empty).unwrap()
    else {
        panic!("expected empty-active delete to succeed");
    };
    assert!(memory.delete(hash_del_empty, key_del_empty, del_seq_1));

    // 1b) Empty `active` with contended `RegionIndex` partition lock: must fall
    // back to appending a 16B volatile tombstone (keeping `prev_loc` temporarily
    // in `RegionIndex` until flush!) rather than failing or dropping the delete.
    let hash_del_contended = hash_key(data.hash_seed, key_del_contended);
    let shard_del_contended = regions.append_shard(hash_del_contended);
    let held_partition = regions
        .index
        .storage()
        .write_hash_partition(hash_del_contended)
        .unwrap();
    let DeleteOutcome::Deleted {
        seqno: del_seq_2, ..
    } = regions
        .try_delete_value(&staging, hash_del_contended)
        .unwrap()
    else {
        panic!("expected contended-index delete to fall back to a volatile tombstone");
    };
    drop(held_partition);
    assert!(memory.delete(hash_del_contended, key_del_contended, del_seq_2));
    assert!(
        staging
            .has_unflushed_hash(shard_del_contended, hash_del_contended)
            .unwrap()
    );
    assert!(matches!(
        staging.lookup_volatile(
            shard_del_contended,
            hash_del_contended,
            key_del_contended,
            |_, _| ()
        ),
        VolatileLookup::Deleted
    ));

    // 1c) Non-empty `active` (`TombstoneAppend::Appended`) delete right before reinsert.
    let hash_del_nonempty = hash_key(data.hash_seed, key_del_nonempty);
    let shard_del_nonempty = regions.append_shard(hash_del_nonempty);
    let bystander_key = b"active-bystander-entry";
    let bystander_bytes = required_record_bytes(bystander_key.len(), 64).unwrap();
    let bystander_hash = hash_key(data.hash_seed, bystander_key);
    assert!(matches!(
        regions
            .try_stage_value(
                &staging,
                shard_del_nonempty,
                bystander_hash,
                bystander_bytes,
                bystander_key,
                &[0x44_u8; 64],
            )
            .unwrap(),
        RegionStageValue::Staged { .. }
    ));
    assert!(
        staging
            .shard_fill_snapshot(shard_del_nonempty)
            .unwrap()
            .is_some()
    );
    let DeleteOutcome::Deleted {
        seqno: del_seq_3, ..
    } = regions
        .try_delete_value(&staging, hash_del_nonempty)
        .unwrap()
    else {
        panic!("expected non-empty active delete to succeed");
    };
    assert!(memory.delete(hash_del_nonempty, key_del_nonempty, del_seq_3));

    // 2) `put_l2(K, V_new)` right before reinsert (leaving `V_new` unflushed in
    // `active` while `RegionIndex` STILL points at `prev_loc`!).
    let hash_put_l2 = hash_key(data.hash_seed, key_put_l2);
    let shard_put_l2 = regions.append_shard(hash_put_l2);
    let new_rec_bytes = required_record_bytes(key_put_l2.len(), new_val.len()).unwrap();
    let RegionStageValue::Staged {
        seqno: put_l2_seq, ..
    } = regions
        .try_stage_value(
            &staging,
            shard_put_l2,
            hash_put_l2,
            new_rec_bytes,
            key_put_l2,
            &new_val,
        )
        .unwrap()
    else {
        panic!("expected put_l2 staging to succeed");
    };
    assert!(memory.delete(hash_put_l2, key_put_l2, put_l2_seq));

    // Now run `reclaim_process_hot_candidate` on all five in-flight hot records!
    let mut budget = region_size;
    let mut accepting = true;
    let mut reclaim_stats = RegionReclaimStats::default();
    let mut receipts_to_finish = Vec::new();
    for (receipt, candidate, slice) in &prepared_candidates {
        if !receipts_to_finish.contains(receipt) {
            receipts_to_finish.push(*receipt);
        }
        regions
            .reclaim_process_hot_candidate(
                *receipt,
                *candidate,
                slice,
                &mut budget,
                &mut accepting,
                &mut reclaim_stats,
                |record| {
                    let expected_shard = regions.append_shard(record.hash);
                    let (canonical_shard, stage) = regions.try_stage_reinsert(&staging, record)?;
                    assert_eq!(canonical_shard, expected_shard);
                    Ok(match stage {
                        RegionStageReinsert::Value(RegionStageValue::Staged { .. }) => {
                            ReinsertStageOutcome::Staged
                        }
                        RegionStageReinsert::SkippedStale { index_removed } => {
                            ReinsertStageOutcome::SkippedStale { index_removed }
                        }
                        RegionStageReinsert::Value(_) => ReinsertStageOutcome::RejectedPressure,
                    })
                },
            )
            .unwrap();
    }

    // `accepting` must remain true across `SkippedStale`, so `key_survivor` IS
    // reinserted while the three deleted keys and one overwritten key are skipped!
    assert!(accepting);
    assert_eq!(reclaim_stats.reinsert_records, 1);
    assert_eq!(reclaim_stats.reinsert_skipped, 4);

    // Check volatile + L1 visibility BEFORE flushing (including simulating the
    // `prepare_get` L1 promotion callback on volatile lookup!):
    for &(del_key, del_hash, del_shard) in &[
        (key_del_empty.as_slice(), hash_del_empty, shard_del_empty),
        (
            key_del_nonempty.as_slice(),
            hash_del_nonempty,
            shard_del_nonempty,
        ),
        (
            key_del_contended.as_slice(),
            hash_del_contended,
            shard_del_contended,
        ),
    ] {
        let MemoryLookup::Miss(read_token) = memory.lookup(del_hash, del_key) else {
            panic!("deleted key must not reside in L1");
        };
        let lookup = staging.lookup_volatile(del_shard, del_hash, del_key, |val, seq| {
            let _ = memory.promote(read_token, del_hash, del_key, val, seq);
        });
        assert!(!matches!(lookup, VolatileLookup::Hit(())));
        assert!(matches!(
            memory.lookup(del_hash, del_key),
            MemoryLookup::Miss(_)
        ));
        assert!(regions.begin_point_read(del_hash).is_none());
    }

    // - Overwritten `put_l2` key must return `new_val` (never `old_val`) from volatile!
    assert!(matches!(
        staging.lookup_volatile(shard_put_l2, hash_put_l2, key_put_l2, |val, seq| {
            (val.to_vec(), seq)
        }),
        VolatileLookup::Hit((ref val, seq)) if val == &new_val && seq == put_l2_seq
    ));

    // Flush all shards and complete reclaim, then verify post-flush durable state!
    for shard in 0..shard_count as usize {
        if staging.shard_fill_snapshot(shard).unwrap().is_some() {
            regions
                .flush_staging_shard(
                    &staging,
                    &engine,
                    shard,
                    FlushMode::Partial,
                    BackgroundIoAttempt::new(&io_recovery, None),
                )
                .unwrap();
        }
    }
    for receipt in receipts_to_finish {
        regions.complete_reclaim(receipt).unwrap();
    }

    assert!(regions.begin_point_read(hash_del_empty).is_none());
    assert!(regions.begin_point_read(hash_del_contended).is_none());

    let buf_put_l2 = managed_memory.try_read_buffer(4096).unwrap();
    let read_put_l2 = regions
        .read_value(&engine, buf_put_l2, data.hash_seed, key_put_l2)
        .unwrap()
        .expect("overwritten put_l2 key must remain readable after flush");
    assert_eq!(read_put_l2.value(), new_val.as_slice());
    assert_eq!(read_put_l2.seqno(), put_l2_seq);

    let buf_survivor = managed_memory.try_read_buffer(4096).unwrap();
    let read_survivor = regions
        .read_value(&engine, buf_survivor, data.hash_seed, key_survivor)
        .unwrap()
        .expect("untouched hot key must survive reclaim via canonical reinsert");
    assert_eq!(read_survivor.value(), old_val.as_slice());
}

#[test]
fn contended_delete_on_footerless_active_never_reports_unrecorded_success() {
    use crate::region::DeleteOutcome;

    let region_size = 4096_u64;
    let data = DataSuperblock {
        geometry: DataGeometry {
            data_file_len: DataGeometry::expected_file_len(region_size, 4).unwrap(),
            region_size,
            region_count: 4,
        },
        ..test_data_superblock()
    };
    let regions = RegionStore::from_recovery(
        PartitionedIndexStorage::anonymous(64).unwrap(),
        empty_region_metadata(data, 64, 1).unwrap(),
    )
    .unwrap();
    let managed_memory = data_path_memory();
    let staging =
        AppendStaging::try_new(1, region_size as usize, region_size, &managed_memory).unwrap();

    // Stage an oversized single-record footerless entry (> 4096 - 80 = 4016 B)
    // for `other-key` so `active` cannot fit a 16B footer tombstone.
    let other_key = b"other-footerless";
    let other_val = vec![0x77_u8; 3960];
    let other_bytes = required_record_bytes(other_key.len(), other_val.len()).unwrap();
    assert!(other_bytes > (region_size as u32) - 80);
    let other_hash = hash_key(data.hash_seed, other_key);
    assert!(matches!(
        regions
            .try_stage_value(&staging, 0, other_hash, other_bytes, other_key, &other_val)
            .unwrap(),
        RegionStageValue::Staged {
            footerless_full: true,
            ..
        }
    ));

    // Insert target key into `RegionIndex` and hold its partition write lock so
    // `try_delete` encounters `PartitionBusy` while `active` cannot take a 16B tombstone.
    let target_hash = hash_key(data.hash_seed, b"target-under-contention");
    let target_entry = IndexEntry {
        location: PackedLocation::new(2, 0, 64).unwrap(),
    };
    regions.index.upsert(target_hash, target_entry).unwrap();
    let held = regions
        .index
        .storage()
        .write_hash_partition(target_hash)
        .unwrap();
    let outcome = regions.try_delete_value(&staging, target_hash).unwrap();
    drop(held);

    assert!(
        matches!(
            outcome,
            DeleteOutcome::NeedsRotation { shard_id: 0 } | DeleteOutcome::Contended
        ),
        "contended delete without tombstone space must never report Deleted: {outcome:?}"
    );
    assert_eq!(regions.lookup_snapshot(target_hash), Some(target_entry));
}

#[test]
fn flushed_tombstone_only_active_region_rotates_cleanly_without_stale_receipt() {
    let directory = TestDirectory::new("runtime-tombstone-only-rotate");
    let region_size = 64 * 1024;
    // 2 Regions with 1 append shard gives `free_regions == 1` initially and
    // `free_regions == 0` right after the first rotation until reclaim runs.
    let data = DataSuperblock {
        generation: 1,
        cache_uuid: persistent_id(0x88),
        data_identity: persistent_id(0x89),
        hash_seed: 0x0f1e_2d3c_4b5a_6978,
        geometry: DataGeometry {
            data_file_len: DataGeometry::expected_file_len(region_size, 2).unwrap(),
            region_size,
            region_count: 2,
        },
        storage_fingerprint: 0x8889_0098,
    };
    let options = RuntimeOptions {
        append_shards: 1,
        l1_capacity_bytes: 0,
        write_flush_threshold_bytes: 4096,
        io_engine: IoEngineOptions::Posix(PosixIoOptions {
            read_workers: 1,
            write_workers: 1,
            reclaim_workers: 1,
            ..PosixIoOptions::default()
        }),
        ..RuntimeOptions::default()
    };
    let mut session =
        CacheSession::for_test_with_options(directory.paths.clone(), data, 256, options.clone())
            .unwrap();

    {
        let runtime = session.runtime().unwrap().clone();

        // Round 1 (`free_regions == 1`): contended delete on empty Active Region
        // appends a 16B volatile tombstone (`data_end == 0, entry_count == 1`),
        // and `drain()` flushes it via `FlushMode::Partial` (`unflushed == 0`).
        let del_key_1 = b"contended-tomb-1";
        let del_hash_1 = hash_key(data.hash_seed, del_key_1);
        let held_1 = runtime
            .regions()
            .index
            .storage()
            .write_hash_partition(del_hash_1)
            .unwrap();
        eventually_admitted(|| runtime.delete(del_key_1));
        drop(held_1);
        runtime.drain().unwrap();

        let wait_reclaim_idle = || {
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            loop {
                let region = runtime.detailed_snapshot().unwrap().region;
                if region.reclaiming_region_count == 0 && region.sealed_region_count == 0 {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "reclaim worker did not go idle before single-partition read: {region:?}"
                );
                thread::sleep(Duration::from_millis(5));
            }
        };

        // `FooterlessSingle` put (`record_bytes == region_size - 32 > region_size - 80`)
        // requires `entry_count == 0`, triggering `NeedsRotation` on the
        // flushed tombstone-only Region.
        let footerless_key = b"footerless-after-tomb";
        let footerless_val = vec![0x5a_u8; (region_size as usize) - 64 - footerless_key.len()];
        eventually_admitted(|| runtime.put_l2(footerless_key, &footerless_val));
        runtime.drain().unwrap();
        wait_reclaim_idle();
        assert_eq!(runtime.snapshot().health, crate::CacheHealth::Running);
        assert!(runtime.regions().is_healthy());
        assert_eq!(
            runtime.get(footerless_key).unwrap().unwrap().value(),
            footerless_val.as_slice()
        );

        // Round 2 (`free_regions == 0` until reclaim completes on the sealed
        // `FooterlessSingle` Region): stage two contended 16B tombstones onto
        // the newly rotated empty Active Region (`data_end == 0, entry_count == 2`),
        // then `drain()` via `FlushMode::Partial`.
        for del_key in [
            b"contended-tomb-2a".as_slice(),
            b"contended-tomb-2b".as_slice(),
        ] {
            let del_hash = hash_key(data.hash_seed, del_key);
            let held = runtime
                .regions()
                .index
                .storage()
                .write_hash_partition(del_hash)
                .unwrap();
            eventually_admitted(|| runtime.delete(del_key));
            drop(held);
        }
        runtime.drain().unwrap();

        // 32B-aligned boundary normal record (`record_bytes == region_size - 96`)
        // fits normally when `entry_count <= 1` (`+ 80 <= region_size`), but
        // exceeds `region_size` when `entry_count == 2` (`+ 112 > region_size`),
        // triggering rotation of the flushed tombstone-only Region!
        let boundary_key = b"boundary-r-minus-96";
        let boundary_val =
            vec![0x7c_u8; (region_size as usize) - 96 - RECORD_HEADER_SIZE - boundary_key.len()];
        assert_eq!(
            required_record_bytes(boundary_key.len(), boundary_val.len()).unwrap() as u64,
            region_size - 96
        );
        eventually_admitted(|| runtime.put_l2(boundary_key, &boundary_val));
        let tail_key = b"tail-normal-key";
        let tail_val = b"tail-normal-value";
        eventually_admitted(|| runtime.put_l2(tail_key, tail_val));
        runtime.drain().unwrap();
        wait_reclaim_idle();
        assert_eq!(runtime.snapshot().health, crate::CacheHealth::Running);
        assert!(runtime.regions().is_healthy());
        assert_eq!(
            runtime.get(tail_key).unwrap().unwrap().value(),
            tail_val.as_slice()
        );
    }

    session.close_warm().unwrap();
    let mut reopened =
        CacheSession::for_test_with_options(directory.paths.clone(), data, 256, options).unwrap();
    assert_eq!(reopened.startup(), StartupMode::Warm);
    assert_eq!(
        reopened
            .get_value(b"tail-normal-key")
            .unwrap()
            .unwrap()
            .value(),
        b"tail-normal-value"
    );
    reopened.close_fast().unwrap();
}

#[test]
fn reused_memtable_disk_regions_zero_gap_and_padding_across_full_seal_and_warm_close() {
    use crate::region::footer::FOOTER_ENTRY_SIZE;
    use crate::region::footer::FOOTER_TRAILER_SIZE;
    use crate::region::footer::FooterTrailer;

    let directory = TestDirectory::new("reused-memtable-disk-zero-leak");
    let region_size = 64 * 1024_u64;
    let data = DataSuperblock {
        geometry: DataGeometry {
            data_file_len: DataGeometry::expected_file_len(region_size, 6).unwrap(),
            region_size,
            region_count: 6,
        },
        ..test_data_superblock()
    };
    let options = RuntimeOptions {
        append_shards: 1,
        l1_capacity_bytes: 0,
        io_engine: IoEngineOptions::Posix(PosixIoOptions {
            read_workers: 1,
            write_workers: 1,
            reclaim_workers: 1,
        }),
        fill_control: crate::FillControlOptions::Disabled,
        ..RuntimeOptions::default()
    };
    let mut session =
        CacheSession::for_test_with_options(directory.paths.clone(), data, 256, options).unwrap();

    // Rounds 1 & 2: dirty both MemTableBuffers (`active` and `spare`) with `0xAB`
    // and force two FullSeal rotations so `reset_exclusive` recycles both buffers.
    let fill_key_0 = b"fill-0";
    let fill_val_len = (region_size as usize) - 96 - RECORD_HEADER_SIZE - fill_key_0.len();
    let fill_val = vec![0xAB_u8; fill_val_len];
    assert_eq!(
        required_record_bytes(fill_key_0.len(), fill_val.len()).unwrap() as u64,
        region_size - 96
    );
    {
        let runtime = session.runtime().unwrap().clone();
        eventually_admitted(|| runtime.put_l2(fill_key_0, &fill_val));
        eventually_admitted(|| runtime.put_l2(b"fill-1", &fill_val));
        runtime.drain().unwrap();

        // Round 3 (`FullSeal` of reused dirty buffer into Region 2): two small
        // records with non-32B-aligned payloads, then a large record forces FullSeal.
        eventually_admitted(|| runtime.put_l2(b"sf1", b"abcde"));
        eventually_admitted(|| runtime.put_l2(b"sf2", b"fgh"));
        runtime.drain().unwrap();
        eventually_admitted(|| runtime.put_l2(b"fill-3", &fill_val));
        runtime.drain().unwrap();

        // Round 4 (`close_warm` on reused dirty buffer into Region 4): one small
        // unaligned record, then `close_warm()` seals and flushes to disk.
        eventually_admitted(|| runtime.put_l2(b"wc1", b"xyz"));
    }
    session.close_warm().unwrap();

    let inspect = File::open(&directory.paths.data).unwrap();
    let verify_records_padding = |buf: &[u8], data_end: usize, expected_records: usize| {
        let mut cursor = 0_usize;
        let mut count = 0_usize;
        while cursor < data_end {
            let header = RecordHeader::decode(&buf[cursor..cursor + RECORD_HEADER_SIZE]).unwrap();
            let rec_len = header.record_len as usize;
            let payload_end =
                RECORD_HEADER_SIZE + usize::from(header.key_len) + header.value_len as usize;
            assert!(
                payload_end < rec_len,
                "expected non-empty alignment padding for record {count}"
            );
            assert!(
                buf[cursor + payload_end..cursor + rec_len]
                    .iter()
                    .all(|&b| b == 0),
                "record {count} alignment padding on disk leaked stale bytes"
            );
            cursor += rec_len;
            count += 1;
        }
        assert_eq!(cursor, data_end);
        assert_eq!(count, expected_records);
    };

    // Inspect Region 2 (FullSeal from reused 0xAB-dirtied MemTableBuffer).
    let mut region2 = vec![0_u8; region_size as usize];
    read_exact_file_at(
        &inspect,
        &mut region2,
        data.geometry.region_offset(2).unwrap(),
    )
    .unwrap();
    let trailer2 = FooterTrailer::decode(&region2[region2.len() - FOOTER_TRAILER_SIZE..]).unwrap();
    assert_eq!(trailer2.physical_record_count, 2);
    assert_eq!(trailer2.entry_count, 2);
    assert_eq!(
        trailer2.footer_start_offset as usize,
        region2.len() - FOOTER_TRAILER_SIZE - 2 * FOOTER_ENTRY_SIZE
    );
    assert!(trailer2.footer_start_offset > trailer2.data_end_offset);
    assert!(
        region2[trailer2.data_end_offset as usize..trailer2.footer_start_offset as usize]
            .iter()
            .all(|&b| b == 0),
        "FullSeal Region 2 [data_end..footer_start] gap on disk leaked stale bytes"
    );
    verify_records_padding(&region2, trailer2.data_end_offset as usize, 2);

    // Inspect Region 4 (WarmCloseSeal from reused 0xAB-dirtied MemTableBuffer).
    let mut region4_page = vec![0_u8; 4096];
    read_exact_file_at(
        &inspect,
        &mut region4_page,
        data.geometry.region_offset(4).unwrap(),
    )
    .unwrap();
    let trailer4 =
        FooterTrailer::decode(&region4_page[region4_page.len() - FOOTER_TRAILER_SIZE..]).unwrap();
    assert_eq!(trailer4.physical_record_count, 1);
    assert_eq!(trailer4.entry_count, 1);
    assert_eq!(
        trailer4.footer_start_offset as usize,
        region4_page.len() - FOOTER_TRAILER_SIZE - FOOTER_ENTRY_SIZE
    );
    assert!(trailer4.footer_start_offset > trailer4.data_end_offset);
    assert!(
        region4_page[trailer4.data_end_offset as usize..trailer4.footer_start_offset as usize]
            .iter()
            .all(|&b| b == 0),
        "WarmCloseSeal Region 4 [data_end..footer_start] gap on disk leaked stale bytes"
    );
    verify_records_padding(&region4_page, trailer4.data_end_offset as usize, 1);
}

#[test]
fn page_aligned_large_record_zeroes_alignment_gap_and_reads_exact_17_pages() {
    use crate::region::footer::FOOTER_TRAILER_SIZE;
    use crate::region::footer::FooterTrailer;
    use crate::region::reader::describe_read;

    let directory = TestDirectory::new("page-aligned-64k-zero-gap");
    let region_size = 256 * 1024_u64;
    let data = DataSuperblock {
        geometry: DataGeometry {
            data_file_len: DataGeometry::expected_file_len(region_size, 6).unwrap(),
            region_size,
            region_count: 6,
        },
        ..test_data_superblock()
    };
    let options = RuntimeOptions {
        append_shards: 1,
        l1_capacity_bytes: 0,
        io_engine: IoEngineOptions::Posix(PosixIoOptions {
            read_workers: 1,
            write_workers: 1,
            reclaim_workers: 1,
        }),
        fill_control: crate::FillControlOptions::Disabled,
        ..RuntimeOptions::default()
    };
    let mut session =
        CacheSession::for_test_with_options(directory.paths.clone(), data, 256, options).unwrap();

    // Rounds 1 & 2: fill both double-buffered MemTables (`active` and `spare`)
    // with `0xAB` and recycle them through `FullSeal` -> `reset_exclusive`.
    let fill_key = b"fill-0";
    let fill_val = vec![0xAB_u8; (region_size as usize) - 96 - RECORD_HEADER_SIZE - fill_key.len()];
    assert_eq!(
        required_record_bytes(fill_key.len(), fill_val.len()).unwrap() as u64,
        region_size - 96
    );
    let small_key_a = b"small-a";
    let small_val_a = b"hello";
    let small_len_a = required_record_bytes(small_key_a.len(), small_val_a.len()).unwrap() as usize;
    let large_key_a = b"large-64k-a";
    let large_val_a = vec![0x33_u8; 64 * 1024];
    let large_len_a = required_record_bytes(large_key_a.len(), large_val_a.len()).unwrap() as usize;
    assert_eq!(large_len_a, 65_600);
    let small_key_b = b"small-b";
    let small_val_b = b"world";
    let small_len_b = required_record_bytes(small_key_b.len(), small_val_b.len()).unwrap() as usize;
    let large_key_b = b"large-64k-b";
    let large_val_b = vec![0x44_u8; 64 * 1024];
    let warm_small_key = b"warm-sm";
    let warm_small_val = b"tail";
    let warm_small_len =
        required_record_bytes(warm_small_key.len(), warm_small_val.len()).unwrap() as usize;
    let warm_large_key = b"warm-64k";
    let warm_large_val = vec![0x55_u8; 64 * 1024];
    let warm_large_len =
        required_record_bytes(warm_large_key.len(), warm_large_val.len()).unwrap() as usize;

    {
        let runtime = session.runtime().unwrap().clone();
        eventually_admitted(|| runtime.put_l2(fill_key, &fill_val));
        eventually_admitted(|| runtime.put_l2(b"fill-1", &fill_val));
        runtime.drain().unwrap();

        // Region 2 (reused dirty buffer A): small record + partial flush, then
        // 64 KiB record + partial flush.
        eventually_admitted(|| runtime.put_l2(small_key_a, small_val_a));
        runtime.drain().unwrap();
        eventually_admitted(|| runtime.put_l2(large_key_a, &large_val_a));
        runtime.drain().unwrap();

        // Verify partial flush wrote zeroed alignment gap [small_len_a..4096]
        // directly to disk before FullSeal even happens.
        let inspect = File::open(&directory.paths.data).unwrap();
        let mut partial_page = vec![0_u8; 4096];
        read_exact_file_at(
            &inspect,
            &mut partial_page,
            data.geometry.region_offset(2).unwrap(),
        )
        .unwrap();
        assert!(
            partial_page[small_len_a..4096].iter().all(|&b| b == 0),
            "partial flush alignment gap [small_len_a..4096] leaked stale bytes"
        );

        let hash_large_a = hash_key(data.hash_seed, large_key_a);
        let candidate_a = runtime.regions().begin_point_read(hash_large_a).unwrap();
        assert_eq!(candidate_a.entry.location.region_id(), 2);
        assert_eq!(candidate_a.entry.location.offset(), 4096);
        assert_eq!(candidate_a.entry.location.offset() % 4096, 0);
        let desc_a = describe_read(data.geometry, hash_large_a, candidate_a, true).unwrap();
        assert_eq!(desc_a.read_len, 17 * 4096);
        assert_eq!(desc_a.record_range.start, 0);

        // Append a second small + 64 KiB pair into Region 2, then force FullSeal
        // into Region 3 (reused dirty buffer B), then rotate into Region 4.
        eventually_admitted(|| runtime.put_l2(small_key_b, small_val_b));
        eventually_admitted(|| runtime.put_l2(large_key_b, &large_val_b));
        runtime.drain().unwrap();
        let hash_large_b = hash_key(data.hash_seed, large_key_b);
        let candidate_b = runtime.regions().begin_point_read(hash_large_b).unwrap();
        let expected_b_offset = (4096 + large_len_a + small_len_b).next_multiple_of(4096);
        assert_eq!(
            candidate_b.entry.location.offset() as usize,
            expected_b_offset
        );
        let desc_b = describe_read(data.geometry, hash_large_b, candidate_b, true).unwrap();
        assert_eq!(desc_b.read_len, 17 * 4096);
        assert_eq!(desc_b.record_range.start, 0);

        // Force FullSeal on Region 2 via fill-3 (Region 3), then start Region 4
        // (reused dirty buffer A) with a small + 64 KiB pair for `close_warm()`.
        eventually_admitted(|| runtime.put_l2(b"fill-3", &fill_val));
        runtime.drain().unwrap();
        eventually_admitted(|| runtime.put_l2(warm_small_key, warm_small_val));
        runtime.drain().unwrap();
        eventually_admitted(|| runtime.put_l2(warm_large_key, &warm_large_val));
    }
    session.close_warm().unwrap();

    let inspect = File::open(&directory.paths.data).unwrap();
    // Inspect Region 2 (FullSeal): both alignment skip gaps + tail gap are zeroed.
    let mut region2 = vec![0_u8; region_size as usize];
    read_exact_file_at(
        &inspect,
        &mut region2,
        data.geometry.region_offset(2).unwrap(),
    )
    .unwrap();
    let trailer2 = FooterTrailer::decode(&region2[region2.len() - FOOTER_TRAILER_SIZE..]).unwrap();
    assert_eq!(trailer2.physical_record_count, 4);
    assert!(region2[small_len_a..4096].iter().all(|&b| b == 0));
    let second_gap_start = 4096 + large_len_a + small_len_b;
    let second_gap_end = second_gap_start.next_multiple_of(4096);
    assert!(second_gap_end > second_gap_start);
    assert!(
        region2[second_gap_start..second_gap_end]
            .iter()
            .all(|&b| b == 0),
        "FullSeal second alignment gap leaked stale bytes"
    );
    assert!(
        region2[trailer2.data_end_offset as usize..trailer2.footer_start_offset as usize]
            .iter()
            .all(|&b| b == 0),
        "FullSeal [data_end..footer_start] gap leaked stale bytes"
    );
    assert!(RecordHeader::decode(&region2[4096..4096 + RECORD_HEADER_SIZE]).is_some());
    assert!(
        RecordHeader::decode(&region2[second_gap_end..second_gap_end + RECORD_HEADER_SIZE])
            .is_some()
    );

    // Inspect Region 4 (WarmCloseSeal): alignment skip gap + compacted footer gap zeroed.
    let expected_warm_used =
        (4096 + warm_large_len + 2 * 16 + FOOTER_TRAILER_SIZE).next_multiple_of(4096);
    let mut region4 = vec![0_u8; expected_warm_used];
    read_exact_file_at(
        &inspect,
        &mut region4,
        data.geometry.region_offset(4).unwrap(),
    )
    .unwrap();
    let trailer4 = FooterTrailer::decode(&region4[region4.len() - FOOTER_TRAILER_SIZE..]).unwrap();
    assert_eq!(trailer4.physical_record_count, 2);
    assert_eq!(trailer4.data_end_offset as usize, 4096 + warm_large_len);
    assert!(
        region4[warm_small_len..4096].iter().all(|&b| b == 0),
        "WarmCloseSeal alignment gap leaked stale bytes"
    );
    assert!(
        region4[trailer4.data_end_offset as usize..trailer4.footer_start_offset as usize]
            .iter()
            .all(|&b| b == 0),
        "WarmCloseSeal [data_end..footer_start] gap leaked stale bytes"
    );
    assert!(RecordHeader::decode(&region4[4096..4096 + RECORD_HEADER_SIZE]).is_some());
}

#[test]
fn warm_reopen_unaligned_tail_then_append_page_aligned_64k_record() {
    use crate::region::reader::describe_read;

    let directory = TestDirectory::new("warm-reopen-unaligned-tail-64k");
    let region_size = 256 * 1024_u64;
    let data = DataSuperblock {
        geometry: DataGeometry {
            data_file_len: DataGeometry::expected_file_len(region_size, 4).unwrap(),
            region_size,
            region_count: 4,
        },
        ..test_data_superblock()
    };
    let options = RuntimeOptions {
        append_shards: 1,
        l1_capacity_bytes: 0,
        io_engine: IoEngineOptions::Posix(PosixIoOptions {
            read_workers: 1,
            write_workers: 1,
            reclaim_workers: 1,
        }),
        fill_control: crate::FillControlOptions::Disabled,
        ..RuntimeOptions::default()
    };

    let pre1_len = required_record_bytes(b"pre-1".len(), b"alpha".len()).unwrap() as usize;
    let pre2_len = required_record_bytes(b"pre-2".len(), b"beta".len()).unwrap() as usize;
    let pre_end = pre1_len + pre2_len;
    assert_ne!(pre_end % 4096, 0);

    {
        let mut session = CacheSession::for_test_with_options(
            directory.paths.clone(),
            data,
            256,
            options.clone(),
        )
        .unwrap();
        let runtime = session.runtime().unwrap().clone();
        eventually_admitted(|| runtime.put_l2(b"pre-1", b"alpha"));
        eventually_admitted(|| runtime.put_l2(b"pre-2", b"beta"));
        session.close_warm().unwrap();
    }

    let large_val = vec![0x5C_u8; 64 * 1024];
    {
        let mut reopened = CacheSession::for_test_with_options(
            directory.paths.clone(),
            data,
            256,
            options.clone(),
        )
        .unwrap();
        assert_eq!(reopened.startup(), StartupMode::Warm);
        let runtime = reopened.runtime().unwrap().clone();
        eventually_admitted(|| runtime.put_l2(b"post-64k", &large_val));
        // Volatile read before drain succeeds immediately.
        assert_eq!(
            runtime.get(b"post-64k").unwrap().unwrap().value(),
            large_val.as_slice()
        );
        runtime.drain().unwrap();

        let hash = hash_key(data.hash_seed, b"post-64k");
        let candidate = runtime.regions().begin_point_read(hash).unwrap();
        assert_eq!(candidate.entry.location.region_id(), 0);
        assert_eq!(candidate.entry.location.offset(), 4096);
        let desc = describe_read(data.geometry, hash, candidate, true).unwrap();
        assert_eq!(desc.read_len, 17 * 4096);
        assert_eq!(desc.record_range.start, 0);

        let inspect = File::open(&directory.paths.data).unwrap();
        let mut first_page = vec![0_u8; 4096];
        read_exact_file_at(
            &inspect,
            &mut first_page,
            data.geometry.region_offset(0).unwrap(),
        )
        .unwrap();
        assert!(
            first_page[pre_end..4096].iter().all(|&b| b == 0),
            "warm reopen alignment skip gap [pre_end..4096] must be zeroed on disk"
        );
        reopened.close_warm().unwrap();
    }

    let mut third =
        CacheSession::for_test_with_options(directory.paths.clone(), data, 256, options).unwrap();
    assert_eq!(third.startup(), StartupMode::Warm);
    assert_eq!(
        third.get_value(b"pre-1").unwrap().unwrap().value(),
        b"alpha"
    );
    assert_eq!(third.get_value(b"pre-2").unwrap().unwrap().value(), b"beta");
    assert_eq!(
        third.get_value(b"post-64k").unwrap().unwrap().value(),
        large_val.as_slice()
    );
    third.close_fast().unwrap();
}

#[test]
fn mixed_small_and_64k_records_reclaim_and_hot_reinsert() {
    use crate::region::reader::describe_read;

    let directory = TestDirectory::new("mixed-small-64k-reclaim-reinsert");
    let region_size = 1024 * 1024_u64;
    let data = DataSuperblock {
        geometry: DataGeometry {
            data_file_len: DataGeometry::expected_file_len(region_size, 5).unwrap(),
            region_size,
            region_count: 5,
        },
        ..test_data_superblock()
    };
    // With `append_shards = 2` and `region_count = 5`, `ahead_watermark = 2`
    // and `free_regions` starts at 3. After 2 rotations `free_regions` drops
    // to 1 (< ahead_watermark, > 0), triggering ahead reclaim with Standard
    // reinsert budget (`1 MiB / 8 - 4 KiB = 124 KiB`, enough for 1 KiB + 64 KiB).
    let options = RuntimeOptions {
        append_shards: 2,
        l1_capacity_bytes: 0,
        cache_policy: crate::CachePolicy::HighHitRate,
        io_engine: IoEngineOptions::Posix(PosixIoOptions {
            read_workers: 1,
            write_workers: 2,
            reclaim_workers: 1,
        }),
        fill_control: crate::FillControlOptions::Disabled,
        stats: StatsOptions {
            activity_counters: true,
            ..Default::default()
        },
        ..RuntimeOptions::default()
    };
    let mut session =
        CacheSession::for_test_with_options(directory.paths.clone(), data, 1024, options.clone())
            .unwrap();
    let runtime = session.runtime().unwrap().clone();

    let key_for_shard = |target_shard: usize, prefix: &str, start: u32| -> String {
        for n in start.. {
            let candidate = format!("{prefix}-{n}");
            if runtime
                .regions()
                .append_shard(hash_key(data.hash_seed, candidate.as_bytes()))
                == target_shard
            {
                return candidate;
            }
        }
        unreachable!()
    };

    // Phase 1: insert `hot-small` and `hot-64k` into shard 0's first Region,
    // `drain()` to publish them to `RegionIndex`, and heat both keys immediately.
    // Then fill shard 0 until the first `WouldBlock` triggers rotation 1
    // (`free_regions: 3 -> 2 == ahead_watermark`) and stop immediately without
    // retrying into the newly swapped active buffer (so a slow `pwrite` can
    // never cause a 2nd rotation during Phase 1).
    let hot_small_key = key_for_shard(0, "hot-sm", 0);
    let hot_large_key = key_for_shard(0, "hot-64k", 0);
    let hot_small_val = vec![0x11_u8; 1024];
    let hot_large_val = vec![0x22_u8; 64 * 1024];
    let cold_small_val = vec![0x33_u8; 1024];
    let cold_large_val = vec![0x44_u8; 64 * 1024];

    eventually_admitted(|| runtime.put_l2(hot_small_key.as_bytes(), &hot_small_val));
    eventually_admitted(|| runtime.put_l2(hot_large_key.as_bytes(), &hot_large_val));
    runtime.drain().unwrap();
    for _ in 0..3 {
        assert_eq!(
            runtime
                .get(hot_small_key.as_bytes())
                .unwrap()
                .unwrap()
                .value(),
            hot_small_val.as_slice()
        );
        assert_eq!(
            runtime
                .get(hot_large_key.as_bytes())
                .unwrap()
                .unwrap()
                .value(),
            hot_large_val.as_slice()
        );
    }

    let fill_shard_until_rotation = |target_shard: usize,
                                     sm_prefix: &str,
                                     lg_prefix: &str,
                                     target_rotations: u64| {
        let mut seq = 0_u32;
        'fill: while runtime.snapshot().region_rotations < target_rotations {
            let sk = key_for_shard(target_shard, sm_prefix, seq);
            seq += 1;
            let lk = key_for_shard(target_shard, lg_prefix, seq);
            seq += 1;
            for (key, val) in [
                (sk.as_bytes(), cold_small_val.as_slice()),
                (lk.as_bytes(), cold_large_val.as_slice()),
            ] {
                loop {
                    let rotation_started = || {
                        runtime.snapshot().region_rotations >= target_rotations
                            || runtime.regions().rotation_requested(target_shard).unwrap()
                            || u64::from(
                                runtime
                                    .detailed_snapshot()
                                    .unwrap()
                                    .region
                                    .free_region_count,
                            ) <= 3 - target_rotations
                    };
                    if rotation_started() {
                        let rot_deadline = std::time::Instant::now() + Duration::from_secs(5);
                        while runtime.snapshot().region_rotations < target_rotations
                            && std::time::Instant::now() < rot_deadline
                        {
                            thread::sleep(Duration::from_millis(2));
                        }
                        assert!(
                            runtime.snapshot().region_rotations >= target_rotations,
                            "shard {target_shard} rotation {target_rotations} did not complete"
                        );
                        break 'fill;
                    }
                    match runtime.put_l2(key, val) {
                        Ok(_) => break,
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            if rotation_started() {
                                let rot_deadline =
                                    std::time::Instant::now() + Duration::from_secs(5);
                                while runtime.snapshot().region_rotations < target_rotations
                                    && std::time::Instant::now() < rot_deadline
                                {
                                    thread::sleep(Duration::from_millis(2));
                                }
                                assert!(
                                    runtime.snapshot().region_rotations >= target_rotations,
                                    "shard {target_shard} rotation {target_rotations} did not complete"
                                );
                                break 'fill;
                            }
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(error) => {
                            panic!("unexpected shard {target_shard} put_l2 error: {error}")
                        }
                    }
                }
            }
            assert!(
                seq < 200,
                "failed to trigger shard {target_shard} rotation {target_rotations}"
            );
        }
    };

    fill_shard_until_rotation(0, "cold-s0-sm", "cold-s0-64k", 1);
    runtime.drain().unwrap();
    assert_eq!(runtime.snapshot().region_rotations, 1);
    assert_eq!(runtime.snapshot().reclaim.regions, 0);

    // Phase 2: fill shard 1's Active Region until the first `WouldBlock`
    // (`NeedsRotation`) triggers the 2nd rotation, then stop immediately without
    // retrying or calling `drain()`. That leaves both `append_gates[0]` and the
    // global `RegionManager` mutex idle when ahead reclaim reinserts `hot-small`
    // and `hot-64k` onto shard 0.
    fill_shard_until_rotation(1, "cold-s1-sm", "cold-s1-64k", 2);

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while runtime.snapshot().reclaim.regions == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "mixed small/64k Region reclaim did not complete (snap={:?})",
            runtime.snapshot().reclaim
        );
        thread::sleep(Duration::from_millis(5));
    }
    runtime.drain().unwrap();

    let snap = runtime.snapshot();
    assert!(snap.reclaim.regions >= 1);
    assert!(
        snap.reclaim.reinsert_records >= 2,
        "expected both hot-small and hot-64k to reinsert, got {:?}",
        snap.reclaim
    );
    assert_eq!(
        runtime
            .get(hot_small_key.as_bytes())
            .unwrap()
            .unwrap()
            .value(),
        hot_small_val.as_slice()
    );
    assert_eq!(
        runtime
            .get(hot_large_key.as_bytes())
            .unwrap()
            .unwrap()
            .value(),
        hot_large_val.as_slice()
    );

    // Reinserted `hot-64k` must remain 4 KiB page-aligned and read in 17 pages.
    let hash_hot_64k = hash_key(data.hash_seed, hot_large_key.as_bytes());
    let candidate = runtime.regions().begin_point_read(hash_hot_64k).unwrap();
    assert_eq!(candidate.entry.location.offset() % 4096, 0);
    let desc = describe_read(data.geometry, hash_hot_64k, candidate, true).unwrap();
    assert_eq!(desc.read_len, 17 * 4096);
    assert_eq!(desc.record_range.start, 0);

    session.close_warm().unwrap();
    let mut reopened =
        CacheSession::for_test_with_options(directory.paths.clone(), data, 1024, options).unwrap();
    assert_eq!(reopened.startup(), StartupMode::Warm);
    assert_eq!(
        reopened
            .get_value(hot_small_key.as_bytes())
            .unwrap()
            .unwrap()
            .value(),
        hot_small_val.as_slice()
    );
    assert_eq!(
        reopened
            .get_value(hot_large_key.as_bytes())
            .unwrap()
            .unwrap()
            .value(),
        hot_large_val.as_slice()
    );
    reopened.close_fast().unwrap();
}

#[test]
fn footerless_single_delete_after_partial_flush_never_silently_drops_delete() {
    use crate::region::DeleteOutcome;

    let directory = TestDirectory::new("footerless-partial-delete-red");
    let region_size = 4096_u64;
    let data = DataSuperblock {
        geometry: DataGeometry {
            data_file_len: DataGeometry::expected_file_len(region_size, 4).unwrap(),
            region_size,
            region_count: 4,
        },
        ..test_data_superblock()
    };
    let (file, _) = FaultFile::open(&directory.paths.data).unwrap();
    file.set_len(data.geometry.data_file_len).unwrap();
    let engine = IoEngine::for_test(Arc::new(file), 1).unwrap();
    let regions = RegionStore::from_recovery(
        PartitionedIndexStorage::anonymous(64).unwrap(),
        empty_region_metadata(data, 64, 1).unwrap(),
    )
    .unwrap();
    let managed_memory = data_path_memory();
    let staging =
        AppendStaging::try_new(1, region_size as usize, region_size, &managed_memory).unwrap();

    // Stage a FooterlessSingle record (`region_size - 32`).
    let key = b"footerless-k";
    let val = vec![0x42_u8; (region_size as usize) - 32 - RECORD_HEADER_SIZE - key.len()];
    let rec_bytes = required_record_bytes(key.len(), val.len()).unwrap();
    assert_eq!(u64::from(rec_bytes), region_size - 32);
    let hash = hash_key(data.hash_seed, key);
    assert!(matches!(
        regions
            .try_stage_value(&staging, 0, hash, rec_bytes, key, &val)
            .unwrap(),
        RegionStageValue::Staged {
            footerless_full: true,
            ..
        }
    ));

    // Flush via Partial so `flushed_entry_count == 1` and `RegionIndex` holds `hash`.
    let recovery = IoRecovery::new(None);
    let attempt = BackgroundIoAttempt::new(&recovery, None);
    let flushed = regions
        .flush_staging_shard(&staging, &engine, 0, FlushMode::Partial, attempt)
        .unwrap();
    assert!(flushed.is_some());
    assert!(regions.lookup_snapshot(hash).is_some());

    // Under RegionIndex partition contention, `try_delete_value` MUST NOT set
    // `single_record_deleted` and return `Deleted`; it must require rotation.
    let held = regions.index.storage().write_hash_partition(hash).unwrap();
    let outcome = regions.try_delete_value(&staging, hash).unwrap();
    drop(held);
    assert!(
        matches!(
            outcome,
            DeleteOutcome::NeedsRotation { shard_id: 0 } | DeleteOutcome::Contended
        ),
        "contended delete after Partial flush of FooterlessSingle must not silently report Deleted: {outcome:?}"
    );
}

#[test]
fn contended_delete_tombstone_wakes_worker_and_flushes_without_drain() {
    let directory = TestDirectory::new("contended-tombstone-wakes-worker");
    let region_size = 64 * 1024_u64;
    let data = DataSuperblock {
        generation: 1,
        cache_uuid: persistent_id(0xa1),
        data_identity: persistent_id(0xa2),
        hash_seed: 0x0f1e_2d3c_4b5a_6978,
        geometry: DataGeometry {
            data_file_len: DataGeometry::expected_file_len(region_size, 4).unwrap(),
            region_size,
            region_count: 4,
        },
        storage_fingerprint: 0xa1a2_0001,
    };
    let options = RuntimeOptions {
        append_shards: 1,
        l1_capacity_bytes: 0,
        write_flush_threshold_bytes: 4096,
        io_engine: IoEngineOptions::Posix(PosixIoOptions {
            read_workers: 1,
            write_workers: 1,
            reclaim_workers: 1,
            ..PosixIoOptions::default()
        }),
        ..RuntimeOptions::default()
    };
    let mut session =
        CacheSession::for_test_with_options(directory.paths.clone(), data, 256, options).unwrap();

    {
        let runtime = session.runtime().unwrap().clone();
        let key = b"wake-del-key";
        let hash = hash_key(data.hash_seed, key);
        eventually_admitted(|| runtime.put_l2(key, b"value"));
        runtime.drain().unwrap();
        assert!(runtime.regions().lookup_snapshot(hash).is_some());

        // Hold partition write lock so delete stages a tombstone onto the idle shard.
        let held = runtime
            .regions()
            .index
            .storage()
            .write_hash_partition(hash)
            .unwrap();
        runtime.delete(key).unwrap();
        drop(held);

        // Without calling `drain()` or any further `put()`, the background append
        // worker MUST wake up and flush the staged tombstone to clear `RegionIndex`.
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while runtime.regions().lookup_snapshot(hash).is_some() {
            assert!(
                std::time::Instant::now() < deadline,
                "staged PartitionBusy tombstone was never flushed by idle append worker"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    session.close_fast().unwrap();
}

#[cfg(feature = "test-utils")]
#[path = "protocol_trace_tests.rs"]
mod protocol_trace_tests;
