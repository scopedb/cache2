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

#[cfg(not(all(
    feature = "io-uring",
    target_os = "linux",
    any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "riscv64",
        target_arch = "loongarch64",
        target_arch = "powerpc64"
    )
)))]
use std::io;
use std::time::Duration;

use cache2::CacheConfig;
use cache2::CachePolicy;
use cache2::ErrorKind;
use cache2::ErrorOperation;
use cache2::IoEngineOptions;
use cache2::IoMode;
#[cfg(not(all(
    feature = "io-uring",
    target_os = "linux",
    any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "riscv64",
        target_arch = "loongarch64",
        target_arch = "powerpc64"
    )
)))]
use cache2::IoUringOptions;
use cache2::L1EvictionPolicy;
use cache2::LatencyMode;
use cache2::PosixIoOptions;
use cache2::ReadAdmission;
use cache2::RuntimeOptions;
use cache2::SizingOptions;
use cache2::StorageOptions;
#[cfg(not(all(
    feature = "io-uring",
    target_os = "linux",
    any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "riscv64",
        target_arch = "loongarch64",
        target_arch = "powerpc64"
    )
)))]
use tests_integration::test_runtime_options;
use tests_integration::test_storage;

type StorageOptionsCase = (&'static str, fn(&mut StorageOptions));
type RuntimeOptionsCase = (&'static str, fn(&mut RuntimeOptions));

#[test]
fn storage_rejects_unrepresentable_inputs() {
    let cases: [StorageOptionsCase; 11] = [
        ("zero-capacity", |options| options.capacity_bytes = 0),
        ("single-region", |options| options.capacity_bytes = 4096),
        ("unaligned-capacity", |options| {
            options.capacity_bytes = 8193
        }),
        ("capacity-overflow", |options| {
            options.capacity_bytes = u64::MAX
        }),
        ("zero-region-size", |options| options.region_size_bytes = 0),
        ("unaligned-region-size", |options| {
            options.region_size_bytes = 4097
        }),
        ("too-many-regions", |options| {
            *options = StorageOptions::new(33_u64 << 40)
        }),
        ("too-many-entries", |options| {
            options.expected_entries = Some(1_usize << 48)
        }),
        ("oversized-region", |options| {
            options.capacity_bytes = 128 * 1024 * 1024;
            options.region_size_bytes = 64 * 1024 * 1024;
        }),
        ("index-size-overflow", |options| {
            options.expected_entries = Some(usize::MAX / 2)
        }),
        ("index-slot-count-overflow", |options| {
            options.expected_entries = Some(usize::MAX)
        }),
    ];
    for (case, configure) in cases {
        let mut options = StorageOptions::new(2 * 4096);
        options.region_size_bytes = 4096;
        configure(&mut options);
        let error = options.build().unwrap_err();
        assert_eq!(error.operation(), ErrorOperation::BuildStorage, "{case}");
        assert_eq!(error.kind(), ErrorKind::InvalidInput, "{case}");
    }
}

#[test]
fn large_layout_memory_floor_includes_each_l1_policy() {
    const GIB: usize = 1024 * 1024 * 1024;
    let storage = StorageOptions::new(4_u64 << 40).build().unwrap();
    let [clock, s3fifo, sieve] = [
        L1EvictionPolicy::Clock,
        L1EvictionPolicy::S3Fifo,
        L1EvictionPolicy::Sieve,
    ]
    .map(|policy| {
        let mut io = PosixIoOptions::default();
        io.reclaim_workers = 2;
        let mut runtime = RuntimeOptions::default();
        runtime.l1_capacity_bytes = 10 * GIB;
        runtime.managed_memory_limit_bytes = 15 * GIB;
        runtime.io_engine = IoEngineOptions::Posix(io);
        runtime.l1_shards = 64;
        runtime.l1_eviction_policy = policy;
        let config = CacheConfig::new(storage.clone(), runtime.clone()).unwrap();
        let floor = config.minimum_memory_bytes();
        assert!(floor > 14 * GIB);
        runtime.managed_memory_limit_bytes = floor;
        CacheConfig::new(storage.clone(), runtime.clone()).unwrap();
        runtime.managed_memory_limit_bytes = floor - 1;
        let error = CacheConfig::new(storage.clone(), runtime).unwrap_err();
        assert_eq!(error.operation(), ErrorOperation::BuildConfig);
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        floor
    });
    assert_eq!(clock, sieve);
    assert!(s3fifo > sieve);
}

#[test]
fn automatic_wait_capacity_uses_the_selected_engine() {
    let storage = test_storage();
    let mut options = RuntimeOptions::default();
    options.append_shards = 2;
    options.read_admission = ReadAdmission::Wait {
        timeout: Duration::from_millis(1),
        max_waiters: None,
    };
    let mut io = PosixIoOptions::default();
    io.write_workers = 1;
    for workers in [1, 7] {
        io.read_workers = workers;
        options.io_engine = IoEngineOptions::Posix(io);
        let config = CacheConfig::new(storage.clone(), options.clone()).unwrap();
        assert_eq!(
            config.runtime().read_admission,
            ReadAdmission::Wait {
                timeout: Duration::from_millis(1),
                max_waiters: Some(workers),
            }
        );
    }
    options.read_admission = ReadAdmission::Wait {
        timeout: Duration::from_millis(1),
        max_waiters: Some(11),
    };
    let config = CacheConfig::new(storage, options).unwrap();
    assert_eq!(
        config.runtime().read_admission,
        ReadAdmission::Wait {
            timeout: Duration::from_millis(1),
            max_waiters: Some(11),
        }
    );
}

#[test]
fn invalid_runtime_options_are_rejected_when_building_configuration() {
    let cases: [RuntimeOptionsCase; 13] = [
        ("zero-memory-budget", |options| {
            options.managed_memory_limit_bytes = 0
        }),
        ("zero-wait-timeout", |options| {
            options.read_admission = ReadAdmission::Wait {
                timeout: Duration::ZERO,
                max_waiters: None,
            };
        }),
        ("zero-append-shards", |options| options.append_shards = 0),
        ("insufficient-regions", |options| options.append_shards = 3),
        ("too-many-append-shards", |options| {
            options.append_shards = 257
        }),
        ("zero-read-wait-capacity", |options| {
            options.read_admission = ReadAdmission::Wait {
                timeout: Duration::from_millis(1),
                max_waiters: Some(0),
            };
        }),
        ("too-large-read-wait-capacity", |options| {
            options.read_admission = ReadAdmission::Wait {
                timeout: Duration::from_millis(1),
                max_waiters: Some(65_537),
            };
        }),
        ("excessive-read-wait", |options| {
            options.read_admission = ReadAdmission::Wait {
                timeout: Duration::from_secs(5) + Duration::from_nanos(1),
                max_waiters: None,
            };
        }),
        ("l1-exceeds-budget", |options| {
            options.l1_capacity_bytes = 64 * 1024 * 1024;
            options.managed_memory_limit_bytes = 32 * 1024 * 1024;
        }),
        ("fixed-footprint-exceeds-budget", |options| {
            let mut io = PosixIoOptions::default();
            io.read_workers = 2;
            io.write_workers = 2;
            options.io_engine = IoEngineOptions::Posix(io);
            options.l1_capacity_bytes = 0;
            options.managed_memory_limit_bytes = 2 * 1024 * 1024;
            options.write_flush_threshold_bytes = 128 * 1024;
        }),
        ("zero-l1-shards", |options| options.l1_shards = 0),
        ("unaligned-write-flush-threshold", |options| {
            options.write_flush_threshold_bytes = 4097
        }),
        ("oversized-write-flush-threshold", |options| {
            options.write_flush_threshold_bytes = 4 * 1024 * 1024 + 4096
        }),
    ];
    for (case, configure) in cases {
        let mut options = RuntimeOptions::default();
        options.append_shards = 2;
        configure(&mut options);
        let error = CacheConfig::new(test_storage(), options).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput, "{case}");
        assert_eq!(error.operation(), ErrorOperation::BuildConfig, "{case}");
    }
}

#[test]
fn invalid_posix_options_are_rejected_when_building_configuration() {
    for (case, read_workers, write_workers, reclaim_workers) in [
        ("zero-reclaim-workers", 1, 1, 0),
        ("too-many-reclaim-workers", 1, 1, 3),
        ("zero-read-workers", 0, 1, 1),
        ("zero-write-workers", 1, 0, 1),
        ("too-many-read-workers", 4097, 1, 1),
        ("too-many-write-workers", 1, 4097, 1),
    ] {
        let mut io = PosixIoOptions::default();
        io.read_workers = read_workers;
        io.write_workers = write_workers;
        io.reclaim_workers = reclaim_workers;
        let mut options = RuntimeOptions::default();
        options.append_shards = 2;
        options.io_engine = IoEngineOptions::Posix(io);
        let error = CacheConfig::new(test_storage(), options).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput, "{case}");
        assert_eq!(error.operation(), ErrorOperation::BuildConfig, "{case}");
    }
}

#[test]
fn stats_storage_is_bounded_and_included_in_the_memory_floor() {
    let mut options = RuntimeOptions::default();
    options.append_shards = 2;
    let base = CacheConfig::new(test_storage(), options.clone()).unwrap();
    for shards in [0, 3, 65, usize::MAX] {
        let mut invalid = options.clone();
        invalid.stats.shards = shards;
        assert_eq!(
            CacheConfig::new(test_storage(), invalid)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
    }
    let mut enabled = options;
    enabled.stats.request_counters = true;
    enabled.stats.l1_latency = LatencyMode::Full;
    enabled.stats.l2_latency = LatencyMode::Full;
    enabled.stats.mutation_latency = LatencyMode::Full;
    enabled.stats.io_latency = true;
    enabled.stats.shards = 64;
    let configured = CacheConfig::new(test_storage(), enabled.clone()).unwrap();
    assert!(configured.minimum_memory_bytes() > base.minimum_memory_bytes());
    enabled.managed_memory_limit_bytes = base.minimum_memory_bytes();
    assert_eq!(
        CacheConfig::new(test_storage(), enabled)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
}

#[cfg(not(all(
    feature = "io-uring",
    target_os = "linux",
    any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "riscv64",
        target_arch = "loongarch64",
        target_arch = "powerpc64"
    )
)))]
#[test]
fn unavailable_io_engine_is_rejected_when_building_configuration() {
    let mut runtime = test_runtime_options(1, 2);
    runtime.io_engine = IoEngineOptions::IoUring(IoUringOptions::default());
    runtime.write_flush_threshold_bytes = 128 * 1024;
    runtime.stats.activity_counters = false;

    let error = CacheConfig::new(test_storage(), runtime).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert_eq!(error.operation(), ErrorOperation::BuildConfig);
    assert_eq!(error.io_kind(), io::ErrorKind::Unsupported);
    let message = error.as_io_error().to_string();
    #[cfg(not(target_os = "linux"))]
    assert_eq!(message, "io_uring is unavailable on this platform");
    #[cfg(all(
        target_os = "linux",
        not(any(
            target_arch = "x86_64",
            target_arch = "aarch64",
            target_arch = "riscv64",
            target_arch = "loongarch64",
            target_arch = "powerpc64"
        ))
    ))]
    assert_eq!(message, "io_uring is unavailable on this architecture");
    #[cfg(all(
        target_os = "linux",
        any(
            target_arch = "x86_64",
            target_arch = "aarch64",
            target_arch = "riscv64",
            target_arch = "loongarch64",
            target_arch = "powerpc64"
        ),
        not(feature = "io-uring")
    ))]
    assert_eq!(message, "io_uring requires the io-uring crate feature");
}

#[cfg(not(target_os = "linux"))]
#[test]
fn unavailable_direct_io_is_rejected_when_building_configuration() {
    let mut runtime = test_runtime_options(1, 2);
    runtime.io_mode = IoMode::Direct;
    runtime.write_flush_threshold_bytes = 128 * 1024;
    runtime.stats.activity_counters = false;

    let error = CacheConfig::new(test_storage(), runtime).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert_eq!(error.operation(), ErrorOperation::BuildConfig);
    assert_eq!(error.io_kind(), io::ErrorKind::Unsupported);
}

#[test]
fn storage_with_entry_size_uses_format_v2_physical_density() {
    let layout = StorageOptions::with_entry_size(1024 * 1024 * 1024, 32, 64 * 1024)
        .build()
        .unwrap();
    // 32 MiB Regions hold 481 Format v2 page-aligned 64 KiB records (vs 512 naive).
    assert_eq!(layout.region_count(), 32);
    assert_eq!(layout.index_slots(), 32 * 481 * 2);

    // Reject explicit entry sizes whose encoded record exceeds the Region size.
    let mut oversized = StorageOptions::with_entry_size(1024 * 1024, 32, 64 * 1024);
    oversized.region_size_bytes = 32 * 1024;
    let error = oversized.build().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert_eq!(error.operation(), ErrorOperation::BuildStorage);
}

#[test]
fn default_index_scales_with_regions_smaller_than_the_default_entry() {
    for region_size in [4096, 8192, 12288, 16384, 20480] {
        let mut options = StorageOptions::new(64 * region_size);
        options.region_size_bytes = region_size;
        let layout = options.clone().build().unwrap();
        assert_eq!(layout.index_slots(), layout.region_count() as usize * 2);

        options.avg_key_bytes = Some(32);
        if region_size <= 16384 {
            let error = options.clone().build().unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidInput);
            assert_eq!(error.operation(), ErrorOperation::BuildStorage);
        }
        options.expected_entries = Some(100);
        assert_eq!(options.build().unwrap().index_slots(), 200);
    }
}

#[test]
fn planner_validates_and_budgets_statistics_when_sizing_a_new_cache() {
    let sizing = SizingOptions::new(1 << 30, 256 << 20).without_l1();
    let mut stats = sizing.stats;
    stats.shards = 3;
    let error = CacheConfig::plan(sizing.stats(stats)).unwrap_err();
    assert_eq!(error.operation(), ErrorOperation::BuildConfig);
    assert_eq!(error.kind(), ErrorKind::InvalidInput);

    stats.shards = 64;
    stats.io_latency = true;
    stats.request_counters = true;
    let config = CacheConfig::plan(sizing.stats(stats)).unwrap();
    assert_eq!(config.runtime().stats, stats);
    let mut unrecorded = config.runtime().clone();
    unrecorded.stats = sizing.stats;
    let baseline = CacheConfig::new(config.storage().clone(), unrecorded).unwrap();
    assert!(config.minimum_memory_bytes() > baseline.minimum_memory_bytes());
    assert!(config.minimum_memory_bytes() <= sizing.memory_budget_bytes);
}

#[test]
fn increasing_memory_keeps_room_for_a_batch_of_large_l2_reads() {
    let value_bytes = 8 << 20;
    let concurrency = 32;
    let plan = |memory_mib: usize| {
        let memory = memory_mib << 20;
        let config = CacheConfig::plan(
            SizingOptions::new(1 << 30, memory)
                .avg_value_bytes(value_bytes)
                .concurrency(concurrency),
        )
        .unwrap();
        let IoEngineOptions::Posix(pool) = config.runtime().io_engine else {
            panic!("expected a POSIX pool");
        };
        assert_eq!(pool.read_workers, concurrency);
        // Each 8 MiB chunk needs one more page for the key and header.
        // The memory floor already includes one Region of read space.
        let batch = |config: &CacheConfig| {
            let available = memory - config.minimum_memory_bytes()
                + config.storage().region_size_bytes() as usize;
            (available / (value_bytes + 4096)).min(concurrency)
        };
        let mut single = config.runtime().clone();
        single.append_shards = 1;
        let baseline = CacheConfig::new(config.storage().clone(), single).unwrap();
        assert_eq!(batch(&config), batch(&baseline), "{memory_mib} MiB");
        (batch(&config), config.runtime().append_shards)
    };
    let (partial, _) = plan(256);
    assert!((1..concurrency).contains(&partial));
    let writers = [416, 424, 448, 512, 540, 640].map(|memory| {
        let (batch, writers) = plan(memory);
        assert_eq!(batch, concurrency);
        writers
    });
    assert!(writers.is_sorted());
    assert!(writers[writers.len() - 1] > writers[0]);
}

#[test]
fn planning_preserves_large_value_capacity_when_growing_the_io_pools() {
    const DISK: u64 = 1 << 40;
    for memory_mib in [128, 129, 144, 160, 208, 224, 256, 320] {
        let sizing = SizingOptions::new(DISK, memory_mib << 20)
            .avg_value_bytes(4 << 20)
            .concurrency(16);
        let config = CacheConfig::plan(sizing).unwrap();
        let storage = config.storage();
        assert!(storage.peak_disk_bytes() <= DISK);
        assert!(
            DISK - storage.capacity_bytes() <= storage.region_size_bytes(),
            "{memory_mib} MiB left most of the disk unused: {storage:?}"
        );
        if memory_mib > 128 {
            assert!(matches!(
                config.runtime().read_admission,
                ReadAdmission::Wait { .. }
            ));
            let IoEngineOptions::Posix(io) = config.runtime().io_engine else {
                panic!("expected a POSIX pool");
            };
            assert_eq!((io.read_workers, io.write_workers), (16, 4));
        }
    }
}

#[test]
fn config_plan_satisfies_budgets_across_small_and_multi_tb_matrix() {
    const MIB: usize = 1024 * 1024;
    const GIB: u64 = 1024 * 1024 * 1024;
    const GIB_USIZE: usize = 1024 * 1024 * 1024;
    const TIB: u64 = 1024 * GIB;

    // Platform default io_mode: Direct on Linux, Buffered elsewhere.
    let default_io = CacheConfig::plan(SizingOptions::new(64 * 1024 * 1024, 32 * MIB)).unwrap();
    #[cfg(target_os = "linux")]
    assert_eq!(default_io.runtime().io_mode, IoMode::Direct);
    #[cfg(not(target_os = "linux"))]
    assert_eq!(default_io.runtime().io_mode, IoMode::Buffered);

    let matrix = [
        SizingOptions::new(512 * 1024 * 1024, 32 * MIB).io_mode(IoMode::Buffered),
        SizingOptions::new(10 * GIB, 32 * MIB).io_mode(IoMode::Buffered),
        SizingOptions::new(4 * TIB, 64 * MIB).io_mode(IoMode::Buffered),
        SizingOptions::new(u64::MAX, 256 * MIB).io_mode(IoMode::Buffered),
        SizingOptions::new(4 * GIB, 64 * MIB)
            .avg_value_bytes(10 * 1024 * 1024)
            .io_mode(IoMode::Buffered),
        SizingOptions::new(500 * GIB, GIB_USIZE)
            .avg_value_bytes(16 * 1024)
            .io_mode(IoMode::Buffered),
        SizingOptions::new(TIB, 2 * GIB_USIZE)
            .avg_value_bytes(64 * 1024)
            .io_mode(IoMode::Buffered),
        SizingOptions::new(4 * TIB, 4 * GIB_USIZE)
            .avg_value_bytes(256 * 1024)
            .without_l1()
            .io_mode(IoMode::Buffered),
        SizingOptions::new(4 * TIB, 8 * GIB_USIZE)
            .avg_value_bytes(256 * 1024)
            .io_mode(IoMode::Buffered),
        SizingOptions::new(10 * TIB, 8 * GIB_USIZE)
            .avg_value_bytes(64 * 1024)
            .concurrency(32)
            .io_mode(IoMode::Buffered),
    ];

    for sizing in matrix {
        let config = CacheConfig::plan(sizing).unwrap();
        assert!(config.storage().peak_disk_bytes() <= sizing.disk_budget_bytes);
        assert!(config.runtime().managed_memory_limit_bytes <= sizing.memory_budget_bytes);
        assert!(config.minimum_memory_bytes() <= config.runtime().managed_memory_limit_bytes);
        assert_eq!(config, CacheConfig::plan(sizing).unwrap());
    }

    let large_with_l1 = CacheConfig::plan(
        SizingOptions::new(4 * TIB, 8 * GIB_USIZE)
            .avg_value_bytes(256 * 1024)
            .io_mode(IoMode::Buffered),
    )
    .unwrap();
    assert_eq!(
        large_with_l1.runtime().cache_policy,
        CachePolicy::HighHitRate
    );
    assert!(large_with_l1.runtime().l1_capacity_bytes > 0);

    let below_floor = CacheConfig::plan(
        SizingOptions::new(512 * 1024 * 1024, 10 * MIB).io_mode(IoMode::Buffered),
    )
    .unwrap_err();
    assert_eq!(below_floor.kind(), ErrorKind::InvalidInput);
    assert_eq!(below_floor.operation(), ErrorOperation::BuildConfig);
}
