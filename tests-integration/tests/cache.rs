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

use std::env;
use std::fs;
use std::fs::OpenOptions;
use std::io;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::num::NonZeroU32;
use std::path::Path;
use std::path::PathBuf;
use std::process;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use cache2::Cache;
use cache2::CacheConfig;
use cache2::CacheHealth;
use cache2::CacheIoSnapshot;
use cache2::CachePolicy;
use cache2::CacheTier;
use cache2::Error;
use cache2::ErrorKind;
use cache2::ErrorOperation;
use cache2::IoEngineOptions;
use cache2::IoMode;
use cache2::IoOutcome;
use cache2::IoRole;
use cache2::L1EvictionPolicy;
use cache2::LatencyMode;
use cache2::PosixIoOptions;
use cache2::ReadAdmission;
use cache2::RequestLatencyScope;
use cache2::RequestOperation;
use cache2::RequestOutcome;
use cache2::RuntimeOptions;
use cache2::SizingOptions;
use cache2::StartupMode;
use cache2::StatsOptions;
use cache2::StorageOptions;
use cache2::Value;
use crc_fast::crc32_iscsi;
use tests_integration::test_config;
use tests_integration::test_config_with_storage;
use tests_integration::test_config_with_storage_and_shards;
use tests_integration::test_runtime_options;
use tests_integration::test_storage;
use tokio::runtime::Builder;
use tokio::runtime::Handle;

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Cache>();
    assert_send_sync::<Value>();
};

static NEXT_FILE: AtomicU64 = AtomicU64::new(1);

struct TestCache {
    data: PathBuf,
}

impl TestCache {
    fn new(name: &str) -> Self {
        let id = NEXT_FILE.fetch_add(1, Ordering::Relaxed);
        let data = env::temp_dir().join(format!("cache2-{name}-{}-{id}.cache", process::id()));
        Self { data }
    }

    fn sidecar(&self, suffix: &str) -> PathBuf {
        PathBuf::from(format!("{}{suffix}", self.data.display()))
    }

    fn assert_absent(&self) {
        for path in [
            self.data.clone(),
            self.sidecar(".state"),
            self.sidecar(".image"),
            self.sidecar(".image.next"),
        ] {
            assert!(!path.exists(), "unexpected cache file: {}", path.display());
        }
    }
}

impl Drop for TestCache {
    fn drop(&mut self) {
        for path in [
            self.data.clone(),
            self.sidecar(".state"),
            self.sidecar(".image"),
            self.sidecar(".image.next"),
        ] {
            let _ = fs::remove_file(path);
        }
    }
}

fn rewrite_page_version(path: &Path, offset: u64, version: u16) {
    const PAGE_BYTES: usize = 4096;
    const VERSION_OFFSET: usize = 8;
    const CRC_OFFSET: usize = PAGE_BYTES - 4;

    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let mut page = [0_u8; PAGE_BYTES];
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.read_exact(&mut page).unwrap();
    page[VERSION_OFFSET..VERSION_OFFSET + 2].copy_from_slice(&version.to_le_bytes());
    page[CRC_OFFSET..].fill(0);
    let checksum = crc32_iscsi(&page);
    page[CRC_OFFSET..].copy_from_slice(&checksum.to_le_bytes());
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(&page).unwrap();
    file.sync_all().unwrap();
}

fn eventually_admitted<T>(mut put: impl FnMut() -> Result<T, Error>) -> T {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match put() {
            Ok(value) => return value,
            Err(error) if error.kind() == ErrorKind::Overloaded => {
                assert!(
                    Instant::now() < deadline,
                    "write buffer did not make progress"
                );
                thread::yield_now();
            }
            Err(error) => panic!("cache write failed: {error}"),
        }
    }
}

#[tokio::test]
async fn io_pressure_uses_configured_pool_bounds_without_activity_counters() {
    let files = TestCache::new("io-pressure");
    let mut options = test_runtime_options(3, 2);
    options.stats.activity_counters = false;
    assert!(options.background_io_yield_at_reads.is_none());
    for threshold in [0, 4] {
        options.background_io_yield_at_reads = Some(threshold);
        assert!(CacheConfig::new(test_storage(), options.clone()).is_err());
    }
    options.background_io_yield_at_reads = Some(3);
    options.read_admission = ReadAdmission::Wait {
        timeout: Duration::from_secs(1),
        max_waiters: Some(7),
    };
    let config = CacheConfig::new(test_storage(), options).unwrap();
    let cache = Cache::open(&files.data, config).await.unwrap();
    let pressure = cache.io_pressure().unwrap();
    assert_eq!(pressure.read.capacity, 3);
    assert_eq!(pressure.read.in_flight, 0);
    assert_eq!(pressure.write.capacity, 3);
    assert_eq!(pressure.reclaim.capacity, 1);
    assert_eq!(pressure.read_wait_capacity, 7);
    assert_eq!(pressure.read_waiters, 0);
    assert_eq!(pressure.background_io_yield_at_reads, Some(3));
    cache.close_fast().await.unwrap();
    assert_eq!(
        cache.io_pressure().unwrap_err().kind(),
        ErrorKind::Unavailable
    );
}

#[test]
fn explicit_tokio_handle_works_from_a_runtime_without_time_enabled() {
    let files = TestCache::new("explicit-tokio-handle");
    let cache_runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap();
    let caller_runtime = Builder::new_current_thread().build().unwrap();
    let config = test_config(1);
    let minimum_memory_bytes = config.minimum_memory_bytes();
    let mut options = config.runtime().clone();
    options.managed_memory_limit_bytes = minimum_memory_bytes;
    let config = CacheConfig::new(config.storage().clone(), options).unwrap();
    files.assert_absent();

    caller_runtime.block_on(async {
        let cache =
            Cache::open_with_handle(&files.data, config.clone(), cache_runtime.handle().clone())
                .await
                .unwrap();
        assert_eq!(
            cache.snapshot().unwrap().managed_memory_limit_bytes,
            minimum_memory_bytes
        );
        cache.put("key", "value").unwrap();
        cache.drain().await.unwrap();
        cache.close_warm().await.unwrap();

        let reopened = Cache::open_with_handle(&files.data, config, cache_runtime.handle().clone())
            .await
            .unwrap();
        assert_eq!(reopened.startup_mode(), StartupMode::Warm);
        let value = reopened.get("key").await.unwrap().unwrap();
        assert_eq!(value.tier(), CacheTier::L2);
        assert_eq!(value.as_ref(), b"value");
        drop(value);
        reopened.close_fast().await.unwrap();
    });
}

#[tokio::test]
async fn fast_close_always_reopens_empty() {
    let files = TestCache::new("fast-close");
    let cache = Cache::open(&files.data, test_config(1)).await.unwrap();
    assert_eq!(cache.startup_mode(), StartupMode::Cold);
    cache.put("key", "value").unwrap();
    cache.drain().await.unwrap();
    assert_eq!(cache.get("key").await.unwrap().unwrap().as_ref(), b"value");
    cache.close_fast().await.unwrap();

    let reopened = Cache::open(&files.data, test_config(7)).await.unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Cold);
    assert!(reopened.get("key").await.unwrap().is_none());
    reopened.close_fast().await.unwrap();
}

#[tokio::test]
async fn warm_close_with_retained_arc_fences_operations_and_recovers() {
    let files = TestCache::new("warm-close-retained-arc");
    let cache = Arc::new(Cache::open(&files.data, test_config(2)).await.unwrap());
    let retained = Arc::clone(&cache);

    cache.put("key", "value").unwrap();
    cache.close_warm().await.unwrap();

    assert!(cache.get("key").await.unwrap().is_none());
    assert!(retained.get("key").await.unwrap().is_none());
    for error in [
        retained.put("key", "replacement").unwrap_err(),
        retained.put_l2("key", "replacement").unwrap_err(),
        retained.delete("key").unwrap_err(),
        retained.drain().await.unwrap_err(),
        retained.snapshot().unwrap_err(),
        retained.detailed_snapshot().unwrap_err(),
        retained.close_fast().await.unwrap_err(),
    ] {
        assert_eq!(error.kind(), ErrorKind::Unavailable);
        assert!(!error.is_retryable());
    }

    let reopened = Cache::open(&files.data, test_config(2)).await.unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Warm);
    assert_eq!(
        reopened.get("key").await.unwrap().unwrap().as_ref(),
        b"value"
    );
    reopened.close_fast().await.unwrap();
}

#[tokio::test]
async fn warm_close_fences_concurrent_arc_mutations() {
    let files = TestCache::new("warm-close-concurrent-mutations");
    let cache = Arc::new(Cache::open(&files.data, test_config(2)).await.unwrap());
    let writer_cache = Arc::clone(&cache);
    let ready = Arc::new(Barrier::new(2));
    let writer_ready = Arc::clone(&ready);
    let writer = thread::spawn(move || {
        writer_ready.wait();
        let mut accepted = Vec::new();
        for ordinal in 0_u64..256 {
            loop {
                match writer_cache.put(ordinal.to_le_bytes(), ordinal.to_le_bytes()) {
                    Ok(_) => {
                        accepted.push(ordinal);
                        break;
                    }
                    Err(error) if error.kind() == ErrorKind::Overloaded => thread::yield_now(),
                    Err(error) if error.kind() == ErrorKind::Unavailable => return accepted,
                    Err(error) => panic!("concurrent cache write failed: {error}"),
                }
            }
        }
        accepted
    });

    ready.wait();
    cache.close_warm().await.unwrap();
    let accepted = writer.join().unwrap();

    let reopened = Cache::open(&files.data, test_config(2)).await.unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Warm);
    for ordinal in accepted {
        assert_eq!(
            reopened
                .get(ordinal.to_le_bytes())
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            ordinal.to_le_bytes()
        );
    }
    reopened.close_fast().await.unwrap();
}

#[tokio::test]
async fn concurrent_open_reports_structured_busy_error() {
    let files = TestCache::new("concurrent-open");
    let cache = Cache::open(&files.data, test_config(1)).await.unwrap();

    let error = Cache::open(&files.data, test_config(1)).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Busy);
    assert_eq!(error.operation(), ErrorOperation::Open);
    assert!(error.is_retryable());
    assert!(error.raw_os_error().is_some());
    #[cfg(unix)]
    assert_eq!(error.io_kind(), io::ErrorKind::WouldBlock);

    cache.close_fast().await.unwrap();
    let retry = Cache::open(&files.data, test_config(1)).await.unwrap();
    retry.close_fast().await.unwrap();
}

#[tokio::test]
async fn l2_only_put_avoids_l1_until_the_first_demand_read() {
    let files = TestCache::new("l2-only-put");
    let cache = Cache::open(&files.data, test_config(2)).await.unwrap();

    let sequence = eventually_admitted(|| cache.put_l2("key", [7_u8; 16 * 1024]));
    assert_ne!(sequence, 0);
    assert_eq!(cache.detailed_snapshot().unwrap().l1.resident_entries, 0);
    cache.drain().await.unwrap();
    assert_eq!(cache.detailed_snapshot().unwrap().l1.resident_entries, 0);

    let first = cache.get("key").await.unwrap().unwrap();
    assert_eq!(first.tier(), CacheTier::L2);
    assert_eq!(first.as_ref(), &[7_u8; 16 * 1024]);
    drop(first);
    let second = cache.get("key").await.unwrap().unwrap();
    assert_eq!(second.tier(), CacheTier::L1);
    assert_eq!(second.as_ref(), &[7_u8; 16 * 1024]);
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn l2_only_put_best_effort_invalidates_an_older_l1_value() {
    let files = TestCache::new("l2-only-replacement");
    let cache = Cache::open(&files.data, test_config(2)).await.unwrap();

    let old_sequence = eventually_admitted(|| cache.put("key", b"old"));
    let old = cache.get("key").await.unwrap().unwrap();
    assert_eq!(old.tier(), CacheTier::L1);
    drop(old);

    let new_value = vec![9_u8; 16 * 1024];
    let new_sequence = eventually_admitted(|| cache.put_l2("key", &new_value));
    assert!(new_sequence > old_sequence);
    assert_eq!(cache.detailed_snapshot().unwrap().l1.resident_entries, 0);
    cache.drain().await.unwrap();

    let current = cache.get("key").await.unwrap().unwrap();
    assert_eq!(current.tier(), CacheTier::L2);
    assert_eq!(current.as_ref(), new_value);
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn small_regions_retain_distinct_l2_entries_with_implicit_index_sizing() {
    let files = TestCache::new("small-region-default-index");
    let mut storage = StorageOptions::new(15 * 1024 * 1024);
    storage.region_size_bytes = 16 * 1024;
    let mut runtime = test_runtime_options(1, 1);
    runtime.l1_capacity_bytes = 0;
    let config = CacheConfig::new(storage.build().unwrap(), runtime).unwrap();
    let cache = Cache::open(&files.data, config.clone()).await.unwrap();
    for key in 0..512_u64 {
        let mut value = [0; 1024];
        value[..8].copy_from_slice(&key.to_le_bytes());
        eventually_admitted(|| cache.put_l2(key.to_le_bytes(), value));
    }
    cache.drain().await.unwrap();
    assert_eq!(cache.snapshot().unwrap().reclaim.regions, 0);
    assert_eq!(
        cache.detailed_snapshot().unwrap().index.overflow_evictions,
        0
    );
    cache.close_warm().await.unwrap();

    let reopened = Cache::open(&files.data, config).await.unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Warm);
    for key in 0..512_u64 {
        let hit = reopened.get(key.to_le_bytes()).await.unwrap().unwrap();
        assert_eq!(&hit[..8], &key.to_le_bytes());
    }
    reopened.close_fast().await.unwrap();
}

#[tokio::test]
async fn partial_index_pages_retain_l2_entries_across_warm_reopen() {
    async fn retained_keys(cache: &Cache, records: u64) -> Vec<u64> {
        let mut retained = Vec::new();
        for key in 0..records {
            if let Some(hit) = cache.get(key.to_le_bytes()).await.unwrap() {
                assert_eq!(hit.as_ref(), key.to_le_bytes());
                retained.push(key);
            }
        }
        retained
    }

    for (expected_entries, records) in [(254, 250_u64), (758, 750)] {
        let files = TestCache::new("partial-index-page");
        let mut storage = StorageOptions::new(8 * 1024 * 1024);
        storage.region_size_bytes = 1024 * 1024;
        storage.expected_entries = Some(expected_entries);
        let mut runtime = test_runtime_options(1, 1);
        runtime.l1_capacity_bytes = 0;
        let config = CacheConfig::new(storage.build().unwrap(), runtime).unwrap();
        let cache = Cache::open(&files.data, config.clone()).await.unwrap();
        for key in 0..records {
            eventually_admitted(|| cache.put_l2(key.to_le_bytes(), key.to_le_bytes()));
        }
        cache.drain().await.unwrap();
        assert_eq!(cache.snapshot().unwrap().reclaim.regions, 0);
        let retained = retained_keys(&cache, records).await;
        // Allow bounded-probe collisions, but never lose a quarter or half
        // of this working set to a partition with just four slots.
        assert!(retained.len() as u64 >= records * 95 / 100);
        cache.close_warm().await.unwrap();

        let reopened = Cache::open(&files.data, config).await.unwrap();
        assert_eq!(reopened.startup_mode(), StartupMode::Warm);
        assert_eq!(retained_keys(&reopened, records).await, retained);
        reopened.close_fast().await.unwrap();
    }
}

#[tokio::test]
async fn l2_only_put_survives_warm_recovery() {
    let files = TestCache::new("l2-only-warm-recovery");
    let cache = Cache::open(&files.data, test_config(2)).await.unwrap();
    let expected = vec![7_u8; 16 * 1024];

    let sequence = eventually_admitted(|| cache.put_l2("key", &expected));
    assert_ne!(sequence, 0);
    cache.close_warm().await.unwrap();

    let reopened = Cache::open(&files.data, test_config(3)).await.unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Warm);
    assert_eq!(reopened.detailed_snapshot().unwrap().l1.resident_entries, 0);
    let value = reopened.get("key").await.unwrap().unwrap();
    assert_eq!(value.tier(), CacheTier::L2);
    assert_eq!(value.as_ref(), expected);
    drop(value);
    reopened.close_fast().await.unwrap();
}

#[tokio::test]
async fn high_hit_rate_admits_and_promotes_large_chunks_in_roomy_l1_shards() {
    let files = TestCache::new("high-hit-rate");
    let mut runtime = RuntimeOptions::high_hit_rate();
    assert!(matches!(runtime.read_admission, ReadAdmission::Wait { .. }));
    runtime.append_shards = 1;
    runtime.l1_capacity_bytes = 8 * 1024 * 1024;
    runtime.l1_shards = 1;
    let config = CacheConfig::new(test_storage(), runtime.clone()).unwrap();
    let chunk = vec![42; 256 * 1024];
    let cache = Cache::open(&files.data, config).await.unwrap();
    eventually_admitted(|| cache.put("chunk", &chunk));
    assert_eq!(
        cache.get("chunk").await.unwrap().unwrap().tier(),
        CacheTier::L1
    );
    cache.close_warm().await.unwrap();

    runtime.read_admission = ReadAdmission::Immediate;
    for (policy, expected) in [
        (RuntimeOptions::default().cache_policy, CacheTier::L2),
        (CachePolicy::HighHitRate, CacheTier::L1),
    ] {
        runtime.cache_policy = policy;
        let config = CacheConfig::new(test_storage(), runtime.clone()).unwrap();
        let cache = Cache::open(&files.data, config).await.unwrap();
        let first = cache.get("chunk").await.unwrap().unwrap();
        assert_eq!(first.tier(), CacheTier::L2);
        let second = cache.get("chunk").await.unwrap().unwrap();
        assert_eq!(second.tier(), expected);
        assert_eq!(second.as_ref(), chunk);
        cache.close_warm().await.unwrap();
    }
}

#[tokio::test]
async fn write_flush_threshold_does_not_cap_region_sized_staging() {
    let files = TestCache::new("reject-write-buffer-flush");
    let mut runtime = test_runtime_options(1, 2);
    runtime.l1_capacity_bytes = 1024 * 1024;
    runtime.l1_shards = 1;
    let cache = Cache::open(
        &files.data,
        CacheConfig::new(test_storage(), runtime).unwrap(),
    )
    .await
    .unwrap();
    let first = vec![1_u8; 200 * 1024];
    let second = vec![2_u8; 200 * 1024];

    let first_seqno = cache.put("key", &first).unwrap();
    let second_seqno = cache.put("key", &second).unwrap();
    assert!(second_seqno > first_seqno);
    assert_eq!(cache.get("key").await.unwrap().unwrap().as_ref(), second);
    assert_eq!(cache.snapshot().unwrap().write_rejections, 0);
    assert_eq!(
        cache.detailed_snapshot().unwrap().write_buffer_rejections,
        0
    );
    cache.drain().await.unwrap();
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn l1_bypass_may_remain_stale_after_region_completion() {
    let files = TestCache::new("l1-bypass-publication");
    let mut runtime = test_runtime_options(2, 2);
    runtime.l1_capacity_bytes = 512;
    runtime.l1_shards = 1;
    runtime.write_flush_threshold_bytes = 128 * 1024;
    let cache = Cache::open(
        &files.data,
        CacheConfig::new(test_storage(), runtime).unwrap(),
    )
    .await
    .unwrap();

    cache.put("key", "old").unwrap();
    cache.drain().await.unwrap();
    let replacement = vec![9_u8; 1024];
    cache.put("key", &replacement).unwrap();
    assert_eq!(cache.snapshot().unwrap().l1_bypasses, 1);
    let stale = cache.get("key").await.unwrap().unwrap();
    assert_eq!(stale.as_ref(), b"old");
    drop(stale);

    cache.drain().await.unwrap();
    let value = cache.get("key").await.unwrap().unwrap();
    assert!(value.as_ref() == b"old" || value.as_ref() == replacement);
    drop(value);
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn l1_policy_controls_which_entries_fall_back_to_l2() {
    for (policy, resident, evicted) in [
        (None, "b", "c"),
        (Some(L1EvictionPolicy::Clock), "b", "a"),
        (Some(L1EvictionPolicy::S3Fifo), "c", "b"),
    ] {
        let files = TestCache::new("l1-eviction");
        let mut runtime = test_runtime_options(1, 1);
        runtime.l1_shards = 1;
        if let Some(policy) = policy {
            runtime.l1_eviction_policy = policy;
        }
        runtime.l1_capacity_bytes = 3584;
        let config = CacheConfig::new(test_storage(), runtime).unwrap();
        assert_eq!(
            config.runtime().l1_eviction_policy,
            policy.unwrap_or(L1EvictionPolicy::Sieve)
        );
        let cache = Cache::open(&files.data, config).await.unwrap();

        // Three values fit. One hit earns a skip with the default SIEVE policy
        // but does not promote the second entry out of the S3-FIFO small queue.
        for key in ["a", "b", "c"] {
            eventually_admitted(|| cache.put(key, [1; 1024]));
        }
        assert_eq!(cache.get("b").await.unwrap().unwrap().tier(), CacheTier::L1);
        for key in ["d", "e"] {
            eventually_admitted(|| cache.put(key, [1; 1024]));
        }
        cache.drain().await.unwrap();
        assert_eq!(cache.snapshot().unwrap().l1_evictions, 2);
        assert_eq!(
            cache.get(resident).await.unwrap().unwrap().tier(),
            CacheTier::L1
        );
        assert_eq!(
            cache.get(evicted).await.unwrap().unwrap().tier(),
            CacheTier::L2
        );
        cache.close_fast().await.unwrap();
    }
}

#[tokio::test]
async fn default_l1_adapts_to_a_new_cyclic_working_set() {
    let files = TestCache::new("l1-working-set-change");
    let mut runtime = test_runtime_options(1, 1);
    runtime.l1_shards = 1;
    runtime.l1_capacity_bytes = 137 * 1024;
    let config = CacheConfig::new(test_storage(), runtime).unwrap();
    let cache = Cache::open(&files.data, config).await.unwrap();

    // Fill L1 and mark an old prefix hot. The new working set fits alone,
    // but cannot coexist with that prefix.
    for key in 0..128_u8 {
        eventually_admitted(|| cache.put([key], [key; 1024]));
    }
    let working_set = 128..224_u8;
    for key in working_set.clone() {
        eventually_admitted(|| cache.put_l2([key], [key; 1024]));
    }
    cache.drain().await.unwrap();
    for key in 0..48_u8 {
        assert_eq!(
            cache.get([key]).await.unwrap().unwrap().tier(),
            CacheTier::L1
        );
    }
    for tier in [CacheTier::L2, CacheTier::L1] {
        for key in working_set.clone() {
            let value = cache.get([key]).await.unwrap().unwrap();
            assert_eq!(value.as_ref(), &[key; 1024]);
            assert_eq!(value.tier(), tier, "key {key}");
        }
    }
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn pinned_l1_bypasses_preserve_l2_across_policy_changes() {
    const KEYS: u8 = 128;
    let files = TestCache::new("pinned-l1-warm");
    let mut runtime = test_runtime_options(1, 1);
    runtime.l1_shards = 1;
    runtime.l1_capacity_bytes = 1536;
    let config = CacheConfig::new(test_storage(), runtime.clone()).unwrap();
    let cache = Cache::open(&files.data, config).await.unwrap();
    // All keys fit in a single L2 Region, but L1 can hold only one value.
    for key in 0..KEYS {
        eventually_admitted(|| cache.put([key], [key; 1024]));
    }
    cache.close_warm().await.unwrap();

    for policy in [
        L1EvictionPolicy::S3Fifo,
        L1EvictionPolicy::Clock,
        L1EvictionPolicy::Sieve,
    ] {
        runtime.l1_eviction_policy = policy;
        let config = CacheConfig::new(test_storage(), runtime.clone()).unwrap();
        let cache = Cache::open(&files.data, config).await.unwrap();
        assert_eq!(cache.startup_mode(), StartupMode::Warm);
        let held = cache.get([0]).await.unwrap().unwrap();
        for key in 1..KEYS {
            let value = cache.get([key]).await.unwrap().unwrap();
            assert_eq!(value.tier(), CacheTier::L2);
            assert_eq!(value.as_ref(), &[key; 1024]);
        }
        assert_eq!(held.as_ref(), &[0; 1024]);
        let snapshot = cache.snapshot().unwrap();
        assert_eq!(snapshot.l1_promotions, 1);
        assert_eq!(snapshot.l1_bypasses, u64::from(KEYS - 1));
        assert_eq!(snapshot.l1_evictions, 0);

        drop(held);
        assert_eq!(cache.get([1]).await.unwrap().unwrap().tier(), CacheTier::L2);
        assert_eq!(cache.get([1]).await.unwrap().unwrap().tier(), CacheTier::L1);
        assert_eq!(cache.snapshot().unwrap().l1_evictions, 1);
        cache.close_warm().await.unwrap();
    }
}

#[tokio::test]
async fn latest_put_survives_warm_recovery() {
    let files = TestCache::new("latest-warm-recovery");
    let cache = Cache::open(&files.data, test_config(3)).await.unwrap();
    for version in 0_u8..64 {
        eventually_admitted(|| cache.put("key", [version; 1024]));
    }
    cache.close_warm().await.unwrap();

    let reopened = Cache::open(&files.data, test_config(5)).await.unwrap();
    let value = reopened.get("key").await.unwrap().unwrap();
    assert_eq!(value.tier(), CacheTier::L2);
    assert_eq!(value.as_ref(), &[63; 1024]);
    drop(value);
    reopened.close_fast().await.unwrap();
}

#[tokio::test]
async fn runtime_options_can_change_across_a_warm_reopen() {
    let files = TestCache::new("warm-close");
    let cache = Cache::open(&files.data, test_config(1)).await.unwrap();
    cache.put("key", vec![7_u8; 16 * 1024]).unwrap();
    cache.drain().await.unwrap();
    cache.close_warm().await.unwrap();

    let mut io = PosixIoOptions::default();
    io.read_workers = 7;
    io.write_workers = 2;
    io.reclaim_workers = 2;
    let mut reopened_options = test_runtime_options(2, 2);
    reopened_options.io_engine = IoEngineOptions::Posix(io);
    reopened_options.l1_capacity_bytes = 2 * 1024 * 1024;
    reopened_options.l1_eviction_policy = L1EvictionPolicy::S3Fifo;
    reopened_options.l1_shards = 7;
    reopened_options.write_flush_threshold_bytes = 64 * 1024;
    reopened_options.stats.activity_counters = false;
    reopened_options.read_admission = ReadAdmission::Wait {
        timeout: Duration::from_millis(10),
        max_waiters: None,
    };
    let reopened = Cache::open(
        &files.data,
        CacheConfig::new(test_storage(), reopened_options).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Warm);
    let first = reopened.get("key").await.unwrap().unwrap();
    assert_eq!(first.tier(), CacheTier::L2);
    assert_eq!(first.as_ref(), vec![7_u8; 16 * 1024]);
    drop(first);
    assert!(!reopened.snapshot().unwrap().activity_counters_enabled);
    reopened.close_fast().await.unwrap();
}

#[tokio::test]
async fn append_shards_rebind_across_warm_reopens() {
    let files = TestCache::new("append-shards");
    let storage = test_storage();

    let cache = Cache::open(
        &files.data,
        test_config_with_storage_and_shards(1, storage.clone(), 1),
    )
    .await
    .unwrap();
    cache.put("old-key", [7_u8; 1024]).unwrap();
    cache.close_warm().await.unwrap();

    let reopened = Cache::open(
        &files.data,
        test_config_with_storage_and_shards(2, storage.clone(), 2),
    )
    .await
    .unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Warm);
    assert_eq!(
        reopened.get("old-key").await.unwrap().unwrap().as_ref(),
        &[7_u8; 1024]
    );
    reopened.put("new-key", [9_u8; 1024]).unwrap();
    reopened.close_warm().await.unwrap();

    let recovered = Cache::open(
        &files.data,
        test_config_with_storage_and_shards(2, storage.clone(), 2),
    )
    .await
    .unwrap();
    assert_eq!(recovered.startup_mode(), StartupMode::Warm);
    assert_eq!(
        recovered.get("new-key").await.unwrap().unwrap().as_ref(),
        &[9_u8; 1024]
    );
    recovered.close_warm().await.unwrap();

    let shrunk = Cache::open(
        &files.data,
        test_config_with_storage_and_shards(1, storage.clone(), 1),
    )
    .await
    .unwrap();
    assert_eq!(shrunk.startup_mode(), StartupMode::Warm);
    assert_eq!(
        shrunk.get("old-key").await.unwrap().unwrap().as_ref(),
        &[7_u8; 1024]
    );
    assert_eq!(
        shrunk.get("new-key").await.unwrap().unwrap().as_ref(),
        &[9_u8; 1024]
    );
    shrunk.put("shrunk-key", [11_u8; 1024]).unwrap();
    shrunk.close_warm().await.unwrap();

    let stable = Cache::open(
        &files.data,
        test_config_with_storage_and_shards(1, storage, 1),
    )
    .await
    .unwrap();
    assert_eq!(stable.startup_mode(), StartupMode::Warm);
    assert_eq!(
        stable.get("shrunk-key").await.unwrap().unwrap().as_ref(),
        &[11_u8; 1024]
    );
    stable.close_fast().await.unwrap();
}

#[tokio::test]
async fn delete_is_sequenced_and_warm_recoverable() {
    let files = TestCache::new("delete-warm-recovery");
    let cache = Cache::open(&files.data, test_config(3)).await.unwrap();
    let put_sequence = cache.put("key", "one").unwrap();
    cache.drain().await.unwrap();
    let records_before_delete = cache
        .detailed_snapshot()
        .unwrap()
        .region
        .physical_record_count;

    let delete_sequence = cache.delete("key").unwrap();
    assert!(delete_sequence > put_sequence);
    cache.drain().await.unwrap();
    assert!(cache.get("key").await.unwrap().is_none());
    assert_eq!(
        cache
            .detailed_snapshot()
            .unwrap()
            .region
            .physical_record_count,
        records_before_delete
    );
    cache.close_warm().await.unwrap();

    let reopened = Cache::open(&files.data, test_config(5)).await.unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Warm);
    assert!(reopened.get("key").await.unwrap().is_none());

    let replacement_sequence = reopened.put("key", "new").unwrap();
    assert!(replacement_sequence > delete_sequence);
    reopened.drain().await.unwrap();
    assert_eq!(reopened.get("key").await.unwrap().unwrap().as_ref(), b"new");
    reopened.close_fast().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_mixed_mutations_never_return_wrong_key_or_future_values() {
    const WRITERS: usize = 4;
    const READERS: usize = 4;
    const KEY_COUNT: usize = 64;
    const WRITES_PER_CLIENT: usize = 256;
    const VALUE_SIZES: [usize; 3] = [256, 4 * 1024, 16 * 1024];
    const HEADER_BYTES: usize = 16;

    let files = TestCache::new("concurrent-mixed");
    let cache = Cache::open(&files.data, test_config(4)).await.unwrap();
    let keys: Vec<_> = (0..KEY_COUNT)
        .map(|key| {
            format!("mixed-key-{key:04}")
                .into_bytes()
                .into_boxed_slice()
        })
        .collect();
    let announced: Vec<_> = (0..KEY_COUNT).map(|_| AtomicU64::new(0)).collect();
    let writers_left = AtomicUsize::new(WRITERS);
    let start = AtomicBool::new(false);
    let hits = AtomicU64::new(0);
    let runtime = Handle::current();

    thread::scope(|scope| {
        for writer in 0..WRITERS {
            let cache = &cache;
            let keys = &keys;
            let announced = &announced;
            let writers_left = &writers_left;
            let start = &start;
            scope.spawn(move || {
                while !start.load(Ordering::Acquire) {
                    thread::yield_now();
                }
                let mut value = vec![0_u8; *VALUE_SIZES.iter().max().unwrap()];
                for ordinal in 0..WRITES_PER_CLIENT {
                    let key_index = writer + (ordinal % (KEY_COUNT / WRITERS)) * WRITERS;
                    let version = u64::try_from(ordinal + 1).unwrap();
                    let value_len = VALUE_SIZES[(ordinal + key_index) % VALUE_SIZES.len()];
                    let pattern = (version ^ key_index as u64) as u8;
                    value[..value_len].fill(pattern);
                    value[..8].copy_from_slice(&version.to_le_bytes());
                    value[8..HEADER_BYTES].copy_from_slice(&(key_index as u64).to_le_bytes());
                    announced[key_index].store(version, Ordering::SeqCst);
                    if ordinal % 2 == 0 {
                        eventually_admitted(|| cache.put(&keys[key_index], &value[..value_len]));
                    } else {
                        eventually_admitted(|| cache.put_l2(&keys[key_index], &value[..value_len]));
                    }
                    if ordinal % 11 == 10 {
                        eventually_admitted(|| cache.delete(&keys[key_index]));
                    }
                }
                writers_left.fetch_sub(1, Ordering::Release);
            });
        }

        for reader in 0..READERS {
            let cache = &cache;
            let keys = &keys;
            let announced = &announced;
            let writers_left = &writers_left;
            let start = &start;
            let hits = &hits;
            let runtime = runtime.clone();
            scope.spawn(move || {
                while !start.load(Ordering::Acquire) {
                    thread::yield_now();
                }
                let mut ordinal = reader;
                while writers_left.load(Ordering::Acquire) != 0 {
                    let key_index = ordinal % KEY_COUNT;
                    ordinal = ordinal.wrapping_add(READERS);
                    let Some(value) = runtime.block_on(cache.get(&keys[key_index])).unwrap() else {
                        continue;
                    };
                    assert!(value.len() >= HEADER_BYTES);
                    let version = u64::from_le_bytes(value[..8].try_into().unwrap());
                    let observed_key =
                        u64::from_le_bytes(value[8..HEADER_BYTES].try_into().unwrap());
                    let latest = announced[key_index].load(Ordering::SeqCst);
                    assert_eq!(observed_key, key_index as u64);
                    assert!(version != 0 && version <= latest);
                    let writer_ordinal = usize::try_from(version - 1).unwrap();
                    let expected_len =
                        VALUE_SIZES[(writer_ordinal + key_index) % VALUE_SIZES.len()];
                    let pattern = (version ^ key_index as u64) as u8;
                    assert_eq!(value.len(), expected_len);
                    assert!(value[HEADER_BYTES..].iter().all(|byte| *byte == pattern));
                    hits.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        start.store(true, Ordering::Release);
    });

    cache.drain().await.unwrap();
    let snapshot = cache.snapshot().unwrap();
    assert_eq!(snapshot.health, CacheHealth::Running);
    assert_eq!(snapshot.puts, (WRITERS * WRITES_PER_CLIENT) as u64);
    assert_eq!(
        snapshot.deletes,
        (WRITERS * (WRITES_PER_CLIENT / 11)) as u64
    );
    assert_eq!(snapshot.io_failures, 0);
    assert!(hits.load(Ordering::Relaxed) > 0);
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn public_key_and_record_size_limits_are_enforced() {
    let files = TestCache::new("entry-size-errors");
    let cache = Cache::open(&files.data, test_config(1)).await.unwrap();
    let oversized_key = vec![0_u8; 4 * 1024 + 1];
    let oversized_value = vec![0_u8; 512 * 1024];

    let error = cache.put(&oversized_key, b"value").unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert_eq!(error.operation(), ErrorOperation::Put);
    assert_eq!(error.io_kind(), io::ErrorKind::InvalidInput);

    let error = cache.put(b"too-large", &oversized_value).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert_eq!(error.operation(), ErrorOperation::Put);
    assert!(!error.is_retryable());
    assert!(!cache.snapshot().unwrap().health.is_terminal());
    cache.put("fits", b"value").unwrap();

    let error = cache.put_l2(&oversized_key, b"value").unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert_eq!(error.operation(), ErrorOperation::PutL2);

    let error = cache.delete(&oversized_key).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert_eq!(error.operation(), ErrorOperation::Delete);
    assert!(cache.get(&oversized_key).await.unwrap().is_none());
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn region_sized_records_remain_l2_only_and_warm_recover() {
    let files = TestCache::new("region-sized-record");
    let cache = Cache::open(&files.data, test_config(1)).await.unwrap();
    let large_value = vec![7_u8; 512 * 1024 - 64];

    cache.put(b"large", &large_value).unwrap();
    cache.drain().await.unwrap();
    for _ in 0..2 {
        let value = cache.get(b"large").await.unwrap().unwrap();
        assert_eq!(value.tier(), CacheTier::L2);
        assert_eq!(value.as_ref(), large_value);
    }
    cache.close_warm().await.unwrap();

    let reopened = Cache::open(&files.data, test_config(1)).await.unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Warm);
    let value = reopened.get(b"large").await.unwrap().unwrap();
    assert_eq!(value.tier(), CacheTier::L2);
    assert_eq!(value.as_ref(), large_value);
    drop(value);
    reopened.close_fast().await.unwrap();
}

#[tokio::test]
async fn cold_start_removes_stale_recovery_files() {
    let files = TestCache::new("stale-recovery-files");
    let image = files.sidecar(".image");
    let temporary = files.sidecar(".image.next");
    let first = Cache::open(&files.data, test_config(2)).await.unwrap();
    first.close_warm().await.unwrap();
    fs::copy(&image, &temporary).unwrap();
    fs::remove_file(&files.data).unwrap();

    let cache = Cache::open(&files.data, test_config(2)).await.unwrap();
    assert!(!image.exists());
    assert!(!temporary.exists());
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn minimum_region_stores_its_first_record_at_offset_zero_and_recovers() {
    let files = TestCache::new("minimum-region");
    let mut storage_options = StorageOptions::new(2 * 4096);
    storage_options.region_size_bytes = 4096;
    storage_options.expected_entries = Some(51);
    let storage = storage_options.build().unwrap();
    let value = vec![0x5a; 128];

    let cache = Cache::open(
        &files.data,
        test_config_with_storage_and_shards(1, storage.clone(), 1),
    )
    .await
    .unwrap();
    cache.put("first", &value).unwrap();
    cache.close_warm().await.unwrap();

    let recovered = Cache::open(
        &files.data,
        test_config_with_storage_and_shards(1, storage, 1),
    )
    .await
    .unwrap();
    assert_eq!(recovered.startup_mode(), StartupMode::Warm);
    assert_eq!(
        recovered.get("first").await.unwrap().unwrap().as_ref(),
        value
    );
    recovered.close_fast().await.unwrap();
}

#[tokio::test]
async fn reported_peak_disk_bytes_covers_atomic_warm_publication() {
    let files = TestCache::new("disk-bound");
    let storage = test_storage();
    let static_peak = storage.peak_disk_bytes();
    let config = test_config_with_storage(2, storage);
    let peak_disk_bytes = config.storage().peak_disk_bytes();
    assert_eq!(peak_disk_bytes, static_peak);
    files.assert_absent();

    let cache = Cache::open(&files.data, config).await.unwrap();
    cache.put("key", vec![7_u8; 16 * 1024]).unwrap();
    cache.close_warm().await.unwrap();

    let image = files.sidecar(".image");
    let temporary = files.sidecar(".image.next");
    fs::copy(&image, &temporary).unwrap();
    let logical_bytes = [
        files.data.clone(),
        files.sidecar(".state"),
        image,
        temporary,
    ]
    .into_iter()
    .map(|path| fs::metadata(path).unwrap().len())
    .sum::<u64>();

    assert_eq!(logical_bytes, peak_disk_bytes);
}

#[tokio::test]
async fn planned_warm_reopen_keeps_a_full_batch_of_indexed_read_buffers() {
    // A non-power-of-two chunk needs a larger buffer than its encoded
    // length once the durable index has rounded it to a size class.
    const CHUNK: usize = (2 << 20) + (128 << 10);
    const BATCH: usize = 32;
    let sizing = |disk, memory| {
        SizingOptions::new(disk, memory)
            .avg_value_bytes(CHUNK)
            .concurrency(BATCH)
            .without_l1()
            .io_mode(IoMode::Buffered)
    };
    let files = TestCache::new("planned-batch");
    let initial = CacheConfig::plan(sizing(64 << 20, 128 << 20)).unwrap();
    let storage = initial.storage().clone();
    let cache = Cache::open(&files.data, initial).await.unwrap();
    cache.put_l2(b"chunk", vec![0x5a; CHUNK]).unwrap();
    cache.close_warm().await.unwrap();
    drop(cache);

    let next = CacheConfig::plan(sizing(128 << 20, 160 << 20)).unwrap();
    assert_ne!(next.storage(), &storage);
    let cache = Cache::open(&files.data, next).await.unwrap();
    assert_eq!(cache.startup_mode(), StartupMode::Warm);
    assert_eq!(cache.config().storage(), &storage);
    assert_eq!(cache.io_pressure().unwrap().read.capacity, BATCH);
    // Hold the batch until all reads finish, independent of I/O scheduling.
    let mut values = Vec::new();
    for _ in 0..BATCH {
        values.push(cache.get(b"chunk").await.unwrap().unwrap());
    }
    assert!(values.iter().all(|value| value.len() == CHUNK));
    drop(values);
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn planned_statistics_follow_the_saved_layout_across_budget_changes() {
    let files = TestCache::new("planned-statistics");
    let sizing = |memory| {
        SizingOptions::new(256 << 20, memory)
            .without_l1()
            .io_mode(IoMode::Buffered)
    };
    let initial = CacheConfig::plan(sizing(128 << 20)).unwrap();
    let storage = initial.storage().clone();
    let cache = Cache::open(&files.data, initial).await.unwrap();
    cache.put_l2(b"saved", b"value").unwrap();
    cache.close_warm().await.unwrap();

    let mut stats = StatsOptions::default();
    stats.activity_counters = true;
    stats.request_counters = true;
    stats.l2_latency = LatencyMode::Full;
    let config = CacheConfig::plan(sizing(256 << 20).stats(stats)).unwrap();
    assert_ne!(config.storage(), &storage);
    let cache = Cache::open(&files.data, config).await.unwrap();
    assert_eq!(cache.startup_mode(), StartupMode::Warm);
    assert_eq!(cache.config().storage(), &storage);
    assert_eq!(
        cache.get(b"saved").await.unwrap().unwrap().as_ref(),
        b"value"
    );
    let snapshot = cache.stats_snapshot().unwrap();
    assert_eq!(snapshot.options, stats);
    assert_eq!(snapshot.summary.l2_hits, 1);
    assert!(snapshot.recorder_bytes > 0);
    let mut unrecorded = cache.config().runtime().clone();
    unrecorded.stats = StatsOptions::default();
    let baseline = CacheConfig::new(storage, unrecorded).unwrap();
    assert_eq!(
        cache.config().minimum_memory_bytes(),
        baseline.minimum_memory_bytes() + snapshot.recorder_bytes
    );
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn planned_reopen_keeps_the_warm_layout_when_sizing_changes() {
    let files = TestCache::new("planned-reuse");
    let sizing = |memory, concurrency, average| {
        SizingOptions::new(256 << 20, memory)
            .concurrency(concurrency)
            .avg_value_bytes(average)
            .io_mode(IoMode::Buffered)
    };
    let first = CacheConfig::plan(sizing(128 << 20, 16, 64 << 10)).unwrap();
    let storage = first.storage().clone();
    let cache = Cache::open(&files.data, first).await.unwrap();
    cache.put_l2(b"saved", b"warm value").unwrap();
    cache.close_warm().await.unwrap();

    let mut more_disk = sizing(128 << 20, 16, 64 << 10);
    more_disk.disk_budget_bytes *= 2;
    for options in [
        sizing(256 << 20, 16, 64 << 10),
        sizing(256 << 20, 4, 64 << 10),
        sizing(256 << 20, 32, 4 << 10),
        sizing(128 << 20, 16, 4 << 10),
        more_disk,
    ] {
        let preview = CacheConfig::plan(options).unwrap();
        assert_ne!(preview.storage(), &storage);
        let requested_io = preview.runtime().io_engine;
        let cache = Cache::open(&files.data, preview).await.unwrap();
        assert_eq!(cache.startup_mode(), StartupMode::Warm);
        assert_eq!(cache.config().storage(), &storage);
        assert_eq!(cache.config().runtime().io_engine, requested_io);
        assert!(cache.config().minimum_memory_bytes() <= options.memory_budget_bytes);
        let details = cache.detailed_snapshot().unwrap();
        assert_eq!(
            details.summary.logical_disk_peak_bytes,
            storage.peak_disk_bytes()
        );
        assert_eq!(details.region.capacity_bytes, storage.capacity_bytes());
        assert_eq!(details.index.slot_capacity, storage.index_slots() as u64);
        assert_eq!(
            details.summary.managed_memory_limit_bytes,
            options.memory_budget_bytes
        );
        assert_eq!(
            cache.get(b"saved").await.unwrap().unwrap().as_ref(),
            b"warm value"
        );
        cache.close_warm().await.unwrap();
    }
}

#[tokio::test]
async fn planned_reopen_reduces_workers_before_giving_up_the_layout() {
    let files = TestCache::new("planned-workers");
    let sizing = SizingOptions::new(96 << 20, 129 << 20)
        .avg_value_bytes(8 << 20)
        .io_mode(IoMode::Buffered);
    let first = CacheConfig::plan(sizing.concurrency(1)).unwrap();
    let storage = first.storage().clone();
    let cache = Cache::open(&files.data, first).await.unwrap();
    let chunk = vec![0x57; 8 << 20];
    cache.put_l2(b"chunk", &chunk).unwrap();
    cache.close_warm().await.unwrap();

    // Higher read concurrency would select smaller Regions for a new cache.
    let next = CacheConfig::plan(sizing.concurrency(32)).unwrap();
    assert!(next.storage().region_size_bytes() < storage.region_size_bytes());
    let requested_io = next.runtime().io_engine;
    let cache = Cache::open(&files.data, next).await.unwrap();
    assert_eq!(cache.startup_mode(), StartupMode::Warm);
    assert_eq!(cache.config().storage(), &storage);
    assert_ne!(cache.config().runtime().io_engine, requested_io);
    assert!(cache.config().minimum_memory_bytes() <= sizing.memory_budget_bytes);
    assert_eq!(cache.get(b"chunk").await.unwrap().unwrap().as_ref(), chunk);
    cache.close_warm().await.unwrap();

    let smaller = SizingOptions::new(96 << 20, 112 << 20).io_mode(IoMode::Buffered);
    let cache = Cache::open(&files.data, CacheConfig::plan(smaller).unwrap())
        .await
        .unwrap();
    assert_eq!(cache.startup_mode(), StartupMode::Warm);
    assert_eq!(cache.config().storage(), &storage);
    assert!(cache.config().minimum_memory_bytes() <= smaller.memory_budget_bytes);
    assert_eq!(cache.get(b"chunk").await.unwrap().unwrap().len(), 8 << 20);
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn planned_reopen_requires_a_clean_image_and_exact_configs_can_replace_it() {
    let files = TestCache::new("planned-cold");
    let sizing = SizingOptions::new(32 << 20, 32 << 20).io_mode(IoMode::Buffered);
    let original = CacheConfig::plan(sizing).unwrap();
    let next = CacheConfig::plan(sizing.avg_value_bytes(1024)).unwrap();
    assert_ne!(original.storage(), next.storage());
    for corrupt_image in [false, true] {
        let cache = Cache::open(&files.data, original.clone()).await.unwrap();
        cache.put_l2(b"stale", b"do not recover").unwrap();
        if corrupt_image {
            cache.close_warm().await.unwrap();
            let image = files.sidecar(".image");
            let mut bytes = fs::read(&image).unwrap();
            *bytes.last_mut().unwrap() ^= 1;
            fs::write(image, bytes).unwrap();
        } else {
            cache.close_fast().await.unwrap();
        }
        let cache = Cache::open(&files.data, next.clone()).await.unwrap();
        assert_eq!(cache.startup_mode(), StartupMode::Cold);
        assert_eq!(cache.config().storage(), next.storage());
        assert!(cache.get(b"stale").await.unwrap().is_none());
        cache.close_fast().await.unwrap();
    }

    let cache = Cache::open(&files.data, original).await.unwrap();
    cache.put_l2(b"old", b"discard").unwrap();
    cache.close_warm().await.unwrap();
    let exact = CacheConfig::new(next.storage().clone(), next.runtime().clone()).unwrap();
    let cache = Cache::open(&files.data, exact).await.unwrap();
    assert_eq!(cache.startup_mode(), StartupMode::Cold);
    assert_eq!(cache.config().storage(), next.storage());
    assert!(cache.get(b"old").await.unwrap().is_none());
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn planned_reopen_rejects_incompatible_inputs_without_losing_the_clean_image() {
    let files = TestCache::new("planned-retry");
    let plan = |disk, memory| {
        CacheConfig::plan(
            SizingOptions::new(disk, memory)
                .avg_value_bytes(64 << 10)
                .io_mode(IoMode::Buffered),
        )
        .unwrap()
    };
    let original = plan(256 << 20, 128 << 20);
    let disk_peak = original.storage().peak_disk_bytes();
    let oversized = CacheConfig::plan(
        SizingOptions::new(256 << 20, 256 << 20)
            .avg_value_bytes(original.storage().region_size_bytes() as usize)
            .io_mode(IoMode::Buffered),
    )
    .unwrap();
    let cache = Cache::open(&files.data, original.clone()).await.unwrap();
    cache.put_l2(b"saved", b"retry").unwrap();
    cache.close_warm().await.unwrap();
    let state = fs::read(files.sidecar(".state")).unwrap();
    let image = fs::read(files.sidecar(".image")).unwrap();
    let data_len = fs::metadata(&files.data).unwrap().len();
    for incompatible in [
        plan(disk_peak - 1, 256 << 20),
        plan(256 << 20, 32 << 20),
        oversized,
    ] {
        let error = Cache::open(&files.data, incompatible).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(error.operation(), ErrorOperation::Open);
        assert!(!error.is_retryable());
        assert_eq!(fs::metadata(&files.data).unwrap().len(), data_len);
        assert_eq!(fs::read(files.sidecar(".state")).unwrap(), state);
        assert_eq!(fs::read(files.sidecar(".image")).unwrap(), image);
    }
    let cache = Cache::open(&files.data, plan(disk_peak, 128 << 20))
        .await
        .unwrap();
    assert_eq!(cache.startup_mode(), StartupMode::Warm);
    assert_eq!(cache.config().storage(), original.storage());
    assert_eq!(
        cache.get(b"saved").await.unwrap().unwrap().as_ref(),
        b"retry"
    );
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn planned_max_value_sizes_regions_without_sacrificing_small_value_index_density() {
    const LARGE: usize = 8 << 20;
    let sizing = SizingOptions::new(48 << 20, 64 << 20)
        .avg_value_bytes(4096)
        .io_mode(IoMode::Buffered);
    let small = CacheConfig::plan(sizing).unwrap();
    let mixed = CacheConfig::plan(sizing.max_value_bytes(LARGE)).unwrap();
    assert!(small.storage().region_size_bytes() < LARGE as u64);
    let storage = mixed.storage();
    assert!(storage.peak_disk_bytes() <= sizing.disk_budget_bytes);
    assert!(mixed.minimum_memory_bytes() <= sizing.memory_budget_bytes);
    let mut expected = StorageOptions::with_entry_size(
        storage.capacity_bytes(),
        sizing.avg_key_bytes,
        sizing.avg_value_bytes,
    );
    expected.region_size_bytes = storage.region_size_bytes();
    assert_eq!(storage, &expected.build().unwrap());

    let files = TestCache::new("planned-max-value");
    let cache = Cache::open(&files.data, small.clone()).await.unwrap();
    cache.put_l2(b"saved", b"small").unwrap();
    cache.close_warm().await.unwrap();
    let error = Cache::open(&files.data, mixed.clone()).await.unwrap_err();
    assert_eq!(error.operation(), ErrorOperation::Open);
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    let cache = Cache::open(&files.data, small).await.unwrap();
    assert_eq!(
        cache.get(b"saved").await.unwrap().unwrap().as_ref(),
        b"small"
    );
    cache.close_fast().await.unwrap();

    let key = [42; 4096];
    let value = vec![0x19; LARGE];
    let cache = Cache::open(&files.data, mixed).await.unwrap();
    cache.put_l2(b"tiny", b"warm").unwrap();
    eventually_admitted(|| cache.put_l2(key.as_slice(), &value));
    cache.close_warm().await.unwrap();
    let larger = SizingOptions::new(96 << 20, 128 << 20).io_mode(IoMode::Buffered);
    let cache = Cache::open(&files.data, CacheConfig::plan(larger).unwrap())
        .await
        .unwrap();
    assert_eq!(cache.startup_mode(), StartupMode::Warm);
    assert_eq!(cache.get(b"tiny").await.unwrap().unwrap().as_ref(), b"warm");
    assert_eq!(
        cache.get(key.as_slice()).await.unwrap().unwrap().as_ref(),
        value
    );
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn planned_small_cache_can_store_a_large_chunk_among_small_values() {
    const LARGE: usize = 8 * 1024 * 1024;
    let files = TestCache::new("planned-mixed-values");
    let sizing = SizingOptions::new(64 << 20, 128 << 20)
        .avg_value_bytes((99 * 4096 + LARGE) / 100)
        .without_l1()
        .io_mode(IoMode::Buffered);
    let config = CacheConfig::plan(sizing).unwrap();
    assert!(config.storage().peak_disk_bytes() <= sizing.disk_budget_bytes);
    assert!(config.minimum_memory_bytes() <= sizing.memory_budget_bytes);
    // Keep seven chunks while leaving room for a maximum-length key.
    assert!(config.storage().capacity_bytes() >= 7 * LARGE as u64);
    assert!(config.storage().index_slots() >= 2 * 100);
    let cache = Cache::open(&files.data, config).await.unwrap();
    let small = [0x31; 4096];
    let large = vec![0x72; LARGE];
    let long_key = [0x42; 4096];
    for key in 0_u64..99 {
        eventually_admitted(|| cache.put_l2(key.to_le_bytes(), small.as_slice()));
    }
    cache.drain().await.unwrap();
    let first = cache.get(0_u64.to_le_bytes()).await.unwrap().unwrap();
    assert_eq!(first.as_ref(), small);
    drop(first);

    // The large chunk can rotate the shard and reclaim earlier records.
    eventually_admitted(|| cache.put_l2(long_key.as_slice(), &large));
    cache.drain().await.unwrap();
    let chunk = cache.get(long_key.as_slice()).await.unwrap().unwrap();
    assert_eq!(chunk.as_ref(), large);
    drop(chunk);
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn planned_config_respects_disk_budget_and_recovers_warm() {
    const MIB: usize = 1024 * 1024;
    let files = TestCache::new("planned-disk-budget");
    let disk_budget = 32 * 1024 * 1024_u64;
    let memory_budget = 32 * MIB;

    // Verify default platform io_mode without calling `.io_mode(...)`.
    let default_config = CacheConfig::plan(SizingOptions::new(disk_budget, memory_budget)).unwrap();
    #[cfg(target_os = "linux")]
    assert_eq!(default_config.runtime().io_mode, IoMode::Direct);
    #[cfg(not(target_os = "linux"))]
    assert_eq!(default_config.runtime().io_mode, IoMode::Buffered);

    // Open with Buffered so the test runs reliably on any test filesystem
    // (including tmpfs/overlayfs that may reject O_DIRECT).
    let sizing = SizingOptions::new(disk_budget, memory_budget).io_mode(IoMode::Buffered);
    let config = CacheConfig::plan(sizing).unwrap();
    let payload = vec![0x5c_u8; 16 * 1024];

    let cache = Cache::open(&files.data, config.clone()).await.unwrap();
    cache.put(b"planned-key", &payload).unwrap();
    assert_eq!(
        cache.get(b"planned-key").await.unwrap().unwrap().as_ref(),
        payload.as_slice()
    );
    cache.close_warm().await.unwrap();

    // Include both the installed clean image and a simulated temporary image
    // during atomic replacement to verify peak directory disk usage.
    let image = files.sidecar(".image");
    let total_disk_bytes = fs::metadata(&files.data).unwrap().len()
        + fs::metadata(files.sidecar(".state")).unwrap().len()
        + fs::metadata(&image).unwrap().len() * 2;
    assert!(
        total_disk_bytes <= disk_budget,
        "actual peak disk usage {total_disk_bytes} exceeded disk_budget {disk_budget}"
    );

    let reopened = Cache::open(&files.data, config).await.unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Warm);
    assert_eq!(
        reopened
            .get(b"planned-key")
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        payload.as_slice()
    );
    reopened.close_fast().await.unwrap();
}

#[tokio::test]
async fn detailed_snapshot_reports_bounded_resources_and_io_activity() {
    let files = TestCache::new("resource-snapshot");
    let expected_disk_peak = test_storage().peak_disk_bytes();
    let cache = Cache::open(&files.data, test_config(4)).await.unwrap();
    // Keep the workload below one Region so drain leaves no reclamation
    // racing the resource snapshot.
    cache.put("key", vec![7_u8; 8 * 1024]).unwrap();
    cache.drain().await.unwrap();
    let detailed = cache.detailed_snapshot().unwrap();
    let resources = detailed.summary;
    assert_eq!(resources.health, CacheHealth::Running);
    assert!(resources.activity_counters_enabled);
    assert_eq!(resources.managed_memory_limit_bytes, 32 * 1024 * 1024);
    assert!(resources.managed_memory_bytes <= resources.managed_memory_limit_bytes);
    assert!(resources.managed_memory_peak_bytes >= resources.managed_memory_bytes);
    assert!(resources.managed_memory_peak_bytes <= resources.managed_memory_limit_bytes);
    assert_eq!(resources.logical_disk_peak_bytes, expected_disk_peak);

    assert!(detailed.l1.entry_capacity > 0);
    assert!(detailed.l1.resident_entries <= detailed.l1.entry_capacity);
    assert!(detailed.l1.resident_bytes <= 4 * 1024 * 1024);
    assert_eq!(detailed.l1.retained_bytes, 0);
    assert!(detailed.l1.metadata_bytes > 0);
    assert_eq!(detailed.index.slot_capacity, 6554);
    assert_eq!(
        detailed.index.physical_value_slots + detailed.index.empty_slots,
        detailed.index.slot_capacity
    );
    assert_eq!(detailed.region.capacity_bytes, 3 * 512 * 1024);
    assert_eq!(
        detailed.region.active_region_count
            + detailed.region.free_region_count
            + detailed.region.sealed_region_count
            + detailed.region.reclaiming_region_count,
        3
    );

    assert!(
        resources
            .io
            .read
            .direct
            .operations
            .saturating_add(resources.io.read.buffered.operations)
            .saturating_add(resources.io.write.direct.operations)
            .saturating_add(resources.io.write.buffered.operations)
            > 0
    );
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn cache_snapshot_reports_tier_activity_and_resets_on_open() {
    let files = TestCache::new("activity-snapshot");
    let cache = Cache::open(&files.data, test_config(2)).await.unwrap();
    cache.put("key", "value").unwrap();
    assert_eq!(
        cache.get("key").await.unwrap().unwrap().tier(),
        CacheTier::L1
    );
    assert!(cache.get("missing").await.unwrap().is_none());
    cache.drain().await.unwrap();

    let before_close = cache.snapshot().unwrap();
    assert_eq!(before_close.health, CacheHealth::Running);
    assert_eq!(before_close.puts, 1);
    assert_eq!(before_close.deletes, 0);
    assert_eq!(before_close.written_bytes, 5);
    assert_eq!(before_close.l1_hits, 1);
    assert_eq!(before_close.l1_misses, 1);
    assert_eq!(before_close.l2_hits, 0);
    assert_eq!(before_close.l2_misses, 1);
    assert_eq!(before_close.l2_read_memory_misses, 0);
    assert_eq!(before_close.l2_read_busy_misses, 0);
    assert_eq!(before_close.l2_read_overloads, 0);
    assert_eq!(before_close.l2_read_wait_ns, 0);
    assert_eq!(before_close.served_bytes, 5);
    assert_eq!(before_close.l1_promotions, 0);
    assert_eq!(before_close.io_failures, 0);
    assert_ne!(before_close.metrics_epoch, 0);
    assert!(before_close.io.write.requests_submitted > 0);
    assert_eq!(
        before_close.io.write.requests_succeeded,
        before_close.io.write.requests_submitted
    );
    assert_eq!(before_close.io.write.requests_cancelled, 0);
    assert_eq!(before_close.io.write.requests_failed, 0);
    assert!(before_close.io.write.buffered.operations > 0);
    assert_eq!(before_close.io.write.direct.operations, 0);
    cache.close_warm().await.unwrap();

    let reopened = Cache::open(&files.data, test_config(3)).await.unwrap();
    let fresh = reopened.snapshot().unwrap();
    assert_eq!(fresh.puts, 0);
    assert_eq!(fresh.deletes, 0);
    assert_eq!(fresh.l1_hits, 0);
    assert_eq!(fresh.l2_hits, 0);
    assert_ne!(fresh.metrics_epoch, before_close.metrics_epoch);
    assert_eq!(fresh.io, CacheIoSnapshot::default());
    assert_eq!(
        reopened.get("key").await.unwrap().unwrap().tier(),
        CacheTier::L2
    );
    assert_eq!(
        reopened.get("key").await.unwrap().unwrap().tier(),
        CacheTier::L1
    );

    let warmed = reopened.snapshot().unwrap();
    assert_eq!(warmed.l1_hits, 1);
    assert_eq!(warmed.l1_misses, 1);
    assert_eq!(warmed.l2_hits, 1);
    assert_eq!(warmed.l2_misses, 0);
    assert_eq!(warmed.l2_read_memory_misses, 0);
    assert_eq!(warmed.l2_read_busy_misses, 0);
    assert_eq!(warmed.l2_read_overloads, 0);
    assert_eq!(warmed.l2_read_wait_ns, 0);
    assert_eq!(warmed.served_bytes, 10);
    assert_eq!(warmed.l1_promotions, 1);
    assert_eq!(warmed.io.read.requests_submitted, 1);
    assert_eq!(warmed.io.read.requests_succeeded, 1);
    assert_eq!(warmed.io.read.requests_cancelled, 0);
    assert_eq!(warmed.io.read.requests_failed, 0);
    assert!(warmed.io.read.buffered.operations > 0);
    assert_eq!(warmed.io.read.direct.operations, 0);
    reopened.close_fast().await.unwrap();
}

#[tokio::test]
async fn buffered_l2_read_reports_the_size_class_upper_bound() {
    let files = TestCache::new("buffered-size-class-read");
    let storage = test_storage();
    let cache = Cache::open(
        &files.data,
        test_config_with_storage_and_shards(1, storage.clone(), 1),
    )
    .await
    .unwrap();
    let value = vec![0x5a; 1000];
    cache.put("key-1", &value).unwrap();
    cache.put("key-2", &value).unwrap();
    cache.close_warm().await.unwrap();

    let reopened = Cache::open(
        &files.data,
        test_config_with_storage_and_shards(1, storage, 1),
    )
    .await
    .unwrap();
    let hit = reopened.get("key-1").await.unwrap().unwrap();
    assert_eq!(hit.tier(), CacheTier::L2);
    assert_eq!(hit.as_ref(), value);
    drop(hit);
    let snapshot = reopened.snapshot().unwrap();
    assert_eq!(snapshot.io.read.requests_submitted, 1);
    assert_eq!(snapshot.io.read.buffered.operations, 1);
    assert_eq!(snapshot.io.read.buffered.bytes, 1120);
    assert_eq!(snapshot.io.read.direct.operations, 0);
    reopened.close_fast().await.unwrap();
}

#[tokio::test]
async fn read_io_failure_is_counted_and_latches_miss_only() {
    let files = TestCache::new("snapshot-read-failure");
    let mut runtime = test_runtime_options(1, 2);
    runtime.l1_capacity_bytes = 0;
    runtime.write_flush_threshold_bytes = 128 * 1024;
    let cache = Cache::open(
        &files.data,
        CacheConfig::new(test_storage(), runtime).unwrap(),
    )
    .await
    .unwrap();
    cache.put("key", vec![9_u8; 16 * 1024]).unwrap();
    cache.drain().await.unwrap();

    OpenOptions::new()
        .write(true)
        .open(&files.data)
        .unwrap()
        .set_len(4096)
        .unwrap();
    assert!(cache.get("key").await.unwrap().is_none());
    let snapshot = cache.snapshot().unwrap();
    assert_eq!(snapshot.health, CacheHealth::MissOnly);
    assert!(snapshot.health.is_terminal());
    assert_eq!(snapshot.l1_misses, 1);
    assert_eq!(snapshot.l2_misses, 1);
    assert_eq!(snapshot.io_failures, 1);
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn read_pressure_can_be_retried_after_releasing_a_retained_value() {
    let files = TestCache::new("read-retry");
    let mut runtime = test_runtime_options(1, 1);
    runtime.l1_capacity_bytes = 0;
    runtime.read_admission = ReadAdmission::Wait {
        timeout: Duration::from_secs(1),
        max_waiters: None,
    };
    // At the memory floor there is room for one Region of foreground
    // reads. Keep more than half of that allowance in the first result.
    runtime.managed_memory_limit_bytes = CacheConfig::new(test_storage(), runtime.clone())
        .unwrap()
        .minimum_memory_bytes();
    let config = CacheConfig::new(test_storage(), runtime).unwrap();
    let cache = Cache::open(&files.data, config).await.unwrap();
    let bytes = vec![7; 320 * 1024];
    cache.put_l2("key", &bytes).unwrap();
    cache.drain().await.unwrap();

    let held = cache.get("key").await.unwrap().unwrap();
    let error = cache.get("key").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Overloaded);
    assert!(error.is_retryable());
    assert!(!cache.snapshot().unwrap().health.is_terminal());
    drop(held);
    assert_eq!(cache.get("key").await.unwrap().unwrap().as_ref(), bytes);
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn promoted_l2_values_release_transient_read_memory_before_return() {
    let files = TestCache::new("promoted-l2-buffer-release");
    let mut runtime = test_runtime_options(1, 2);
    runtime.l1_capacity_bytes = 64 * 1024;
    runtime.l1_shards = 1;
    runtime.write_flush_threshold_bytes = 128 * 1024;
    let cache = Cache::open(
        &files.data,
        CacheConfig::new(test_storage(), runtime.clone()).unwrap(),
    )
    .await
    .unwrap();
    cache.put("key-1", vec![3_u8; 16 * 1024]).unwrap();
    cache.put("key-2", vec![4_u8; 16 * 1024]).unwrap();
    cache.drain().await.unwrap();
    cache.close_warm().await.unwrap();

    let reopened = Cache::open(
        &files.data,
        CacheConfig::new(test_storage(), runtime).unwrap(),
    )
    .await
    .unwrap();
    let baseline = reopened.snapshot().unwrap().managed_memory_bytes;
    let first = reopened.get("key-1").await.unwrap().unwrap();
    assert_eq!(first.tier(), CacheTier::L2);
    assert_eq!(first.as_ref(), vec![3_u8; 16 * 1024]);
    assert_eq!(reopened.snapshot().unwrap().managed_memory_bytes, baseline);

    let second = reopened.get("key-2").await.unwrap().unwrap();
    assert_eq!(second.tier(), CacheTier::L2);
    assert_eq!(second.as_ref(), vec![4_u8; 16 * 1024]);
    assert_eq!(reopened.snapshot().unwrap().managed_memory_bytes, baseline);
    drop((first, second));
    reopened.close_fast().await.unwrap();
}

#[tokio::test]
async fn retained_l2_values_charge_and_release_transient_memory() {
    let files = TestCache::new("retained-read-memory");
    let mut runtime = test_runtime_options(1, 2);
    runtime.l1_capacity_bytes = 0;
    runtime.write_flush_threshold_bytes = 128 * 1024;
    let cache = Cache::open(
        &files.data,
        CacheConfig::new(test_storage(), runtime).unwrap(),
    )
    .await
    .unwrap();
    cache.put("key-1", vec![3_u8; 16 * 1024]).unwrap();
    cache.put("key-2", vec![4_u8; 16 * 1024]).unwrap();
    cache.drain().await.unwrap();

    let baseline = cache.snapshot().unwrap().managed_memory_bytes;
    assert!(cache.get("missing").await.unwrap().is_none());
    assert_eq!(cache.snapshot().unwrap().managed_memory_bytes, baseline);
    let first = cache.get("key-1").await.unwrap().unwrap();
    let after_first = cache.snapshot().unwrap().managed_memory_bytes;
    let second = cache.get("key-2").await.unwrap().unwrap();
    let after_second = cache.snapshot().unwrap().managed_memory_bytes;
    assert_eq!(first.as_ref(), vec![3_u8; 16 * 1024]);
    assert_eq!(second.as_ref(), vec![4_u8; 16 * 1024]);
    assert!(after_first > baseline);
    assert!(after_second > after_first);
    drop((first, second));
    assert_eq!(cache.snapshot().unwrap().managed_memory_bytes, baseline);
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn storage_change_discards_the_old_image() {
    let files = TestCache::new("static-change");
    let cache = Cache::open(&files.data, test_config(2)).await.unwrap();
    cache.put("key", "old").unwrap();
    cache.drain().await.unwrap();
    cache.close_warm().await.unwrap();

    let mut storage_options = StorageOptions::new(3 * 512 * 1024);
    storage_options.region_size_bytes = 512 * 1024;
    storage_options.expected_entries = Some(6553);
    let changed = storage_options.build().unwrap();
    let reopened = Cache::open(&files.data, test_config_with_storage(5, changed))
        .await
        .unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Cold);
    assert!(reopened.get("key").await.unwrap().is_none());
    reopened.close_fast().await.unwrap();
}

#[tokio::test]
async fn unsupported_cache_format_versions_cold_start_empty() {
    for target in ["data", "state", "image"] {
        let files = TestCache::new(&format!("unsupported-{target}"));
        let cache = Cache::open(&files.data, test_config(2)).await.unwrap();
        cache.put("key", "old").unwrap();
        cache.close_warm().await.unwrap();

        match target {
            "data" => rewrite_page_version(&files.data, 0, 99),
            "state" => {
                rewrite_page_version(&files.sidecar(".state"), 0, 99);
                rewrite_page_version(&files.sidecar(".state"), 4096, 99);
            }
            "image" => rewrite_page_version(&files.sidecar(".image"), 0, 99),
            _ => unreachable!(),
        }

        let reopened = Cache::open(&files.data, test_config(3)).await.unwrap();
        assert_eq!(reopened.startup_mode(), StartupMode::Cold, "{target}");
        assert!(reopened.get("key").await.unwrap().is_none(), "{target}");
        reopened.close_fast().await.unwrap();
    }
}

#[tokio::test]
async fn structured_stats_track_original_hit_tier_and_full_distributions() {
    let files = TestCache::new("structured-stats");
    let mut options = test_runtime_options(1, 2);
    options.stats.activity_counters = false;
    options.stats.request_counters = true;
    options.stats.l1_latency = LatencyMode::Full;
    options.stats.l2_latency = LatencyMode::Full;
    options.stats.mutation_latency = LatencyMode::Full;
    options.stats.io_latency = true;
    options.stats.shards = 2;
    let base = CacheConfig::new(test_storage(), test_runtime_options(1, 2)).unwrap();
    let config = CacheConfig::new(test_storage(), options).unwrap();
    let cache = Cache::open(&files.data, config.clone()).await.unwrap();
    let before = cache.stats_snapshot().unwrap();
    assert_eq!(
        config.minimum_memory_bytes() - base.minimum_memory_bytes(),
        before.recorder_bytes
    );
    assert!(before.summary.managed_memory_bytes >= before.recorder_bytes);
    // Future construction must not count or start timing.
    drop(cache.get(b"never-polled"));
    cache.put_l2(b"l2", b"value").unwrap();
    cache.drain().await.unwrap();
    let value = cache.get(b"l2").await.unwrap().unwrap();
    assert_eq!(value.as_ref(), b"value");
    assert_eq!(value.tier(), CacheTier::L2);
    assert!(cache.get(b"l2").await.unwrap().is_some());
    assert!(cache.get(b"missing").await.unwrap().is_none());
    assert_eq!(
        cache.put(vec![0; 4097], b"value").unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    cache.delete(b"l2").unwrap();
    let stats = cache.stats_snapshot().unwrap();
    assert!(!stats.summary.activity_counters_enabled);
    assert_eq!(stats.summary.l2_hits, 0);
    for (operation, outcome) in [
        (RequestOperation::PutL2, RequestOutcome::Accepted),
        (RequestOperation::Get, RequestOutcome::L2Hit),
        (RequestOperation::Get, RequestOutcome::L1Hit),
        (RequestOperation::Get, RequestOutcome::Miss),
        (RequestOperation::Put, RequestOutcome::InvalidInput),
        (RequestOperation::Delete, RequestOutcome::Accepted),
    ] {
        let row = stats
            .requests
            .iter()
            .find(|row| row.operation == operation && row.outcome == outcome)
            .unwrap();
        assert_eq!(row.count, Some(1), "{row:?}");
        assert_eq!(row.latency.as_ref().unwrap().count, 1);
    }
    assert_eq!(
        stats
            .requests
            .iter()
            .map(|row| row.count.unwrap())
            .sum::<u64>(),
        6
    );
    let read = stats
        .io_latency
        .iter()
        .find(|row| row.role == IoRole::Read && row.outcome == IoOutcome::Completed)
        .unwrap();
    assert_eq!(read.latency.count, 1);
    let write = stats
        .io_latency
        .iter()
        .find(|row| row.role == IoRole::Write && row.outcome == IoOutcome::Completed)
        .unwrap();
    assert!(write.latency.count >= 1);
    let epoch = stats.summary.metrics_epoch;
    cache.close_warm().await.unwrap();
    assert!(cache.stats_snapshot().is_err());
    drop(cache);
    let reopened = Cache::open(&files.data, config).await.unwrap();
    let reset = reopened.stats_snapshot().unwrap();
    assert_ne!(reset.summary.metrics_epoch, epoch);
    assert!(reset.requests.iter().all(|row| row.count == Some(0)));
    reopened.close_fast().await.unwrap();
}

#[tokio::test]
async fn activity_counters_do_not_enable_request_recorders() {
    for activity_counters in [false, true] {
        let files = TestCache::new("activity-stats");
        let mut options = test_runtime_options(1, 2);
        options.stats.activity_counters = activity_counters;
        let config = CacheConfig::new(test_storage(), options).unwrap();
        let cache = Cache::open(&files.data, config).await.unwrap();
        cache.put(b"key", b"value").unwrap();
        assert_eq!(cache.get(b"key").await.unwrap().unwrap().as_ref(), b"value");
        let stats = cache.stats_snapshot().unwrap();
        assert_eq!(stats.summary.activity_counters_enabled, activity_counters);
        assert_eq!(stats.summary.puts, u64::from(activity_counters));
        assert_eq!(stats.summary.l1_hits, u64::from(activity_counters));
        assert!(stats.requests.is_empty());
        assert!(stats.io_latency.is_empty());
        assert_eq!(stats.recorder_bytes, 0);
        cache.close_fast().await.unwrap();
    }
}

#[tokio::test]
async fn tier_latency_modes_are_independent_and_describe_their_scope() {
    let sampled = LatencyMode::Sampled {
        interval: NonZeroU32::new(64).unwrap(),
    };
    for (l1_latency, l2_latency) in [
        (LatencyMode::Off, LatencyMode::Full),
        (sampled, LatencyMode::Full),
        (LatencyMode::Full, LatencyMode::Off),
        (LatencyMode::Full, sampled),
    ] {
        let files = TestCache::new("tier-latency");
        let mut options = test_runtime_options(1, 2);
        options.stats.request_counters = true;
        options.stats.l1_latency = l1_latency;
        options.stats.l2_latency = l2_latency;
        let cache = Cache::open(
            &files.data,
            CacheConfig::new(test_storage(), options).unwrap(),
        )
        .await
        .unwrap();
        cache.put_l2(b"key", b"value").unwrap();
        cache.drain().await.unwrap();
        assert_eq!(
            cache.get(b"key").await.unwrap().unwrap().tier(),
            CacheTier::L2
        );
        for _ in 0..4096 {
            assert_eq!(
                cache.get(b"key").await.unwrap().unwrap().tier(),
                CacheTier::L1
            );
            assert!(cache.get(b"absent").await.unwrap().is_none());
        }
        // Rejected before the L1 lookup: count the miss without inventing an L2 duration.
        assert!(cache.get(vec![0; 4097]).await.unwrap().is_none());
        let stats = cache.stats_snapshot().unwrap();
        for (outcome, mode, count, scope) in [
            (
                RequestOutcome::L1Hit,
                l1_latency,
                4096,
                RequestLatencyScope::L1Hit,
            ),
            (
                RequestOutcome::Miss,
                l2_latency,
                4097,
                RequestLatencyScope::L2Lookup,
            ),
        ] {
            let row = stats
                .requests
                .iter()
                .find(|row| row.operation == RequestOperation::Get && row.outcome == outcome)
                .unwrap();
            assert_eq!(row.count, Some(count));
            assert_eq!(row.latency_mode, mode);
            assert_eq!(row.latency_scope, scope);
            match mode {
                LatencyMode::Off => assert!(row.latency.is_none()),
                LatencyMode::Full => assert_eq!(row.latency.as_ref().unwrap().count, 4096),
                LatencyMode::Sampled { .. } => {
                    assert!((10..140).contains(&row.latency.as_ref().unwrap().count))
                }
                _ => unreachable!(),
            }
        }
        assert!(
            stats
                .requests
                .iter()
                .filter(|row| row.operation != RequestOperation::Get)
                .all(|row| row.latency.is_none())
        );
        cache.close_fast().await.unwrap();
    }
}

#[tokio::test]
async fn foreign_sidecar_on_a_fresh_path_does_not_create_a_partial_cache() {
    for suffix in [".state", ".image", ".image.next"] {
        let files = TestCache::new("fresh-foreign-sidecar");
        let path = files.sidecar(suffix);
        let marker = b"preserve this file";
        fs::write(&path, marker).unwrap();
        let error = Cache::open(&files.data, test_config(1)).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(fs::read(&path).unwrap(), marker);
        fs::remove_file(path).unwrap();
        files.assert_absent();
    }
}

#[tokio::test]
async fn foreign_sidecars_prevent_formatting_or_cleaning_any_cache_file() {
    for suffix in [".state", ".image", ".image.next"] {
        for payload in [
            b"local test fixture only".to_vec(),
            [vec![0; 4096], b"foreign".to_vec()].concat(),
            [vec![0; 8192], vec![1]].concat(),
        ] {
            let files = TestCache::new("foreign-sidecar");
            let first = Cache::open(&files.data, test_config(1)).await.unwrap();
            first.put("original", "value").unwrap();
            first.close_warm().await.unwrap();
            fs::copy(files.sidecar(".image"), files.sidecar(".image.next")).unwrap();
            fs::write(files.sidecar(suffix), &payload).unwrap();
            let before = ["", ".state", ".image", ".image.next"].map(|extension| {
                let path = files.sidecar(extension);
                let contents = fs::read(&path).unwrap();
                (path, contents)
            });

            // The geometry mismatch would normally trigger a destructive reformat.
            let mut storage = StorageOptions::new(4 * 512 * 1024);
            storage.region_size_bytes = 512 * 1024;
            let error = Cache::open(
                &files.data,
                test_config_with_storage(1, storage.build().unwrap()),
            )
            .await
            .unwrap_err();
            assert_eq!(error.operation(), ErrorOperation::Open, "{suffix}");
            assert_eq!(error.kind(), ErrorKind::InvalidInput, "{suffix}");
            for (path, contents) in before {
                assert!(fs::read(&path).unwrap() == contents, "{}", path.display());
            }
        }
    }
}

#[tokio::test]
async fn image_sidecar_aliases_cannot_unlink_the_data_or_state_file() {
    for suffix in [".image", ".image.next"] {
        for target in ["", ".state"] {
            let files = TestCache::new("aliased-image");
            let first = Cache::open(&files.data, test_config(1)).await.unwrap();
            first.close_fast().await.unwrap();
            let path = files.sidecar(target);
            let alias = files.sidecar(suffix);
            let before = fs::read(&path).unwrap();
            fs::hard_link(&path, &alias).unwrap();
            let error = Cache::open(&files.data, test_config(1)).await.unwrap_err();
            assert_eq!(error.operation(), ErrorOperation::Open);
            assert!(fs::read(path).unwrap() == before);
            assert!(fs::read(alias).unwrap() == before);
        }
    }
}

#[tokio::test]
async fn another_live_cache_at_a_sidecar_path_keeps_its_data_and_warm_image() {
    for suffix in [".state", ".image", ".image.next"] {
        let files = TestCache::new("live-sidecar");
        let owner = TestCache {
            data: files.sidecar(suffix),
        };
        let first = Cache::open(&owner.data, test_config(1)).await.unwrap();
        first.put_l2("keep", "value").unwrap();
        first.drain().await.unwrap();
        let error = Cache::open(&files.data, test_config(1)).await.unwrap_err();
        assert_eq!(error.operation(), ErrorOperation::Open, "{suffix}");
        assert_eq!(error.kind(), ErrorKind::Busy, "{suffix}");
        assert!(owner.data.is_file());
        first.close_warm().await.unwrap();
        let error = Cache::open(&files.data, test_config(1)).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput, "{suffix}");
        let reopened = Cache::open(&owner.data, test_config(1)).await.unwrap();
        assert_eq!(reopened.startup_mode(), StartupMode::Warm, "{suffix}");
        assert_eq!(
            reopened.get("keep").await.unwrap().unwrap().as_ref(),
            b"value"
        );
        reopened.close_fast().await.unwrap();
    }
}

#[tokio::test]
async fn warm_close_rejects_sidecar_contents_changed_in_place() {
    for suffix in [".state", ".image"] {
        let files = TestCache::new("overwritten-sidecar");
        let first = Cache::open(&files.data, test_config(1)).await.unwrap();
        first.close_warm().await.unwrap();
        let cache = Cache::open(&files.data, test_config(1)).await.unwrap();
        assert_eq!(cache.startup_mode(), StartupMode::Warm);
        let path = files.sidecar(suffix);
        let mut contents = fs::read(&path).unwrap();
        contents.fill(0x57);
        let mut file = OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all(&contents).unwrap();
        drop(file);

        let error = cache.close_warm().await.unwrap_err();
        assert_eq!(error.operation(), ErrorOperation::CloseWarm);
        assert_eq!(error.kind(), ErrorKind::Busy);
        assert!(fs::read(path).unwrap() == contents);
        assert!(!files.sidecar(".image.next").exists());
    }
}

#[tokio::test]
async fn warm_close_preserves_sidecar_conflicts_created_after_open() {
    for suffix in [".image", ".image.next"] {
        for warm in [false, true] {
            let files = TestCache::new("late-sidecar");
            if warm {
                let first = Cache::open(&files.data, test_config(1)).await.unwrap();
                first.close_warm().await.unwrap();
            }
            let cache = Cache::open(&files.data, test_config(1)).await.unwrap();
            let path = files.sidecar(suffix);
            let detached = TestCache::new("detached-image");
            if path.exists() {
                fs::rename(&path, &detached.data).unwrap();
            }
            let marker = b"created after the cache opened";
            fs::write(&path, marker).unwrap();
            let error = cache.close_warm().await.unwrap_err();
            assert_eq!(error.operation(), ErrorOperation::CloseWarm);
            assert_eq!(error.kind(), ErrorKind::Busy);
            assert!(!error.is_retryable());
            assert_eq!(
                cache.close_warm().await.unwrap_err().kind(),
                ErrorKind::Unavailable
            );
            assert_eq!(fs::read(&path).unwrap(), marker);
            fs::remove_file(path).unwrap();
            let reopened = Cache::open(&files.data, test_config(1)).await.unwrap();
            assert_eq!(reopened.startup_mode(), StartupMode::Cold);
            reopened.close_fast().await.unwrap();
        }
    }
}

#[tokio::test]
async fn foreign_non_cache2_data_file_is_rejected_without_truncation() {
    for (label, content) in [
        (
            "short-foreign",
            b"#!/bin/sh\necho important user file\n".to_vec(),
        ),
        ("large-foreign", vec![0x42_u8; 8192]),
        ("zero-prefix", [vec![0; 4096], vec![42; 4096]].concat()),
        ("nonzero-last-byte", [vec![0; 256 * 1024], vec![1]].concat()),
    ] {
        let files = TestCache::new(label);
        let temporary = files.sidecar(".image.next");
        fs::write(&files.data, &content).unwrap();
        fs::write(&temporary, b"untouched-sidecar").unwrap();

        let error = Cache::open(&files.data, test_config(1)).await.unwrap_err();
        assert_eq!(error.operation(), ErrorOperation::Open, "{label}");
        assert_eq!(error.kind(), ErrorKind::InvalidInput, "{label}");
        assert_eq!(
            fs::read(&files.data).unwrap(),
            content,
            "foreign file must not be truncated or modified ({label})"
        );
        assert_eq!(
            fs::read(&temporary).unwrap(),
            b"untouched-sidecar",
            "sidecars must not be deleted on foreign file rejection ({label})"
        );
        assert!(
            !files.sidecar(".state").exists(),
            "foreign file rejection must not create a .state sidecar ({label})"
        );
    }
}

#[tokio::test]
async fn interrupted_zero_filled_preallocation_can_be_initialized() {
    let files = TestCache::new("zero-filled-preallocation");
    let cache = Cache::open(&files.data, test_config(1)).await.unwrap();
    cache.close_fast().await.unwrap();
    let len = fs::metadata(&files.data).unwrap().len();
    fs::File::create(&files.data).unwrap().set_len(len).unwrap();

    let cache = Cache::open(&files.data, test_config(1)).await.unwrap();
    assert_eq!(cache.startup_mode(), StartupMode::Cold);
    cache.put("fresh", "value").unwrap();
    cache.close_warm().await.unwrap();
    let reopened = Cache::open(&files.data, test_config(1)).await.unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Warm);
    assert_eq!(
        reopened.get("fresh").await.unwrap().unwrap().as_ref(),
        b"value"
    );
    reopened.close_fast().await.unwrap();
}

#[tokio::test]
async fn legacy_v1_format_files_are_silently_dropped_cold() {
    for target in ["data", "state", "image"] {
        let files = TestCache::new(&format!("legacy-v1-{target}"));
        let cache = Cache::open(&files.data, test_config(2)).await.unwrap();
        cache.put("key", "v2-value").unwrap();
        cache.close_warm().await.unwrap();

        match target {
            "data" => rewrite_page_version(&files.data, 0, 1),
            "state" => {
                rewrite_page_version(&files.sidecar(".state"), 0, 1);
                rewrite_page_version(&files.sidecar(".state"), 4096, 1);
            }
            "image" => rewrite_page_version(&files.sidecar(".image"), 0, 1),
            _ => unreachable!(),
        }
        let stale_next = files.sidecar(".image.next");
        fs::copy(files.sidecar(".image"), &stale_next).unwrap();

        let reopened = Cache::open(&files.data, test_config(2)).await.unwrap();
        assert_eq!(reopened.startup_mode(), StartupMode::Cold, "{target}");
        assert!(reopened.get("key").await.unwrap().is_none(), "{target}");
        assert!(!files.sidecar(".image").exists(), "{target}");
        assert!(!stale_next.exists(), "{target}");

        reopened.put("fresh", "v2-fresh").unwrap();
        reopened.close_warm().await.unwrap();

        let warm = Cache::open(&files.data, test_config(2)).await.unwrap();
        assert_eq!(warm.startup_mode(), StartupMode::Warm, "{target}");
        assert_eq!(
            warm.get("fresh").await.unwrap().unwrap().as_ref(),
            b"v2-fresh",
            "{target}"
        );
        warm.close_fast().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_volatile_memtable_puts_deletes_and_gets_stay_linearizable() {
    const WRITERS: usize = 3;
    const READERS: usize = 3;
    const KEY_COUNT: usize = 48;
    const WRITES_PER_WRITER: u32 = 240;

    let files = TestCache::new("volatile-linearizable");
    let mut storage_options = StorageOptions::new(6 * 128 * 1024);
    storage_options.region_size_bytes = 128 * 1024;
    storage_options.expected_entries = Some(4096);
    let storage = storage_options.build().unwrap();
    let mut runtime = test_runtime_options(4, 2);
    runtime.l1_capacity_bytes = 0;
    runtime.write_flush_threshold_bytes = 32 * 1024;
    let config = CacheConfig::new(storage, runtime).unwrap();
    let cache = Arc::new(Cache::open(&files.data, config).await.unwrap());

    // Deterministic pre-drain volatile read & delete linearizability check.
    eventually_admitted(|| cache.put_l2(b"volatile-k", b"volatile-v1"));
    assert_eq!(
        cache.get(b"volatile-k").await.unwrap().unwrap().as_ref(),
        b"volatile-v1"
    );
    eventually_admitted(|| cache.put_l2(b"volatile-k", b"volatile-v2"));
    assert_eq!(
        cache.get(b"volatile-k").await.unwrap().unwrap().as_ref(),
        b"volatile-v2"
    );
    eventually_admitted(|| cache.delete(b"volatile-k"));
    assert!(cache.get(b"volatile-k").await.unwrap().is_none());
    cache.drain().await.unwrap();
    assert!(cache.get(b"volatile-k").await.unwrap().is_none());

    // Multi-thread concurrent puts, put_l2s, deletes, and gets across active,
    // flushing, and RegionIndex transitions with L1 disabled.
    let writers_left = AtomicUsize::new(WRITERS);
    let ready = Barrier::new(WRITERS + READERS);
    let hits = AtomicUsize::new(0);
    let runtime = Handle::current();
    thread::scope(|scope| {
        for writer_id in 0..WRITERS {
            let writer_cache = &cache;
            let writers_left = &writers_left;
            let ready = &ready;
            let hits = &hits;
            scope.spawn(move || {
                ready.wait();
                let mut val = vec![0_u8; 256 + 512];
                let mut iter = 0_u32;
                let reader_overlap_deadline = Instant::now() + Duration::from_secs(5);
                while iter < WRITES_PER_WRITER
                    || (hits.load(Ordering::Acquire) == 0
                        && Instant::now() < reader_overlap_deadline)
                {
                    let key_id = (writer_id * 37 + iter as usize) % KEY_COUNT;
                    let key = format!("vkey-{key_id:03}");
                    let val_len = 256 + (iter as usize % 512);
                    val[..key.len()].copy_from_slice(key.as_bytes());
                    val[key.len()..val_len].fill((iter & 0xff) as u8);
                    if iter % 5 == 4 && key_id.is_multiple_of(3) {
                        eventually_admitted(|| writer_cache.delete(&key));
                    } else if iter.is_multiple_of(2) {
                        eventually_admitted(|| writer_cache.put_l2(&key, &val[..val_len]));
                    } else {
                        eventually_admitted(|| writer_cache.put(&key, &val[..val_len]));
                    }
                    if iter >= WRITES_PER_WRITER {
                        thread::sleep(Duration::from_millis(1));
                    }
                    iter += 1;
                }
                writers_left.fetch_sub(1, Ordering::Release);
            });
        }
        for reader_id in 0..READERS {
            let reader_cache = &cache;
            let writers_left = &writers_left;
            let ready = &ready;
            let hits = &hits;
            let runtime = runtime.clone();
            scope.spawn(move || {
                ready.wait();
                let mut iter = 0_usize;
                while writers_left.load(Ordering::Acquire) != 0 {
                    let key_id = (reader_id * 19 + iter) % KEY_COUNT;
                    let key = format!("vkey-{key_id:03}");
                    if let Some(value) = runtime.block_on(reader_cache.get(&key)).unwrap() {
                        let bytes = value.as_ref();
                        assert!(bytes.len() >= key.len());
                        assert_eq!(&bytes[..key.len()], key.as_bytes());
                        let fill = bytes[key.len()];
                        assert!(bytes[key.len()..].iter().all(|b| *b == fill));
                        hits.fetch_add(1, Ordering::Release);
                    }
                    iter += 1;
                }
            });
        }
    });
    assert!(hits.load(Ordering::Acquire) > 0);
    cache.drain().await.unwrap();
    cache.close_warm().await.unwrap();
}

#[tokio::test]
async fn max_region_size_footerless_record_supports_volatile_read_warm_reopen_and_reclaim() {
    let files = TestCache::new("footerless-full-reclaim");
    let mut storage_options = StorageOptions::new(3 * 64 * 1024);
    storage_options.region_size_bytes = 64 * 1024;
    storage_options.expected_entries = Some(256);
    let storage = storage_options.build().unwrap();
    let mut runtime = test_runtime_options(1, 1);
    runtime.l1_capacity_bytes = 0;
    let config = CacheConfig::new(storage, runtime).unwrap();

    let key = b"max-rec";
    let value = vec![0xab_u8; 64 * 1024 - 64 - key.len()];
    let cache = Cache::open(&files.data, config.clone()).await.unwrap();
    cache.put_l2(key, &value).unwrap();
    // Immediate volatile hit BEFORE drain even for a footerless full-Region record.
    assert_eq!(cache.get(key).await.unwrap().unwrap().as_ref(), value);
    cache.drain().await.unwrap();
    assert_eq!(cache.get(key).await.unwrap().unwrap().as_ref(), value);
    cache.close_warm().await.unwrap();

    let reopened = Cache::open(&files.data, config).await.unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Warm);
    assert_eq!(reopened.get(key).await.unwrap().unwrap().as_ref(), value);

    // Fill subsequent Regions to force rotation & reclaim of the footerless Region.
    let filler = vec![0x33_u8; 16 * 1024];
    for idx in 0_u32..20 {
        let filler_key = format!("filler-{idx:03}");
        eventually_admitted(|| reopened.put_l2(&filler_key, &filler));
    }
    reopened.drain().await.unwrap();
    let snapshot = reopened.detailed_snapshot().unwrap();
    assert!(snapshot.summary.region_rotations >= 2);
    assert!(snapshot.summary.reclaim.regions >= 1);
    reopened.close_fast().await.unwrap();
}

#[tokio::test]
async fn warm_close_seals_partial_active_region_footer_reopens_and_reclaims() {
    let files = TestCache::new("warm-close-partial-footer");
    let mut storage_options = StorageOptions::new(3 * 64 * 1024);
    storage_options.region_size_bytes = 64 * 1024;
    storage_options.expected_entries = Some(512);
    let storage = storage_options.build().unwrap();
    let mut runtime = test_runtime_options(1, 1);
    runtime.l1_capacity_bytes = 0;
    let config = CacheConfig::new(storage, runtime).unwrap();

    // Session 1: write 5 small records (< 1 KiB inside a 64 KiB Region) and close_warm.
    let cache = Cache::open(&files.data, config.clone()).await.unwrap();
    for idx in 0_u32..5 {
        eventually_admitted(|| cache.put_l2(format!("first-{idx}"), format!("val-a-{idx}")));
    }
    cache.close_warm().await.unwrap();

    // Session 2: reopen warm, verify all 5 hit, append 5 MORE records to the resumed
    // Active Region, and close_warm again.
    let reopened = Cache::open(&files.data, config.clone()).await.unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Warm);
    for idx in 0_u32..5 {
        assert_eq!(
            reopened
                .get(format!("first-{idx}"))
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            format!("val-a-{idx}").as_bytes()
        );
    }
    for idx in 0_u32..5 {
        eventually_admitted(|| reopened.put_l2(format!("second-{idx}"), format!("val-b-{idx}")));
    }
    reopened.close_warm().await.unwrap();

    // Session 3: reopen warm again, verify all 10 hit, then fill to trigger rotation + reclaim.
    let third = Cache::open(&files.data, config).await.unwrap();
    assert_eq!(third.startup_mode(), StartupMode::Warm);
    for idx in 0_u32..5 {
        assert_eq!(
            third
                .get(format!("first-{idx}"))
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            format!("val-a-{idx}").as_bytes()
        );
        assert_eq!(
            third
                .get(format!("second-{idx}"))
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            format!("val-b-{idx}").as_bytes()
        );
    }
    let filler = vec![0x77_u8; 16 * 1024];
    for idx in 0_u32..16 {
        eventually_admitted(|| third.put_l2(format!("fill-{idx:02}"), &filler));
    }
    third.drain().await.unwrap();
    let snap = third.detailed_snapshot().unwrap();
    assert!(snap.summary.reclaim.regions >= 1);
    third.close_fast().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tombstone_only_active_region_warm_close_reopens_cleanly_and_preserves_delete() {
    let files = TestCache::new("tombstone-only-warm-close");
    let mut storage_options = StorageOptions::new(4 * 64 * 1024);
    storage_options.region_size_bytes = 64 * 1024;
    storage_options.expected_entries = Some(512);
    let storage = storage_options.build().unwrap();
    let mut runtime = test_runtime_options(1, 1);
    runtime.l1_capacity_bytes = 0;
    runtime.write_flush_threshold_bytes = 64 * 1024;
    let config = CacheConfig::new(storage, runtime).unwrap();

    let cache = Cache::open(&files.data, config.clone()).await.unwrap();
    // Fill Region 0 almost completely so the next put triggers FullSeal +
    // double-buffered rotation to a fresh empty Active Region.
    let val = vec![0x55_u8; 30 * 1024];
    eventually_admitted(|| cache.put_l2(b"k-seal-1", &val));
    eventually_admitted(|| cache.put_l2(b"k-seal-2", &val));
    // Trigger FullSeal without admitting a third record yet; immediately delete
    // k-seal-1 so a tombstone lands while flushing is active (or right after),
    // then close_warm before any put lands in the fresh Active Region.
    let _ = cache.put_l2(b"k-trigger", &val);
    eventually_admitted(|| cache.delete(b"k-seal-1"));
    assert!(cache.get(b"k-seal-1").await.unwrap().is_none());
    cache.close_warm().await.unwrap();

    let reopened = Cache::open(&files.data, config).await.unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Warm);
    assert!(reopened.get(b"k-seal-1").await.unwrap().is_none());
    assert_eq!(
        reopened.get(b"k-seal-2").await.unwrap().unwrap().as_ref(),
        val
    );
    reopened.close_fast().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn footerless_single_record_delete_during_flush_never_resurrects() {
    let files = TestCache::new("footerless-delete-race");
    let mut storage_options = StorageOptions::new(4 * 64 * 1024);
    storage_options.region_size_bytes = 64 * 1024;
    storage_options.expected_entries = Some(256);
    let storage = storage_options.build().unwrap();
    let mut runtime = test_runtime_options(1, 1);
    runtime.l1_capacity_bytes = 0;
    let config = CacheConfig::new(storage, runtime).unwrap();

    let cache = Cache::open(&files.data, config.clone()).await.unwrap();
    let key = b"max-del";
    let value = vec![0xcd_u8; 64 * 1024 - 64 - key.len()];
    for _ in 0..8 {
        eventually_admitted(|| cache.put_l2(key, &value));
        eventually_admitted(|| cache.delete(key));
        cache.drain().await.unwrap();
        assert!(
            cache.get(key).await.unwrap().is_none(),
            "deleted footerless single record must never resurrect after drain"
        );
    }
    cache.close_warm().await.unwrap();

    let reopened = Cache::open(&files.data, config).await.unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Warm);
    assert!(reopened.get(key).await.unwrap().is_none());
    reopened.close_fast().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_l2_get_vs_delete_and_put_l2_never_resurrects_into_l1() {
    const KEYS: usize = 64;
    let files = TestCache::new("l2-get-vs-delete-l1-resurrect");
    let mut storage_options = StorageOptions::new(8 * 64 * 1024);
    storage_options.region_size_bytes = 64 * 1024;
    storage_options.expected_entries = Some(2048);
    let storage = storage_options.build().unwrap();
    let mut runtime = test_runtime_options(2, 2);
    runtime.l1_capacity_bytes = 2 * 1024 * 1024;
    runtime.l1_shards = 32;
    let config = CacheConfig::new(storage, runtime).unwrap();

    // Seed all keys into L2, warm-close, and warm-reopen so L1 starts completely empty.
    let cache = Cache::open(&files.data, config.clone()).await.unwrap();
    for i in 0..KEYS {
        let key = format!("race-l1-{i:03}");
        let val = vec![0x11_u8; 512];
        eventually_admitted(|| cache.put_l2(&key, &val));
    }
    cache.close_warm().await.unwrap();

    let cache = Arc::new(Cache::open(&files.data, config.clone()).await.unwrap());
    assert_eq!(cache.startup_mode(), StartupMode::Warm);
    let handle = Handle::current();
    let start = Barrier::new(3);

    thread::scope(|scope| {
        let reader_a = Arc::clone(&cache);
        let reader_b = Arc::clone(&cache);
        let writer = Arc::clone(&cache);
        let start_a = &start;
        let start_b = &start;
        let start_w = &start;
        let h_a = handle.clone();
        let h_b = handle.clone();

        scope.spawn(move || {
            start_a.wait();
            for _ in 0..6 {
                for i in 0..KEYS {
                    let key = format!("race-l1-{i:03}");
                    let _ = h_a.block_on(reader_a.get(&key)).unwrap();
                }
            }
        });
        scope.spawn(move || {
            start_b.wait();
            for _ in 0..6 {
                for i in (0..KEYS).rev() {
                    let key = format!("race-l1-{i:03}");
                    let _ = h_b.block_on(reader_b.get(&key)).unwrap();
                }
            }
        });
        scope.spawn(move || {
            start_w.wait();
            for i in 0..KEYS {
                let key = format!("race-l1-{i:03}");
                if i.is_multiple_of(2) {
                    eventually_admitted(|| writer.delete(&key));
                } else {
                    let new_val = vec![0x22_u8; 512];
                    eventually_admitted(|| writer.put_l2(&key, &new_val));
                }
            }
        });
    });

    cache.drain().await.unwrap();
    let bypasses = cache.snapshot().unwrap().l1_bypasses;
    if bypasses == 0 {
        for i in 0..KEYS {
            let key = format!("race-l1-{i:03}");
            let observed = cache.get(&key).await.unwrap();
            if i.is_multiple_of(2) {
                assert!(
                    observed.is_none(),
                    "deleted key {key} must not resurrect in L1 after concurrent L2 get"
                );
            } else {
                let value = observed.expect("put_l2 key must remain readable");
                assert_eq!(
                    value.as_ref(),
                    &[0x22_u8; 512],
                    "put_l2 key {key} must not be shadowed by stale L1 promotion"
                );
            }
        }
    }

    cache.close_warm().await.unwrap();
    let reopened = Cache::open(&files.data, config).await.unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Warm);
    for i in 0..KEYS {
        let key = format!("race-l1-{i:03}");
        let observed = reopened.get(&key).await.unwrap();
        if i.is_multiple_of(2) {
            assert!(
                observed.is_none(),
                "deleted key {key} resurrected after warm reopen"
            );
        } else {
            assert_eq!(observed.unwrap().as_ref(), &[0x22_u8; 512]);
        }
    }
    reopened.close_fast().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn randomized_multithreaded_reference_map_linearizability_across_warm_reopens() {
    const MAGIC: [u8; 4] = *b"C2RM";
    const REGION_SIZE: u64 = 64 * 1024;
    const KEY_COUNT: usize = 16;
    const WORKERS: usize = 4;
    const OPS_PER_WORKER: usize = 80;
    const ROUNDS: usize = 3;

    fn next_u64(state: &mut u64) -> u64 {
        let mut x = *state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *state = x;
        x
    }

    fn encode_ref_value(key_id: usize, version: u64, len: usize) -> Vec<u8> {
        let total = len.max(16);
        let mut buf = vec![((version.wrapping_mul(31) ^ (key_id as u64)) & 0xff) as u8; total];
        buf[0..4].copy_from_slice(&MAGIC);
        buf[4..8].copy_from_slice(&(key_id as u32).to_le_bytes());
        buf[8..16].copy_from_slice(&version.to_le_bytes());
        buf
    }

    fn validate_ref_value(key_id: usize, bytes: &[u8], max_version: u64) -> u64 {
        assert!(bytes.len() >= 16, "value too short for key {key_id}");
        assert_eq!(&bytes[0..4], &MAGIC, "corrupt value magic for key {key_id}");
        let stored_key = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        assert_eq!(
            stored_key, key_id,
            "wrong-key hit: expected {key_id}, got {stored_key}"
        );
        let version = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
        assert!(
            version >= 1 && version <= max_version,
            "impossible version {version} > {max_version} for key {key_id}"
        );
        let expected_fill = ((version.wrapping_mul(31) ^ (key_id as u64)) & 0xff) as u8;
        assert!(
            bytes[16..].iter().all(|&b| b == expected_fill),
            "corrupt value payload bytes for key {key_id} version {version}"
        );
        version
    }

    let scenarios: [(&str, u32, usize, L1EvictionPolicy, u64); 3] = [
        // Generous capacity (no reclaim): exact `Cache2 == ReferenceMap` for all live & deleted
        // keys.
        (
            "l1-sieve-exact",
            256,
            2 * 1024 * 1024,
            L1EvictionPolicy::Sieve,
            0x5eed_0001,
        ),
        // L1-disabled volatile + L2 exact check across warm reopens.
        (
            "l2-only-exact",
            256,
            0,
            L1EvictionPolicy::Clock,
            0x5eed_0002,
        ),
        // Tight capacity forcing active reclaim alongside FooterlessSingle, L1 S3-FIFO, and warm
        // reopens.
        (
            "l1-s3fifo-reclaim",
            8,
            2 * 1024 * 1024,
            L1EvictionPolicy::S3Fifo,
            0x5eed_0003,
        ),
    ];

    let handle = Handle::current();
    for (label, region_count, l1_capacity_bytes, policy, base_seed) in scenarios {
        let files = TestCache::new(&format!("refmap-{label}"));
        let mut storage_options = StorageOptions::new(u64::from(region_count) * REGION_SIZE);
        storage_options.region_size_bytes = REGION_SIZE;
        storage_options.expected_entries = Some(4096);
        let storage = storage_options.build().unwrap();
        let mut runtime = test_runtime_options(2, 2);
        runtime.l1_capacity_bytes = l1_capacity_bytes;
        runtime.l1_shards = 16;
        runtime.l1_eviction_policy = policy;
        runtime.write_flush_threshold_bytes = 16 * 1024;
        let config = CacheConfig::new(storage, runtime).unwrap();

        let keys: Vec<String> = (0..KEY_COUNT).map(|i| format!("rm-key-{i:02}")).collect();
        let reference: Vec<Mutex<Option<Vec<u8>>>> =
            (0..KEY_COUNT).map(|_| Mutex::new(None)).collect();
        let next_version = AtomicU64::new(1);
        let mut ever_reclaimed = false;

        let mut cache = Arc::new(Cache::open(&files.data, config.clone()).await.unwrap());
        for round in 0..ROUNDS {
            let start = Barrier::new(WORKERS);
            thread::scope(|scope| {
                for worker_id in 0..WORKERS {
                    let cache = Arc::clone(&cache);
                    let keys = &keys;
                    let reference = &reference;
                    let next_version = &next_version;
                    let start = &start;
                    let handle = handle.clone();
                    scope.spawn(move || {
                        let mut rng = base_seed
                            ^ ((round as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15))
                            ^ ((worker_id as u64 + 1).wrapping_mul(0xbf58_476d_1ce4_e5b9));
                        if rng == 0 {
                            rng = 1;
                        }
                        start.wait();
                        for _ in 0..OPS_PER_WORKER {
                            let key_id = (next_u64(&mut rng) as usize) % KEY_COUNT;
                            let key = &keys[key_id];
                            let op = next_u64(&mut rng) % 100;
                            match op {
                                // Lock-free concurrent get racing against writers on the same key.
                                0..=34 => {
                                    if let Some(got) = handle.block_on(cache.get(key)).unwrap() {
                                        let max_v = next_version.load(Ordering::Acquire);
                                        let _ = validate_ref_value(key_id, got.as_ref(), max_v);
                                    }
                                }
                                // Sequenced per-key put (small, medium, or FooterlessSingle).
                                35..=59 => {
                                    let mut slot = reference[key_id].lock().unwrap();
                                    let version = next_version.fetch_add(1, Ordering::AcqRel);
                                    let size_roll = next_u64(&mut rng) % 10;
                                    let len = match size_roll {
                                        0 => (REGION_SIZE as usize) - 32 - 48 - key.len(),
                                        1 => (REGION_SIZE as usize) - 64 - 48 - key.len(),
                                        2..=4 => 4096 + ((next_u64(&mut rng) as usize) % 4096),
                                        _ => 16 + ((next_u64(&mut rng) as usize) % 256),
                                    };
                                    let value = encode_ref_value(key_id, version, len);
                                    eventually_admitted(|| cache.put(key, &value));
                                    *slot = Some(value);
                                }
                                // Sequenced per-key put_l2 (small or FooterlessSingle).
                                60..=79 => {
                                    let mut slot = reference[key_id].lock().unwrap();
                                    let version = next_version.fetch_add(1, Ordering::AcqRel);
                                    let len = if next_u64(&mut rng).is_multiple_of(8) {
                                        (REGION_SIZE as usize) - 64 - 48 - key.len()
                                    } else {
                                        24 + ((next_u64(&mut rng) as usize) % 512)
                                    };
                                    let value = encode_ref_value(key_id, version, len);
                                    eventually_admitted(|| cache.put_l2(key, &value));
                                    *slot = Some(value);
                                }
                                // Sequenced per-key delete.
                                _ => {
                                    let mut slot = reference[key_id].lock().unwrap();
                                    eventually_admitted(|| cache.delete(key));
                                    *slot = None;
                                }
                            }
                        }
                    });
                }
            });

            cache.drain().await.unwrap();
            let snap = cache.snapshot().unwrap();
            if snap.reclaim.regions > 0 {
                ever_reclaimed = true;
            }
            let max_v = next_version.load(Ordering::Acquire);

            // Check live quiescent cache before close_warm (exact whenever no L1 contention bypass
            // occurred).
            if snap.l1_bypasses == 0 {
                for (key_id, key) in keys.iter().enumerate() {
                    let expected = reference[key_id].lock().unwrap().clone();
                    let observed = cache.get(key).await.unwrap();
                    match (expected, observed) {
                        (None, None) => {}
                        (None, Some(val)) => {
                            let v = validate_ref_value(key_id, val.as_ref(), max_v);
                            panic!(
                                "[{label} round {round}] deleted key {key} resurrected before close_warm (version={v})"
                            );
                        }
                        (Some(exp), Some(val)) => {
                            assert_eq!(
                                val.as_ref(),
                                exp.as_slice(),
                                "[{label} round {round}] stale/mismatched value for live key {key} before close_warm"
                            );
                        }
                        (Some(_), None) => {
                            assert!(
                                ever_reclaimed,
                                "[{label} round {round}] live key {key} vanished without reclaim before close_warm"
                            );
                        }
                    }
                }
            }

            // Warm close and warm reopen: L1 starts empty, so `Cache2 == ReferenceMap`
            // must hold unconditionally for every deleted key (0 resurrections) and
            // every non-evicted live key (exact latest bytes).
            let closing = Arc::try_unwrap(cache).expect("no worker references remain");
            closing.close_warm().await.unwrap();
            let reopened = Cache::open(&files.data, config.clone()).await.unwrap();
            assert_eq!(
                reopened.startup_mode(),
                StartupMode::Warm,
                "[{label} round {round}] expected warm recovery"
            );
            for (key_id, key) in keys.iter().enumerate() {
                let expected = reference[key_id].lock().unwrap().clone();
                let observed = reopened.get(key).await.unwrap();
                match (expected, observed) {
                    (None, None) => {}
                    (None, Some(val)) => {
                        let v = validate_ref_value(key_id, val.as_ref(), max_v);
                        panic!(
                            "[{label} round {round}] deleted key {key} resurrected after warm reopen (version={v})"
                        );
                    }
                    (Some(exp), Some(val)) => {
                        assert_eq!(
                            val.as_ref(),
                            exp.as_slice(),
                            "[{label} round {round}] stale/mismatched value for live key {key} after warm reopen"
                        );
                    }
                    (Some(_), None) => {
                        assert!(
                            ever_reclaimed,
                            "[{label} round {round}] live key {key} vanished without reclaim after warm reopen"
                        );
                    }
                }
            }
            cache = Arc::new(reopened);
        }

        if label == "l1-s3fifo-reclaim" {
            assert!(
                ever_reclaimed,
                "reclaim scenario must exercise active Region reclamation"
            );
        } else {
            assert!(
                !ever_reclaimed,
                "exact scenario {label} must not trigger reclaim so every live key matches ReferenceMap"
            );
        }
        Arc::try_unwrap(cache)
            .expect("no worker references remain")
            .close_fast()
            .await
            .unwrap();
    }
}
