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
use cache2::CachePlanSpec;
use cache2::CachePolicy;
use cache2::CacheTier;
use cache2::Error;
use cache2::ErrorKind;
use cache2::ErrorOperation;
use cache2::HostResources;
use cache2::IoEngineOptions;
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
use cache2::StartupMode;
use cache2::StorageMedia;
use cache2::StorageOptions;
use cache2::Value;
use cache2::WorkloadProfile;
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
            self.sidecar(".journal"),
            self.sidecar(".journal.next"),
            self.sidecar(".journal.0"),
            self.sidecar(".journal.1"),
            self.sidecar(".journal.0.next"),
            self.sidecar(".journal.1.next"),
            self.sidecar(".image"),
            self.sidecar(".image.next"),
            self.sidecar(".image.0"),
            self.sidecar(".image.1"),
            self.sidecar(".image.0.next"),
            self.sidecar(".image.1.next"),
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
            self.sidecar(".journal"),
            self.sidecar(".journal.next"),
            self.sidecar(".journal.0"),
            self.sidecar(".journal.1"),
            self.sidecar(".journal.0.next"),
            self.sidecar(".journal.1.next"),
            self.sidecar(".image"),
            self.sidecar(".image.next"),
            self.sidecar(".image.0"),
            self.sidecar(".image.1"),
            self.sidecar(".image.0.next"),
            self.sidecar(".image.1.next"),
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
    ] {
        assert_eq!(error.kind(), ErrorKind::Unavailable);
    }
    assert_eq!(
        retained.drain().await.unwrap_err().kind(),
        ErrorKind::Unavailable
    );
    assert_eq!(
        retained.snapshot().unwrap_err().kind(),
        ErrorKind::Unavailable
    );
    assert_eq!(
        retained.detailed_snapshot().unwrap_err().kind(),
        ErrorKind::Unavailable
    );
    assert_eq!(
        retained.close_fast().await.unwrap_err().kind(),
        ErrorKind::Unavailable
    );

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
    assert!(error.raw_os_error().is_some());
    #[cfg(unix)]
    assert_eq!(error.io_kind(), io::ErrorKind::WouldBlock);

    cache.close_fast().await.unwrap();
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
    fs::write(&image, b"stale image").unwrap();
    fs::write(&temporary, b"stale temporary image").unwrap();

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

    let region_count = config.storage().region_count();
    let cache = Cache::open(&files.data, config).await.unwrap();
    cache.put("key", vec![7_u8; 16 * 1024]).unwrap();
    cache.close_warm().await.unwrap();

    let image = files.sidecar(".image.0");
    let temporary = files.sidecar(".image.1");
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
    let journal_headroom = (u64::from(region_count) + 64) * 32 * 2;

    assert_eq!(logical_bytes + journal_headroom, peak_disk_bytes);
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
    assert_eq!(snapshot.l1_misses, 1);
    assert_eq!(snapshot.l2_misses, 1);
    assert_eq!(snapshot.io_failures, 1);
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
            "image" => rewrite_page_version(&files.sidecar(".image.0"), 0, 99),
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
async fn l1_hits_survive_l2_miss_only_and_delete_evicts_l1() {
    let files = TestCache::new("l1-survives-miss-only");
    let mut runtime = test_runtime_options(1, 2);
    runtime.l1_capacity_bytes = 256 * 1024;
    runtime.write_flush_threshold_bytes = 128 * 1024;
    let cache = Cache::open(
        &files.data,
        CacheConfig::new(test_storage(), runtime).unwrap(),
    )
    .await
    .unwrap();

    cache.put("l1-key", b"in-ram-value").unwrap();
    cache.put_l2("l2-only", vec![9_u8; 16 * 1024]).unwrap();
    cache.drain().await.unwrap();

    // Truncate the data file so reading the L2-only key fails and latches MissOnly.
    OpenOptions::new()
        .write(true)
        .open(&files.data)
        .unwrap()
        .set_len(4096)
        .unwrap();

    assert!(cache.get("l2-only").await.unwrap().is_none());
    let snapshot = cache.snapshot().unwrap();
    assert_eq!(snapshot.health, CacheHealth::MissOnly);
    assert_eq!(snapshot.io_failures, 1);

    // L1-resident values remain readable despite L2 being MissOnly.
    let hit = cache
        .get("l1-key")
        .await
        .unwrap()
        .expect("L1 value must survive L2 MissOnly");
    assert_eq!(hit.tier(), CacheTier::L1);
    assert_eq!(hit.as_ref(), b"in-ram-value");
    drop(hit);

    // Mutations report the terminal failure, and delete still evicts L1 so a
    // deleted key never stays alive in RAM.
    assert!(cache.put("new-key", b"rejected").is_err());
    assert!(cache.delete("l1-key").is_err());
    assert!(cache.get("l1-key").await.unwrap().is_none());

    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn planned_config_opens_serves_puts_gets_and_warm_recovers() {
    let files = TestCache::new("planned-config-e2e");
    // Tiny container profile: 2 vCPU, 512 MiB RAM, 64 MiB disk, 16 KiB avg.
    let mut spec = CachePlanSpec::new(
        64 * 1024 * 1024,
        WorkloadProfile::SmallObjects16KiB,
        StorageMedia::BufferedFs,
    );
    spec.host_resources = Some(HostResources::new(2, Some(512 * 1024 * 1024)));

    let plan = CacheConfig::plan(spec).unwrap();
    assert!(plan.breakdown.managed_memory_limit_bytes <= 128 * 1024 * 1024);
    assert!(plan.breakdown.l1_capacity_bytes > 0);
    assert!(plan.breakdown.read_headroom_bytes > 0);

    let cache = Cache::open(&files.data, plan.config.clone()).await.unwrap();
    assert_eq!(cache.startup_mode(), StartupMode::Cold);

    let payload_64k = vec![0xab_u8; 64 * 1024];
    cache.put(b"chunk:0", b"small-value").unwrap();
    cache.put_l2(b"chunk:64k", &payload_64k).unwrap();
    cache.drain().await.unwrap();

    let hit_small = cache.get(b"chunk:0").await.unwrap().unwrap();
    assert_eq!(hit_small.as_ref(), b"small-value");
    drop(hit_small);

    let hit_64k = cache.get(b"chunk:64k").await.unwrap().unwrap();
    assert_eq!(hit_64k.as_ref(), payload_64k.as_slice());
    drop(hit_64k);

    cache.close_warm().await.unwrap();

    let reopened = Cache::open(&files.data, plan.config).await.unwrap();
    assert_eq!(reopened.startup_mode(), StartupMode::Warm);
    assert_eq!(
        reopened.get(b"chunk:0").await.unwrap().unwrap().as_ref(),
        b"small-value"
    );
    assert_eq!(
        reopened.get(b"chunk:64k").await.unwrap().unwrap().as_ref(),
        payload_64k.as_slice()
    );
    reopened.close_fast().await.unwrap();
}
