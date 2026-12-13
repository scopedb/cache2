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
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use cache2::Cache;
use cache2::CacheConfig;
use cache2::CacheDependencies;
use cache2::CacheHealth;
use cache2::CacheIoSnapshot;
use cache2::CacheTier;
use cache2::DetailedCacheSnapshot;
use cache2::Error;
use cache2::ErrorKind;
use cache2::ErrorOperation;
use cache2::IoEngineOptions;
#[cfg(not(target_os = "linux"))]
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
use cache2::PosixIoOptions;
use cache2::ReadAdmission;
use cache2::RuntimeOptions;
use cache2::StartupMode;
use cache2::StorageLayout;
use cache2::StorageOptions;
use logforth_core::LoggerBuilder;
use logforth_core::append::Testing;
use logforth_core::context::Context;
use logforth_core::error;
use logforth_core::layout::Layout;
use logforth_core::record::Record;

static NEXT_FILE: AtomicU64 = AtomicU64::new(1);

fn test_storage() -> StorageLayout {
    let mut options = StorageOptions::new(3 * 512 * 1024);
    options.region_size_bytes = 512 * 1024;
    options.expected_entries = Some(3277);
    options.build().unwrap()
}

fn test_runtime_options(workers: usize, append_shards: u32) -> RuntimeOptions {
    let mut io = PosixIoOptions::default();
    io.read_workers = workers;
    io.write_workers = workers;
    io.reclaim_workers = 1;
    let mut options = RuntimeOptions::default();
    options.io_engine = IoEngineOptions::Posix(io);
    options.append_shards = append_shards;
    options.l1_capacity_bytes = 4 * 1024 * 1024;
    options.managed_memory_limit_bytes = 32 * 1024 * 1024;
    options.write_flush_threshold_bytes = 256 * 1024;
    options.stats.activity_counters = true;
    options
}

fn test_config(workers: usize) -> CacheConfig {
    test_config_with_storage(workers, test_storage())
}

fn test_config_with_storage(workers: usize, storage: StorageLayout) -> CacheConfig {
    test_config_with_storage_and_shards(workers, storage, 2)
}

fn test_config_with_storage_and_shards(
    workers: usize,
    storage: StorageLayout,
    append_shards: u32,
) -> CacheConfig {
    CacheConfig::new(storage, test_runtime_options(workers, append_shards)).unwrap()
}

struct TestCache {
    data: PathBuf,
}

impl TestCache {
    fn new(name: &str) -> Self {
        let id = NEXT_FILE.fetch_add(1, Ordering::Relaxed);
        let data = env::temp_dir().join(format!("cache2-{name}-{}-{id}.cache", std::process::id()));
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
    let checksum = crc_fast::crc32_iscsi(&page);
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
                std::thread::yield_now();
            }
            Err(error) => panic!("cache write failed: {error}"),
        }
    }
}

async fn completed_reclaim_snapshot(cache: &Cache) -> DetailedCacheSnapshot {
    for ordinal in 0_u64..128 {
        eventually_admitted(|| cache.put(ordinal.to_le_bytes(), vec![ordinal as u8; 8 * 1024]));
    }
    cache.drain().await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let detailed = cache.detailed_snapshot().unwrap();
        let read = detailed.summary.io.read;
        let write = detailed.summary.io.write;
        let read_terminal = read
            .requests_succeeded
            .saturating_add(read.requests_cancelled)
            .saturating_add(read.requests_failed);
        let write_terminal = write
            .requests_succeeded
            .saturating_add(write.requests_cancelled)
            .saturating_add(write.requests_failed);
        if detailed.summary.reclaim.regions > 0
            && detailed.region.reclaiming_region_count == 0
            && read.requests_in_flight == 0
            && read.requests_submitted == read_terminal
            && write.requests_in_flight == 0
            && write.requests_submitted == write_terminal
        {
            return detailed;
        }
        assert!(Instant::now() < deadline, "reclaim did not make progress");
        std::thread::yield_now();
    }
}

#[test]
fn explicit_tokio_handle_works_from_a_runtime_without_time_enabled() {
    let files = TestCache::new("explicit-tokio-handle");
    let cache_runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap();
    let caller_runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let config = test_config(1);
    let minimum_memory_bytes = config.minimum_memory_bytes();
    let mut options = config.runtime().clone();
    options.managed_memory_limit_bytes = minimum_memory_bytes;
    let config = CacheConfig::new(config.storage().clone(), options).unwrap();
    files.assert_absent();

    let mut dependencies = CacheDependencies::default();
    dependencies.tokio_handle = Some(cache_runtime.handle().clone());
    caller_runtime.block_on(async {
        let cache =
            Cache::open_with_dependencies(&files.data, config.clone(), dependencies.clone())
                .await
                .unwrap();
        assert_eq!(
            cache.snapshot().unwrap().managed_memory_limit_bytes,
            minimum_memory_bytes
        );
        cache.put("key", "value").unwrap();
        cache.drain().await.unwrap();
        cache.close_warm().await.unwrap();

        let reopened = Cache::open_with_dependencies(&files.data, config, dependencies)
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
async fn injected_logger_receives_cache_lifecycle_events() {
    #[derive(Debug, Default)]
    struct LifecycleEvents(Mutex<Vec<(String, String)>>);

    impl Layout for LifecycleEvents {
        fn format(
            &self,
            record: &Record,
            _: &dyn Context,
            _: &mut Vec<u8>,
        ) -> Result<(), error::Error> {
            let fields = record.key_values();
            if fields.get("category").and_then(|value| value.to_str()) == Some("lifecycle") {
                self.0.lock().unwrap().push((
                    fields.get("event").unwrap().to_string(),
                    fields.get("path").unwrap().to_string(),
                ));
            }
            Ok(())
        }
    }

    let files = TestCache::new("injected-logger");
    let events = Arc::new(LifecycleEvents::default());
    let testing = Arc::new(Testing::new().layout(events.clone()));
    let mut dependencies = CacheDependencies::default();
    dependencies.logger = LoggerBuilder::new().append(testing.clone()).build();
    let cache = Cache::open_with_dependencies(&files.data, test_config(1), dependencies)
        .await
        .unwrap();
    cache.close_fast().await.unwrap();

    let path = files.data.display().to_string();
    assert_eq!(
        *events.0.lock().unwrap(),
        [
            ("cache_opened".to_owned(), path.clone()),
            ("cache_closed".to_owned(), path)
        ]
    );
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
    let writer = std::thread::spawn(move || {
        writer_ready.wait();
        let mut accepted = Vec::new();
        for ordinal in 0_u64..256 {
            loop {
                match writer_cache.put(ordinal.to_le_bytes(), ordinal.to_le_bytes()) {
                    Ok(_) => {
                        accepted.push(ordinal);
                        break;
                    }
                    Err(error) if error.kind() == ErrorKind::Overloaded => std::thread::yield_now(),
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
fn unavailable_io_engine_is_rejected_before_file_creation() {
    let files = TestCache::new("unavailable-io-engine");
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
    files.assert_absent();
}

#[cfg(not(target_os = "linux"))]
#[test]
fn unavailable_direct_io_is_rejected_before_file_creation() {
    let files = TestCache::new("unavailable-direct-io");
    let mut runtime = test_runtime_options(1, 2);
    runtime.io_mode = IoMode::Direct;
    runtime.write_flush_threshold_bytes = 128 * 1024;
    runtime.stats.activity_counters = false;

    let error = CacheConfig::new(test_storage(), runtime).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert_eq!(error.operation(), ErrorOperation::BuildConfig);
    assert_eq!(error.io_kind(), io::ErrorKind::Unsupported);
    files.assert_absent();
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
    let runtime = tokio::runtime::Handle::current();

    std::thread::scope(|scope| {
        for writer in 0..WRITERS {
            let cache = &cache;
            let keys = &keys;
            let announced = &announced;
            let writers_left = &writers_left;
            let start = &start;
            scope.spawn(move || {
                while !start.load(Ordering::Acquire) {
                    std::thread::yield_now();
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
                    std::thread::yield_now();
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
async fn detailed_snapshot_reports_bounded_resource_state() {
    let files = TestCache::new("resource-snapshot");
    let expected_disk_peak = test_storage().peak_disk_bytes();
    let cache = Cache::open(&files.data, test_config(4)).await.unwrap();
    let detailed = completed_reclaim_snapshot(&cache).await;
    let resources = detailed.summary;
    assert_eq!(resources.health, CacheHealth::Running);
    assert!(resources.activity_counters_enabled);
    assert!(resources.reclaim.regions > 0);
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
    cache.close_fast().await.unwrap();
}

#[tokio::test]
async fn detailed_snapshot_reports_reclaim_and_io_activity() {
    let files = TestCache::new("reclaim-snapshot");
    let cache = Cache::open(&files.data, test_config(4)).await.unwrap();
    let detailed = completed_reclaim_snapshot(&cache).await;
    let resources = detailed.summary;

    assert!(resources.region_rotations > 0);
    assert!(resources.reclaim.regions > 0);
    assert!(resources.reclaim.bytes_read > 0);
    assert!(resources.reclaim.records_scanned > 0);
    assert!(resources.reclaim.index_entries_removed <= resources.reclaim.records_scanned);
    assert_eq!(resources.io.read.requests_in_flight, 0);
    assert_eq!(resources.io.write.requests_in_flight, 0);
    assert_eq!(
        resources.io.read.requests_submitted,
        resources
            .io
            .read
            .requests_succeeded
            .saturating_add(resources.io.read.requests_cancelled)
            .saturating_add(resources.io.read.requests_failed)
    );
    assert_eq!(
        resources.io.write.requests_submitted,
        resources
            .io
            .write
            .requests_succeeded
            .saturating_add(resources.io.write.requests_cancelled)
            .saturating_add(resources.io.write.requests_failed)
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
    use cache2::IoOutcome;
    use cache2::IoRole;
    use cache2::LatencyMode;
    use cache2::RequestOperation;
    use cache2::RequestOutcome;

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
    use std::num::NonZeroU32;

    use cache2::LatencyMode;
    use cache2::RequestOperation;
    use cache2::RequestOutcome;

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
                cache2::RequestLatencyScope::L1Hit,
            ),
            (
                RequestOutcome::Miss,
                l2_latency,
                4097,
                cache2::RequestLatencyScope::L2Lookup,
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
