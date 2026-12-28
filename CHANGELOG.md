# Changelog

## Unreleased

### New features

- Use `Error::is_retryable()` to identify temporary request pressure and open contention. Use `CacheHealth::is_terminal()` to decide when to replace a cache instance.
- Sample foreground read, write, and reclaim slot occupancy and queued reads with `Cache::io_pressure()`, even with statistics disabled. Set `RuntimeOptions::background_io_yield_at_reads` to let ordinary flushes and ahead reclaim yield briefly to active reads without changing foreground admission.

### Performance improvements

- Limit each Linux Direct I/O submission to 512 KiB while retaining one logical request and deadline. POSIX workers skip remaining read segments once they observe cancellation. In a mixed POSIX workload with 4 KiB and 4 MiB reads and concurrent writes on local NVMe, this reduced small-read tail latency at the cost of higher median small-read latency and lower aggregate byte throughput.

### Bug fixes

- Preserve a compatible clean cache for retry if changing append shards runs out of memory or if index mapping, data handle acquisition, I/O engine setup, or worker creation fails during open.
- Avoid premature L2 evictions when a small final index page would otherwise receive as many keys as a full page.
- Preserve unrelated files at the `.state`, `.image`, and `.image.next` paths. Opening a cache rejects unrecognized nonzero sidecars with `InvalidInput` and locked files with `Busy`. A conflicting image path created after open makes `close_warm` fail with `Busy`.

## v0.7.0

### Notable changes

- On-disk control-plane, recovery-image, and Region-metadata formats advance to version 2 to record sealed Region footers. Opening an existing version 1 cache silently drops its stale recovery files, reformats to version 2, and starts cold (`StartupMode::Cold`).
- Opening a non-empty, non-zero file that does not carry the C² data superblock magic now returns `ErrorKind::InvalidInput` (`ErrorOperation::Open`) without truncating or modifying the file.
- L1 now defaults to SIEVE, which scans entries in insertion order and skips recently hit entries once. Set `RuntimeOptions::l1_eviction_policy` to `L1EvictionPolicy::Clock` to keep the previous policy.

### New features

- Size a cache with `CacheConfig::plan(SizingOptions)` from disk and managed-memory budgets. Use `avg_value_bytes` for index density and read buffer sizing, `max_value_bytes` for occasional large values, `without_l1()` for a pure L2 cache, and `stats()` for optional counters and histograms. The planner fits average-sized read batches before increasing write concurrency or L1. Clean restarts reuse the saved Regions and index when memory, concurrency, statistics, or size hints change. If the saved layout cannot fit, open returns `InvalidInput` and preserves the clean image for retry. Inspect `Cache::config()` for the effective settings.
- Add `StorageOptions::with_entry_size(capacity_bytes, avg_key_bytes, avg_value_bytes)` and use Format v2 physical record density (including 4 KiB page alignment at `>= 64 KiB`, 16-byte footer entries, 64-byte footer trailers, and single-record footerless Regions) when `StorageOptions::expected_entries` is `None`. Without size hints, Regions too small for the default record count as one entry each.
- Use `RuntimeOptions::high_hit_rate()` to trade additional cache work and a short L2 admission wait for fewer source reads. Set `RuntimeOptions::cache_policy` to `CachePolicy::HighHitRate` independently to keep immediate admission.
- Unflushed `put` (including with `l1_capacity_bytes = 0`) and `put_l2` entries are immediately readable lock-free via active and flushing per-shard volatile MemTables with zero disk I/O (counted as `CacheTier::L2` / `l2_hits`), and `delete` appends volatile tombstones so reads stay linearizable across active, flushing, and indexed states; `drain()` is now a storage-flush and L2 index-publication barrier rather than a read-visibility prerequisite.

### Improvements

- Guard hot-record reinsertion under the canonical append shard gate so reclaim never resurrects a value superseded by a newer `put` or `delete`.
- Add the Lean 4 `Cache2Protocol` formal verification suite (`formal/verify.sh`), mechanizing seven theorems across two-ended packing, zero read-hole seal and publication, monotonic writes and delete-barrier linearizability, guarded hot-candidate reinsertion, ABA-free reclaim, Region pool conservation, and dual-slot crash recovery with zero `sorry` or custom axioms and 28 verified Rust execution traces.

### Performance improvements

- Make per-shard volatile MemTable lookups lock-free via a cache-line-padded packed atomic slot/epoch word and 64 cache-line-padded reader stripes, decouple L1 promotion from the reader guard, and replace flush-completion spin/yield waits with a Dekker sequentially consistent asynchronous last-reader spare-buffer drain (`15.3x` faster `AppendStaging::lookup_volatile` and `2.47x` faster end-to-end L1-disabled `CacheRuntime::get` on a 16-thread single-hot-shard microbenchmark).
- Use checksummed Region footers to reclaim cold records without reading their payloads. For hot records, reclaim skips additional reads when the smallest record in the size class exceeds the remaining rewrite budget. `CacheReclaimSnapshot::reinsert_budget_filtered` counts these skips separately from records rejected after validation.
- Shrink fixed per-reclaimer buffers from `region_size` (up to 32 MiB) to `region_size.min(1 MiB)`, reserving transient managed buffers only for rare hot records exceeding 1 MiB.
- Replace the fixed 4,096-record staging cap and 4 KiB per-flush record padding with two-ended MemTable layouts, eliminating artificial record caps and padding write amplification.
- Skip full-Region zeroing on MemTable reset and scale per-shard volatile MemTable lookup buckets dynamically with Region size (`256..=65,536` buckets, `32 KiB` at 32 MiB Regions), cutting rotation CPU overhead and small-Region staging memory.
- Align encoded records at or above `64 KiB` to `4 KiB` page boundaries and encode L2 size classes above `64 KiB` as exact `4 KiB` page multiples, eliminating cross-page `O_DIRECT` read amplification and capping worst-case over-read below `7%`.
- Add a two-watermark proactive reclaim cushion that smoothly paces ahead reclaim from foreground write throughput outside slow-I/O tracking while keeping urgent reclaim unpaced and waking immediately on shutdown.

### Bug fixes

- Release the L2 index when closing a cache. On Unix, retaining closed handles across reopens no longer pins old recovery images on disk.
- Attempt to discard the recovery image if the final `close_warm` state write or sync fails. A cleanup or unlock error can still leave a usable image, so check `startup_mode()` on reopen.
- Report `ErrorKind::Unavailable` for mutations after a background worker fails, even when Adaptive or timeout recovery would otherwise report temporary overload.
- Return `ErrorKind::Overloaded` when a queued L2 read resumes after its admission deadline, even if a slot has since become available.
- Keep ordinary Adaptive flushes progressing when append shards retry at different times and byte and record credits accrue at different rates.
- Keep relative cache paths bound to the directory selected at open so a later working-directory change cannot redirect a warm close to another cache's recovery image.

## v0.6.2 (2026-12-14)

### New features

- Add 64-bit Windows support using native Win32 positioned overlapped file I/O, advisory exclusive file locking, physical file preallocation, reparse-point rejection, and heap-backed cold and warm index recovery.

## v0.6.1 (2026-11-16)

### Improvements

- Compare `CacheConfig` and `RuntimeOptions` directly with `==` and `!=` through their new `Eq` and `PartialEq` implementations.
- Log `Value` with `Debug` without printing its payload, and format `RequestOperation`, `RequestOutcome`, `IoRole`, and `IoOutcome` with `Display`.
- Use public configuration, health, tier, and statistics enums as hash-map keys through their new `Hash` implementations.

### Performance improvements

- Reduce allocation and memory-accounting overhead when replacing or evicting fixed-size L1 entries, for both CLOCK and S3-FIFO.
- Reduce checksum and index-bookkeeping work during L2 space reclamation, including when preserving hot records under sustained writes.
- Reduce read and mutation overhead when L1 is disabled (`RuntimeOptions::l1_capacity_bytes = 0`).

### Bug fixes

- Contended `put` and `put_l2` calls no longer trigger partial L2 flushes or count as exhausted write-buffer capacity in `DetailedCacheSnapshot::write_buffer_rejections`. They return `ErrorKind::Overloaded` and remain included in `CacheSnapshot::write_rejections`.
- Avoid write stalls when an L2 region fills: finish its pending rotation after the last write completes, without requiring another rejected write to restart progress or unnecessarily rotating the empty replacement region.
- Fix `CacheSnapshot::served_bytes` when an L2 read selects a newer L1 value of a different size during promotion. The counter now reflects the bytes actually returned to the caller.
- Make `close_fast` and `close_warm` report drain and background-worker failures even when L2 reads remain in flight, so applications can detect failed shutdowns.
- Prevent `close_fast` and `close_warm` from hanging when drain bookkeeping cannot be allocated or its counter is exhausted. Idle append workers also stop on terminal cache failures without waiting for another request.

## v0.6.0 (2026-09-21)

### Breaking changes

- Move the activity-counter switch from `RuntimeOptions::statistics` to `RuntimeOptions::stats.activity_counters`, and rename `CacheSnapshot::statistics_enabled` to `activity_counters_enabled`. Update configuration and metrics code to use the new fields.
- Rename `RegionIndexTurnoverReport::config` to `options` in the benchmarking API. Update code that reads the workload options from a report.

### New features

- Add optional fill-pressure control through `RuntimeOptions::fill_control`. `Observe` reports pressure through `CacheSnapshot::fill_control`; `Adaptive` also pauses new `put` and `put_l2` fills during slow background I/O, limits non-essential background flush rates, and suppresses optional hot-record reinsertion while paused. The default is `Disabled`. See [adaptive fill admission](cache2/CONFIGURATION.md#adaptive-fill-admission) for configuration and tuning.
- Allow background I/O timeouts to recover instead of immediately disabling the cache. `CacheHealth::Recovering` reports this state; new fills pause while reads and deletes remain available. `RuntimeOptions::io_recovery_timeout` bounds the recovery period, with `None` allowing unlimited recovery by default. Close interrupts recovery; actual I/O errors, invalid completions, or an exhausted recovery timeout remain terminal failures.

### Improvements

- Configuration errors for an unavailable `IoEngineOptions::IoUring` now identify the missing crate feature, operating system, or architecture.

## v0.5.0 (2026-09-16)

### Breaking changes

- Rename `IoEngineConfig`, `PosixIoConfig`, `IoUringConfig`, `IoUringPoolConfig`, `IoUringSqPollConfig`, and `RegionIndexTurnoverConfig` to their `*Options` equivalents. Update imports and type annotations.
- Make option structs `#[non_exhaustive]` with public editable fields. Replace getters with field access, and construct options with `Default::default()` or `new(required_input)` followed by field assignments instead of positional constructors and `with_*` setters. `IoUringSqPollOptions::new(idle_millis)` remains available.

### New features

- Add optional request outcome counters and latency distributions through `RuntimeOptions::stats` and `Cache::stats_snapshot()`. L1 hits, L2 lookups, and mutations can be timed independently with full or sampled recording; engine I/O timing separates foreground reads, append writes, and reclaim reads. Collection is disabled by default.

### Improvements

- Add `RuntimeOptions::reclaim_io_timeout` to configure the background reclaim-read deadline independently of foreground I/O. The default remains five seconds.

### Bug fixes

- Make read I/O latency include buffer preparation and engine scheduling after slot reservation, so reported durations cover the full engine request.

## v0.4.0 (2026-09-10)

### Breaking changes

- Rename the public I/O configuration enum from `IoEngine` to `IoEngineConfig`. Update imports and type annotations.
- Move error imports to `cache2::{Error, ErrorKind, ErrorOperation}` and remove the `cache2::error` module and `cache2::Result` alias. Use `Result<T, cache2::Error>` in signatures that previously used the alias.
- Replace `StaticConfig`, `RuntimeConfig`, and `CacheBuilder` with `StorageOptions`, `StorageLayout`, `RuntimeOptions`, and `CacheConfig`. Build the storage layout with `StorageOptions::build()`, combine it with runtime options using `CacheConfig::new(layout, options)`, then call `Cache::open(path, config)` or `Cache::open_with_handle(path, config, handle)`. Configuration construction replaces the standalone `validate` call.
- Replace separate read-wait setters with `ReadAdmission::Immediate` or `ReadAdmission::Wait { timeout, max_waiters }`. Waiting requires a positive timeout.
- Configuration errors now identify `ErrorOperation::BuildStorage` or `BuildConfig` instead of `ValidateConfig` or `PeakDiskBytes`; update matches on those operations. Replace fallible `StaticConfig::peak_disk_bytes()` calls with `StorageLayout::peak_disk_bytes()`.

## v0.3.0 (2026-09-04)

### Breaking changes

- Replace `IoEngine`'s `with_read_io_workers`, `with_write_io_workers`, and `with_reclaim_workers` setters with backend-specific options in `PosixIoConfig`, `IoUringConfig`, and `IoUringPoolConfig`. Configure the read, write, and reclaim pools for the selected backend.

### Improvements

- Configure queued L2 reads separately from executing reads. Within each I/O engine, queued reads receive capacity in FIFO order ahead of later immediate requests.
- Configure the experimental `io_uring` read, write, and reclaim pools independently, including ring counts, total in-flight limits, and optional SQPOLL idle time and CPU affinity.
- Add per-pool IOPOLL support through `IoUringPoolConfig::with_io_poll`. This requires direct I/O and a filesystem and block device that support polling. Cancellation remains advisory until the submitted operation completes.

### Performance improvements

- Reduce write-lock hold time by checksumming values before admission. Concurrent writers that encounter a contended append shard receive `ErrorKind::Overloaded` without waiting for the lock.
- Use spare capacity across the read I/O pool when frequently accessed keys saturate their preferred lane.
- Reduce redundant worker wakeups during write-heavy workloads and `io_uring` submissions.

### Bug fixes

- Prevent concurrent L2 reads from making cache close wait indefinitely on device I/O after shutdown has started.
- Report `ErrorKind::Overloaded` and increment overload counters when a queued read times out, instead of counting it as a busy cache miss.
- Keep `io_uring` I/O and completions progressing during sustained request submissions and cancellations.
- Make `drain` return an error when a concurrent close has already stopped an append worker, instead of waiting indefinitely for that worker.
- Include per-ring `io_uring` queues, mappings, and request tracking in managed-memory requirements, so configuration budgets account for the selected ring topology.

## v0.2.3 (2026-09-03)

### Improvements

- Call `Cache::close_fast` and `Cache::close_warm` through shared `&self` or `Arc<Cache>` handles without `Arc::try_unwrap`. Starting close rejects new operations through all retained handles; warm close waits for accepted persistent writes before publishing recovery state.

## v0.2.2 (2026-09-01)

### Performance improvements

- Distribute hot-record preservation across append shards during L2 reclamation, reducing contention on a single shard.
- Prioritize freeing L2 capacity over preserving hot records when no free regions remain. A saturated soak benchmark accepted 20.2% more writes with approximately unchanged hit rate and no runtime errors.

## v0.2.1 (2026-08-30)

### Improvements

- Support L2 indexes above the previous 536,870,912-slot limit when their storage layout is representable and fits the managed-memory budget.
- Account for the memory used to validate recovered index pages in managed-memory requirements.

## v0.2.0 (2026-08-29)

### Breaking changes

- Fallible cache operations now return `cache2::Result<T>` with a structured `cache2::Error` instead of `std::io::Error`. Use `kind()` and `operation()` for application policy. Converting back to `io::Error` preserves the original I/O error; use `into_io_error_with_context()` when the conversion must retain C²'s classification and operation.
- Classify request-path saturation as `ErrorKind::Overloaded` and exclusive cache-file contention during `open` as `ErrorKind::Busy`. Handle these cases separately from device I/O failures.
- Mark `CacheTier` as `#[non_exhaustive]`. Add a wildcard arm to downstream matches.

### Performance improvements

- Reduce L1 lookup and promotion overhead under contention, and avoid scanning unused directory slots during CLOCK eviction.
- Reduce L1 metadata memory: the 4 TiB L2, 10 GiB L1, 64-shard reference configuration uses 130 MiB instead of 184 MiB with CLOCK, and 240 MiB instead of 338 MiB with S3-FIFO.

## v0.1.2 (2026-08-29)

### Improvements

- Replace the BSL-1.0-licensed `xxhash-rust` dependency with the MIT-licensed `twox-hash` implementation while preserving seeded XXH3-64 key hashes.

## v0.1.1 (2026-08-29)

### Improvements

- Allow warm recovery after changing the append-shard count. The cache reuses recovered regions for the new configuration when capacity permits, otherwise it starts cold with an empty cache.
- Add recovery logs that identify the index backing, mapping size, validation mode, and reasons for a cold start or miss-only state.

### Performance improvements

- Reduce CRC32C checksum overhead.

### Bug fixes

- Start cold with an empty cache instead of failing `open` when a recovered index cannot be privately memory-mapped.

## v0.1.0 (2026-08-29)

- Initial release of the bounded RAM and NVMe hybrid cache.
