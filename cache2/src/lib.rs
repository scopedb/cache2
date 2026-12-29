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

//! A bounded RAM and SSD cache for large file chunks.
//!
//! C² (`cache2`) keeps frequently reused values in memory (L1) and batches writes
//! to a file-backed cache (L2). Cache-owned memory, queues, and I/O concurrency
//! have explicit bounds. Use it as disposable acceleration in front of an
//! authoritative data source: entries may be evicted, reads may miss under
//! pressure, and a validated hit may still be stale.
//!
//! # Getting started
//!
//! Add the cache and a Tokio runtime to your application:
//!
//! ```toml
//! [dependencies]
//! cache2 = "0.8"
//! tokio = { version = "1", features = ["macros", "rt-multi-thread", "time"] }
//! ```
//!
//! This example allows 1 GiB for all cache files and 128 MiB of managed memory.
//! The planner chooses the Region size, index capacity, and index partitions
//! automatically. The parent directory must exist, and the filesystem must
//! support physical file preallocation.
//!
//! Run this example in a dedicated directory. In addition to `cache.data`,
//! reserve `cache.data.state`, `cache.data.image`, and `cache.data.image.next`
//! for the cache.
//!
//! ```no_run
//! use cache2::Cache;
//! use cache2::CacheConfig;
//! use cache2::Error;
//! use cache2::SizingOptions;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Error> {
//!     let sizing = SizingOptions::new(1 << 30, 128 << 20);
//!     let config = CacheConfig::plan(sizing)?;
//!     let cache = Cache::open("cache.data", config).await?;
//!
//!     let key = b"chunk:42:v3";
//!     let hit = match cache.get(key).await {
//!         Ok(value) => value,
//!         Err(error) if error.is_retryable() => None,
//!         Err(error) => return Err(error),
//!     };
//!
//!     let bytes = match hit.as_deref() {
//!         Some(bytes) => bytes,
//!         None => {
//!             // Fetch this version from the authoritative source.
//!             let bytes = b"source bytes";
//!             // A rejected fill need not delay use of the source bytes.
//!             if let Err(error) = cache.put(key, bytes) {
//!                 if !error.is_retryable() {
//!                     return Err(error);
//!                 }
//!             }
//!             bytes
//!         }
//!     };
//!     println!("chunk length = {}", bytes.len());
//!
//!     cache.close_warm().await
//! }
//! ```
//!
//! [`Cache::open`] uses the current Tokio runtime, which must have time enabled
//! and outlive the cache. Use [`Cache::open_with_handle`] to select another
//! runtime. Share an open cache through [`std::sync::Arc`].
//!
//! # Integrating with the data path
//!
//! Keys and values are bytes. Keys may be at most 4 KiB, and each encoded
//! key/value record must fit in one Region.
//!
//! | Task                | API and behavior                                                  |
//! | ------------------- | ----------------------------------------------------------------- |
//! | Look up a value     | [`Cache::get`] returns a hit, a miss, or an error.                |
//! | Fill the cache      | [`Cache::put`] requests an L2 write and best-effort L1 admission. |
//! | Fill L2 only        | [`Cache::put_l2`] skips L1 admission on write.                    |
//! | Remove a value      | [`Cache::delete`] requests best-effort removal from both tiers.   |
//! | Finish pending work | [`Cache::drain`] waits for previously accepted mutations.         |
//!
//! A successful mutation means the cache accepted the request for background
//! processing. Lookups do not wait for pending mutations. Even after
//! [`Cache::drain`], a lookup can miss or return an older value. Use versioned
//! keys when freshness matters.
//!
//! A [`CacheTier::L2`] hit can come from a buffered write without disk I/O,
//! even with L1 disabled. Promotion to L1 does not change the reported tier.
//!
//! A miss and [`ErrorKind::Overloaded`] are expected outcomes of bounded
//! resources. Use [`Error::is_retryable`] to decide whether to try again
//! within the original request deadline.
//! [`ReadAdmission::Immediate`] turns read-engine or buffer pressure into a
//! miss. [`ReadAdmission::Wait`] can return explicit overload. The planner
//! can select either mode. Check `cache.config().runtime().read_admission`.
//! See [`Error`] for the classification table, handling policy, and diagnostic
//! fields.
//!
//! For a costly source, [`RuntimeOptions::high_hit_rate`] enables
//! [`CachePolicy::HighHitRate`] and a short wait for read capacity. A
//! rejected candidate from a recycled Region can get one more read without
//! queueing. Handle overload and measure source traffic and end-to-end latency.
//!
//! # Sizing and configuration
//!
//! [`SizingOptions`] and [`CacheConfig::plan`] provide a pure deterministic
//! sizing entry point from explicit disk and managed-memory budgets without
//! probing host hardware. A new cache uses the computed layout. On a clean
//! restart, [`Cache::open`] keeps the saved layout and adjusts runtime
//! resources to the new budgets. If the layout cannot fit, open returns
//! [`ErrorKind::InvalidInput`] and leaves the clean image available for retry.
//! Use [`Cache::config`] to inspect the effective configuration.
//! For mixed sizes, [`SizingOptions::avg_value_bytes`] guides index density
//! and [`SizingOptions::max_value_bytes`] reserves room for occasional large
//! values without imposing a write limit.
//! Use [`SizingOptions::stats`] to budget counters and latency histograms
//! while keeping automatic layout reuse.
//!
//! For manual control, [`StorageOptions`] selects
//! persistent capacity, Region size, and index size, and its
//! [`build`](StorageOptions::build) method produces a [`StorageLayout`].
//! [`RuntimeOptions`] selects L1 capacity and eviction, I/O concurrency, read
//! admission, statistics, and background recovery policy. Start with `new` or
//! `Default` and assign fields; option structs are non-exhaustive.
//!
//! [`CacheConfig::new`] checks the complete combination without opening files
//! or requiring Tokio. Inspect [`StorageLayout::peak_disk_bytes`] and
//! [`CacheConfig::minimum_memory_bytes`] before opening. The minimum memory is
//! a floor. Leave headroom for concurrent reads, writes, and retained values.
//! The managed-memory limit does not cover total process RSS or the kernel
//! page cache. Each open acquires its own files and resources, even when using
//! a cloned configuration.
//!
//! # Shutdown and restart
//!
//! Cache mutations do not provide crash durability. [`Cache::close_warm`]
//! publishes a clean recovery image; [`Cache::close_fast`], dropping the cache,
//! or an unclean exit makes the next open start empty. Warm recovery can also
//! fall back to a cold start if the image is rejected or [`CacheConfig::new`]
//! specifies a different layout. Inspect [`Cache::startup_mode`] after opening.
//!
//! Prefer explicit async close: dropping an open cache can block the dropping
//! thread. Both close methods work through shared handles. The first close
//! call immediately stops admission through every handle, and awaiting it
//! waits for shutdown to finish. Retained handles and [`Value`] objects can
//! keep memory allocated until they are dropped. Close releases the index
//! backing even when those handles survive.
//!
//! # Monitoring
//!
//! - [`Cache::io_pressure`] reports execution slots and waiting reads without enabling statistics.
//! - [`Cache::snapshot`] provides health and resource gauges; enable
//!   [`StatsOptions::activity_counters`] for cumulative activity and I/O counts.
//! - [`Cache::stats_snapshot`] adds request outcomes and latency histograms enabled through
//!   [`StatsOptions`], without scanning cache metadata.
//! - [`Cache::detailed_snapshot`] scans metadata for periodic diagnostics. Keep it off the request
//!   path.
//!
//! Applications own metric export and the global `log` logger. Use
//! [`CacheHealth::is_terminal`] on the snapshot to identify instances that
//! require replacement, even when reads return ordinary misses.
//!
//! # Platforms and optional features
//!
//! C² supports 64-bit Linux, macOS, and Windows. [`SizingOptions::new`] selects
//! [`IoMode::Direct`] on Linux and [`IoMode::Buffered`] elsewhere.
//! [`RuntimeOptions::default`] selects buffered I/O on all platforms.
//! Direct I/O requires Linux and filesystem support. The `io-uring` feature enables
//! the experimental [`IoEngineOptions::IoUring`] backend on supported Linux
//! architectures; enabling the feature alone does not select that backend.
//! Configure it through [`IoUringOptions`]. On Windows, cold and warm index
//! storage are heap-backed.

#[macro_use]
mod macros;

cfg_unsupported_os! {
    compile_error!("cache2 supports Unix and Windows targets");
}

#[cfg(feature = "benchmarking")]
#[doc(hidden)]
pub mod benchmarking;

mod cache;
pub use self::cache::Cache;
pub use self::cache::CacheTier;
pub use self::cache::Value;

mod config;
pub use self::config::CacheConfig;
pub use self::config::StorageLayout;
pub use self::config::runtime::CachePolicy;
pub use self::config::runtime::FillControlOptions;
pub use self::config::runtime::FillLimits;
pub use self::config::runtime::IoEngineOptions;
pub use self::config::runtime::IoMode;
pub use self::config::runtime::IoUringOptions;
pub use self::config::runtime::IoUringPoolOptions;
pub use self::config::runtime::IoUringSqPollOptions;
pub use self::config::runtime::L1EvictionPolicy;
pub use self::config::runtime::PosixIoOptions;
pub use self::config::runtime::ReadAdmission;
pub use self::config::runtime::RuntimeOptions;
pub use self::config::sizing::SizingOptions;
pub use self::config::storage::StorageOptions;

mod error;
pub use self::error::Error;
pub use self::error::ErrorKind;
pub use self::error::ErrorOperation;

mod snapshot;
pub use self::snapshot::CacheHealth;
pub use self::snapshot::CacheIndexSnapshot;
pub use self::snapshot::CacheIoDirectionSnapshot;
pub use self::snapshot::CacheIoPathSnapshot;
pub use self::snapshot::CacheIoSnapshot;
pub use self::snapshot::CacheL1Snapshot;
pub use self::snapshot::CacheReclaimSnapshot;
pub use self::snapshot::CacheSnapshot;
pub use self::snapshot::DetailedCacheSnapshot;
pub use self::snapshot::FillControlSnapshot;
pub use self::snapshot::FillPressure;
pub use self::snapshot::IoPoolPressure;
pub use self::snapshot::IoPressureSnapshot;
pub use self::snapshot::RegionSnapshot;
pub use self::snapshot::StartupMode;

mod stats;
pub use self::stats::CacheStatsSnapshot;
pub use self::stats::IoLatencySnapshot;
pub use self::stats::IoOutcome;
pub use self::stats::IoRole;
pub use self::stats::LATENCY_BUCKET_UPPER_BOUNDS_NS;
pub use self::stats::LatencyMode;
pub use self::stats::LatencySnapshot;
pub use self::stats::RequestLatencyScope;
pub use self::stats::RequestOperation;
pub use self::stats::RequestOutcome;
pub use self::stats::RequestStatsSnapshot;
pub use self::stats::StatsOptions;

mod checksum;
mod codec;
mod hashing;
mod io;
mod managed_memory;
mod memory;
mod region;

#[cfg(test)]
mod fixtures;
#[cfg(test)]
mod property_tests;
#[cfg(test)]
mod simulation;
