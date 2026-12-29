# Operating a cache

This guide covers deployment, shutdown, recovery, and monitoring after the [first integration](README.md). Use [Configuration](CONFIGURATION.md) to choose budgets and [Error handling](ERRORS.md) for caller-side failure policies.

## Deployment budgets

Give each cache a dedicated directory. A data path of `a` reserves `a.state`, `a.image`, and `a.image.next` in the same directory. Keep all four paths separate from other caches and application files, including hard links. Do not edit, move, or delete any of them while the cache is open. Empty files and all-zero preallocations can be reused by the cache.

C² accepts one data-file path and creates associated state and recovery files. Reserve space using `StorageLayout::peak_disk_bytes()`, which includes more than the requested Region capacity. One open instance exclusively owns those files. For multiple homogeneous SSDs, expose RAID0 or an equivalent striped block device below the filesystem; losing any member discards the complete cache.

The managed-memory limit covers cache-managed allocations, including the index, L1, append and reclaim buffers, metadata, cache-owned threads, recovery scratch, and transient reads. It is not an RSS limit: allocator metadata, Tokio, application overhead, mapped-file residency, and the kernel page cache are outside it. Leave headroom above `CacheConfig::minimum_memory_bytes()` for pending writes, concurrent reads and values retained by callers. See the [resource model](CONFIGURATION.md#resource-model) for sizing interactions.

## Shutdown and restart

Use `drain()` to finish a batch while keeping the cache open. It can temporarily reject new mutations with `Overloaded`. Reads can still miss or return an older value after a successful drain. Both close methods wait for accepted mutations, so a separate drain before closing is unnecessary.

| Operation    | Completion and restart behavior                                                                                                   |
| ------------ | --------------------------------------------------------------------------------------------------------------------------------- |
| `drain`      | Finishes previously accepted mutations and writes. Keeps the cache open without publishing a recovery image.                      |
| `close_warm` | Finishes accepted work and publishes a recovery image for the next open.                                                          |
| `close_fast` | Finishes accepted work and makes the next open start empty.                                                                       |
| Drop         | Performs a synchronous fast close and can block the dropping thread.                                                              |
| Unclean exit | The next open starts empty. Mutations do not provide crash durability.                                                            |

Prefer explicit async close and await its result before shutting down the Tokio runtime. Both close methods work through `Arc<Cache>` without `Arc::try_unwrap`. The first close call immediately makes every shared handle inert. Gets miss, and mutations and snapshots return unavailable. Shutdown continues even if its returned future is dropped. Retained handles and returned values may keep bounded in-memory resources allocated until they are dropped. Both close methods release the index backing so old handles no longer keep replaced recovery images on disk.

After `close_warm`, reopen with `CacheConfig::plan` to keep the saved layout while changing memory or concurrency. Check `Cache::config()` for the effective settings and `Cache::startup_mode()` for the recovery result. If the saved layout exceeds the new budgets, open returns `InvalidInput` and preserves the image for retry. A rejected image can still lead to an empty cache.

With `CacheConfig::new`, an incompatible layout or an explicit request for more append shards than the recovered Active and Free Regions can support causes a cold start.

If the final CLEAN write or sync fails, the cache attempts to remove the new image before releasing its file locks and reports the original error. Failed cleanup or an unlock error after successful publication can still leave a usable image. Check `startup_mode()` even after a close error.

The on-disk format is versioned. During 0.x, deployments should expect cold starts across releases. Keep the authoritative data path ready to absorb a cold cache.

## Health and background pressure

Check `cache.snapshot()?.health.is_terminal()` during routine monitoring. Replace instances in `MissOnly` or `Failed`, even if lookups still return ordinary misses. `Running`, `Recovering`, and `Draining` are nonterminal. Use `Error::is_retryable()` separately for individual operations. A healthy cache can reject a request under pressure.

A timed-out background write or reclaim enters `CacheHealth::Recovering`: new fills return overload while reads and deletes continue. Fills resume when the original operations finish. `RuntimeOptions::io_recovery_timeout` defaults to `None`, waiting for completion or close; a finite recovery budget can terminate the instance. See [background I/O recovery](CONFIGURATION.md#background-io-recovery) and [Error handling](ERRORS.md#transient-background-timeouts) for the boundaries.

Optional `FillControlOptions::Observe` reports pre-timeout fill pressure without rejecting fills. `Adaptive` also pauses new fills and paces non-essential flushes. These pauses do not change `CacheHealth::Running`. Inspect `CacheSnapshot::fill_control` to distinguish a controller pause from mutation queue pressure. See [adaptive fill admission](CONFIGURATION.md#adaptive-fill-admission) for tuning.

## Metrics

Choose the snapshot API according to the information and collection cost:

| API                        | Information                                                                                                      | Collection policy                                                                                  |
| -------------------------- | ---------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| `Cache::io_pressure`       | Read, background write and reclaim I/O occupancy, queued reads and background deferral counts.                   | Always available while open. Cost scales with the number of I/O lanes.                             |
| `Cache::snapshot`          | Health and resource gauges; cumulative activity and I/O counters when enabled.                                   | Gauges are always available; enable `RuntimeOptions::stats.activity_counters` for activity series. |
| `Cache::stats_snapshot`    | The summary plus optional public request outcomes and request/I/O latency histograms, without scanning metadata. | Configure `StatsOptions` before opening; repeated readers do not reset counters.                   |
| `Cache::detailed_snapshot` | L1, index, write-buffer pressure, I/O, and Region metadata in addition to the summary.                           | Use for periodic diagnostics; it scans metadata and should stay off the request path.              |

For read batch admission, sample `Cache::io_pressure()` once per scheduling decision. `read.capacity - read.in_flight` estimates unused execution slots. Check `read_waiters` for queued demand. The sample reserves no capacity. Write occupancy describes background I/O. It cannot predict whether the next mutation will succeed. Use changes in `flush_deferrals` and `reclaim_deferrals` to count scheduling decisions since the previous sample, even if another wake shortened a wait.

`StatsOptions` independently enables request outcomes, L1-hit, L2-lookup and mutation latency (`Off`, `Full`, or `Sampled`), and full I/O latency by read/write/reclaim role. Structured request rows include their timing scope and collection mode. Full timing avoids sampling work; sampled histograms retain actual sample counts and cannot guarantee observation of rare tail events. Recorder storage is preallocated, bounded, and charged to managed memory.

Applications own metric conversion, timestamps, scheduling, and transport. From a repository checkout, run the integration example with:

```sh
cargo run --package examples --example stats -- <cache-data-path>
```

An OpenTelemetry or Prometheus adapter can export:

- Get outcomes from `l1_hits`, `l2_hits`, `l2_misses`, and `l2_read_overloads`.
- Mutation acceptance from `puts`, `deletes` and `written_bytes`. These include pending work. Mutation latency covers calls through acceptance or rejection. Include `drain()` when measuring completed batches.
- Mutation overloads from `write_rejections`. The subset `write_buffer_rejections` in the detailed snapshot counts write capacity and managed-memory pressure. Check for a concurrent drain, recovery, or fill control pause when these counts diverge.
- I/O requests, operations, bytes, request time, and slot-wait time.
- Reclaim progress, managed memory, and cache health.

Export counters cumulatively and derive rates in the backend. Use fixed labels such as direction, path, and outcome. Treat `metrics_epoch` as a reset marker. Report `l1_misses` separately because it overlaps L2 outcomes. Convert nanoseconds to seconds before export.

Runtime file-operation counters describe application-level operations; system telemetry supplies physical device IOPS. Use the [diagnostic map](CONFIGURATION.md#diagnostic-map) to connect observed pressure to configuration changes.

## Logs

Lifecycle, recovery, reclaim, and terminal failure events use the `log` facade under `cache2::*`. Applications own the global logger. From a repository checkout, run the logforth integration example with:

```sh
RUST_LOG=cache2=info cargo run --package examples --example logforth -- /tmp/cache2.data
```

`cache_opened` reports the index backing, mapping extent, validation mode, and whether warm mutations use copy-on-write. `cache_recovery_cold` records why a clean image was rejected or why warm index recovery fell back to a cold start. `cache_miss_only` records the first terminal index-validation or I/O failure. Log messages are diagnostic text; use structured error classifications and snapshots for application policy and metric labels.
