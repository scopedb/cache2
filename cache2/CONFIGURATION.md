# C² configuration guide

C² keeps cache-owned memory, queues, probes, and request-path work bounded. Configuration therefore decides not only throughput, but also how saturation appears to the caller: an L1 bypass, cache miss, explicit overload, or bounded eviction. There is no configuration that maximizes hit rate, minimizes tail latency, absorbs every write burst, and uses the least memory at the same time.

This guide explains the interactions between `StorageLayout` and `RuntimeOptions`, then gives tuning directions for common operating goals. The profiles are starting points. Validate them with the production key count, value-size distribution, concurrency, device, and hit-cost model.

For a first integration, start with [Getting started](README.md). For shutdown, recovery, and metric export, see [Operating a cache](OPERATIONS.md).

- [Construct a configuration](#configuration-lifecycle) and [measure the workload](#measure-the-workload-envelope-first).
- Size [memory](#resource-model), [persistent storage](#persistent-layout), and [runtime concurrency](#runtime-topology).
- Choose a [starting profile](#goal-oriented-profiles), interpret [diagnostics](#diagnostic-map), and follow the [tuning sequence](#tuning-sequence).
- Check [hard bounds](#hard-configuration-bounds), [background recovery](#background-io-recovery), and [adaptive fill admission](#adaptive-fill-admission).

## Configuration lifecycle

For most deployments, start with `CacheConfig::plan(SizingOptions)` using explicit disk and managed-memory budgets. It computes a validated `CacheConfig` purely from the supplied inputs without probing host hardware, `/proc`, cgroups, or the filesystem, and guarantees both `config.storage().peak_disk_bytes() <= disk_budget_bytes` and `config.minimum_memory_bytes() <= config.runtime().managed_memory_limit_bytes <= memory_budget_bytes`.

```rust
use cache2::{Cache, CacheConfig, SizingOptions};

let sizing = SizingOptions::new(500 * 1024 * 1024 * 1024, 1024 * 1024 * 1024);
let config = CacheConfig::plan(sizing)?;
let cache = Cache::open("cache.data", config).await?;
```

`SizingOptions::new(disk_budget_bytes, memory_budget_bytes)` defaults to 32-byte keys, 16 KiB values, concurrency 16, and `IoMode::Direct` on Linux (`IoMode::Buffered` on macOS and Windows). Use `.without_l1()` for a pure L2 cache or `.l1_memory_percent(p)` (`0..=80`) to set a target L1 share.

The plan describes a new cache. On a clean restart, `Cache::open` reuses the saved Region size, Region count, and index slots. Changing the memory budget, concurrency, or average sizes adjusts runtime settings. Increasing the disk budget leaves the existing layout in place. Use `cache.config()` to inspect the effective layout, memory floor, and worker counts.

If resources are tight, open can reduce L1, use fewer append shards, or switch to smaller I/O pools. Automatic shard growth preserves space for rotation and avoids triggering reclaim of sealed data at startup. If the saved layout still exceeds either budget or cannot hold the requested record sizes, open returns `ErrorKind::InvalidInput` before publishing `RUNNING`. Retry with suitable inputs to recover the same clean image.

To deliberately replace a layout, pass `CacheConfig::new(config.storage().clone(), config.runtime().clone())?` with the desired configuration. An incompatible layout starts empty and discards the old contents. Use a separate path to keep both caches.

### Sizing a new cache

If you know the average bytes per cached value, set `avg_value_bytes`. Using the largest value as the average can leave too few index slots for small values. The planner estimates the number of records per Region and reserves two index slots per estimated record. Partition count follows automatically from the number of full index pages. It is independent of the append shard count.

For mixed sizes, use `.avg_value_bytes(4096).max_value_bytes(8 << 20)` when values average 4 KiB and can reach 8 MiB. The planner sizes the index from the average and leaves room in a Region for the largest value, a 4 KiB key, and record overhead. The maximum caps the average estimate when it is smaller than the supplied or default average. It applies only during sizing. Writes can still store larger values if the encoded record fits in a Region.

The planner compares Region sizes from 32 MiB down to 2 MiB. For each size it finds the largest L2 layout that fits the disk budget, the full index, and the required read buffers. Disk capacity is allocated in whole Regions, so changing the Region size can change the unused space at the end of the disk budget.

For a new or recovered layout, the planner estimates how many average-sized L2 reads fit with one append shard and one reclaim worker. It accounts for the indexed size class and I/O alignment, up to the requested concurrency and the selected read pool's capacity. Extra append shards, reclaim workers, and L1 must leave room for that batch. At 3 TiB and above the planner tries to fit two reclaim workers. A memory-limited cache may have one append shard even with many read workers. Larger records, retained values, and concurrent reclaim can still exhaust read memory.

At or below 128 MiB the planner uses a smaller POSIX pool, `ReadAdmission::Immediate`, and no automatic L1. Above 128 MiB it normally selects `ReadAdmission::Wait` with a 2 ms timeout and up to 16 waiters. It can keep the smaller pool and immediate admission when moving to the larger pool would reduce the working set supported at the low-memory transition. Check `config.runtime()` for the resolved concurrency and admission mode. Budgets below the physical floor (about 12–13 MiB for small records) return `ErrorKind::InvalidInput`.

For `avg_value_bytes >= 256 KiB` with nonzero L1, `CacheConfig::plan` selects `CachePolicy::HighHitRate` and sizes L1 shards so target chunks are not bypassed. It falls back to `l1_capacity_bytes = 0` (even for an explicit `l1_memory_percent`) when entries exceed the 1 MiB L1 cap or remaining L1 capacity is below 16 average entries.

### Manual control

Use `StorageOptions` and `RuntimeOptions` when a deployment requires an exact layout or runtime settings. These structs are `#[non_exhaustive]`: start with `new(required_input)`, `with_entry_size(...)`, or `Default`, then assign the fields to customize. This allows new optional fields without breaking callers; struct literals, including `..Default::default()`, cannot be used outside the crate. `StorageOptions::build()` returns an immutable `StorageLayout` with checked geometry and disk accounting. `CacheConfig::new(storage, runtime)` checks the complete combination and retains the resolved runtime choices and memory requirements. Neither step opens files, starts workers, or needs Tokio.

```rust
use cache2::{Cache, CacheConfig, L1EvictionPolicy, RuntimeOptions, StorageOptions};

let mut storage = StorageOptions::new(8 * 1024 * 1024 * 1024);
storage.expected_entries = Some(1_000_000);
let storage = storage.build()?;
let mut runtime = RuntimeOptions::default();
runtime.l1_eviction_policy = L1EvictionPolicy::S3Fifo;
runtime.stats.activity_counters = true;
let config = CacheConfig::new(storage, runtime)?;
let disk_peak = config.storage().peak_disk_bytes();
let memory_floor = config.minimum_memory_bytes();
let cache = Cache::open("cache.data", config.clone()).await?;
```

The two resource queries cannot fail or repeat configuration checks. When choosing capacity to fit a disk budget, build and compare candidate `StorageLayout` values first. Keep the selected layout and pass it directly to `CacheConfig::new` after choosing runtime parameters. Storage sizing does not depend on a file path, I/O worker count, or managed-memory limit.

`CacheConfig::runtime()` reports the selected options with dependent defaults resolved. Both result types have private fields and can be cloned. Changing options constructs a new result; there is no validation flag to invalidate. Cloning `config.runtime()` preserves the resolved waiter bound. Set `max_waiters` back to `None` if it should follow a newly selected I/O pool. For example, reuse the same layout when changing L1:

```rust
let mut runtime = config.runtime().clone();
runtime.l1_capacity_bytes = 128 * 1024 * 1024;
let adjusted = CacheConfig::new(config.storage().clone(), runtime)?;
```

`Cache::open` consumes one configuration and uses the current Tokio runtime when first polled. Use `Cache::open_with_handle(path, config, handle)` for an explicit runtime, which must have time enabled and outlive the cache. Clone the configuration before opening when it will be reused. Each open locks files and acquires its own resources; constructing a configuration reserves none of them.

| Stage                        | Error operation | What can fail                                                                                            |
| ---------------------------- | --------------- | -------------------------------------------------------------------------------------------------------- |
| Build storage                | `BuildStorage`  | Invalid or unrepresentable geometry/index, disk-accounting overflow, bounded layout allocation           |
| Build complete configuration | `BuildConfig`   | Runtime limits, Region/shard compatibility, build/platform support, insufficient managed memory          |
| Open cache                   | `Open`          | File locks, filesystem/device capabilities, recovery, actual allocation, runtime binding, worker startup |

## Measure the workload envelope first

Collect these quantities before choosing values:

| Quantity                                                      | Use                                                                                   |
| ------------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| Maximum simultaneously live distinct keys                     | Sizes the fixed L2 index. Count current mappings, not lifetime writes.                |
| Value-size distribution, including the maximum encoded record | Selects Region size, estimates live-key density, and determines read-buffer pressure. |
| Peak concurrent L2 reads after L1                             | Sizes read admission. Total request concurrency is usually an overestimate.           |
| Concurrent foreground writers and hash skew                   | Sizes append shards and write execution.                                              |
| Write burst bytes and acceptable retry policy                 | Sizes write headroom and the amount of pressure callers must handle.                  |
| Logical cache turns per unit time                             | Indicates reclaim pressure and whether capacity is large enough.                      |
| Reuse distribution                                            | Guides L1 sizing and the choice of CLOCK, S3-FIFO, or SIEVE.                          |
| Cost of a cache miss versus overload                          | Chooses immediate read admission or bounded waiting.                                  |

For manual configurations, tune persistent geometry before runtime topology. Region size and index size are part of the on-disk identity. Changing either makes existing cache contents ineligible for warm recovery. Most `RuntimeOptions` values may be changed at each open, although append-shard growth can also cause a cold start when the recovered topology has too few Free Regions.

## Resource model

The managed-memory floor is approximately:

```text
fixed index and heat metadata
+ L1 retained-byte capacity and fixed L1 metadata
+ runtime controls, queues, and 512 KiB cache-thread stacks
+ (2 * (Region size + lookup buckets) + 4 KiB tail buffer) * append shards
+ min(Region size, 1 MiB) * reclaim concurrency
+ one Region-sized foreground-read allowance
```

Leave headroom above the floor for pending writes, concurrent reads and returned values held by callers. L2 reads allocate alignment-rounded buffers. An unpromoted L2 value can retain its buffer until the caller drops it. Evicted L1 values can also remain charged while callers own them.

`CacheConfig::new` rejects a combination whose fixed footprint cannot fit the managed-memory limit. A configuration that barely meets `minimum_memory_bytes()` can still produce read-memory misses or overload once concurrent transient buffers consume the remaining budget.

The managed-memory limit is not an RSS limit. Allocator metadata, Tokio, the application, mapped-file residency, and the kernel page cache are outside it. Buffered I/O can therefore use substantial kernel memory even when the C² managed-memory gauges remain below their limit.

### High-impact interaction map

| Change                            | Direct effect                                        | Important coupled effects                                                                                                                              |
| --------------------------------- | ---------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Increase `expected_entries`       | Lowers fixed-index load                              | Grows index mapping, heat bits, recovery images, and potentially L1 slot metadata; leaves less managed memory for L1 and reads                         |
| Increase Region size              | Holds larger records and more staged bytes per shard | Multiplies append/reclaim/read allowances, reduces Region count and rotation frequency, and makes reclaim coarser                                      |
| Increase append shards            | Adds independent queues and writers                  | Adds two Region buffers, one Active Region, a queue, a writer and a flush worker per shard, and raises the reclaim-worker ceiling                      |
| Increase read execution capacity  | Admits more L2 reads                                 | Adds queues and possible transient-buffer demand; POSIX also adds worker stacks, while io_uring ring count is independent                              |
| Enable or lengthen read waiting   | Trades immediate misses for bounded wait             | Adds the configured wait capacity, can raise p99, and returns overload when queue, memory, or deadline is exhausted                                    |
| Increase write execution capacity | Adds write I/O concurrency                           | Adds device contention and POSIX worker stacks. The mutation queue capacity stays the same.                                                            |
| Increase reclaim concurrency      | Recycles more Regions concurrently                   | Adds one bounded reclaim buffer (`min(Region size, 1 MiB)`) and logical worker per request slot and can compete for device and append-staging capacity |
| Enable Adaptive fill control      | Pauses new fills; paces flush                        | Ceilings are instance-wide; they do not change reads, deletes, or `CacheHealth` on pre-timeout pause                                                   |
| Increase L1 capacity              | Retains more reusable values                         | Reduces L2 demand but consumes retained bytes and fixed metadata from the same managed-memory limit                                                    |
| Increase L1 shards                | Reduces shard-local contention                       | Adds fixed metadata and controls; too many small shards reduce useful capacity efficiency                                                              |
| Lower write flush threshold       | Requests earlier partial publication                 | Increases write operation count and reduces batching without increasing staging capacity                                                               |

## Persistent layout

### Capacity and Region size

`StorageOptions::new(capacity_bytes)` defaults to 32 MiB Regions. Capacity must be an exact multiple of the Region size. The geometry needs one Active Region per append shard and at least one additional Region, so runtime topology can make an otherwise valid storage layout fail at `CacheConfig::new`.

Every encoded key/value record must fit in one Region. Region size also scales several resources and policies at once:

| Smaller Regions                                             | Larger Regions                                                                     |
| ----------------------------------------------------------- | ---------------------------------------------------------------------------------- |
| Lower append and reclaim buffer memory                      | More bytes available in the two buffers owned by each append shard                 |
| Finer-grained FIFO eviction and reclaim                     | Larger write batches and fewer rotations                                           |
| More rotations and Region metadata activity                 | Supports larger individual records                                                 |
| More opportunities to separate hot and cold records         | Coarser reclaim units and more hot/cold mixing                                     |
| Smaller absolute reinsertion allowance per reclaimed Region | Larger absolute reinsertion allowance within the selected reclaim budget           |

For `A` append shards and `R`-byte Regions, append staging uses `(2 * (R + B(R)) + 4 KiB) * A`, where `B(R) = clamp(next_power_of_two(R / 4 KiB), 256, 65_536) * 4 B` (`1 KiB..=256 KiB`, and `32 KiB` at `R = 32 MiB`). Changing from 24 MiB to 32 MiB with four append shards, for example, adds 64 MiB of fixed staging. Each reclaim worker adds one bounded `min(R, 1 MiB)` footer/hot-span buffer, and the memory budget keeps one additional `R`-byte read allowance.

Choose the smallest Region that safely holds the largest cacheable record, then increase it only when fewer rotations or more burst absorption justifies the memory and reclaim granularity. The valid range is 4 KiB-aligned through 32 MiB.

### Expected entries and index load

`expected_entries: Some(E)` creates approximately `2 * E` physical index slots. The input is the expected simultaneously live key count, not a byte capacity and not the number of mutations between restarts.

If `N` is the measured maximum live-key count, deliberately passing a multiple of `N` supplies placement headroom:

| Configured `E` | Slots per live key | Nominal offered load | Approximate index plus heat bytes per live key | Bias                         |
| -------------: | -----------------: | -------------------: | ---------------------------------------------: | ---------------------------- |
| `N`            | 2                  | 50%                  | 17 B                                           | Minimum fixed memory         |
| `2N`           | 4                  | 25%                  | 34 B                                           | Balanced                     |
| `4N`           | 8                  | 12.5%                | 67 B                                           | Hit-rate oriented            |
| `8N`           | 16                 | 6.25%                | 134 B                                          | Aggressive hit-rate headroom |

The byte estimates use about 8.13 bytes per persisted slot plus two volatile heat bits. Lower load reduces bounded-placement overflow and compact-identity aliases, but it cannot mathematically guarantee that a cache lookup never misses. C² validates the complete key after I/O, so an index collision becomes a safe miss rather than a wrong-key hit.

When `expected_entries` is `None`, `StorageOptions::build()` estimates physical Format v2 density from `avg_key_bytes` (default 32 B) and `avg_value_bytes` (default 16 KiB), or use `StorageOptions::with_entry_size(capacity_bytes, avg_key_bytes, avg_value_bytes)` directly. Each encoded record occupies `record_bytes = align_up_32(48 + avg_key_bytes + avg_value_bytes)`, with `data_stride = align_up_4k(record_bytes)` whenever `record_bytes >= 64 KiB` (`65,536` bytes) and `data_stride = record_bytes` otherwise. Because 4 KiB alignment applies only to record starts, the final record does not pad its trailing page before the footer, so each Region holds `(region_size_bytes - 64 + (data_stride - record_bytes)) / (data_stride + 16)` entries (or `1` when a single large record fits only as a footerless Region), and the index reserves two slots per estimated entry (minimum 8). For example, 64 KiB values with 32-byte keys take a 68 KiB page-aligned data stride plus 16-byte footer entries, fitting 481 records per 32 MiB Region instead of a naive 512. When both size hints are omitted and the default record exceeds the Region size, the estimate is one entry per Region. An explicit size hint that yields an oversized encoded record returns `ErrorKind::InvalidInput`. Override `expected_entries` when key cardinality is known directly or hit rate is more valuable than fixed memory. An aggressively oversized index consumes managed memory that could otherwise hold L1 entries or transient read buffers. Very large indexes must still fit the platform's addressable page and mapping layout, the checked recovery-image layout, and the configured managed-memory requirements.

Use `StorageLayout::peak_disk_bytes()` when planning the data file, state file, and two possible clean recovery images. Larger indexes increase both the mapping extent and recovery-image space.

## Runtime topology

### L1 capacity, shards, and eviction policy

Tune L1 capacity, shard count, and eviction policy together.

| Control                    | When to use or increase                                | Cost or failure mode                                                               |
| -------------------------- | ------------------------------------------------------ | ---------------------------------------------------------------------------------- |
| `l1_capacity_bytes`        | A reusable working set can avoid expensive L2 reads    | Retained bytes and fixed entry metadata consume managed memory                     |
| `l1_shards`                | L1 try-lock contention causes bypass or promotion loss | More directory, policy, and runtime-control accounting; tiny shards waste capacity |
| `L1EvictionPolicy::Clock`  | Prefer a compact array of resident slots               | Removing a resident can change the scan order                                      |
| `L1EvictionPolicy::S3Fifo` | Reuse is skewed or scans create one-hit pollution      | More fixed policy metadata than CLOCK                                              |
| `L1EvictionPolicy::Sieve`  | One hit should earn a skip in insertion order          | Hot entries can exhaust the bounded scan and cause an L1 bypass                    |

Use a power-of-two shard count for the cheapest routing path. Do not scale shards directly from total request concurrency: first observe L1 bypasses and contention under the intended capacity. A small L1 split into thousands of shards can have more metadata and less useful capacity without reducing meaningful contention.

Increasing L1 capacity can be cheaper than increasing L2 read capacity because it reduces the peak concurrent L2 demand. It can also release transient read buffers sooner when promotion succeeds. Conversely, an oversized L1 or an oversized fixed index can leave too little managed-memory headroom for L2 reads. Index sizing also feeds the fixed L1 slot sizing: at the same L1 byte budget, a larger expected-entry count can allocate more L1 slot metadata up to the density bounds. Recheck `l1.metadata_bytes` after changing the index.

A complete entry charge includes the key, value and ownership overhead. The default limit is 256 KiB, so a 256 KiB payload alone exceeds it. With `CachePolicy::HighHitRate`, divide the average shard capacity by 16 and clamp the result to 256 KiB through 1 MiB. For example, 256 MiB across 32 shards gives a 512 KiB limit. Larger copies can hold a shard lock longer. Entries must still fit the shard.

SIEVE is the default. It preserves insertion order across evictions with the same metadata budget as CLOCK. Multiple hits before the hand reaches an entry still earn just one skip. A hit during a pass lets the hand scan one additional batch of arrivals before it returns to older entries. This helps protect frequently read keys during scans while allowing the working set to change. Try S3-FIFO when the workload has a stable reused set mixed with scans or one-hit entries. Compare hit rate and bypasses at the same L1 byte budget.

### Read execution, waiting, and memory

Each L2 attempt selects an index candidate before requesting read capacity. Three resources can reject the read independently.

1. read execution capacity;
2. the optional wait queue;
3. managed memory for the aligned read buffer.

Physical execution is backend-specific. `PosixIoOptions::read_workers` is both the number of blocking worker threads and the maximum admitted reads; every additional worker adds a 512 KiB reserved cache-thread stack. `IoUringPoolOptions` instead separates the number of rings/driver threads from the aggregate `max_in_flight` bound, which is distributed across those rings. The normal hash route stays stable; only a saturated primary lane probes one rotating alternate, so a hot route can use every ring without scanning them.

`read_admission` chooses pressure behavior independently of physical capacity:

| Setting                                        | When execution is full           | Best fit                                             |
| ---------------------------------------------- | -------------------------------- | ---------------------------------------------------- |
| `ReadAdmission::Immediate`                     | Return a cache miss immediately  | Lowest bounded tail; authoritative fallback is cheap |
| `ReadAdmission::Wait { timeout, max_waiters }` | Queue within a positive deadline | Preserve more hits within a short latency budget     |

`Wait` requires a timeout greater than zero and no longer than five seconds. `max_waiters: None` follows the aggregate read in-flight limit at configuration construction; `Some(n)` sets an independent queue bound. For example:

```rust
use std::time::Duration;
use cache2::{ReadAdmission, RuntimeOptions};

let mut runtime = RuntimeOptions::default();
runtime.read_admission = ReadAdmission::Wait {
    timeout: Duration::from_millis(2),
    max_waiters: Some(16),
};
```

With `Wait`, a full queue, an unavailable read buffer, or an expired admission deadline returns `ErrorKind::Overloaded`. Only execution slots have a wait queue. Buffer pressure can cause an immediate overload even when reading a staged value. Making the timeout longer does not enlarge the queue and cannot compensate for severely undersized execution capacity. If busy misses or queue-full overloads dominate, add execution capacity or reduce L2 demand. If memory misses dominate, adding capacity can make the problem worse; add managed headroom, reduce retained buffers, or improve L1 promotion instead.

Size POSIX workers from peak concurrent L2 reads, not total requests. For io_uring, size `max_in_flight` to that same concurrent depth and keep ring count low until driver CPU is the measured limit. For a strict-hit bias, provision close to that peak and use immediate admission or a very short wait. For a memory/thread bias, use fewer workers plus a short deadline and accept explicit overload. Validate p99 as well as hit rate.

Direct I/O expands reads to 4 KiB boundaries within the selected Region. Small or unaligned records therefore need more buffer and device bytes than their payload size suggests. Include that amplification when setting memory headroom and read concurrency.

### Optional background pacing for active reads

`RuntimeOptions::background_io_yield_at_reads` defaults to `None`. Set it to an occupied foreground slot count from one through total read capacity. For example, `Some(3)` starts pacing at three concurrent device-bound reads in a four-worker POSIX pool. Choose a threshold from observed concurrency. The read pool depth on io_uring may greatly exceed the number of active clients.

At or above the threshold, ordinary partial flushes defer once for up to one additional millisecond and ahead reclaim uses the existing 25 ms maximum pacing interval. Worker notifications can end either wait early. Urgent flushes, rotation, footerless full records, drain, close and urgent reclaim bypass this pacing. Existing fill budgets and device timeouts still apply independently. Longer staging residence can increase batch sizes and buffer pressure. Check write rejections and free Regions alongside batch completion latency.

### Append shards, write execution, and flush threshold

A mutation can succeed before the cache writes any data to storage. Independent write shards help distribute concurrent fills. Write I/O capacity controls how many background writes the cache can submit at once. Free I/O slots do not guarantee space for another mutation.

The controls operate at different stages:

| Control                       | Primary benefit                                                                    | Main cost                                                                       |
| ----------------------------- | ---------------------------------------------------------------------------------- | ------------------------------------------------------------------------------- |
| `append_shards`               | Spreads queue pressure across independent writers                                  | Higher minimum memory, more threads and one Active Region per shard             |
| Backend write pool            | Lets more completed batches reach the device concurrently                          | Device contention and additional thread stacks with POSIX                       |
| `write_flush_threshold_bytes` | Controls when a partial buffer requests publication                                | Smaller values issue more, smaller writes; larger values favor batching         |
| Region size                   | Changes per-shard burst reservoir and rotation frequency                           | Multiplies staging and reclaim memory and changes eviction granularity          |

The current implementation bounds pending work by both request count and bytes. Each shard can hold at most 4,096 mutations. Its usual byte budget is `min(Region size, 16 MiB)`. One larger record can occupy an otherwise idle shard if it fits the Region and managed-memory budget. Buffer rounding and concurrent activity can cause overload sooner. Use `CacheConfig::minimum_memory_bytes()` for the fixed cost. Leave additional space for bursts and [buffer reuse](ARCHITECTURE.md#memory).

Start with enough shards to distribute bursts and measure `write_buffer_rejections`. A skewed workload can saturate one shard while others are idle. More shards consume memory and can fragment data across partial buffers and Active Regions.

Start write execution capacity near the append-shard count. Increase it only when write I/O in-flight peaks at the configured capacity or slot-wait time grows while the device still has headroom. More execution capacity cannot fix a CPU-bound shard writer, a skewed hash distribution, or a saturated SSD.

The flush threshold is per append shard, defaults to 4 MiB, is 4 KiB-aligned, and ranges from 4 KiB through 4 MiB. Smaller thresholds start writes sooner and reduce the final batch left for `drain`; larger thresholds reduce write-request overhead but can delay publication and capacity recovery. Compare accepted puts plus `drain` as well as continuous traffic when tuning it. Pressure, the bounded flush delay, rotation, and `drain` can flush below the threshold, so it is not a visibility deadline.

`put`, `put_l2`, and `delete` return after acceptance. On `ErrorKind::Overloaded`, skip the optional mutation or back off within the caller's deadline. For batch workloads, measure acceptance and the time to finish the batch with `drain()`. New mutations can be rejected during a drain. Completion provides no freshness guarantee.

### Reclaim concurrency

Each admitted reclaim owns one bounded `min(Region size, 1 MiB)` footer and hot-span buffer and one logical worker. For POSIX, `reclaim_workers` also sets the blocking I/O worker count. For io_uring, the reclaim pool's `max_in_flight` sets logical reclaim concurrency, while `rings` independently sets driver count. Reclaim concurrency must be between one and the append-shard count.

Reclaim workers are a capacity-progress knob, not a direct hit-rate knob. Increase the count only when sealed Regions accumulate, Free Regions remain scarce, and one worker cannot recycle capacity at the write rate. More workers consume memory and device bandwidth. Hot-record reinsertion also stages through existing append shards, so aggressive reclaim can compete with foreground writes and with other reinserts.

Start with one worker. After increasing it, check all of these together:

- Free, Sealed, and Reclaiming Region counts;
- foreground write rejections;
- reclaim throughput;
- successful and skipped reinserts;
- device latency and read/write bandwidth;
- final hot-set retention across repeated fresh-cache runs.

The rewrite budget starts near one eighth of each reclaimed prefix. With `CachePolicy::HighHitRate`, it rises to one quarter when the number of Free Regions is at least `max(2, ceil(append_shards / 2))`. Reclaim skips reinsertion when the Free queue is empty. The total `reinsert_skipped` includes two separate budget counters. `reinsert_budget_filtered` counts candidates ruled out by the footer before a payload read, and `reinsert_budget_skipped` counts records rejected after validation. Compare both with SSD write volume and source reads. More rewrites can compete with foreground fills.

### Managed-memory limit

Raise `managed_memory_limit_bytes` whenever another knob adds fixed resources:

- more index slots;
- more L1 capacity or shards;
- more append shards or a larger Region;
- more POSIX workers or io_uring rings/in-flight capacity;
- more reclaim buffers;
- bounded read waiting and the desired concurrent read buffers.

Do not mechanically raise the limit until the process fits the host. Decide which tier buys the most hit value per byte. A read-heavy service may prefer L1 and read-buffer headroom; a high-cardinality service may prefer a lower-load L2 index; a bursty writer may prefer Region staging. These allocations compete inside the same hard limit.

During tuning, compare `managed_memory_peak_bytes` with the configured limit. If the peak approaches the limit, distinguish fixed-footprint growth from transient read or retained-value pressure before choosing the next knob.

### I/O engine and mode

Buffered POSIX I/O is the portable production baseline. It benefits from the kernel page cache, so cache-owned memory metrics do not describe all memory used by the workload. Benchmark with a dataset larger than host RAM when the goal is device behavior rather than page-cache behavior.

Large Direct reads and writes use sequential submissions of at most 512 KiB. This can reduce small-read tail latency under mixed loads at the cost of more file operations and potentially lower throughput for large values. A large read still holds its execution slot and full buffer until completion.

Direct mode is Linux-only and requires `O_DIRECT` for aligned record I/O. It reduces page-cache duplication but can amplify small reads and exposes aligned I/O failures instead of silently falling back. Control and recovery operations remain buffered. Necessarily unaligned runtime remainders use the buffered compatibility path.

io_uring is feature-gated and experimental. Enable `cache2` with `features = ["io-uring"]` on a supported Linux target. The engine and I/O mode are independent. `RuntimeOptions::default()` selects buffered I/O, while `SizingOptions::new` selects Direct I/O on Linux. Start from `IoUringOptions::default()` and set only the read depth:

```rust
use cache2::{IoEngineOptions, IoUringOptions, RuntimeOptions};

let mut io = IoUringOptions::default();
io.read.max_in_flight = 32;
let mut runtime = RuntimeOptions::default();
runtime.io_engine = IoEngineOptions::IoUring(io);
```

`rings` is driver-thread and kernel-ring count. `max_in_flight` is the aggregate admission bound and is divided as evenly as possible across those rings. Extra rings do not add execution slots. POSIX `read_workers` is both thread count and depth; map that depth to `read.max_in_flight` with `rings = 1`, not to `rings`. Configuration construction fails with `ErrorKind::Unsupported` if the crate feature, OS, or architecture is missing; the I/O source names the requirement. Kernel opcode and NODROP checks happen at open.

| Pool    | `rings` | `max_in_flight`             | Pattern                                     |
| ------- | ------- | --------------------------- | ------------------------------------------- |
| Read    | 1       | Concurrent L2 `get` futures | Start here; this is admission depth         |
| Write   | 1       | Leave the default 64        | Sequential fill; do not copy the read depth |
| Reclaim | 1       | Leave the default 1         | Raise only for observed Free-Region lag     |

Keep `rings = 1` until a single driver thread is CPU-bound, then raise `rings` while holding `max_in_flight` fixed. `rings` must not exceed that pool's in-flight limit; each ring receives a floor or ceiling share of the same depth. Under `ReadAdmission::Immediate`, extra gets beyond read depth are busy misses, so do not set `max_in_flight` far above caller concurrency.

### Advanced io_uring polling

Leave `IoUringPoolOptions::sq_poll` and `io_poll` off. They are independent advanced flags with different requirements and are easy to combine incorrectly; do not enable either while sweeping rings or in-flight depth, and do not turn both on because one of them helped.

SQPOLL starts a kernel submission thread. The idle value is milliseconds. Optional CPU affinity applies to every ring in that pool, so a multi-ring pool pins every polling thread to the same CPU. SQPOLL does not require Direct I/O. Open fails if the kernel lacks non-fixed SQPOLL files or cannot provide the requested flags.

IOPOLL busy-polls completions and consumes CPU while requests are outstanding. It requires `IoMode::Direct` and a filesystem and block device that support polling; configuration construction returns `InvalidInput` otherwise. Cancellation stays advisory until the polled operation completes. Profile IOPOLL alone on the target host.

### Statistics

Use `SizingOptions::stats` to enable statistics while retaining automatic layout reuse. The planner includes recorder memory in the budget for both new and existing caches.

```rust
use cache2::{CacheConfig, SizingOptions, StatsOptions};

let mut stats = StatsOptions::default();
stats.activity_counters = true;
stats.request_counters = true;
let config = CacheConfig::plan(SizingOptions::new(1 << 30, 256 << 20).stats(stats))?;
```

With a manual layout, assign the same `StatsOptions` to `RuntimeOptions::stats`. Health and managed-resource gauges are always available. Enable `activity_counters` while tuning to obtain cumulative request, index, L1, and I/O counters. Enabled counters add relaxed atomic work on active paths, so measure the overhead before leaving all activity statistics enabled in a latency-critical deployment.

All collection is disabled by default. Request and latency recording are independent of `activity_counters`. Use `request_counters` to record all terminal public results. The fields `l1_latency`, `l2_latency`, and `mutation_latency` independently select `LatencyMode::Off`, `Full`, or `Sampled { interval }`. Enable `io_latency` to record every engine completion by role. For `shards`, use a power of two from 1 through 64 (default 16).

Request counters distinguish original L1/L2 hits, misses, accepted mutations, overload, invalid input, unavailable mutations, other errors and cancelled gets. Never-polled futures contribute nothing; cancelled durations are partial lifetimes. L1 timing covers successful L1 lookups from the first poll. L2 timing begins immediately after L1 miss and covers index lookup, admission waiting, I/O and promotion, excluding the initial L1 lookup; early misses before L1 lookup contribute only to request counters. L1 miss discards the L1 timer and makes an independent L2 sampling decision. Mutation timing ends when the public call returns, including rejected attempts. It excludes subsequent background work. I/O timing reuses engine timestamps and covers slot reservation through terminal completion, including engine queueing rather than just device service. An I/O histogram may complete after its caller has cancelled.

For low overhead start with counters and, if needed, full L2 lookup and I/O latency. Keep L1 latency off or sampled independently. Enabling only L2 timing starts no clock on L1 hits. Enable full timing for a selected population when every observed latency matters, or explicitly choose sampling after measuring overhead and per-series sample volume. Combine only matching timing scopes and sample intervals; each structured request row carries its own `latency_scope` and `latency_mode`. Applications choose metric names and attributes and own conversion, timestamps, scheduling and transport. Sampled bucket counts and sums are never inflated to full request volume. Use a full histogram with an aligned bucket boundary for exact observed SLO-threshold counts. No sampling setting guarantees detecting isolated long-tail events.

`stats_snapshot()` reports disabled families explicitly, preserves cumulative values across concurrent readers, and resets on reopen using the existing `metrics_epoch`. It does not scan L1/index/Region metadata or start background workers. Each histogram includes a validity flag; arithmetic overflow invalidates that series until reopen and applications must omit its distribution when exporting. Detailed occupancy remains an explicit `detailed_snapshot()` operation. Only enabled latency populations allocate histogram stripes. The fixed histogram boundaries are documented by `LATENCY_BUCKET_UPPER_BOUNDS_NS`; counts above the largest boundary remain in an unbounded bucket with their true duration sum.

## Goal-oriented profiles

### Balanced starting point

- Size the index from the measured live-key count with moderate headroom, commonly `E = 2N` before workload validation.
- Keep Region size at 24 or 32 MiB unless objects or memory require otherwise.
- With POSIX, start with four append shards, four read workers, four write workers, and one reclaimer.
- Use the default SIEVE policy and a nonzero L1 sized for the most valuable reusable working set.
- Keep immediate reads until the application explicitly chooses overload and latency semantics for waiting.

### Hit-rate oriented

When a source read is costly, start with `RuntimeOptions::high_hit_rate()`. It selects `CachePolicy::HighHitRate` and lets up to 16 readers wait up to 2 ms each for an L2 execution slot. The timeout covers admission. Handle `ErrorKind::Overloaded` when the wait or resource budget is exhausted.

By default, `RuntimeOptions::cache_policy` is `CachePolicy::LowLatency` and `RuntimeOptions::read_admission` is `ReadAdmission::Immediate`. To change the policy and keep immediate admission, set only the policy field.

```rust
use cache2::{CachePolicy, RuntimeOptions};

let mut runtime = RuntimeOptions::default();
runtime.cache_policy = CachePolicy::HighHitRate;
```

`CachePolicy::HighHitRate` allows additional attempts on busy L1 shards and L2 partitions, a single retry after Region reuse, larger entries in roomy L1 shards, deeper index placement and more hot-record rewrites when space permits. Repeated contention can still produce a miss. A second L2 read never queues. Measure source requests and bytes, application p99, cache CPU and SSD write volume before adopting this policy.

- Spend index memory on `E = 4N` or, after measurement, `8N`.
- Give L1 enough bytes for the reused working set and compare S3-FIFO against SIEVE under scan pollution.
- Size read execution near peak concurrent L2 demand. Tune the wait against end-to-end latency and source request rate.
- Increase the managed-memory limit for both fixed index growth and concurrent read buffers.
- Keep reclaim conservative; extra concurrency does not inherently preserve hot records.

### Lowest bounded read latency

- Keep `read_admission: ReadAdmission::Immediate`.
- Provision modest read execution capacity and treat pressure misses as normal fallback.
- Use L1 to remove repeatedly hot reads from L2 instead of building a long L2 queue.
- Prefer CLOCK when its hit rate is adequate.
- Monitor successful-hit throughput separately from total request throughput; fast misses can otherwise make an overloaded configuration look faster.

### Memory constrained

- Use `E = N` or `2N` and accept the corresponding bounded index-eviction risk.
- Choose the smallest Region that holds the maximum record and keep append shards and reclaim concurrency low.
- Keep read waiting off and cap POSIX worker counts.
- Allocate L1 only when its measured hit savings exceed the index or transient read headroom it displaces.
- Leave enough dynamic memory for at least the intended concurrent read set; merely satisfying `CacheConfig::minimum_memory_bytes()` is not sufficient.

### Bursty writes

- Match append shards to independently active writers; do not scale them from queued tasks alone.
- Keep write execution capacity high enough to drain those shards when the device has spare concurrency.
- Consider a larger Region for more fixed burst reservoir, accounting for `2 * append_shards * Region size` staging.
- Keep a larger flush threshold for batch throughput; lower it only when publication latency is the measured bottleneck.
- Preserve application retry, bypass, or batching logic. Immediate no-retry admission can still return overload under any bounded configuration.

### High turnover or hot-record retention

- Increase capacity first if the cache turns so quickly that useful values cannot survive a reasonable reuse interval.
- Use moderate Region sizes when finer eviction units matter.
- Start with one reclaimer and increase only for observed capacity lag.
- Keep mutation queues below saturation. Reinsertion skips busy shard writers.
- Evaluate hot retention across repeated runs; scheduling and Region grouping make a single sample misleading.
- Use S3-FIFO for the L1 hot set, but remember that L2 heat and reinsertion are separate best-effort mechanisms.

### Large records

- Set the Region size above the maximum encoded key/value record.
- Expect records above the L1 charge limit to stay on L2.
- Limit append shards because each one owns two maximum-size buffers.
- Reserve managed-memory headroom for concurrent aligned L2 reads and for Region-backed values retained by callers.
- Validate direct-I/O read amplification if Direct mode is used.

### L1-disabled NVMe block cache

Use this profile when the caller already maintains its own in-memory block or object cache and wants C² strictly as a bounded NVMe L2 tier without double-caching values in RAM.

```rust
use cache2::{CacheConfig, SizingOptions};

let config = CacheConfig::plan(
    SizingOptions::new(4 * 1024 * 1024 * 1024 * 1024, 4 * 1024 * 1024 * 1024)
        .avg_value_bytes(256 * 1024)
        .concurrency(32)
        .without_l1(),
)?;
```

- Setting `l1_capacity_bytes = 0` through `SizingOptions::without_l1()` or `RuntimeOptions` removes L1 copying and eviction work. Reads can still hit staged values without disk I/O. Such hits report `CacheTier::L2` and require read-buffer capacity for nonempty values.
- Memory saved from L1 stays available for the L2 index, concurrent aligned direct-I/O read buffers, and Region-backed values retained by callers.
- On Linux, `SizingOptions` defaults to `IoMode::Direct` so cached NVMe blocks bypass the kernel page cache; pass `.io_mode(IoMode::Buffered)` when buffered I/O is preferred.

### Linux NVMe Direct I/O

Use this profile when the data set exceeds host RAM and the goal is device behavior rather than page-cache behavior.

- Keep Buffered POSIX as the portable production default; switch to Direct only after measuring amplification and warm-close cost on the target filesystem.
- Size POSIX `read_workers` to the application's concurrent L2 get depth. Worker count is both thread count and admission depth.
- For experimental io_uring, do not scale `rings` with vCPU count. Keep one read ring and set `read.max_in_flight` to concurrent L2 gets. Leave write and reclaim at their defaults.
- Keep write execution modest; more write workers cannot exceed sequential device fill.
- Leave SQPOLL and IOPOLL off during ring and in-flight sweeps. They are independent advanced flags; profile at most one of them, and only after depth is set. IOPOLL still requires Direct I/O on a polling-capable filesystem.
- Watch `requests_in_flight_peak`, `slot_wait_ns`, `l2_read_busy_misses`, and Direct versus served-byte amplification instead of throughput alone.

## Diagnostic map

Use `Cache::snapshot()` for regular telemetry and `Cache::detailed_snapshot()` for periodic diagnosis.

| Observation                                                         | Likely constraint                                 | Tuning direction                                                                             |
| ------------------------------------------------------------------- | ------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| Rising `index.overflow_evictions` or high slot occupancy            | Fixed index load                                  | Increase `expected_entries`; this is a static-layout change                                  |
| `l2_read_busy_misses`                                               | Immediate read execution pressure                 | Increase read capacity, improve L1, or deliberately enable bounded waiting                   |
| `l2_read_memory_misses`                                             | No managed buffer available                       | Add memory headroom, reduce retained values/fixed allocations, or reduce read concurrency    |
| `l2_read_overloads` with low wait time                              | Queue saturation                                  | Add execution capacity or reduce L2 demand; a longer timeout alone may not help              |
| `l2_read_overloads` with high wait time                             | Deadline or slow device                           | Raise the deadline only if p99 allows it; otherwise add capacity or reduce device work       |
| Rising `write_buffer_rejections`                                    | Shard queue or managed memory pressure            | Check hash skew, burst size, worker throughput, and spare managed memory                     |
| Write in-flight peak equals configured capacity and slot wait rises | Write pool is limiting                            | Add write capacity if the device has headroom                                                |
| Many partial buffers and low per-shard traffic                      | Too many append shards                            | Reduce append shards                                                                         |
| Persistently low Free Regions with growing Sealed queue             | Reclaim cannot keep up                            | Add capacity or cautiously add reclaim concurrency                                           |
| `reinsert_skipped` rises while both budget counters stay flat       | Reinsertion staging/validation pressure           | Reduce concurrent reclaim or foreground pressure; do not increase the byte budget indirectly |
| `reinsert_budget_filtered` or `reinsert_budget_skipped` rises       | Hot live bytes exceed the fixed reclaim allowance | Treat retention as best effort; change capacity/workload geometry rather than worker count   |
| High `l1_bypasses` with useful candidates                           | L1 contention, slots, or byte pressure            | Inspect L1 occupancy, retained bytes, shards, capacity, and oversized values                 |
| Read in-flight peak stays below configured capacity                 | Caller concurrency below engine depth             | Match concurrent L2 gets to `read_workers` or `max_in_flight`; extra rings add no slots      |
| Direct read bytes much larger than `served_bytes`                   | Size-class and 4 KiB alignment amplification      | Treat `read_amp` as device work, not a miss; raise entry size or accept extra bytes          |
| Managed-memory peak approaches the limit                            | Fixed or transient memory pressure                | Rebalance index, L1, staging, I/O topology, and read headroom                                |
| `fill_control.pressure` is `Paused` while `health` is `Running`     | Pre-timeout slow background I/O                   | Expected Adaptive load-shed; correlate with device queueing before treating it as a fault    |
| Pause refusals with little device wait                              | Checkpoint fired without device saturation        | Confirm I/O timeouts and host scheduling; `FillLimits` do not drive pause                    |
| `write_rejections` while fill pressure is `Healthy`                 | Write capacity, drain or recovery pressure        | Check write buffer rejections, cache health and concurrent drains before tuning limits       |
| Unexpected cold start after configuration change                    | Static identity or append-shard rebind failed     | Verify Region/index geometry and available Free Regions; cache loss is safe                  |

Always correlate cache counters with device latency, physical IOPS, filesystem behavior, process RSS, and authoritative-backend load. Cache throughput alone can reward configurations that merely turn work into fast misses.

## Tuning sequence

1. Record the workload envelope and choose capacity.
2. Select Region size from maximum record size, memory, and desired eviction granularity.
3. Size the index from maximum live keys and an explicit hit-rate/memory bias.
4. Set a managed-memory limit that fits the fixed footprint plus dynamic read and retained-value headroom.
5. Tune L1 capacity, shards, and policy at fixed L2 geometry.
6. Tune read execution and wait semantics using hit rate, overload, and p99.
7. Tune append shards, write execution, and flush threshold using acceptance, publication, and device counters.
8. Increase reclaim concurrency only if one reclaimer cannot maintain Free Regions.
9. Enable fill control after write and reclaim topology is stable: `Observe` with chosen instance-wide ceilings, then `Adaptive` with the same values.
10. Re-run after selecting Buffered versus Direct or POSIX versus io_uring; backend topology values are not interchangeable.
11. Validate cold and warm opens, `drain`, overload behavior, managed-memory peak, and final value correctness before deployment.

Change one resource family at a time and alternate baseline and candidate runs on the same host. Use multiple fresh-cache samples for turnover and burst tests. For storage qualification, use a dataset larger than host RAM and follow [Validation](BENCHMARK.md).

## Hard configuration bounds

| Setting                  | Bound                                                                                                                                                 |
| ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| Region size              | Nonzero 4 KiB multiple, at most 32 MiB                                                                                                                |
| Capacity                 | Exact Region multiple with more Regions than append shards                                                                                            |
| Index slots              | At least 8; the upper bound is derived from the addressable page, mapping, and recovery-image layout; `expected_entries` requests two slots per entry |
| Append shards            | 1 through 256                                                                                                                                         |
| Reclaim concurrency      | 1 through append-shard count                                                                                                                          |
| POSIX pool workers       | 1 through 4,096 for read, write, and reclaim                                                                                                          |
| io_uring rings           | 1 through 65,536 per pool and no greater than that pool's aggregate in-flight limit                                                                   |
| io_uring in-flight limit | 1 through 65,536 per pool, with at most 4,096 requests assigned to one ring                                                                           |
| Read wait timeout        | Greater than zero through five seconds in `Wait`; `Immediate` disables waiting                                                                        |
| Maximum waiting reads    | 1 through 65,536 in `Wait`; defaults to the read execution capacity                                                                                   |
| L1 shards                | 1 through 65,536                                                                                                                                      |
| Write flush threshold    | 4 KiB multiple from 4 KiB through 4 MiB                                                                                                               |
| Fill bytes per second    | 640 through 1 TiB/s when fill control is enabled; instance-wide                                                                                       |
| Fill records per second  | 10 through 4,294,967,295 when fill control is enabled; instance-wide                                                                                  |
| Managed-memory limit     | Nonzero, at least L1 capacity, and large enough for the validated fixed footprint                                                                     |

Storage and configuration construction enforce these bounds before file access. Open checks the selected filesystem, device, and runtime environment.

## Background I/O and fill control

### Reclaim read timeout

Set `options.reclaim_io_timeout = Duration::from_secs(30)` after constructing `RuntimeOptions::default()` to allow longer background reclaim reads. The default remains five seconds; positive durations must fit an absolute deadline. Foreground read deadlines are unchanged; background expiry enters recovery as described below. Longer normal deadlines can delay shutdown and cause fill overload when free Regions run out.

### Background I/O recovery

`options.io_recovery_timeout = None` is the default: background admission and completion timeouts enter `CacheHealth::Recovering` and wait until the original operation completes or close interrupts recovery. Set `Some(Duration::from_secs(300))` for a five-minute additional budget, or `Some(Duration::ZERO)` for immediate cancellation. Finite combined deadlines must be representable.

New `put` and `put_l2` calls return overload while any background operation is recovering, whereas reads and deletes continue normally and accepted work retains its bounded resources. Fills resume only after every affected operation passes validation and publication. Actual I/O errors, invalid completions, and finite-budget exhaustion retain terminal failure safeguards.

Drain can wait indefinitely in the default mode. Recovery uses fixed one-second checks without exponential backoff or repeated submission of issued I/O; admission retries apply only when the engine returns an unsubmitted operation. Close interrupts recovery within one polling interval and applies bounded cancellation, while normal close steps retain their ordinary deadlines.

### Adaptive fill admission

`RuntimeOptions::fill_control` defaults to `FillControlOptions::Disabled`. `FillControlOptions::Observe(limits)` records pre-timeout pause pressure and hypothetical rejections (`would_reject`) without altering admission or flush cadence. `FillControlOptions::Adaptive(limits)` rejects new `put` and `put_l2` fills with `ErrorKind::Overloaded` when paused, paces non-essential background flushes against the configured ceilings, and suppresses optional hot-record reinsertion while paused. Neither mode changes foreground reads, deletes, accepted flushes, urgent/drain/rotation flushes, essential reclaim, or timeout recovery, and pre-timeout pauses leave `CacheHealth::Running` unchanged.

```rust
use cache2::{FillControlOptions, FillLimits, RuntimeOptions};

let mut options = RuntimeOptions::default();
// Instance-wide mixed-write starting point; not a device sequential-write spec.
let limits = FillLimits::new(256 * 1024 * 1024, 20_000);
options.fill_control = FillControlOptions::Observe(limits);
// After evaluating pressure and would_reject, enforce the same policy:
options.fill_control = FillControlOptions::Adaptive(limits);
```

#### Rate ceilings and bursts

`FillLimits` applies instance-wide ceilings to logical encoded fill bytes and fill records, not physical device bandwidth or IOPS. Workers share one token bucket; foreground `put` and `put_l2` calls do not consume it directly. Byte accounting uses 64-byte units from worker staging snapshots, and later encodes may grow the span before it is sealed. Valid ceilings range from `640` bytes/s through `1 TiB/s` and `10` through `4,294,967,295` records/s.

Adaptive refill permits a bounded burst of `100 ms` of the configured ceilings, or at least one maximum-size record. Idle time never accumulates more credit than that burst. Flushes larger than the burst may proceed on remaining credit; failed span acquisitions refund only consumed credit. Non-essential flushes without budget wait, so staging pressure can produce ordinary write overload.

#### Detecting slow I/O

Background workers check outstanding I/O at one quarter of the normal I/O deadline, capped at `500 ms`. While operations remain outstanding beyond that checkpoint, Adaptive pauses new fills and Observe records `would_reject`. The pre-timeout pause lifts when the slow I/O completes, without waiting for validation or reclaim scanning.

Idle time never triggers a pause. Very short deadlines or descheduled workers can still reach timeout recovery first; that recovery fence remains until affected work completes validation and publication.

#### Choosing limits

Start with `Observe` using the target ceilings. Inspect `CacheSnapshot::fill_control` (`pressure`, `would_reject`, `oldest_operation_ns`) alongside device queueing, then switch to `Adaptive` without changing the numbers. Observations alone cannot distinguish device throttling from CPU scheduling, kernel queueing, or slow validation.

The example `256 MiB/s` and `20,000` records/s is a conservative mixed-write starting point. Choose both ceilings for the workload:

- Scale bytes and records together. For approximately 1 KiB encoded records, `256 MiB/s` needs roughly `200_000–500_000` records/s so the record ceiling does not clip first.
- To shed only stalls, raise both ceilings above measured fill, for example `1–2 GiB/s` with matching records/s.
- To reserve NVMe headroom for reads and reclaim, start around one third to one half of measured sustainable cache write throughput. `256–512 MiB/s` with four write workers and a 4 MiB flush threshold is a starting point to measure.

Do not use the legal minima as NVMe defaults or infer sustainable cache throughput from a device's sequential-write specification. Qualify Linux NVMe using [Validation](BENCHMARK.md); buffered macOS runs cannot substitute for that qualification.

#### Observing the controller

`CacheSnapshot::fill_control` reports pressure, enforcement, configured and paused rates, rejections, `would_reject`, and `dropped_observations` independently of `RuntimeOptions::stats`. Outstanding operations, bytes, age and estimated completion time describe observed background I/O. The estimate excludes pending mutations and cannot predict `Cache::drain()` latency. It is `0` when throughput is unavailable. Transitions log `cache_fill_pressure_changed` under `cache2::health`.

Enabled modes preallocate one atomic observation per append and reclaim worker, included in `CacheConfig::minimum_memory_bytes()`. A full observation table increments `dropped_observations` instead of failing I/O. Foreground admission checks controller counters without allocating, reading clocks, or taking controller locks; close stops admission independently. `Disabled` creates no controller or observations.
