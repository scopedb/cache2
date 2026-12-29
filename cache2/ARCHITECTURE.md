# C² architecture

This is the design reference for request paths, resource bounds, and recovery invariants. For application integration, start with [Getting started](README.md), [Configuration](CONFIGURATION.md), and [Operating a cache](OPERATIONS.md).

C² is a bounded, best-effort lookaside cache. A validated hit can still be stale.

It is not an authoritative store. A miss, bypass, eviction, stale hit, rejected recovery image, or complete cache loss must leave the caller able to continue through its authoritative path.

## Design priorities

1. Validate the complete key and record before returning an L2 hit.
2. Bound cache-owned memory, queues, probes, retries, and eviction scans.
3. Within those limits, weigh extra cache work against the cost of fetching from the source. Compare end-to-end latency and source traffic alongside cache throughput.
4. Prefer newer values when the available sequence numbers make that cheap.

`RuntimeOptions::default()` combines `CachePolicy::LowLatency` with `ReadAdmission::Immediate`. [Automatic sizing](CONFIGURATION.md#sizing-a-new-cache) can select different policies. `RuntimeOptions::high_hit_rate()` selects `CachePolicy::HighHitRate` and a short read queue. The policy and read admission can be configured independently. Neither mode guarantees the newest value or crash durability. Only `close_warm` publishes recoverable state.

## Topology

```text
Cache
├── sharded in-memory L1
├── fixed partitioned L2 index
├── hash-routed append shards
├── global FIFO of sealed and free Regions
├── separate bounded read, write, and reclaim I/O lanes
└── data file, state file, and optional clean image
```

The complete raw key is hashed once with seeded XXH3-64 at the public operation boundary. L1 compares the full key, and an L2 hit validates the key stored in the record. Returned values always match the complete key.

## Implementation roles

The private implementation separates cache execution, live L2 state, and persistence. A Region is a fixed extent in the data file, an append shard is a write-admission and batching lane, and an index partition is a lookup and locking boundary. These are independent divisions; none is a storage backend or a separate cache instance.

| Type                           | Responsibility                                                                                                                                        |
| ------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `CacheSession`                 | Owns one open/close lifecycle, ordering recovery, durable RUNNING, runtime startup, shutdown, and CLEAN publication.                                  |
| `CacheRuntime`                 | Executes public requests across L1 and L2; owns bounded I/O engines, append staging, and append/reclaim workers.                                      |
| `RegionStore`                  | Holds the live L2 index and Region manager, append gates, generation checks, and terminal health latch. It does not own cache files or start workers. |
| `RegionManager`                | Allocates append positions, rotates Active Regions, maintains the Free/Sealed queues, and tracks outstanding append/reclaim work.                     |
| `RegionDesc`                   | Describes one Region's state, generation, reserved/completed prefix, and physical record count.                                                       |
| `AppendStaging`                | Owns the fixed per-shard two-ended MemTable buffers, atomic hash buckets for lock-free volatile lookups, and partial-tail bounce buffers.             |
| `ReadDesc`                     | Describes the exact candidate and byte range for one bounded L2 read.                                                                                 |
| `PendingRead` / `PendingWrite` | Retain the submitted operation and its buffer until I/O completes; completion validation precedes returning a value or publishing an index entry.     |
| `RegionPersistence`            | Owns file locks, validates restart artifacts, constructs cold or recovered Region state, and durably publishes recovery images.                       |

`cache/session.rs` contains the lifecycle ordering, `cache/runtime/` contains request execution and workers, and `region/` contains L2 state and operations. `region/persistence/` coordinates files; `region/recovery/` defines the persistent formats and their validation. The session passes a quiescent `FrozenRegionStore` to persistence, which produces a `PreparedClean` only after data and image durability; publishing CLEAN is a separate final step.

The I/O layer names capabilities and resources directly. `PositionedIo` is synchronous positioned read/write access; `StorageFile` adds file identity, extent management, locking, sync, and handle duplication. `CacheFile` is the OS file resource, while `DataFileHandles` holds its buffered/direct descriptors for engine use. `FileSystem` covers path operations such as create, rename, and parent-directory sync; `OsFileSystem` supplies those operations. These narrow interfaces also support fault injection. Region lifecycle and storage use one concrete implementation.

`CacheRuntime` owns `IoRecovery` and the optional `FillController` independently. `IoRecovery` tracks timeout recovery and its admission fence; `FillController` observes I/O pressure, gates new fills, and paces non-essential flushes. A `BackgroundIoAttempt` in `io/background.rs` borrows both for one operation, from admission through completion validation and publication. The runtime stops both policies before waiting for mutation quiescence.

Three states serve different purposes: `RegionState` is Free/Active/Sealed, persisted `SessionState` is EMPTY/RUNNING/CLEAN, and `IoRecovery` tracks reversible background I/O timeout recovery. The Region health latch is a separate terminal failure boundary. Recovery of an I/O request cannot restore an unhealthy Region store or make a restart image eligible.

## Consistency model

Public mutations return `Ok(())` once the queue accepts the request. The shard writer processes requests in queue order and assigns a logical sequence number during staging. L1 uses the internal logical sequence to avoid replacing a newer exact-key resident value with an older publication or promotion, and a sequenced delete does not remove a newer L1 value. Reclaim preserves the original logical sequence when it rewrites a live record.

The compact L2 index deliberately stores no sequence number or full key. A delayed write publication may replace a newer mapping, and a delayed publication may make a deleted key visible again. Reclaim changes a mapping only while it still names the exact source Region address, so a foreground put or delete that has already changed the mapping wins. These rules improve freshness cheaply but do not establish a newest-value guarantee.

Reads skip pending mutations in the queue. `drain` waits for accepted requests, Region writes and index publication. It does not guarantee crash durability. Every hit matches the full key. L2 also validates the record before returning or promoting it.

## Storage layout

### L1

L1 is process-local and always starts empty. It is split into independently locked shards so each operation touches one short critical section. Lookups use a small try-lock retry budget and then continue to L2 on contention. Admission, promotion, and cleanup also use bounded try-lock work; contention bypasses L1 instead of delaying the foreground operation.

Entry slots, directories, free lists, and eviction metadata are allocated at open. Retained key/value bytes plus a fixed ownership charge consume a fixed byte capacity, while the fixed metadata is charged separately to the managed memory budget. The default entry charge limit is 256 KiB. With `CachePolicy::HighHitRate`, the limit scales to one sixteenth of the average shard budget, clamped to 256 KiB through 1 MiB. The shard budget still applies. Contended lookups get up to eight lock attempts instead of four. Same-hash chains, compare-exchange attempts, victim scans, and the number of victims per admission all have small fixed limits. If those limits cannot produce a slot and enough bytes, the candidate continues through Region without an L1 copy.

The eviction policies share those bounds but spend metadata differently:

| Policy  | Design                                                                                                                                                                                                                                                                                                              |
| ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| CLOCK   | Uses one visited bit and a bounded shard-local hand. It keeps policy metadata and hit work small.                                                                                                                                                                                                                   |
| S3-FIFO | Uses small and main resident FIFOs, a metadata-only ghost FIFO, and a saturating two-bit frequency. Hits update frequency without moving queue nodes; repeated small-queue entries and ghost hits can enter the main queue. It spends additional fixed metadata to distinguish reused entries from one-hit traffic. |
| SIEVE   | The default scans in insertion order and skips visited entries once. Each pass records its newest entry. A hit during the pass lets the hand extend to the current newest entry once before it wraps. This bounds how long a stream of arrivals can delay revisiting older entries. Metadata costs match CLOCK.     |

Evicted values may remain alive while a caller owns them. Admission never waits for such retained values to release their memory charge; it selects another bounded victim or bypasses L1. Replacement and eviction can reuse one detached, exclusively owned allocation when its combined key/value size matches the new entry. The allocation and its charge become the new resident value; there is no extra free-buffer pool, and caller-held values remain immutable. This reduces allocator churn for fixed-size turnover under all three policies.

### L2 index

L2 uses a fixed index sized by default at roughly two slots per expected live key. The resulting nominal load target leaves room for bounded placement without making the index dynamically grow. Each stable slot is eight bytes: a 14-bit fingerprint, two-bit candidate displacement, Region and offset, and a record-size class. The size class is an upper bound (exact through 1 KiB, and exact 4 KiB page multiples above 64 KiB with `< 7%` worst-case over-read) that permits one bounded record read; the record supplies the exact envelope, full key, and sequence number after I/O.

Each hash has four deterministic candidates in one canonical partition. An upsert replaces a matching fingerprint candidate, uses an empty candidate, or searches for an empty slot within two relocation hops by default and three with `CachePolicy::HighHitRate`. The search tries shorter paths first and moves occupants only after finding an empty slot. If all bounded placements fail, it replaces one deterministic candidate and records an overflow eviction. The index never resizes, follows an unbounded cuckoo path, or adds an overflow chain. Saturation can reduce hit rate, but it cannot make mutation latency grow with index occupancy.

Each probe of a partition checks at most four candidates under a try-read guard. With `CachePolicy::HighHitRate`, a busy partition or a page under validation allows three extra attempts. An absent fingerprint ends the lookup immediately. A fingerprint match is only a read candidate: Region generation, hash, full key, lengths, and checksums remain the correctness authority.

The index image stores 504 slots plus a checksummed header in each 4 KiB page, or about 8.13 bytes per slot. Hashes are distributed uniformly across partitions. A partial final page shares a partition with at least one full page unless the whole index fits on one page. Two volatile heat bits add 0.25 bytes per slot. A 4 TiB cache averaging 16 KiB per entry therefore uses about 4.06 GiB for its 536,870,912-slot index image and 128 MiB for heat. Larger indexes are accepted whenever their complete mapping and recovery layout is representable and fits within the managed-memory budget.

### Region store

The data file is divided into fixed Region extents. Each append shard owns one Active Region, two Region-sized two-ended MemTable buffers, one 4 KiB partial-tail bounce buffer, a bounded MPSC queue, one writer and one flush worker. Sealed Regions join one global FIFO, so clean capacity is shared by all shards while descriptor use stays constant.

Each MemTable buffer packs 32-byte-aligned records growing upward from offset zero (with records `>= 64 KiB` starting on a 4 KiB direct-I/O page boundary and zero-filling any skipped gap) and 16-byte footer entries growing downward from a 64-byte checksummed footer trailer at the top of the Region, backed by a power-of-two atomic hash table scaled by Region size (`(region_bytes / 4 KiB).next_power_of_two()`, clamped to `256..=65,536` buckets / `1 KiB..=256 KiB`, giving `8,192` buckets / `32 KiB` for the default `32 MiB` Region) for lock-free volatile reads. When a single record exceeds the remaining footer space in an empty Region (up to the full Region size), it is admitted as a single-record footerless Region (`footer_len = 0`). Hash-routed append shards keep mutation gates local, while the global sealed/free FIFO prevents capacity from becoming permanently stranded behind one shard. Two MemTable buffers let a worker seal and write one full Region while the shard writer fills the other; if both are unavailable, admission is throttled instead of allocating a third.

## Request paths

### `put` and `put_l2`

1. Validate the key and encoded length. Reject mutations on a terminal cache before checking temporary pressure. Hash the key, enter mutation admission and check fill policy.
2. Reserve queue capacity on the hash-selected shard before copying the key and value. Send the owned bytes and mutation guard through the bounded channel and return `Ok(())`. Queue or managed-memory pressure returns `ErrorKind::Overloaded`. Producers never acquire the append gate or the Region manager lock.
3. The shard writer takes requests in FIFO order, computes the payload checksum once, reserves an append position, encodes into the active MemTable and publishes the footer entry to the atomic lookup bucket. Readers skip the queue and can hit the value once staged.
4. The writer attempts L1 admission for `put` or removes an older exact-key L1 value for `put_l2`. It signals the flush worker as needed and releases the request's queue capacity and mutation guard. A bounded per-shard pool recycles payload buffers by size class for producers on other threads. Idle buffers have a separate managed-memory reservation.
5. The flush worker seals full Regions or writes partial batches. It releases the append gate before I/O so the writer can continue staging. The writer retains the head request across contention, flush pressure and rotation. Capacity pressure requests an urgent flush.
6. After I/O completes, the flush worker publishes the L2 index mappings in batches outside the global Region manager lock. An outgoing Region joins the reclaim FIFO only after publication and detachment of its flushing MemTable.

`drain` fences admission and waits for mutation guards held by producers, queues, writers and active reinsertion. It then requests a flush barrier on every shard, including partial batches, and waits for index publication. Shutdown uses the same quiescence condition before stopping the writers and flush workers. A worker error fails the runtime and prevents clean publication.

### `get`

1. Probe one L1 shard under a short critical section.
2. On L1 miss, probe the key's hash-routed append shard volatile MemTables (`active`, then `flushing`) lock-free using the shard's atomic hash buckets. A matching live entry is validated and returned (with optional L1 promotion) without disk I/O; a matching volatile tombstone returns a miss immediately.
3. On volatile miss, probe the key's L2 partition. Stop before buffer allocation if the probe budget runs out or no candidate matches.
4. Build one Region-bounded read descriptor from the candidate.
5. Reserve read execution. By default, unavailable capacity is a miss. `ReadAdmission::Wait` bounds queued reads by `max_waiters` and a positive timeout; wait capacity is independent of execution capacity and defaults to the aggregate read-pool depth. A queued request retains the descriptor and acquires the data buffer after admission.
6. Allocate one managed, alignment-rounded buffer and submit one record read.
7. Validate the descriptor address, Region generation, size class, hash, full key, lengths, sequence structure, and checksums.
8. Attempt bounded L1 promotion. Otherwise, return a Region-backed value that owns the read allocation until dropped.

If validation rejects a candidate and the source Region's generation has changed, `CachePolicy::HighHitRate` allows one fresh L2 lookup and at most one more physical read. The first buffer is released before retrying. The second attempt must acquire execution capacity immediately. An unchanged generation, an I/O error, or a valid stale hit never triggers this retry. Both attempts count as one logical get.

With read waiting enabled, a full queue, unavailable buffer, expired deadline, or unavailable retry slot returns explicit overload.

### `delete`

Delete enters the same FIFO as writes for its key and bypasses fill budgets. When the writer reaches the delete it allocates a sequence number, appends a 16-byte volatile tombstone entry to the routed shard's active MemTable whenever unflushed or flushing entries exist, performs one bounded in-memory index removal (falling back to a volatile tombstone if the index partition is contended on an otherwise empty shard, or retrying after rotation if staging cannot admit one), and attempts exact-key L1 cleanup.

## Reclamation

Reclaim maintains a two-watermark free-Region cushion: `low_watermark` equals the append-shard count (at least one), and `ahead_watermark` adds a bounded proactive cushion (`min(total_regions / 64, 4 * low_watermark)` when `total_regions > 2 * low_watermark + 4`). When free plus reclaiming capacity falls below `ahead_watermark`, a reclaim worker takes the oldest sealed Region. Between `low_watermark` and `ahead_watermark`, inter-read intervals are smoothly paced from an EWMA of foreground write throughput strictly outside background I/O attempt tracking, waking immediately on shutdown or urgent capacity drop; at or below `low_watermark`, reclaim runs without pacing delay.

Reclaim is footer-driven and uses a bounded `region_size.min(1 MiB)` buffer per worker. For a footer-backed Region, reclaim reads only the checksummed footer tail (streaming in 1 MiB chunks if the footer exceeds 1 MiB), validates its trailer and entries CRC32C, and classifies every live entry against the L2 index purely in RAM. All cold and overwritten entries are removed with zero payload disk reads. Single-record footerless Regions read only the first 4 KiB header page.

The first L2 candidate access sets `seen` and a later access sets `hot`. Under `CachePolicy::HighHitRate`, these bits follow the same mapping during index relocation. New mappings start cold. Reclaim clears both bits and removes cold current mappings. Only hot current entries that remain eligible for reinsertion are read back from storage via sorted, gap-coalesced aligned point reads (borrowing a transient managed buffer for rare hot records exceeding 1 MiB) and rewritten through their hash-routed canonical append shard while preserving their logical sequence number. Reclaim transfers a copy of the validated bytes only to an idle queue and waits for one staging attempt. This prevents a pinned source Region from waiting behind a request that needs that same Region to rotate. A busy queue skips optional reinsertion. Under that shard's append gate, staging verifies that the shard holds no unflushed volatile entry for the hash and that the L2 index still maps the hash to the exact source address (`GuardedCanonicalReinsert`); otherwise the superseded candidate is removed without rewriting. Staging reuses the validated payload checksum and computes a new header checksum.

An empty Free queue disables reinsertion and avoids payload reads entirely. The byte limit is one eighth of the used prefix, raised to one quarter with `CachePolicy::HighHitRate` when the Free queue holds at least two Regions and at least half as many Regions as there are append shards. Both limits reserve one alignment block for padding. Before each coalesced read, reclaim skips candidates whose minimum encoded length exceeds the remaining budget and conditionally removes their source mappings. Records already covered by a read and records whose size class straddles the limit still undergo exact length and payload checks. Only successful staging consumes the budget. Staging pressure stops further reads for that source Region.

The source Region stays pinned until every touched append shard finishes writing and conditionally publishing its accepted replacement batches. Conditional index replacement lets a newer foreground put or delete win over a delayed reinsert. Only then is the Region returned to the free FIFO. Reclaim uses background I/O lanes and bounded single-pass work. `RuntimeOptions::reclaim_io_timeout` bounds each reclaim read from I/O admission through completion, defaulting to five seconds; foreground I/O deadlines are independent. Expiration enters reversible background I/O recovery. Long recovery can exhaust free capacity, but close interrupts recovery before draining workers.

## Resource bounds

### I/O

Reads and writes use independent bounded engine pools. Reclaim has separate read lanes. POSIX uses positioned worker I/O; optional io_uring uses fixed-depth rings. Ring count and in-flight depth are independent: extra rings split the same admission bound and do not add slots. Buffered I/O is the default. Direct mode aligns runtime record I/O and keeps control, recovery, and unavoidable remainder operations buffered. SQPOLL and IOPOLL are advanced per-pool opt-ins with different requirements; they stay off until selected explicitly. Locks cover bounded in-memory work and release before device I/O.

For Direct I/O, both drivers submit up to 512 KiB at a time per request. The next segment uses the same buffer at the completed byte offset. The engine holds one slot through the final completion and keeps the original deadline. POSIX workers check for read cancellation before each submission, including retries. A running syscall retains the buffer and slot until it returns. A POSIX write that has already started continues through the remaining segments unless an I/O error occurs. This bounds how much one request submits at once without reserving slots for small reads or imposing a device-wide rate limit.

Each lane uses one concrete `IoEngine` for admission, submission, cancellation, statistics, and shutdown. Driver-specific constructors start POSIX workers or an io_uring driver behind the same bounded command and completion protocol. Callers share the engine through `Arc`; its final owner joins the workers. Submitted requests retain their buffers and capacity until actual completion, independently of the caller's wait deadline.

### Foreground read pressure

The caller samples existing lane slot counters and read wait permits through `Cache::io_pressure()`. This takes work proportional to the number of lanes and adds no sampling to foreground requests. Reclaim reads occupy a separate pool and never count toward foreground pressure.

With `background_io_yield_at_reads` enabled, workers check foreground occupancy at ordinary flush and ahead reclaim scheduling points. A flush can yield once before acquiring credits or starting its I/O timeout. Subsequent retries retain that decision until the batch completes or the shard rotates or empties. Workers reuse their wakeable waits so progress does not depend on another read completing. No request is reordered by size.

### Pre-timeout fill pressure

`io::fill_control` owns optional background observations and adaptive fill admission. `Disabled` retains the existing path. Enabled modes preallocate a fixed observation table sized by append and reclaim worker counts. Background workers register before engine admission and retain their observations through completion validation and publication. A full table skips that request and counts `dropped_observations` instead of failing I/O. Workers checkpoint at one quarter of the I/O deadline, capped at 500 ms, and pause new fills without entering timeout recovery. Aggregate validated throughput provides an approximate drain estimate for snapshots and does not drive pause decisions. Pressure is `Healthy` or `Paused` and does not change terminal health or prove a device fault.

Adaptive foreground `put`/`put_l2` load pause-holder state and otherwise compete for bounded queue admission. Byte and record ceilings are instance-wide, shared by every shard worker; they pace non-essential background flush. Urgent, drain, and rotation flushes always proceed. A flush that cannot take a span refunds the consumed budget and retries. `Observe` does not delay flush or reject fills and counts pause refusals as `would_reject`; it still checkpoints waits so pause is observable. Adaptive rejects new fills immediately while paused and skips optional reinsertion. Pause is released when the slow I/O completes, not after later publication. Reads, deletes, and essential reclaim bypass fill budgets. Close stops admission independently of outstanding I/O.

Flush budgets count encoded bytes and records. Pressure observations track background operations. A partial flush holds one observation across its full pages and tail page. Each segment has its own slow I/O deadline. The combined bytes count toward validated throughput only after successful publication. `try_acquire_flush_budget` returns a `FlushCharge` in record credits and byte units; acquiring this budget does not submit I/O. `refund_flush_budget` returns only the credits that were consumed.

See [adaptive fill admission](CONFIGURATION.md#adaptive-fill-admission) for rate ceilings, pause conditions, bounded bursts, and tuning limits.

### Memory

The managed-memory limit covers the index mapping, heat bits, L1, queued and recycled payloads, append buffers, reclaim buffers, metadata, cache-owned thread stacks, recovery scratch, and transient reads. Total deployment memory additionally includes allocator metadata, Tokio, process overhead, and the kernel page cache. `CacheConfig::new` rejects invalid or insufficient memory budgets before file access; actual allocation can still fail during open.

Each shard accepts up to 4,096 outstanding mutations with a byte budget of `min(Region size, 16 MiB)`. A request consumes its buffer capacity or one 4,096th of the budget rounded up, whichever is larger. A larger record can use an empty queue exclusively. Charges include requests being copied or staged. The fixed memory floor covers 512 KiB of queue slots, `clamp(Region size / 16, 4 KiB, 16 MiB)` of payload space and a 512 KiB writer stack per shard in addition to the flush worker. Requests beyond the reserved payload space charge their full allocation against transient managed memory.

The writer can recycle payload buffers to reduce allocator pressure. After protecting the memory floor and any planned read batch, the cache divides up to one quarter of the remaining memory among shards for idle payloads, capped at the queue byte budget per shard. The cache charges this allowance and its free-list metadata at open. Allowances below 64 KiB disable reuse. Reusable buffers round up by size class, including room for the key. Requests too large for reuse allocate only their key and value bytes.

Transient read buffers carry an individual `MemoryReservation`; append staging keeps one aggregate reservation for its fixed buffers and record arrays. `BufferLease` owns its aligned allocation directly and frees it before its reservation returns the budget. Failed allocation releases the reservation automatically.

### Storage path

C² owns one logical data path. Multi-device deployments stripe below the filesystem with RAID0 or an equivalent layer. Request routing, recovery identity, and descriptor count stay independent of device topology.

## Statistics

Health/resource snapshots remain available independently of collection settings. `RuntimeOptions::stats` groups activity counters, terminal request counters, and latency collection; each family can be enabled independently. Request and latency recorders use cache-owned, preallocated atomic stripes whose allocation is validated and included in managed memory. Public operations contribute one exclusive terminal outcome; original L2 hits remain L2 even after promotion. L1 hit, L2 lookup and mutation timing are independently disabled, full or randomly sampled. L2 clocks start immediately after L1 miss, before index lookup and admission, so full L2 timing does not require clocks on L1 hits; full I/O timing reuses engine timestamps and preserves separate read/write/reclaim populations. Fixed scalar thread-local routing and sampling state cannot retain a cache instance or grow a per-cache registry. Recording adds no allocation, queue, recorder lock or worker.

Statistics snapshots load cumulative counters without resetting them or scanning metadata. Histogram bucket counts and duration sums may reflect slightly different instants during concurrent updates; quiescent snapshots are exact. Snapshot collection runs on the caller, with bounded output determined by the fixed operation/outcome set and histogram layout. Applications own all metric conversion and transport. Sampled observations remain explicitly distinct from full-population metrics, and invalid overflowed distributions are flagged for applications to omit. Additional recorder control objects fit the fixed runtime control reservation; variable stripe storage is separately charged.

## Recovery and failures

### Persistent artifacts

C² owns three distinct files in one directory:

| File        | Authority                                                                                                                                                                                                                       |
| ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Data        | A checksummed 4 KiB superblock followed by fixed Region extents. The superblock fixes cache/data identities, geometry, hash seed, record format, and storage-layout fingerprint. It has no session-state bit.                   |
| State       | Two checksummed 4 KiB slots. The newest valid generation is the sole authority for `EMPTY`, `RUNNING`, or `CLEAN` and binds an exact data identity; `CLEAN` additionally binds an exact image identity, generation, and length. |
| Clean image | An immutable 4 KiB header followed by checksummed L2 index pages and mandatory Region metadata. It is produced only by a successful warm close.                                                                                 |

The two state slots tolerate one torn page. Before serving requests, open writes fresh `RUNNING` generations into both slots and syncs them with one barrier. Replacing both slots prevents a torn future state write from reviving an older `CLEAN` record after Region reuse has begun.

Recovery restores the L2 index and Region ownership, queue, generation, and written-prefix metadata. L1 entries, L2 heat bits, metrics, in-flight work, queues, and worker resources are process-local and start empty. A changed append-shard count reuses recovered Active Regions, activates Free Regions when growing, or seals surplus Active Regions when shrinking.

For `CacheConfig::plan`, recovery reconstructs the layout from the locked data superblock and clean image header. It checks the storage fingerprint and fits runtime resources to that layout before allocating recovery scratch. Automatic shard growth leaves at least one Free Region for rotation. When sealed Regions are present it also preserves the ahead reclaim watermark for the chosen shard count. Insufficient budgets fail the open before publishing `RUNNING` or resetting the files. A cold start uses the new plan. For `CacheConfig::new`, a layout mismatch or insufficient Free Regions for explicit shard growth selects a cold start.

### Open state machine

Before creating, truncating, or removing files, open locks and checks the existing data, state, image, and temporary image paths. Nonzero files must carry the magic for their role. The data file starts with `CRDATA`, either of the two state slots can identify the state file with `CRSTATE`, and both image paths use `CRIMAGE`. A torn state slot can therefore coexist with an intact peer. A zero prefix requires checking the remaining bytes in bounded chunks to distinguish interrupted preallocation from unrelated content. State files must fit within the two slots.

For recognized data files, open locks the state file and checks both state slots without scanning Region extents. On Unix, warm recovery also avoids scanning the complete index. On Windows, warm recovery reads the complete index image eagerly into private heap storage. Recognized C² files with an older format version or an unsupported future format version are silently dropped and reformatted cold:

| Latest usable state                                     | Open result                                                                                  |
| ------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| Fresh, all-zero, or `EMPTY`                             | Construct an empty index and Region topology.                                                |
| Unrecognized nonzero file at a reserved path            | Reject with `ErrorKind::InvalidInput` without truncating or modifying any file.              |
| Legacy or unsupported C² format version                 | Silently drop stale recovery files, reformat to the current version, and start cold.         |
| `RUNNING`, missing state, or rejected state             | Discard prior cache contents and construct an empty runtime without scanning Region records. |
| Matching `CLEAN`                                        | Validate the image header and complete Region metadata, then attempt a warm index mapping.   |

Open prepares data handles, memory, I/O engines, and worker threads before publishing `RUNNING`. After writing and syncing both `RUNNING` slots, open releases the waiting writer, flush and reclaim workers and returns a cache handle. If preparation or publication fails, open cancels and joins any waiting workers before releasing file ownership. A failed barrier never rolls back an already written generation.

For a warm open, the state, data superblock, image header, image length, index layout, and Region metadata must describe one identity and generation. The checks include the cache UUID, data and image identities, generations, hash seed, storage-layout fingerprint, and expected geometry. A mismatch, unsupported format, missing or truncated image, invalid Region metadata, or incompatible append-shard topology rejects the complete image and starts cold. An allocation failure while validating metadata or rebinding shards leaves the image available for retry. The same applies to I/O failures reading an intact image or establishing the index backing.

Recovery reads each Active Region's footer and partial data page directly into its reserved MemTable before workers start. This keeps the staging allocation within the same managed-memory reservation used during normal operation. If any footer fails validation, recovery drops all partially restored MemTables and releases their reservation before allocating empty ones for a cold start.

On Unix (`Linux` and `macOS`), the index image is mapped writable and private (`MAP_PRIVATE`), so runtime mutations use copy-on-write pages and never modify the immutable clean image, and warm startup performs no O(slot-count) index read. On Windows, warm recovery instead reads the complete index image eagerly into a private heap buffer in MiB batches during open, incurring O(slot-count) upfront I/O (which can be material for multi-GiB indexes) before the cache starts serving requests. On all platforms, index pages are validated lazily on first read or mutation, while the header and Region metadata are validated eagerly. A page CRC, identity, layout, or slot-semantics failure makes the shared image unusable and moves safe reads to miss-only rather than returning unvalidated data.

### Warm close publication

The public handle shares request execution through `CacheRuntime`, while `CacheSession` owns the open/close lifecycle. `close_warm(&self)` therefore works while other `Arc<Cache>` handles remain alive. One acquire-load rejects calls after close starts. L1 hits and all reads pay no operation-gate read-modify-write. A permanent mutation fence and the write engines provide the quiescence required by recovery. Read I/O owns no persistent state and cannot pin the snapshot. Calls admitted before close are in flight and may finish. Queued but unsubmitted L2 work also cannot pin close.

After shutdown and any snapshot work, the session releases each partition's share of the index backing under its existing write lock before releasing file ownership. A lookup reaching a closed partition returns a miss. A queued or submitted read owns its descriptor without holding the partition lock. Retained public handles can keep bounded runtime memory alive but cannot pin an old recovery image after close.

`close_warm` establishes one recoverable snapshot in this order:

1. Atomically stop public admission, permanently fence mutation admission, finish accepted mutations, seal every non-empty Active Region's footer to storage, stop the bounded I/O engines and workers, and require a healthy, fully quiescent mutation runtime.
2. Freeze the index and Region metadata as one authority.
3. Sync completed Region data.
4. Exclusively create the temporary image, write its header, complete index, and Region metadata, and sync it. Check the file identities before installing the image and claim any missing destination exclusively. Unix uses atomic rename followed by a parent directory sync. Windows installs the image with a write-through replacement.
5. Write and sync a new `CLEAN` state that binds the exact data and installed image. `CLEAN` is always the final publication.

`drain` covers only the completion part of step 1. It neither syncs Region data nor writes an image or `CLEAN` state.

If writing or syncing `CLEAN` fails, the session attempts to remove the installed image while it still holds the file locks. Cleanup checks that the path still names the file created by this session. Unix also syncs the directory. The original publication error takes precedence. A failed cleanup or an error releasing ownership after publication can still leave a valid image.

Restart behavior depends on the last state visible on disk.

| Interruption point                           | Next open                                                                  |
| -------------------------------------------- | -------------------------------------------------------------------------- |
| During normal operation, drop, or fast close | `RUNNING` remains authoritative; start cold.                               |
| Before the temporary image is installed      | Ignore/remove the temporary image; start cold.                             |
| After image rename, before writing `CLEAN`   | The image is not named by state and is ignored. Start cold.                |
| During the `CLEAN` write or sync             | Recover only if a complete valid state and its matching image survive.     |
| After matching `CLEAN` sync                  | Warm recovery is eligible, subject to full identity and validation checks. |

There is no in-place repair or Region scan after rejected recovery. Cache data is disposable, so cold fallback is safer and keeps startup work bounded.

Stale data, overload, and cache loss are valid outcomes. L1 compares the full key. L2 validates the address, full key and record checksum. Structural or device faults move the cache to miss-only when reads can fail open safely; mutations still report errors. Public failures carry an `ErrorKind`, `ErrorOperation`, and the original `std::io::Error`; the complete policy is documented in [Error handling](ERRORS.md).

### Formal protocol verification

The Lean 4 suite under `formal/` checks a model of Format v2 record placement, publication, guarded reinsertion, Region reuse, reclamation and crash recovery. In the consistency model, a write step has already assigned a sequence number and updated the active buffer. A delete step likewise applies the deletion. The proofs about monotonic versions and deletion depend on those steps and their model assumptions. They do not establish read-after-write consistency or linearizable deletion at the public API boundary. See the [consistency model](#consistency-model).

Run `./formal/verify.sh` to audit proof sources and theorem axioms and check the built-in positive and negative traces. To replay traces exported by the Rust protocol tests, pass `--rust-traces-dir <dir>` as CI does.

### Background I/O timeout recovery

A background write or reclaim admission/completion timeout enters a reversible recovery state separate from the terminal Region health latch. `RuntimeOptions::io_recovery_timeout` defaults to `None` (until completion or close); `Some(duration)` bounds the additional wait and `Some(Duration::ZERO)` disables recovery. Each affected worker holds a `BackgroundIoAttempt` through validation and publication. A shared pending count fences new foreground fills until all attempts succeed; reads and deletes remain independent, and previously accepted work may finish. The snapshot reports `CacheHealth::Recovering` unless a draining or terminal state takes precedence. Workers use fixed one-second admission/completion checks anchored to the original deadline for finite budgets. Only unsubmitted operations returned by admission can be retried. Issued requests retain their worker, slot, buffer, staging span, and Region until completion. No new queue or worker is introduced, and memory remains bounded regardless of recovery duration.

`cache_io_recovery_started` and `cache_io_recovery_completed` log transitions into recovery and out of it after all affected operations pass validation and publication. Failed attempts never lower the admission fence. Actual I/O errors, invalid completions, and finite-budget exhaustion retain the terminal failure policy without retrying completed I/O failures. Closing or a background worker failure stops recovery, observed within one polling interval; normal cancellation then preserves the unfenced-write boundary and prevents unsafe CLEAN publication. Close starts this interruption before waiting for mutation quiescence, including reclaim reinsertion. Drain remains a completion fence and may wait indefinitely in unlimited recovery mode.
