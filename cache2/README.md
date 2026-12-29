# C²

**A bounded RAM + SSD cache for large file chunks.**

C² (`cache2`) keeps frequently reused values in memory (L1) and batches writes to a file-backed cache (L2). Cache-owned memory, queues, and I/O concurrency have explicit bounds. Use it as disposable acceleration in front of an authoritative data source: entries may be evicted, reads may miss under pressure, and a validated hit may still be stale.

## Quick start

Add the cache and a Tokio runtime to your application:

```toml
[dependencies]
cache2 = "0.7"
tokio = { version = "1", features = ["macros", "rt-multi-thread", "time"] }
```

Start with a disk budget and a managed-memory budget. This example allows 1 GiB for all cache files and 128 MiB of managed memory. The planner chooses the Region size, index capacity, and index partitions automatically. The parent directory must exist, and the filesystem must support physical file preallocation.

Run this example in a dedicated directory. In addition to `cache.data`, reserve `cache.data.state`, `cache.data.image`, and `cache.data.image.next` for the cache.

```rust
use cache2::Cache;
use cache2::CacheConfig;
use cache2::Error;
use cache2::SizingOptions;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let sizing = SizingOptions::new(1 << 30, 128 << 20);
    let config = CacheConfig::plan(sizing)?;
    let cache = Cache::open("cache.data", config).await?;

    // Fill with bytes already obtained from the authoritative source.
    match cache.put(b"chunk:42", b"cached bytes") {
        Ok(_) => {}
        Err(error) if error.is_retryable() => {
            // Skip this optional fill while the cache is under pressure.
        }
        Err(error) => return Err(error),
    }

    match cache.get(b"chunk:42").await {
        Ok(Some(value)) => println!("cache hit: {} bytes", value.len()),
        Ok(None) => println!("cache miss: read from the authoritative source"),
        Err(error) if error.is_retryable() => println!("cache busy: read from the source"),
        Err(error) => return Err(error),
    }

    cache.close_warm().await
}
```

`Cache::open` uses the current Tokio runtime, which must have time enabled and outlive the cache. Use `Cache::open_with_handle` to select another runtime. Share an open cache through `Arc<Cache>`.

If you know the average value size, pass the updated options to the planner with `CacheConfig::plan(sizing.avg_value_bytes(bytes))?`. After a warm close, you can change memory and concurrency without resizing the saved Regions or index. Inspect `cache.config()` for the actual layout and runtime settings.

## Integration contract

- Keys and values are bytes. Keys may be at most 4 KiB, and each encoded key/value record must fit in one Region. Use keys that identify the version of the source data when freshness matters.
- Misses, eviction, L1 bypass, and overload are normal cache outcomes. Keep the authoritative path available. Use `error.is_retryable()` for bounded retries and `snapshot.health.is_terminal()` to decide when to replace the cache. See [Error handling](ERRORS.md).
- When the source is expensive, try [`RuntimeOptions::high_hit_rate()`](CONFIGURATION.md#hit-rate-oriented). It enables extra bounded work and a short L2 queue. Handle explicit overload and measure end-to-end latency.
- `put` and `put_l2` stage writes for L2. Only `put` attempts L1 admission on write. A read can hit a staged value without disk I/O even with L1 disabled. This counts as an L2 hit and can promote the value to L1 when enabled. `drain` waits for writes and L2 index publication. It provides no crash durability.
- `close_warm` publishes a clean recovery image. `close_fast`, drop, and an unclean exit make the next open a cold start. Prefer explicit async close because drop can block. See [Operating a cache](OPERATIONS.md#shutdown-and-restart).
- Configuration construction performs no file access and needs no runtime. Use `CacheConfig::plan(SizingOptions)` for deterministic sizing from explicit disk and memory budgets, or inspect `StorageLayout::peak_disk_bytes()` and `CacheConfig::minimum_memory_bytes()` before opening and leave memory headroom for concurrent reads and retained values. See [Configuration](CONFIGURATION.md).

## Platform support

C² requires Rust 1.98.0 and supports 64-bit Linux, macOS, and Windows. `SizingOptions::new` selects Direct I/O on Linux and buffered I/O elsewhere. `RuntimeOptions::default()` selects buffered I/O on every platform. Both use the POSIX engine by default. The experimental Linux io_uring backend requires both the `io-uring` feature and `IoEngineOptions::IoUring`. On Windows, cold and warm index storage are heap-backed. See [I/O engine and mode](CONFIGURATION.md#io-engine-and-mode) for platform requirements.

## Formal verification

Core Format v2 invariants are mechanized in Lean 4 under `formal/` in the repository (`Cache2Protocol`, 7 theorems with zero `sorry` and zero custom axioms, plus an executable trace verifier replaying 28 exported Rust execution traces and 5 negative counterexamples in CI).

## Reference benchmarks (v0.7.0)

Evaluated on an AWS `i8g.4xlarge` local Nitro SSD Gen 3 NVMe (16 vCPU Graviton4, 128 GiB RAM, XFS, Direct I/O, checksums enabled, `jemalloc`, `L1 = 4 GiB`, `fill = 0.95`, 16 threads, 120 s `90% GET / 10% PUT`, `1.25x` Feistel-permuted Zipf `s = 0.9`, `0` corrupt payloads):

| Tier             | Populate MiB/s | Steady QPS | Hit Rate | L2 Read Amp | GET p50 / p99 / p999 (µs) | Steady / Peak RSS (MiB) | Warm Reopen (Retention) |
| ---------------- | -------------: | ---------: | -------: | ----------: | ------------------------: | ----------------------: | ----------------------: |
| 1 TiB / 64 KiB   |        3,028.6 |    141,235 |   85.63% |      1.067x |             1 / 593 / 815 |           4,973 / 4,973 |         20.8 ms (88.9%) |
| 500 GiB / 64 KiB |        3,037.4 |    154,811 |   85.52% |      1.074x |             1 / 592 / 811 |           4,833 / 4,833 |         19.0 ms (77.2%) |
| 500 GiB / 16 KiB |        3,215.0 |    280,989 |   87.40% |      1.319x |             1 / 308 / 560 |           6,029 / 6,029 |         22.8 ms (94.5%) |

See [Validation](BENCHMARK.md#reference-evaluation-aws-i8g4xlarge-local-nitro-nvme) for full workload parameters, comparison context, and the 16-thread lock-free volatile lookup microbenchmark.

## Next steps

| Task                         | Guide                                                                                    |
| ---------------------------- | ---------------------------------------------------------------------------------------- |
| Budget and tune a cache      | [Configuration](CONFIGURATION.md) — storage, memory, concurrency, and workload profiles. |
| Deploy and operate           | [Operating a cache](OPERATIONS.md) — shutdown, recovery, metrics, and logs.              |
| Handle errors                | [Error handling](ERRORS.md) — overload, diagnostics, and standard I/O interoperability.  |
| Look up public contracts     | [API reference](https://docs.rs/cache2) — types, methods, and examples.                  |
| Understand design invariants | [Architecture](ARCHITECTURE.md) — request paths, reclamation, and persistence.           |
| Qualify a workload and host  | [Validation](BENCHMARK.md) — benchmark methodology and Linux NVMe qualification.         |

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
