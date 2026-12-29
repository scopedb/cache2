# C²

**A bounded RAM + SSD cache for large file chunks.**

C² (`cache2`) provides disposable acceleration in front of an authoritative data source. It combines a sharded in-memory cache with batched SSD writes, a fixed-size L2 index, and independent read, write, and reclaim I/O capacity. Cache-owned memory and request admission have explicit bounds.

A validated hit may be stale, and pressure may produce a miss or overload. Use versioned keys when freshness matters and keep the authoritative path available.

## Getting started

```toml
[dependencies]
cache2 = "0.7"
tokio = { version = "1", features = ["macros", "rt-multi-thread", "time"] }
```

Start with the [integration example](cache2/README.md#quick-start) or the [crate documentation](https://docs.rs/cache2). Both cover opening a cache, filling and reading values, and shutting down. C² requires Rust 1.98.0 and supports 64-bit Linux, macOS, and Windows. Automatic sizing selects Direct I/O on Linux and buffered I/O elsewhere. See [I/O options](cache2/CONFIGURATION.md#io-engine-and-mode) for manual settings and experimental io_uring support.

## Documentation

| I want to…                            | Read                                                                                 |
| ------------------------------------- | ------------------------------------------------------------------------------------ |
| Integrate a cache                     | [Getting started](cache2/README.md) — example, cache semantics, and runtime binding. |
| Size storage, memory, and concurrency | [Configuration](cache2/CONFIGURATION.md) — budgets, interactions, and tuning.        |
| Deploy, restart, and monitor          | [Operating a cache](cache2/OPERATIONS.md) — lifecycle, health, metrics, and logs.    |
| Handle pressure and failures          | [Error handling](cache2/ERRORS.md) — classifications, policies, and diagnostics.     |
| Look up a type or method              | [API reference](https://docs.rs/cache2) — contracts and examples.                    |
| Understand the implementation         | [Architecture](cache2/ARCHITECTURE.md) — data structures and invariants.             |
| Qualify performance                   | [Validation](cache2/BENCHMARK.md) — workloads and Linux NVMe qualification.          |
| Upgrade a deployment                  | [Changelog](CHANGELOG.md) — release changes and migration guidance.                  |

The guides live with the library so that they are also available in its published source package. The API reference includes a self-contained introduction and links to the relevant public contracts.

## Formal verification

Core Format v2 invariants live in the Lean 4 `Cache2Protocol` suite under [`formal/`](formal/), proving seven theorems with zero `sorry` and zero custom axioms (two-ended Region/footer packing disjointness and 4 KiB page alignment at `>= 64 KiB`, zero read holes across MemTable seal and index publication, monotonic writes and delete-barrier non-resurrection plus an explicit unguarded-reinsert counterexample, ABA-free generation checks and zero-cold-I/O reclaim, five-state Region pool conservation and reclaim liveness, and dual-slot crash safety with foreign-file protection). Run `./formal/verify.sh` to check all theorems, axiom footprints, built-in valid/negative traces, and exported Rust execution traces (28 traces verified in CI).

## Reference benchmarks (v0.7.0)

Evaluated on an AWS `i8g.4xlarge` (Graviton4 16 vCPU, 128 GiB RAM, single 3.75 TB Nitro SSD Gen 3 XFS, Direct I/O, checksums enabled, `jemalloc`, `L1 = 4 GiB`, `fill = 0.95`, 16 threads, 120 s `90% GET / 10% PUT` over a `1.25x` 6-round Feistel-permuted Zipf `s = 0.9` keyspace, `0` corrupt payloads across all runs):

| Tier             | Populate MiB/s | Steady QPS | Hit Rate | L2 Read Amp | GET p50 / p99 / p999 (µs) | Steady / Peak RSS (MiB) | Warm Reopen (Retention) |
| ---------------- | -------------: | ---------: | -------: | ----------: | ------------------------: | ----------------------: | ----------------------: |
| 1 TiB / 64 KiB   |        3,028.6 |    141,235 |   85.63% |      1.067x |             1 / 593 / 815 |           4,973 / 4,973 |         20.8 ms (88.9%) |
| 500 GiB / 64 KiB |        3,037.4 |    154,811 |   85.52% |      1.074x |             1 / 592 / 811 |           4,833 / 4,833 |         19.0 ms (77.2%) |
| 500 GiB / 16 KiB |        3,215.0 |    280,989 |   87.40% |      1.319x |             1 / 308 / 560 |           6,029 / 6,029 |         22.8 ms (94.5%) |

See [Validation](cache2/BENCHMARK.md#reference-evaluation-aws-i8g4xlarge-local-nitro-nvme) for full engine configurations, cross-engine comparison numbers, tested revision details, and the 16-thread lock-free volatile lookup microbenchmark.

## Development

The workspace separates the publishable library, integration tests, benchmarks, examples, and repository tooling. See [Contributing](CONTRIBUTING.md) for setup and workflows.

```sh
cargo x check
cargo x test
cargo x lint
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
