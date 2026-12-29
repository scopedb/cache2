# Error handling

A cache miss, stale hit, or eviction is a normal outcome. Public operations return `Result<T, Error>`. A cache failure can also appear as an ordinary miss, so check instance health separately from request results.

Use two checks for routine error handling.

- `error.is_retryable()` returns `true` for `Overloaded` and for `Busy` during `open`. Bound retries by the original deadline and back off between attempts. A retry is a new operation, so preserve the order of writes and deletes for the same key. A failed `close_warm` is final even when it reports `Busy`.
- `cache.snapshot()?.health.is_terminal()` returns `true` for `MissOnly` and `Failed`. Replace these instances. Check health during monitoring because a failed read can appear as an ordinary miss. An invalid key or value can fail a request while the instance remains healthy.

In either terminal state (`CacheHealth::MissOnly` or `CacheHealth::Failed`), new valid mutations return `ErrorKind::Unavailable`. Replace the instance even if reads continue to return ordinary misses.

For diagnostics, inspect the structured cause.

- `Error::kind()` is the stable, actionable C² classification.
- `Error::operation()` identifies the public operation that failed.
- `Error::as_io_error()` retains the detailed cause, standard I/O kind, raw OS code, and source chain.

Display text is intended for people and logs. Do not parse it or use it as a metric label; use `ErrorKind::as_str()` and `ErrorOperation::as_str()` instead. Both enums are non-exhaustive, so external matches must include a wildcard.

## Handling request pressure

`Overloaded` is an expected result of bounded admission. A lookaside-cache caller should normally continue through its authoritative data path or perform a bounded retry rather than fail the application request.

```rust
use cache2::{Cache, Error};

fn cache_value(cache: &Cache, key: &[u8], value: &[u8]) -> Result<(), Error> {
    match cache.put(key, value) {
        Ok(_) => Ok(()),
        Err(error) if error.is_retryable() => Ok(()), // Skip this optional fill.
        Err(error) => Err(error),
    }
}
```

For `put`, `put_l2`, and `delete`, `Overloaded` means the cache did not accept the request. Limited write capacity, managed-memory pressure, or a concurrent `drain()` can cause this result. A system allocation failure while copying the input returns `ResourceExhausted`. Once a request is accepted, a later background failure can surface through instance health or `drain()`.

With immediate read admission, read-pool or buffer pressure returns `Ok(None)`. With waiting enabled, queue saturation, buffer pressure and deadline expiry return `ErrorKind::Overloaded`. Reads wait only for execution slots. Buffer pressure can cause immediate overload even for staged values. Check `cache.config().runtime().read_admission` after automatic sizing. The [`RuntimeOptions::high_hit_rate()` preset](CONFIGURATION.md#hit-rate-oriented) enables waiting. Its optional second read after Region reuse requires immediate capacity and can also return overload. Bound application retries against the full request deadline.

With `FillControlOptions::Adaptive`, a controller pause rejects new fills with `ErrorKind::Overloaded`. Check `CacheSnapshot::fill_control` for pauses. Reads and deletions bypass fill control but remain subject to their own capacity limits.

## Classifications

| `ErrorKind`         | Meaning                                                                                 | Usual response                                                                                        |
| ------------------- | --------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| `InvalidInput`      | A configuration, file path, key, or value is invalid.                                   | Fix the input before retrying.                                                                        |
| `Unsupported`       | The selected I/O engine, mode, or platform capability is unavailable.                   | Select a supported configuration or build target; inspect the I/O source for the missing requirement. |
| `Busy`              | `open` or `close_warm` encountered a file ownership conflict.                           | Resolve the conflict before opening the cache again.                                                  |
| `Overloaded`        | A bounded request-path slot, queue, buffer, or deadline is exhausted.                   | Fall through to the authoritative path or retry with a bound.                                         |
| `ResourceExhausted` | A required allocation or system resource is unavailable.                                | Reduce the configured footprint or provide more resources.                                            |
| `Unavailable`       | The runtime, worker, or required service has stopped or was interrupted.                | Stop using this cache instance and reopen or replace it.                                              |
| `CorruptData`       | Cache data or internal structure failed validation.                                     | Treat the cache as disposable; inspect logs/device health and reopen it.                              |
| `Io`                | A filesystem or device operation failed.                                                | Inspect `io_kind()`, `raw_os_error()`, and the source chain.                                          |
| `Internal`          | A worker, synchronization primitive, or internal invariant failed without an OS error.  | Record diagnostics and replace the cache instance.                                                    |

Error classification depends on the operation. A file lock conflict during `open` is `Busy`. Temporary pressure during a mutation or a read admission timeout is `Overloaded`. A read that cannot reserve a buffer returns a miss with immediate admission or `Overloaded` with waiting enabled. A device completion timeout reported by `drain` or close is `Io`.

## Operation context

`ErrorOperation` identifies which operation failed. `CacheConfig::new` and `CacheConfig::plan` share `BuildConfig`. Both open methods share `Open`. `io_pressure`, `snapshot`, and `stats_snapshot` share `Snapshot`. Only `detailed_snapshot` uses `DetailedSnapshot`. Disk and memory queries on validated configurations are infallible.

```rust
use cache2::{Error, ErrorKind, ErrorOperation};

fn record(error: &Error) {
    let kind = error.kind();
    let operation = error.operation();
    eprintln!(
        "cache operation={} outcome={} io_kind={:?} os_error={:?}",
        operation.as_str(),
        kind.as_str(),
        error.io_kind(),
        error.raw_os_error(),
    );

    match (operation, kind) {
        (ErrorOperation::Open, ErrorKind::Busy) => {
            // Another process or cache instance owns the files.
        }
        (_, ErrorKind::Overloaded) => {
            // Apply the caller's bounded overload policy.
        }
        _ => {}
    }
}
```

Keys and values are intentionally absent from errors and their display text so that diagnostics do not leak cache contents.

## Standard I/O interoperability

Existing functions that return `std::io::Result` can continue to use `?` on a C² result. `From<cache2::Error> for std::io::Error` returns the original I/O error, preserving its raw OS code and source chain. The conversion discards the C² operation and classification:

```rust
use cache2::Cache;

async fn flush_cache(cache: Cache) -> std::io::Result<()> {
    cache.close_warm().await?;
    Ok(())
}
```

`Error::into_io_error()` performs the same lossless conversion explicitly. Use `Error::into_io_error_with_context()` when retaining the C² operation and classification in the source chain is more important. That contextual wrapper keeps the original I/O kind, but its outer `raw_os_error()` is `None`; the wrapped `cache2::Error` still exposes the original code.

## Configuration and open failures

`StorageOptions::build` reports `BuildStorage`. Both `CacheConfig::plan` and `CacheConfig::new` report `BuildConfig`. Correct invalid options or an insufficient managed-memory limit before trying again.

A plan that fits a new cache can still return `Open` with `InvalidInput` when the saved layout exceeds the new disk or memory budget, or a saved Region cannot hold the requested average or maximum record. The clean image remains available. Retry with suitable inputs. Use an explicit layout through `CacheConfig::new` only if replacing incompatible contents is acceptable.

`Cache::open` and `Cache::open_with_handle` report `Open`. A compatible clean image remains available if metadata validation runs out of memory, including when changing append shards. Other setup failures such as index mapping, handle acquisition, or worker startup also preserve the image. For `ResourceExhausted`, `is_retryable()` returns `false`. Correct the resource problem before opening the same files again. A failed session-state write or sync can still cause a cold start. Check `Cache::startup_mode()` after reopening.

An unrecognized nonzero file at the data path or any of its `.state`, `.image`, and `.image.next` paths causes `InvalidInput` before any cache file is created, truncated, or removed. A conflicting owner causes `Busy`. If a new file occupies a reserved image path after open, `close_warm` reports `Busy` and leaves that file in place. Check ownership of all four paths before reopening.

## Transient background timeouts

A background write or reclaim timeout enters `CacheHealth::Recovering` instead of failing the cache immediately: new fills return `ErrorKind::Overloaded` while reads and deletes continue, and fills resume after the timed-out background operations finish. `RuntimeOptions::io_recovery_timeout` defaults to `None` (wait until completion or close); set `Some(duration)` to limit the additional recovery wait, or `Some(Duration::ZERO)` to cancel immediately. Finite-budget exhaustion, actual I/O errors, and invalid completions remain terminal failures.
