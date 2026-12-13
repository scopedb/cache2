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
use std::io;

use cache2::Cache;
use cache2::CacheConfig;
use cache2::CacheDependencies;
use cache2::RuntimeOptions;
use cache2::StorageOptions;
use logforth::append::Filtered;
use logforth::append::Stderr;
use logforth::filter::rustlog::RustLogFilterBuilder;
use logforth::layout::json::JsonLayout;

#[tokio::main(flavor = "multi_thread")]
async fn main() -> io::Result<()> {
    let path = env::args_os().nth(1).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: logforth <cache-data-path>",
        )
    })?;
    let mut storage_options = StorageOptions::new(5 * 4096);
    storage_options.region_size_bytes = 4096;
    let storage = storage_options.build()?;
    let config = CacheConfig::new(storage, RuntimeOptions::default())?;
    let filter = RustLogFilterBuilder::from_default_env()
        .map_err(io::Error::other)?
        .build();
    let logger = logforth::builder()
        .append(Filtered::new(Stderr::new().layout(JsonLayout::new())).filter(filter))
        .build();
    let mut dependencies = CacheDependencies::default();
    dependencies.logger = logger;
    let cache = Cache::open_with_dependencies(path, config, dependencies).await?;
    cache.close_warm().await?;
    Ok(())
}
