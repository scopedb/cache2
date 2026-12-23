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

use cache2::CacheConfig;
use cache2::CachePlanSpec;
use cache2::Error;
use cache2::HostResources;
use cache2::StorageMedia;
use cache2::WorkloadProfile;

const GIB: u64 = 1024 * 1024 * 1024;
const TIB: u64 = 1024 * GIB;

fn main() -> Result<(), Error> {
    let mut spec = CachePlanSpec::new(
        10 * TIB,
        WorkloadProfile::Columnar64KiB,
        StorageMedia::LocalNvme,
    );
    spec.host_resources = Some(HostResources::new(64, Some(256 * GIB)));

    let plan = CacheConfig::plan(spec)?;
    println!("{plan}");
    Ok(())
}
