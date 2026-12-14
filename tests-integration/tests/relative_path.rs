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

//! This test has its own process because the working directory is process-wide.

use std::env;
use std::fs;
use std::process;

use cache2::Cache;
use cache2::StartupMode;
use tests_integration::test_config;

#[tokio::test]
async fn warm_close_keeps_the_directory_selected_at_open() {
    let original = env::current_dir().unwrap();
    let root = env::temp_dir().join(format!("cache2-relative-{}", process::id()));
    let other = root.join("other");
    fs::create_dir(&root).unwrap();
    fs::create_dir(&other).unwrap();
    env::set_current_dir(&root).unwrap();
    let first = Cache::open("cache", test_config(1)).await.unwrap();
    first.put_l2("key", "first").unwrap();

    env::set_current_dir(&other).unwrap();
    let second = Cache::open("cache", test_config(1)).await.unwrap();
    second.put_l2("key", "second").unwrap();
    second.close_warm().await.unwrap();
    first.close_warm().await.unwrap();
    env::set_current_dir(original).unwrap();

    for (dir, expected) in [(&root, "first"), (&other, "second")] {
        let cache = Cache::open(dir.join("cache"), test_config(1))
            .await
            .unwrap();
        assert_eq!(cache.startup_mode(), StartupMode::Warm);
        assert_eq!(
            cache.get("key").await.unwrap().unwrap().as_ref(),
            expected.as_bytes()
        );
        cache.close_fast().await.unwrap();
    }
    fs::remove_dir_all(root).unwrap();
}
