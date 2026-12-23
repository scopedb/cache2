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

//! Pure-standard-library host and container resource detection.

use std::fmt;
#[cfg(target_os = "linux")]
use std::fs;
use std::num::NonZeroUsize;
#[cfg(target_os = "linux")]
use std::path::Path;
#[cfg(target_os = "linux")]
use std::path::PathBuf;
use std::thread;

#[cfg(any(target_os = "linux", test))]
const CGROUP_MEMORY_UNLIMITED_SENTINEL: u64 = 1_u64 << 60;

/// Detected or explicitly supplied host and container resource limits.
///
/// On Linux, [`Self::detect`] inspects cgroup v2 (`/sys/fs/cgroup/cpu.max`,
/// `/sys/fs/cgroup/memory.max`) and cgroup v1 (`cpu.cfs_quota_us` /
/// `cpu.cfs_period_us`, `memory.limit_in_bytes`), clamping against
/// [`std::thread::available_parallelism`] and `/proc/meminfo` (`MemTotal`).
///
/// On non-Linux platforms, [`Self::detect`] reports
/// [`std::thread::available_parallelism`] for CPU cores and `None` for total
/// memory without using `unsafe` or external dependencies.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct HostResources {
    cpu_cores: usize,
    total_memory_bytes: Option<u64>,
}

impl HostResources {
    /// Constructs an explicit resource snapshot for deterministic planning or
    /// tests.
    ///
    /// A `cpu_cores` value of `0` is normalized to `1`.
    pub const fn new(cpu_cores: usize, total_memory_bytes: Option<u64>) -> Self {
        let cpu_cores = if cpu_cores == 0 { 1 } else { cpu_cores };
        Self {
            cpu_cores,
            total_memory_bytes,
        }
    }

    /// Probes the current host and container resource limits.
    pub fn detect() -> Self {
        let host_cpus = thread::available_parallelism()
            .map(NonZeroUsize::get)
            .unwrap_or(1)
            .max(1);

        #[cfg(target_os = "linux")]
        {
            let proc_cgroup = fs::read_to_string("/proc/self/cgroup").ok();
            let cgroup_cpus = detect_linux_cgroup_cpus(proc_cgroup.as_deref());
            let cpu_cores = match cgroup_cpus {
                Some(limit) => host_cpus.min(limit).max(1),
                None => host_cpus,
            };

            let host_mem = fs::read_to_string("/proc/meminfo")
                .ok()
                .and_then(|content| parse_proc_meminfo_total(&content));
            let cgroup_mem = detect_linux_cgroup_memory(proc_cgroup.as_deref());
            let total_memory_bytes = match (host_mem, cgroup_mem) {
                (Some(host), Some(cg)) => Some(host.min(cg)),
                (Some(host), None) => Some(host),
                (None, Some(cg)) => Some(cg),
                (None, None) => None,
            };
            Self {
                cpu_cores,
                total_memory_bytes,
            }
        }

        #[cfg(not(target_os = "linux"))]
        {
            Self {
                cpu_cores: host_cpus,
                total_memory_bytes: None,
            }
        }
    }

    /// Returns the effective available CPU core count (always at least `1`).
    pub const fn cpu_cores(self) -> usize {
        self.cpu_cores
    }

    /// Returns the effective host or container memory limit in bytes, if known.
    pub const fn total_memory_bytes(self) -> Option<u64> {
        self.total_memory_bytes
    }
}

impl fmt::Display for HostResources {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.total_memory_bytes {
            Some(bytes) => write!(
                formatter,
                "{} CPU cores, {} bytes RAM",
                self.cpu_cores, bytes
            ),
            None => write!(formatter, "{} CPU cores, RAM unknown", self.cpu_cores),
        }
    }
}

#[cfg(target_os = "linux")]
fn detect_linux_cgroup_cpus(proc_cgroup: Option<&str>) -> Option<usize> {
    let v2_dirs = cgroup_v2_search_dirs(proc_cgroup);
    let mut best: Option<usize> = None;
    for dir in &v2_dirs {
        if let Ok(content) = fs::read_to_string(dir.join("cpu.max"))
            && let Some(cores) = parse_cgroup_v2_cpu_max(&content)
        {
            best = Some(best.map_or(cores, |prev| prev.min(cores)));
        }
    }
    if best.is_some() {
        return best;
    }

    for dir in cgroup_v1_search_dirs(proc_cgroup, "cpu", &["cpu", "cpu,cpuacct"]) {
        if let (Ok(quota), Ok(period)) = (
            fs::read_to_string(dir.join("cpu.cfs_quota_us")),
            fs::read_to_string(dir.join("cpu.cfs_period_us")),
        ) && let Some(cores) = parse_cgroup_v1_cpu_quota(&quota, &period)
        {
            best = Some(best.map_or(cores, |prev| prev.min(cores)));
        }
    }
    best
}

#[cfg(target_os = "linux")]
fn detect_linux_cgroup_memory(proc_cgroup: Option<&str>) -> Option<u64> {
    let v2_dirs = cgroup_v2_search_dirs(proc_cgroup);
    let mut best: Option<u64> = None;
    for dir in &v2_dirs {
        if let Ok(content) = fs::read_to_string(dir.join("memory.max"))
            && let Some(limit) = parse_cgroup_memory_limit(&content)
        {
            best = Some(best.map_or(limit, |prev| prev.min(limit)));
        }
    }
    if best.is_some() {
        return best;
    }

    for dir in cgroup_v1_search_dirs(proc_cgroup, "memory", &["memory"]) {
        if let Ok(content) = fs::read_to_string(dir.join("memory.limit_in_bytes"))
            && let Some(limit) = parse_cgroup_memory_limit(&content)
        {
            best = Some(best.map_or(limit, |prev| prev.min(limit)));
        }
    }
    best
}

#[cfg(target_os = "linux")]
fn cgroup_v2_search_dirs(proc_cgroup: Option<&str>) -> Vec<PathBuf> {
    let root = Path::new("/sys/fs/cgroup");
    let rel = proc_cgroup.and_then(parse_proc_self_cgroup_v2_path);
    hierarchy_dirs(root, rel)
}

#[cfg(target_os = "linux")]
fn cgroup_v1_search_dirs(
    proc_cgroup: Option<&str>,
    controller: &str,
    mount_names: &[&str],
) -> Vec<PathBuf> {
    let rel = proc_cgroup.and_then(|content| parse_proc_self_cgroup_v1_path(content, controller));
    let mut dirs = Vec::new();
    for mount in mount_names {
        let root = Path::new("/sys/fs/cgroup").join(mount);
        if root.exists() {
            dirs.extend(hierarchy_dirs(&root, rel));
        }
    }
    dirs
}

#[cfg(target_os = "linux")]
fn hierarchy_dirs(root: &Path, relative_path: Option<&str>) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    if let Some(rel) = relative_path {
        let trimmed = rel.trim_start_matches('/');
        if !trimmed.is_empty() && !trimmed.contains("..") {
            let mut current = root.join(trimmed);
            while current.starts_with(root) {
                dirs.push(current.clone());
                if current == root {
                    break;
                }
                if !current.pop() {
                    break;
                }
            }
            return dirs;
        }
    }
    dirs.push(root.to_path_buf());
    dirs
}

/// Parses a cgroup v2 `cpu.max` line (`"<quota> <period>"` or `"max <period>"`).
///
/// Fractional quotas round up to at least `1` core. Returns `None` for `"max"`
/// or invalid inputs.
#[cfg(any(target_os = "linux", test))]
fn parse_cgroup_v2_cpu_max(content: &str) -> Option<usize> {
    let mut parts = content.split_whitespace();
    let quota_str = parts.next()?;
    let period_str = parts.next()?;
    if quota_str == "max" {
        return None;
    }
    let quota: u64 = quota_str.parse().ok()?;
    let period: u64 = period_str.parse().ok()?;
    if quota == 0 || period == 0 {
        return None;
    }
    let cores = quota.div_ceil(period);
    Some(usize::try_from(cores).unwrap_or(usize::MAX).max(1))
}

/// Parses cgroup v1 `cpu.cfs_quota_us` and `cpu.cfs_period_us` contents.
///
/// Negative or zero quotas mean unlimited (`None`). Fractional quotas round up
/// to at least `1` core.
#[cfg(any(target_os = "linux", test))]
fn parse_cgroup_v1_cpu_quota(quota_content: &str, period_content: &str) -> Option<usize> {
    let quota: i64 = quota_content.trim().parse().ok()?;
    if quota <= 0 {
        return None;
    }
    let period: u64 = period_content.trim().parse().ok()?;
    if period == 0 {
        return None;
    }
    let cores = (quota as u64).div_ceil(period);
    Some(usize::try_from(cores).unwrap_or(usize::MAX).max(1))
}

/// Parses a cgroup v2 `memory.max` or cgroup v1 `memory.limit_in_bytes` value.
///
/// Returns `None` for `"max"`, zero, huge kernel sentinel values
/// (`>= 1 << 60`), or malformed input.
#[cfg(any(target_os = "linux", test))]
fn parse_cgroup_memory_limit(content: &str) -> Option<u64> {
    let trimmed = content.trim();
    if trimmed.is_empty() || trimmed == "max" {
        return None;
    }
    let limit: u64 = trimmed.parse().ok()?;
    if limit == 0 || limit >= CGROUP_MEMORY_UNLIMITED_SENTINEL {
        return None;
    }
    Some(limit)
}

/// Parses `MemTotal` in bytes from Linux `/proc/meminfo`.
#[cfg(any(target_os = "linux", test))]
fn parse_proc_meminfo_total(content: &str) -> Option<u64> {
    for line in content.lines() {
        let Some(rest) = line.strip_prefix("MemTotal:") else {
            continue;
        };
        let mut parts = rest.split_whitespace();
        let amount: u64 = parts.next()?.parse().ok()?;
        if amount == 0 {
            return None;
        }
        let multiplier = match parts.next() {
            None | Some("B") => 1_u64,
            Some("kB") => 1024_u64,
            Some("mB") => 1024_u64 * 1024,
            Some("gB") => 1024_u64 * 1024 * 1024,
            Some(_) => return None,
        };
        return amount.checked_mul(multiplier);
    }
    None
}

/// Extracts the unified cgroup v2 hierarchy path from `/proc/self/cgroup`.
#[cfg(any(target_os = "linux", test))]
fn parse_proc_self_cgroup_v2_path(content: &str) -> Option<&str> {
    for line in content.lines() {
        if let Some(path) = line.strip_prefix("0::") {
            return Some(path.trim());
        }
    }
    None
}

/// Extracts a cgroup v1 controller path from `/proc/self/cgroup`.
#[cfg(any(target_os = "linux", test))]
fn parse_proc_self_cgroup_v1_path<'a>(content: &'a str, controller: &str) -> Option<&'a str> {
    for line in content.lines() {
        let mut fields = line.splitn(3, ':');
        let (Some(_id), Some(controllers), Some(path)) =
            (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if controllers.split(',').any(|entry| entry == controller) {
            return Some(path.trim());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_resources_new_clamps_zero_cores_and_detect_succeeds() {
        let clamped = HostResources::new(0, Some(512 << 20));
        assert_eq!(clamped.cpu_cores(), 1);
        assert_eq!(clamped.total_memory_bytes(), Some(512 << 20));

        let detected = HostResources::detect();
        assert!(detected.cpu_cores() >= 1);
        #[cfg(target_os = "linux")]
        assert!(detected.total_memory_bytes().is_some_and(|ram| ram > 0));
    }

    #[test]
    fn cgroup_v2_cpu_max_handles_normal_max_fractional_and_malformed() {
        assert_eq!(parse_cgroup_v2_cpu_max("400000 100000\n"), Some(4));
        assert_eq!(parse_cgroup_v2_cpu_max("250000 100000\n"), Some(3));
        assert_eq!(parse_cgroup_v2_cpu_max("50000 100000\n"), Some(1));
        assert_eq!(parse_cgroup_v2_cpu_max("1 100000\n"), Some(1));
        assert_eq!(parse_cgroup_v2_cpu_max("6400000 100000\n"), Some(64));
        assert_eq!(parse_cgroup_v2_cpu_max("max 100000\n"), None);
        assert_eq!(parse_cgroup_v2_cpu_max("0 100000\n"), None);
        assert_eq!(parse_cgroup_v2_cpu_max("100000 0\n"), None);
        assert_eq!(parse_cgroup_v2_cpu_max("garbage"), None);
        assert_eq!(parse_cgroup_v2_cpu_max(""), None);
    }

    #[test]
    fn cgroup_v1_cpu_quota_handles_normal_unlimited_fractional_and_malformed() {
        assert_eq!(parse_cgroup_v1_cpu_quota("200000\n", "100000\n"), Some(2));
        assert_eq!(parse_cgroup_v1_cpu_quota("150000\n", "100000\n"), Some(2));
        assert_eq!(parse_cgroup_v1_cpu_quota("25000\n", "100000\n"), Some(1));
        assert_eq!(parse_cgroup_v1_cpu_quota("-1\n", "100000\n"), None);
        assert_eq!(parse_cgroup_v1_cpu_quota("0\n", "100000\n"), None);
        assert_eq!(parse_cgroup_v1_cpu_quota("200000\n", "0\n"), None);
        assert_eq!(parse_cgroup_v1_cpu_quota("abc", "100000"), None);
    }

    #[test]
    fn cgroup_memory_limit_handles_valid_max_sentinel_and_malformed() {
        assert_eq!(parse_cgroup_memory_limit("536870912\n"), Some(512 << 20));
        assert_eq!(parse_cgroup_memory_limit("274877906944\n"), Some(256 << 30));
        assert_eq!(parse_cgroup_memory_limit("max\n"), None);
        assert_eq!(parse_cgroup_memory_limit("0\n"), None);
        // Classic cgroup v1 "unlimited" sentinel: i64::MAX & !4095
        assert_eq!(parse_cgroup_memory_limit("9223372036854771712\n"), None);
        assert_eq!(
            parse_cgroup_memory_limit(&CGROUP_MEMORY_UNLIMITED_SENTINEL.to_string()),
            None
        );
        assert_eq!(parse_cgroup_memory_limit("-1\n"), None);
        assert_eq!(parse_cgroup_memory_limit("not-a-number"), None);
        assert_eq!(parse_cgroup_memory_limit(""), None);
    }

    #[test]
    fn proc_meminfo_and_cgroup_paths_parse_cleanly() {
        let meminfo = "\
MemTotal:       268435456 kB
MemFree:        123456789 kB
";
        assert_eq!(parse_proc_meminfo_total(meminfo), Some(256_u64 << 30));
        assert_eq!(parse_proc_meminfo_total("MemFree: 100 kB\n"), None);
        assert_eq!(parse_proc_meminfo_total("MemTotal: 0 kB\n"), None);

        let v2_cgroup = "0::/kubepods.slice/kubepods-burstable.slice/pod123\n";
        assert_eq!(
            parse_proc_self_cgroup_v2_path(v2_cgroup),
            Some("/kubepods.slice/kubepods-burstable.slice/pod123")
        );

        let v1_cgroup = "\nmalformed-line-without-colons\nonly:two\n11:memory:/docker/abc123\n5:cpu,cpuacct:/docker/abc123\n";
        assert_eq!(
            parse_proc_self_cgroup_v1_path(v1_cgroup, "memory"),
            Some("/docker/abc123")
        );
        assert_eq!(
            parse_proc_self_cgroup_v1_path(v1_cgroup, "cpu"),
            Some("/docker/abc123")
        );
        assert_eq!(parse_proc_self_cgroup_v1_path(v1_cgroup, "blkio"), None);
    }
}
