// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! CPU capacity, memory budgets and thread sizing bounded by container limits.

use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

/// Rounded up: a zero-thread pool deadlocks.
pub fn available_cores() -> NonZeroUsize {
    cgroup_quota()
        .or_else(|| std::thread::available_parallelism().ok())
        .unwrap_or(NonZeroUsize::MIN)
}

pub fn default_max_in_flight_file_uploads() -> usize {
    available_cores().get().saturating_mul(10)
}

pub fn writer_io_threads() -> Result<NonZeroUsize, String> {
    thread_count("SPURDB_WRITER_NUM_IO_THREADS")
}

fn thread_count(variable: &str) -> Result<NonZeroUsize, String> {
    match std::env::var(variable) {
        Ok(value) => value
            .trim()
            .parse::<NonZeroUsize>()
            .map_err(|_| format!("{variable} must be a positive integer, got {value:?}")),
        Err(std::env::VarError::NotPresent) => Ok(available_cores()),
        Err(error) => Err(format!("{variable}: {error}")),
    }
}

pub fn check_env() -> Result<(), String> {
    writer_io_threads()?;
    Ok(())
}

fn cgroup_quota() -> Option<NonZeroUsize> {
    v2_quota().or_else(v1_quota)
}

fn v2_quota() -> Option<NonZeroUsize> {
    let raw = std::fs::read_to_string("/sys/fs/cgroup/cpu.max").ok()?;
    parse_v2(&raw)
}

fn v1_quota() -> Option<NonZeroUsize> {
    let quota = read_i64("/sys/fs/cgroup/cpu/cpu.cfs_quota_us")?;
    let period = read_i64("/sys/fs/cgroup/cpu/cpu.cfs_period_us")?;
    cores_from(quota, period)
}

fn read_i64(path: &str) -> Option<i64> {
    std::fs::read_to_string(path).ok()?.trim().parse().ok()
}

fn parse_v2(raw: &str) -> Option<NonZeroUsize> {
    let mut parts = raw.split_whitespace();
    let quota = parts.next()?;
    let period: i64 = parts.next()?.parse().ok()?;
    if quota == "max" {
        return None;
    }
    cores_from(quota.parse().ok()?, period)
}

fn cores_from(quota: i64, period: i64) -> Option<NonZeroUsize> {
    if quota <= 0 || period <= 0 {
        return None;
    }
    let cores = (quota as u64).div_ceil(period as u64);
    NonZeroUsize::new(cores as usize)
}

/// Ten percent of physical RAM, bounded by Linux cgroup limits.
pub fn default_byte_budget() -> usize {
    let host = physical_bytes();
    let limits = cgroup_limits();
    budget(host, &limits).unwrap_or_else(|| {
        tracing::warn!("memory capacity unavailable; using a 256 MiB byte budget");
        256 * 1024 * 1024
    })
}

fn budget(host: Option<u64>, limits: &[u64]) -> Option<usize> {
    let capacity = host
        .into_iter()
        .chain(limits.iter().copied())
        .filter(|n| *n > 0)
        .min()?;
    usize::try_from((capacity / 10).max(1)).ok()
}

#[cfg(unix)]
fn physical_bytes() -> Option<u64> {
    // sysconf takes no pointers and reports failures with a negative result.
    let pages = unsafe { libc::sysconf(libc::_SC_PHYS_PAGES) };
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if pages <= 0 || page_size <= 0 {
        return None;
    }
    (pages as u64).checked_mul(page_size as u64)
}

#[cfg(not(unix))]
fn physical_bytes() -> Option<u64> {
    None
}

fn cgroup_limits() -> Vec<u64> {
    let membership = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    let mounts = std::fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
    limit_paths(&membership, &mounts)
        .iter()
        .filter_map(|p| std::fs::read_to_string(p).ok()?.trim().parse().ok())
        .collect()
}

fn limit_paths(membership: &str, mounts: &str) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    for line in mounts.lines() {
        let Some((mount, fs)) = line.split_once(" - ") else {
            continue;
        };
        let fields: Vec<_> = mount.split_whitespace().collect();
        let fs: Vec<_> = fs.split_whitespace().collect();
        if fields.len() < 5 || fs.len() < 3 {
            continue;
        }
        let (controller, file) = match fs[0] {
            "cgroup2" => ("", "memory.max"),
            "cgroup" if fs[2].split(',').any(|s| s == "memory") => {
                ("memory", "memory.limit_in_bytes")
            }
            _ => continue,
        };
        let root = unescape_mount(fields[3]);
        let mountpoint = PathBuf::from(unescape_mount(fields[4]));
        // The mount root can impose a tighter limit than the process's own group.
        paths.push(mountpoint.join(file));
        for group in membership.lines() {
            let parts: Vec<_> = group.splitn(3, ':').collect();
            if parts.len() != 3 || !parts[1].split(',').any(|s| s == controller) {
                continue;
            }
            let Ok(relative) = Path::new(parts[2]).strip_prefix(&root) else {
                continue;
            };
            if relative
                .components()
                .any(|c| !matches!(c, std::path::Component::Normal(_)))
            {
                continue;
            }
            let mut current = mountpoint.join(relative);
            while current.starts_with(&mountpoint) {
                paths.push(current.join(file));
                if current == mountpoint || !current.pop() {
                    break;
                }
            }
        }
    }
    paths
}

fn unescape_mount(raw: &str) -> String {
    raw.replace("\\040", " ")
        .replace("\\011", "\t")
        .replace("\\012", "\n")
        .replace("\\134", "\\")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v2_exact_cores() {
        assert_eq!(parse_v2("400000 100000").unwrap().get(), 4);
    }

    #[test]
    fn v2_unlimited_falls_through() {
        assert!(parse_v2("max 100000").is_none());
    }

    #[test]
    fn fractional_quota_rounds_up_not_to_zero() {
        assert_eq!(parse_v2("50000 100000").unwrap().get(), 1);
        assert_eq!(parse_v2("450000 100000").unwrap().get(), 5);
    }

    #[test]
    fn v1_unlimited_is_none() {
        assert!(cores_from(-1, 100_000).is_none());
    }

    #[test]
    fn garbage_does_not_panic() {
        assert!(parse_v2("").is_none());
        assert!(parse_v2("notanumber 100000").is_none());
        assert!(parse_v2("400000").is_none());
        assert!(cores_from(400_000, 0).is_none());
    }

    #[test]
    fn available_cores_is_always_positive() {
        assert!(available_cores().get() >= 1);
    }

    #[test]
    fn budgets_follow_the_smallest_capacity() {
        let gib = 1024 * 1024 * 1024;
        assert_eq!(budget(Some(16 * gib), &[]), Some((16 * gib / 10) as usize));
        assert_eq!(
            budget(Some(64 * gib), &[8 * gib, 16 * gib]),
            Some((8 * gib / 10) as usize)
        );
        assert_eq!(
            budget(Some(8 * gib), &[u64::MAX]),
            Some((8 * gib / 10) as usize)
        );
        assert_eq!(budget(None, &[4 * gib]), Some((4 * gib / 10) as usize));
        assert_eq!(budget(None, &[0]), None);
    }

    #[test]
    fn nested_v2_limits_include_ancestors() {
        let paths = limit_paths(
            "0::/team/writer\n",
            "1 0 0:1 / /sys/fs/cgroup rw - cgroup2 cgroup rw\n",
        );
        for group in ["", "/team", "/team/writer"] {
            assert!(paths.contains(&PathBuf::from(format!("/sys/fs/cgroup{group}/memory.max"))));
        }
    }

    #[test]
    fn v1_subtree_mounts_and_escaped_paths() {
        let paths = limit_paths(
            "3:cpu:/other\n4:memory:/team/writer\n",
            "1 0 0:1 /team /cg\\040memory rw - cgroup cgroup rw,memory\n",
        );
        assert!(paths.contains(&PathBuf::from("/cg memory/writer/memory.limit_in_bytes")));
        assert!(paths.contains(&PathBuf::from("/cg memory/memory.limit_in_bytes")));
        assert_eq!(paths.len(), 3);
    }

    #[test]
    fn namespace_root_and_unusable_membership_keep_mount_limit() {
        for group in ["0::/", "0::/../../outside", "invalid"] {
            let paths = limit_paths(group, "1 0 0:1 /host/group /cg rw - cgroup2 cgroup rw\n");
            assert!(paths.contains(&PathBuf::from("/cg/memory.max")));
            assert!(paths.iter().all(|p| p.starts_with("/cg")));
        }
    }
}
