use super::{MIB, Resources};
use std::path::{Component, Path};

fn cpu_count(list: &str) -> Option<usize> {
    list.trim()
        .split(',')
        .try_fold(0usize, |sum, span| {
            let (lo, hi) = span.split_once('-').unwrap_or((span, span));
            let n = hi.parse::<usize>().ok()?.checked_sub(lo.parse().ok()?)?;
            sum.checked_add(n.checked_add(1)?)
        })
        .filter(|n| *n > 0)
}

fn number(s: &str) -> Option<u64> {
    s.trim().parse().ok()
}

// In a cgroup namespace the path in /proc/self/cgroup may already be relative
// to the mount root. Never follow parent components outside the controller.
pub(super) fn probe(r: &mut Resources, read: &impl Fn(&Path) -> Option<String>) {
    let status = read(Path::new("/proc/self/status")).unwrap_or_default();
    if let Some(n) = status
        .lines()
        .find_map(|s| cpu_count(s.strip_prefix("Cpus_allowed_list:")?))
    {
        // sched affinity already intersects the effective cpuset. The standard
        // library may have rounded a fractional CPU quota down to an integer.
        r.cpu = n as f64;
        r.cpu_source = "affinity";
    }
    let mem = read(Path::new("/proc/meminfo")).unwrap_or_default();
    if let Some(kib) = mem
        .lines()
        .find_map(|s| number(s.strip_prefix("MemAvailable:")?.split_whitespace().next()?))
    {
        r.cap_ram(kib / 1024, "MemAvailable");
    }
    let mounts = read(Path::new("/proc/self/mountinfo")).unwrap_or_default();
    let membership = read(Path::new("/proc/self/cgroup")).unwrap_or_default();
    for line in mounts.lines() {
        let Some((fields, fs)) = line.split_once(" - ") else {
            continue;
        };
        let mut fs = fs.split_whitespace();
        let v2 = match fs.next() {
            Some("cgroup2") => true,
            Some("cgroup") => false,
            _ => continue,
        };
        let controllers = fs.nth(1).unwrap_or_default();
        let mut fields = fields.split_whitespace();
        let Some(root) = fields.nth(3) else { continue };
        let Some(mount) = fields.next() else { continue };
        let mount = mount.replace("\\040", " ");
        let mount = Path::new(&mount);
        for group in membership.lines() {
            let mut parts = group.splitn(3, ':');
            parts.next();
            let (Some(names), Some(path)) = (parts.next(), parts.next()) else {
                continue;
            };
            if v2 != names.is_empty()
                || (!v2
                    && !names
                        .split(',')
                        .any(|n| controllers.split(',').any(|c| c == n)))
            {
                continue;
            }
            let path = Path::new(path);
            let rel = path
                .strip_prefix(root.replace("\\040", " "))
                .or_else(|_| path.strip_prefix("/"))
                .unwrap_or(Path::new(""));
            let leaf = if rel.components().all(|c| matches!(c, Component::Normal(_))) {
                mount.join(rel)
            } else {
                mount.to_owned()
            };
            for dir in leaf.ancestors().take_while(|d| d.starts_with(mount)) {
                let get = |name: &str| read(&dir.join(name));
                let value = |name: &str| number(&get(name)?);
                if let Some(n) = get(if v2 {
                    "cpuset.cpus.effective"
                } else {
                    "cpuset.cpus"
                })
                .and_then(|s| cpu_count(&s))
                {
                    r.cap_cpu(n as f64, "cpuset");
                }
                let quota = if v2 {
                    get("cpu.max").and_then(|s| {
                        let mut it = s.split_whitespace();
                        Some((number(it.next()?)?, number(it.next()?)?))
                    })
                } else {
                    value("cpu.cfs_quota_us").zip(value("cpu.cfs_period_us"))
                };
                if let Some((q, p)) = quota.filter(|(_, p)| *p != 0) {
                    r.cap_cpu(
                        q as f64 / p as f64,
                        if v2 { "cpu.max" } else { "cpu.cfs_quota_us" },
                    );
                }
                let (limit, usage) = if v2 {
                    ("memory.max", "memory.current")
                } else {
                    ("memory.limit_in_bytes", "memory.usage_in_bytes")
                };
                if let Some(used) = value(usage) {
                    if let Some(max) = value(limit).filter(|m| *m < 1 << 60) {
                        // Estimate reclaimable file cache per cgroup. The high
                        // watermark below still applies to actual charged bytes.
                        let field = if v2 {
                            "inactive_file"
                        } else {
                            "total_inactive_file"
                        };
                        let working_set = get("memory.stat")
                            .and_then(|stats| {
                                stats.lines().find_map(|line| {
                                    let (key, bytes) = line.split_once(' ')?;
                                    if key != field {
                                        return None;
                                    }
                                    used.checked_sub(number(bytes)?)
                                })
                            })
                            .unwrap_or(used);
                        r.cap_ram(
                            max.saturating_sub(working_set) / MIB,
                            if v2 {
                                "memory.max"
                            } else {
                                "memory.limit_in_bytes"
                            },
                        );
                    }
                    if v2 && value("memory.high").is_some_and(|high| used >= high) {
                        r.memory_pressure = true;
                    }
                }
            }
        }
    }
}

#[cfg(target_os = "linux")]
pub(super) fn usage(pid: u32) -> Option<(f64, u64)> {
    // stat starts with a pid and a parenthesized comm (which can include spaces).
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let fields: Vec<_> = stat.rsplit_once(')')?.1.split_whitespace().collect();
    let ticks = number(fields.get(11)?)?.checked_add(number(fields.get(12)?)?)?;
    let rss = number(fields.get(21)?)?;
    // SAFETY: sysconf takes a selector and no pointers.
    let (hz, page) = unsafe {
        (
            libc::sysconf(libc::_SC_CLK_TCK),
            libc::sysconf(libc::_SC_PAGESIZE),
        )
    };
    if hz <= 0 || page <= 0 {
        return None;
    }
    Some((ticks as f64 / hz as f64, rss.saturating_mul(page as u64)))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture(files: &[(&str, &str)]) -> Resources {
        let mut r = Resources {
            cpu: 8.,
            cpu_source: "test",
            memory_mib: None,
            memory_source: "unknown",
            memory_pressure: false,
        };
        probe(&mut r, &|p| {
            files
                .iter()
                .find(|(k, _)| p == Path::new(k))
                .map(|(_, v)| v.to_string())
        });
        r
    }
    #[test]
    fn nested_v2_with_unlimited_leaf_and_high_pressure() {
        let r = fixture(&[
            ("/proc/self/status", "Cpus_allowed_list: 1-3,8"),
            (
                "/proc/self/mountinfo",
                "10 2 0:27 /tenant /cg rw - cgroup2 cgroup rw",
            ),
            ("/proc/self/cgroup", "0::/tenant/pod/w"),
            ("/proc/meminfo", "MemAvailable: 524288 kB"),
            ("/cg/pod/cpu.max", "150000 100000"),
            ("/cg/pod/w/cpu.max", "max 100000"),
            ("/cg/memory.max", "1073741824"),
            ("/cg/memory.current", "805306368"),
            ("/cg/pod/memory.max", "2147483648"),
            ("/cg/pod/memory.current", "1048576"),
            ("/cg/pod/w/memory.max", "max"),
            ("/cg/pod/w/memory.high", "4096"),
            ("/cg/pod/w/memory.current", "8192"),
        ]);
        assert_eq!((r.cpu, r.memory_mib), (1.5, Some(256)));
        assert!(r.memory_pressure);
    }
    #[test]
    fn v1_separate_mounts_and_exhaustion() {
        let r = fixture(&[
            (
                "/proc/self/mountinfo",
                "1 2 0:2 / /cpu rw - cgroup cpu rw,cpu,cpuacct\n2 1 0:3 / /mem rw - cgroup memory rw,memory",
            ),
            ("/proc/self/cgroup", "5:cpu,cpuacct:/child\n8:memory:/other"),
            ("/cpu/child/cpu.cfs_quota_us", "50000"),
            ("/cpu/child/cpu.cfs_period_us", "100000"),
            ("/mem/other/memory.limit_in_bytes", "100"),
            ("/mem/other/memory.usage_in_bytes", "120"),
        ]);
        assert_eq!((r.cpu, r.memory_mib), (0.5, Some(0)));
        assert_eq!(cpu_count("0-2,7,9-10"), Some(6));
        assert_eq!(cpu_count("6-2"), None);
    }

    #[test]
    fn account_for_inactive_file_pages_but_respect_high_watermark() {
        let r = fixture(&[
            (
                "/proc/self/mountinfo",
                "10 2 0:27 / /cg rw - cgroup2 cgroup rw",
            ),
            ("/proc/self/cgroup", "0::/"),
            ("/cg/memory.max", "1073741824"),
            ("/cg/memory.high", "805306368"),
            ("/cg/memory.current", "805306368"),
            ("/cg/memory.stat", "anon 268435456\ninactive_file 536870912"),
        ]);
        assert_eq!(r.memory_mib, Some(768));
        assert!(r.memory_pressure);
    }

    #[test]
    fn v1_uses_hierarchical_cache_and_ignores_inconsistent_samples() {
        for (cache, remaining) in [("536870912", 768), ("invalid", 256), ("906306368", 256)] {
            let r = fixture(&[
                (
                    "/proc/self/mountinfo",
                    "2 1 0:3 / /mem rw - cgroup memory rw,memory",
                ),
                ("/proc/self/cgroup", "8:memory:/"),
                ("/mem/memory.limit_in_bytes", "1073741824"),
                ("/mem/memory.usage_in_bytes", "805306368"),
                (
                    "/mem/memory.stat",
                    &format!("inactive_file 5\ntotal_inactive_file {cache}"),
                ),
            ]);
            assert_eq!(r.memory_mib, Some(remaining));
        }
    }
}
