//! Resource ceilings apply to this supervisor and its executors, never to replicas.
use std::{
    env,
    io::{Error, Result},
};
#[cfg(any(target_os = "linux", test))]
mod linux;
#[cfg(target_os = "macos")]
mod macos;

const MIB: u64 = 1 << 20;

#[derive(Debug, Clone, Copy, serde::Serialize)]
pub(super) struct Resources {
    pub cpu: f64,
    pub memory_mib: Option<u64>,
    pub cpu_source: &'static str,
    pub memory_source: &'static str,
    pub memory_pressure: bool,
}

fn memory(s: &str) -> Option<u64> {
    let (n, factor) = if let Some(v) = s.strip_suffix("GiB") {
        (v, 1024)
    } else {
        (s.strip_suffix("MiB").unwrap_or(s), 1)
    };
    n.parse::<u64>()
        .ok()?
        .checked_mul(factor)
        .filter(|v| *v > 0 && *v <= u64::MAX / MIB)
}

pub(super) fn setting(key: &str) -> Result<Option<String>> {
    match env::var(key) {
        Ok(v) => Ok(Some(v)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(_) => Err(Error::other(format!("invalid {key}"))),
    }
}

impl Resources {
    pub fn detect() -> Self {
        let mut r = Self {
            cpu: std::thread::available_parallelism().map_or(1., |n| n.get() as f64),
            cpu_source: "available_parallelism",
            memory_mib: None,
            memory_source: "unknown",
            memory_pressure: false,
        };
        #[cfg(target_os = "linux")]
        linux::probe(&mut r, &|p| std::fs::read_to_string(p).ok());
        #[cfg(target_os = "macos")]
        macos::probe(&mut r);
        r
    }

    fn cap_cpu(&mut self, cpu: f64, source: &'static str) {
        if cpu > 0. && cpu <= self.cpu {
            self.cpu = cpu;
            self.cpu_source = source;
        }
    }
    fn cap_ram(&mut self, mib: u64, source: &'static str) {
        if self.memory_mib.is_none_or(|old| mib <= old) {
            self.memory_mib = Some(mib);
            self.memory_source = source;
        }
    }
    pub fn configured() -> Result<Self> {
        Self::detect().limits(
            setting("QUEUECUMBER_CPU_LIMIT")?.as_deref(),
            setting("QUEUECUMBER_MEMORY_LIMIT")?.as_deref(),
        )
    }
    fn limits(mut self, cpu: Option<&str>, ram: Option<&str>) -> Result<Self> {
        if let Some(v) = cpu {
            let n = v
                .parse::<f64>()
                .ok()
                .filter(|x| x.is_finite() && *x > 0.)
                .ok_or(Error::other(
                    "QUEUECUMBER_CPU_LIMIT requires positive cores",
                ))?;
            self.cap_cpu(n, "QUEUECUMBER_CPU_LIMIT");
        }
        if let Some(v) = ram {
            let n = memory(v).ok_or(Error::other(
                "QUEUECUMBER_MEMORY_LIMIT requires positive MiB or GiB",
            ))?;
            self.cap_ram(n, "QUEUECUMBER_MEMORY_LIMIT");
        }
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn overrides_are_ceiling_only() {
        let r = Resources {
            cpu: 4.,
            memory_mib: Some(1024),
            ..Resources::detect()
        };
        let low = r.limits(Some("0.5"), Some("512MiB")).unwrap();
        assert_eq!((low.cpu, low.memory_mib), (0.5, Some(512)));
        let high = r.limits(Some("12"), Some("2GiB")).unwrap();
        assert_eq!((high.cpu, high.memory_mib), (4., Some(1024)));
        for bad in ["", "NaN", "-2", "0", "inf", "9223372036854775808GiB"] {
            assert!(r.limits(None, Some(bad)).is_err());
            assert!(r.limits(Some(bad), None).is_err());
        }
    }
}

#[cfg(target_os = "linux")]
use linux::usage;
#[cfg(target_os = "macos")]
use macos::usage;

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn usage(_pid: u32) -> Option<(f64, u64)> {
    None
}

pub(crate) struct Sample {
    time: std::time::Instant,
    cpu: std::collections::BTreeMap<u32, f64>,
    pub rss_mib: u64,
    pub(super) system: Resources,
}

impl Sample {
    #[cfg(test)]
    pub(super) fn idle(memory_pressure: bool) -> Self {
        Self {
            time: std::time::Instant::now(),
            cpu: std::collections::BTreeMap::new(),
            rss_mib: 200,
            system: Resources {
                cpu: 2.,
                memory_mib: Some(4096),
                cpu_source: "test",
                memory_source: "test",
                memory_pressure,
            },
        }
    }

    pub fn read(pids: Vec<u32>) -> Self {
        let mut cpu = std::collections::BTreeMap::new();
        let mut rss = 0u64;
        for pid in pids.into_iter().chain([std::process::id()]) {
            if let Some((seconds, bytes)) = usage(pid) {
                cpu.insert(pid, seconds);
                rss = rss.saturating_add(bytes);
            }
        }
        Self {
            time: std::time::Instant::now(),
            cpu,
            rss_mib: rss / MIB,
            system: Resources::detect(),
        }
    }

    pub fn cores_since(&self, previous: &Self) -> f64 {
        let elapsed = self
            .time
            .duration_since(previous.time)
            .as_secs_f64()
            .max(0.001);
        self.cpu
            .iter()
            .filter_map(|(pid, t)| Some((t - previous.cpu.get(pid)?).max(0.)))
            .sum::<f64>()
            / elapsed
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
#[test]
fn self_usage_is_readable() {
    let sample = Sample::read(vec![]);
    assert!(sample.rss_mib > 0);
    assert!(sample.system.cpu > 0.);
    assert!(sample.system.memory_mib.is_some());
}

#[test]
fn usage_deltas_ignore_restarts_and_counter_resets() {
    let mut before = Sample::idle(false);
    before.cpu.extend([(1, 3.), (2, 200.), (3, 10.)]);
    let mut after = Sample::idle(false);
    after.time = before.time + std::time::Duration::from_secs(5);
    after.cpu.extend([(1, 10.5), (2, 0.), (4, 100.)]);
    assert_eq!(after.cores_since(&before), 1.5);
}
