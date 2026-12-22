//! Per-worker, fixed-size histograms. Each event increments only its own bin.
use std::{
    fmt::Write,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::{Duration, Instant},
};

const MICROS: [u64; 21] = [
    1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000, 20000, 50000, 100000, 200000,
    500000, 1000000, 2000000, 5000000,
];

#[derive(Default)]
pub(crate) struct Histogram {
    bins: [AtomicU64; MICROS.len() + 1],
    nanos: AtomicU64,
}

impl Histogram {
    pub fn record(&self, elapsed: Duration) {
        let ns = elapsed.as_nanos() as u64;
        let bin = MICROS.partition_point(|us| us * 1000 < ns);
        self.bins[bin].fetch_add(1, Relaxed);
        self.nanos.fetch_add(ns, Relaxed);
    }

    pub fn timer(&self) -> Timer<'_> {
        Timer(self, Instant::now())
    }

    pub fn render(&self, out: &mut String, metric: &str, label: &str, name: &str) {
        let mut count = 0;
        for (i, bin) in self.bins.iter().enumerate() {
            count += bin.load(Relaxed);
            let le = match MICROS.get(i) {
                Some(us) => (*us as f64 / 1e6).to_string(),
                None => "+Inf".to_owned(),
            };
            writeln!(
                out,
                "{metric}_bucket{{{label}=\"{name}\",le=\"{le}\"}} {count}"
            )
            .unwrap();
        }
        let seconds = self.nanos.load(Relaxed) as f64 / 1e9;
        writeln!(out, "{metric}_sum{{{label}=\"{name}\"}} {seconds}").unwrap();
        writeln!(out, "{metric}_count{{{label}=\"{name}\"}} {count}").unwrap();
    }
}

pub(crate) struct Timer<'a>(&'a Histogram, Instant);

impl Drop for Timer<'_> {
    fn drop(&mut self) {
        self.0.record(self.1.elapsed());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cumulative_bins_include_boundaries_and_overflow() {
        let h = Histogram::default();
        for n in [1000, 1001, 5000000001] {
            h.record(Duration::from_nanos(n));
        }
        let mut out = String::new();
        h.render(&mut out, "sql_seconds", "op", "test");
        assert!(out.contains("le=\"0.000001\"} 1\n"));
        assert!(out.contains("le=\"0.000002\"} 2\n"));
        assert!(out.contains("le=\"+Inf\"} 3\n"));
        assert!(out.contains("sql_seconds_count{op=\"test\"} 3\n"));
    }
}
