//! Process-local counters with fixed cardinality. A cancelled reader drops its gauges.
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};

pub(super) static RECEIVED: AtomicU64 = AtomicU64::new(0);
pub(super) static IGNORED: AtomicU64 = AtomicU64::new(0);
pub(super) static ACCEPTED: AtomicU64 = AtomicU64::new(0);
pub(super) static REJECTED: AtomicU64 = AtomicU64::new(0);
pub(super) static FAILED: AtomicU64 = AtomicU64::new(0);
pub(super) static RECONNECTS: AtomicU64 = AtomicU64::new(0);
pub(super) static FENCED: AtomicU64 = AtomicU64::new(0);
pub(super) static UNKNOWN: AtomicU64 = AtomicU64::new(0);
pub(super) static INVALID_INPUT: AtomicU64 = AtomicU64::new(0);
pub(super) static STARTED: AtomicU64 = AtomicU64::new(0);
pub(super) static START_DUPLICATE: AtomicU64 = AtomicU64::new(0);
pub(super) static START_CONFLICT: AtomicU64 = AtomicU64::new(0);
pub(super) static START_WRITE_ERROR: AtomicU64 = AtomicU64::new(0);
static RESOURCE_CONFLICT: AtomicU64 = AtomicU64::new(0);
static SCHEDULING_KEY: AtomicU64 = AtomicU64::new(0);
pub(super) static START_DENIED: AtomicU64 = AtomicU64::new(0);
pub(super) static RENEWED: AtomicU64 = AtomicU64::new(0);

// Fixed, logarithmic buckets, eight subdivisions per power of two.
pub(super) struct Latency([AtomicU64; 225]);
impl Latency {
    const fn new() -> Self {
        Self([const { AtomicU64::new(0) }; 225])
    }
    pub(super) fn observe(&self, start: Instant) {
        let n = start.elapsed().as_micros().clamp(1, 1 << 28) as u64;
        let shift = n.ilog2();
        let bucket = shift * 8 + (((n << 3) >> shift) as u32 - 8);
        self.0[bucket as usize].fetch_add(1, Ordering::Relaxed);
    }
    fn report(&self, out: &mut String, kind: &str) {
        use std::fmt::Write;
        let mut total = 0;
        for (i, c) in self.0.iter().enumerate() {
            let v = c.load(Ordering::Relaxed);
            if v == 0 {
                continue;
            }
            total += v;
            let upper = ((9 + i % 8) * (1usize << (i / 8))).div_ceil(8);
            let _ = writeln!(
                out,
                "queuecumber_subscription_{kind}_us_bucket{{le=\"{upper}\"}} {total}"
            );
        }
        let _ = writeln!(
            out,
            "queuecumber_subscription_{kind}_us_bucket{{le=\"+Inf\"}} {total}"
        );
    }
}
pub(super) static COMMIT: Latency = Latency::new();
pub(super) static ACK: Latency = Latency::new();
pub(super) static ACTIVE: AtomicU64 = AtomicU64::new(0);
pub(super) static CAPACITY: AtomicU64 = AtomicU64::new(0);
pub(super) static AWAITING_OWNER: AtomicU64 = AtomicU64::new(0);
pub(super) static PROJECTING: AtomicU64 = AtomicU64::new(0);
pub(super) static OPENING: AtomicU64 = AtomicU64::new(0);
pub(super) static INFLIGHT: AtomicU64 = AtomicU64::new(0);
pub(super) static INFLIGHT_BYTES: AtomicU64 = AtomicU64::new(0);

/// Completion, fencing and task cancellation all release the same gauges.
pub(super) struct Gauge(&'static AtomicU64, u64);
impl Gauge {
    pub(super) fn enter(counter: &'static AtomicU64, n: u64) -> Self {
        counter.fetch_add(n, Ordering::Relaxed);
        Self(counter, n)
    }
}
impl Drop for Gauge {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, Ordering::Relaxed);
    }
}
pub(super) fn count(counter: &AtomicU64) {
    counter.fetch_add(1, Ordering::Relaxed);
}
pub fn metrics(out: &mut String) {
    use std::fmt::Write;
    if CAPACITY.load(Ordering::Relaxed) == 0 {
        return;
    }
    COMMIT.report(out, "commit");
    ACK.report(out, "ack");
    for (name, n) in [
        ("received", &RECEIVED),
        ("ignored", &IGNORED),
        ("accepted", &ACCEPTED),
        ("rejected", &REJECTED),
        ("failed", &FAILED),
        ("reconnects", &RECONNECTS),
        ("fenced", &FENCED),
        ("unknown", &UNKNOWN),
        ("invalid", &INVALID_INPUT),
        ("started", &STARTED),
        ("start_duplicate", &START_DUPLICATE),
        ("start_conflict", &START_CONFLICT),
        ("start_write_error", &START_WRITE_ERROR),
        ("start_denied", &START_DENIED),
        ("resource_conflict", &RESOURCE_CONFLICT),
        ("invalid_scheduling_key", &SCHEDULING_KEY),
        ("renewed", &RENEWED),
    ] {
        let _ = writeln!(
            out,
            "queuecumber_subscription_{name}_total{{driver=\"rabbitmq\"}} {}",
            n.load(Ordering::Relaxed)
        );
    }
    for (name, gauge) in [
        ("assignments", &ACTIVE),
        ("awaiting_owner", &AWAITING_OWNER),
        ("capacity", &CAPACITY),
        ("opening", &OPENING),
        ("projecting", &PROJECTING),
        ("inflight", &INFLIGHT),
        ("inflight_bytes", &INFLIGHT_BYTES),
    ] {
        let _ = writeln!(
            out,
            "queuecumber_subscription_{name} {}",
            gauge.load(Ordering::Relaxed)
        );
    }
}

pub(super) fn observe_dispatch(
    result: Result<super::DispatchOutcome, super::DispatchError>,
    start: bool,
) {
    use super::{DispatchOutcome::*, Rejection};
    match result {
        Err(_) => {
            count(&UNKNOWN);
            if start {
                count(&START_WRITE_ERROR);
            }
        }
        Ok(Started(_)) => count(&STARTED),
        Ok(Duplicate(_)) => count(&START_DUPLICATE),
        Ok(Fenced) => count(&FENCED),
        Ok(Rejected(Rejection::Invalid)) => count(&INVALID_INPUT),
        Ok(Rejected(Rejection::SchedulingKey)) => count(&SCHEDULING_KEY),
        Ok(Rejected(Rejection::ResourceConflict)) => count(&RESOURCE_CONFLICT),
        Ok(Rejected(Rejection::Conflict)) if start => count(&START_CONFLICT),
        Ok(Rejected(Rejection::Denied)) if start => count(&START_DENIED),
        _ => {}
    }
}
