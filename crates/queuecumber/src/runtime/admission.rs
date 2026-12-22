//! Adjust only future offers. Running attempts retain their slot and lease.
use super::{
    Slot,
    resources::{Resources, Sample},
    sizing::Plan,
};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

const INTERVAL: Duration = Duration::from_secs(5);
const IDLE_WINDOWS: u8 = 12;

pub(super) struct Controller {
    pools: BTreeMap<String, Limit>,
    initial: Resources,
    previous: Option<Sample>,
    next: Option<Instant>,
}

struct Limit {
    ceiling: usize,
    target: usize,
    pressure: u8,
    busy: u8,
    idle: u8,
    used: bool,
    saturated: bool,
}

impl Limit {
    fn new(ceiling: usize) -> Self {
        Self {
            ceiling,
            target: ceiling,
            pressure: 0,
            busy: 0,
            idle: 0,
            used: false,
            saturated: false,
        }
    }
    fn update(&mut self, pressure: bool, can_grow: bool, running: usize) {
        let used = std::mem::take(&mut self.used) || running > 0;
        let full = std::mem::take(&mut self.saturated) || running >= self.target;
        self.idle = if used { 0 } else { self.idle.saturating_add(1) };
        self.pressure = if pressure {
            self.pressure.saturating_add(1)
        } else {
            0
        };
        self.busy = if !pressure && can_grow && full {
            self.busy.saturating_add(1)
        } else {
            0
        };
        if self.idle >= IDLE_WINDOWS {
            self.target = 1;
        } else if self.pressure >= 2 {
            self.target = self.target.div_ceil(2);
            self.pressure = 0;
        } else if self.busy >= 3 {
            self.target = (self.target + 1).min(self.ceiling);
            self.busy = 0;
        }
    }
    // All processes in one pool have the same width and consecutive slots.
    // Count only healthy capacity. A failed executor cannot be the reason to
    // leave the last usable one asleep.
    fn resize(&self, pool: &str, slots: &mut [Slot]) {
        let Some(start) = slots.iter().position(|s| s.pool == pool) else {
            return;
        };
        let width = slots[start].width;
        let mut kept = 0;
        for group in slots[start..]
            .chunks_mut(width)
            .take_while(|g| g[0].pool == pool)
        {
            let parked = *group[0].stop.borrow();
            if parked {
                if kept < self.target {
                    group[0].stop.send_replace(false);
                    kept += width;
                }
            } else if kept >= self.target
                && self.idle >= IDLE_WINDOWS
                && group.iter().all(|s| s.warm && s.offered())
            {
                // The scheduler exclusively owns the offers. Do not drop the
                // senders before the executor has entered its drain path.
                for s in group.iter_mut() {
                    s.warm = false;
                    s.lazy = true;
                }
                group[0].stop.send_replace(true);
            } else {
                kept += group
                    .iter()
                    .filter(|s| s.warm && (s.busy() || s.offered()))
                    .count();
            }
        }
    }
}

impl Controller {
    pub fn new(plan: &Plan) -> Self {
        let pools = plan
            .automatic
            .iter()
            .filter(|name| plan.capacity[*name] > 1)
            .map(|name| (name.clone(), Limit::new(plan.capacity[name])))
            .collect();
        Self {
            pools,
            initial: plan.resources,
            previous: None,
            next: Some(Instant::now() + INTERVAL),
        }
    }
    pub fn due(&mut self) -> bool {
        if !self.pools.is_empty() && self.next.is_some_and(|t| Instant::now() >= t) {
            self.next = None;
            return true;
        }
        false
    }

    pub fn tracks(&self, pool: &str) -> bool {
        self.pools.contains_key(pool)
    }

    pub fn claimed(&mut self, pool: &str, saturated: bool) {
        if let Some(limit) = self.pools.get_mut(pool) {
            limit.used = true;
            limit.saturated |= saturated;
        }
    }

    pub fn observe(&mut self, sample: Sample, slots: &mut [Slot], can_grow: bool) {
        self.next = Some(Instant::now() + INTERVAL);
        let cpu = self
            .previous
            .as_ref()
            .map_or(0., |prev| sample.cores_since(prev));
        let quota = self.initial.cpu.min(sample.system.cpu);
        let ram = self.initial.memory_mib.unwrap_or(0);
        let free = sample.system.memory_mib.unwrap_or(0);
        let pressure =
            sample.system.memory_pressure || free < ram / 10 || sample.rss_mib * 10 >= ram * 9;
        let headroom =
            can_grow && free >= ram / 5 && sample.rss_mib * 5 < ram * 4 && cpu < quota * 0.8;
        self.previous = Some(sample);
        for (pool, limit) in &mut self.pools {
            let running = slots.iter().filter(|s| s.pool == *pool && s.busy()).count();
            let old = limit.target;
            limit.update(pressure || cpu >= quota * 0.95, headroom, running);
            if limit.target != old {
                eprintln!(
                    "worker capacity pool={pool} slots={} cpu={cpu:.2} memory_pressure={pressure}",
                    limit.target
                );
            }
            limit.resize(pool, slots);
        }
    }

    pub fn apply(&self, slots: &mut [Slot]) {
        for (pool, limit) in &self.pools {
            let running = slots.iter().filter(|s| s.pool == *pool && s.busy()).count();
            let mut free = limit.target.saturating_sub(running);
            for s in slots.iter_mut().filter(|s| s.pool == *pool) {
                s.allowed = s.busy() || (s.warm && s.offered() && free > 0);
                if s.allowed && !s.busy() {
                    free -= 1;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn failed_first_process_does_not_strand_parked_capacity() {
        let mut slots: Vec<_> = [false, true]
            .into_iter()
            .map(|paused| {
                let (stop, _) = tokio::sync::watch::channel(paused);
                Slot {
                    pool: "blocking_io".into(),
                    width: 1,
                    offer: None,
                    warm: false,
                    allowed: false,
                    lazy: paused,
                    stop,
                    pid: None,
                }
            })
            .collect();
        let limit = Limit::new(1);
        limit.resize("blocking_io", &mut slots);
        assert!(!*slots[1].stop.borrow());
    }
    #[test]
    fn hysteresis_preserves_floor_and_ceiling() {
        let mut p = Limit::new(4);
        p.update(true, false, 4);
        assert_eq!(p.target, 4);
        p.update(true, false, 4);
        assert_eq!(p.target, 2);
        for _ in 0..8 {
            p.update(true, false, 2);
        }
        assert_eq!(p.target, 1);
        for _ in 0..4 {
            p.update(false, false, 1);
        }
        assert_eq!(p.target, 1);
        for _ in 0..2 {
            p.update(false, true, 1);
        }
        assert_eq!(p.target, 1);
        p.update(false, true, 1);
        assert_eq!(p.target, 2);
        for _ in 0..15 {
            p.update(false, true, 4);
        }
        assert_eq!(p.target, 4);
        for _ in 0..IDLE_WINDOWS {
            p.update(false, true, 0);
        }
        assert_eq!(p.target, 1);
    }

    #[test]
    fn idle_retires_surplus_and_pressure_never_revokes_busy_offers() {
        let sample = Sample::idle(false);
        let mut c = Controller {
            initial: sample.system,
            previous: None,
            next: None,
            pools: BTreeMap::from([("isolated".to_string(), Limit::new(2))]),
        };
        let mut offers = vec![];
        let mut gates = vec![];
        let mut slots: Vec<_> = ["isolated", "isolated", "workflow"]
            .into_iter()
            .map(|name| {
                let (send, recv) = tokio::sync::oneshot::channel();
                let (stop, rx) = tokio::sync::watch::channel(false);
                gates.push(rx);
                offers.push(recv);
                Slot {
                    pool: name.into(),
                    width: 1,
                    offer: Some(send),
                    warm: true,
                    allowed: true,
                    lazy: false,
                    stop,
                    pid: None,
                }
            })
            .collect();
        c.pools.get_mut("isolated").unwrap().idle = IDLE_WINDOWS - 1;
        c.observe(sample, &mut slots, true);
        c.apply(&mut slots);
        assert!(slots[0].available() && slots[2].available());
        assert!(!slots[1].available() && slots[1].lazy && *gates[1].borrow());
        // Saturation on the first executor eventually wakes the second.
        slots[0].offer.take();
        for _ in 0..3 {
            c.observe(Sample::idle(false), &mut slots, true);
        }
        assert!(!*gates[1].borrow());
        slots[1].warm = true;
        slots[1].lazy = false;
        slots[1].offer.take();
        for _ in 0..2 {
            c.observe(Sample::idle(true), &mut slots, true);
        }
        c.apply(&mut slots);
        assert_eq!(c.pools["isolated"].target, 1);
        assert!(slots[..2].iter().all(|s| s.allowed && s.busy()));
        let (send, recv) = tokio::sync::oneshot::channel();
        offers.push(recv);
        slots[0].offer = Some(send);
        c.apply(&mut slots);
        assert!(!slots[0].available());
        assert!(slots[1].busy() && slots[2].available());
    }
}
