//! Adjust only future offers. Running attempts retain their slot and lease.
use super::{
    Slot, SlotState,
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
    recovering_idle: bool,
    reclaim: bool,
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
            recovering_idle: false,
            reclaim: false,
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
            self.recovering_idle = true;
            self.reclaim = true;
        } else if self.pressure >= 2 {
            self.recovering_idle = false;
            self.target = self.target.div_ceil(2);
            self.pressure = 0;
        } else if self.busy >= 3 {
            let next = if self.recovering_idle {
                self.target * 2
            } else {
                self.target + 1
            };
            self.target = next.min(self.ceiling);
            self.recovering_idle &= self.target < self.ceiling;
            self.reclaim = false;
            self.busy = 0;
        }
    }
}

// Count each pool independently. A process can own slots from multiple pools
// and consecutive processes can repeat the same set of pools.
#[derive(Default)]
struct Capacity {
    warm: usize,
    pending: usize,
}

fn resize(pools: &BTreeMap<String, Limit>, slots: &mut [Slot]) {
    let mut counts = BTreeMap::<String, Capacity>::new();
    for s in slots.iter() {
        let c = counts.entry(s.pool.clone()).or_default();
        if s.state == SlotState::Warm && (s.busy() || s.offered()) {
            c.warm += 1;
        } else if matches!(s.state, SlotState::Starting | SlotState::Waking) {
            c.pending += 1;
        }
    }

    // The supervisor gives every slot in one executor the same stop channel.
    // Drain in reverse scheduling order. A starting replacement cannot count
    // towards the warm floor, and no active lease may be interrupted.
    let same_process = |a: &Slot, b: &Slot| a.stop.same_channel(&b.stop);
    for group in slots.chunk_by_mut(same_process).rev() {
        if !group
            .iter()
            .all(|s| s.state == SlotState::Warm && s.offered() && pools.contains_key(&s.pool))
            || !group.iter().any(|s| pools[&s.pool].reclaim)
        {
            continue;
        }
        // Within each executor the planner emits consecutive slots per pool.
        if group.chunk_by(|a, b| a.pool == b.pool).all(|part| {
            let name = &part[0].pool;
            counts[name].warm >= pools[name].target + part.len()
        }) {
            for s in group.iter_mut() {
                counts.get_mut(&s.pool).unwrap().warm -= 1;
                s.state = SlotState::Parked;
            }
            group[0].stop.send_replace(true);
        }
    }

    // Either pool may wake the whole process. Reserve all its capacity while
    // warming up so a slow start cannot trigger redundant launches.
    for group in slots.chunk_by_mut(same_process) {
        if group[0].state == SlotState::Parked
            && group.iter().any(|s| {
                let c = &counts[&s.pool];
                pools
                    .get(&s.pool)
                    .is_some_and(|p| p.target > c.warm + c.pending)
            })
        {
            for s in group.iter_mut() {
                counts.get_mut(&s.pool).unwrap().pending += 1;
                s.state = SlotState::Waking;
            }
            group[0].stop.send_replace(false);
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
        let free = sample.system.memory_mib;
        let pressure = sample.system.memory_pressure
            || self.initial.memory_mib.is_some_and(|ram| {
                free.is_some_and(|m| m * 10 < ram) || sample.rss_mib * 10 >= ram * 9
            });
        let headroom = can_grow
            && cpu < quota * 0.8
            && self.initial.memory_mib.is_some_and(|ram| {
                free.is_none_or(|m| m * 5 >= ram) && sample.rss_mib * 5 < ram * 4
            });
        self.previous = Some(sample);
        for (pool, limit) in &mut self.pools {
            let running = slots.iter().filter(|s| s.pool == *pool && s.busy()).count();
            let old = limit.target;
            if pressure && limit.pressure > 0 {
                limit.reclaim = true;
            }
            limit.update(pressure || cpu >= quota * 0.95, headroom, running);
            if limit.target != old {
                eprintln!(
                    "worker capacity pool={pool} slots={} cpu={cpu:.2} memory_pressure={pressure}",
                    limit.target
                );
            }
        }
        resize(&self.pools, slots);
    }

    pub fn apply(&self, slots: &mut [Slot]) {
        for (pool, limit) in &self.pools {
            let running = slots.iter().filter(|s| s.pool == *pool && s.busy()).count();
            let mut free = limit.target.saturating_sub(running);
            for s in slots.iter_mut().filter(|s| s.pool == *pool) {
                s.allowed = s.busy() || (s.state == SlotState::Warm && s.offered() && free > 0);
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
    use tokio::sync::{oneshot, watch};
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
                    state: if paused {
                        SlotState::Parked
                    } else {
                        SlotState::Failed
                    },
                    allowed: false,
                    stop,
                    pid: None,
                }
            })
            .collect();
        let limit = Limit::new(1);
        resize(&BTreeMap::from([("blocking_io".into(), limit)]), &mut slots);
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
                    state: SlotState::Warm,
                    allowed: true,
                    stop,
                    pid: None,
                }
            })
            .collect();
        c.pools.get_mut("isolated").unwrap().idle = IDLE_WINDOWS - 1;
        c.observe(sample, &mut slots, true);
        c.apply(&mut slots);
        assert!(slots[0].available() && slots[2].available());
        assert!(!slots[1].available() && slots[1].paused() && *gates[1].borrow());
        // Saturation on the first executor eventually wakes the second.
        slots[0].offer.take();
        for _ in 0..3 {
            c.observe(Sample::idle(false), &mut slots, true);
        }
        assert!(!*gates[1].borrow());
        slots[1].state = SlotState::Warm;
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

    fn setup(
        n: usize,
    ) -> (
        Controller,
        Vec<Slot>,
        Vec<oneshot::Receiver<super::super::Job>>,
    ) {
        let c = Controller {
            initial: Sample::idle(false).system,
            previous: None,
            next: None,
            pools: BTreeMap::from([("isolated".to_string(), Limit::new(n))]),
        };
        let mut receivers = vec![];
        let slots = (0..n)
            .map(|_| {
                let (send, recv) = oneshot::channel();
                receivers.push(recv);
                Slot {
                    pool: "isolated".into(),
                    width: 1,
                    offer: Some(send),
                    state: SlotState::Warm,
                    allowed: true,
                    stop: watch::channel(false).0,
                    pid: None,
                }
            })
            .collect();
        (c, slots, receivers)
    }
    #[test]
    fn memory_pressure_releases_idle_processes_while_busy() {
        let (mut c, mut slots, _rx) = setup(4);
        slots[3].offer.take();
        c.observe(Sample::idle(true), &mut slots, true);
        assert!(slots.iter().all(|s| !*s.stop.borrow()));
        for _ in 0..3 {
            c.observe(Sample::idle(true), &mut slots, true);
        }
        c.apply(&mut slots);
        assert_eq!(c.pools["isolated"].target, 1);
        assert!(slots[3].busy() && slots[3].allowed && !*slots[3].stop.borrow());
        assert!(slots[..3].iter().all(|s| *s.stop.borrow()));
    }
    #[test]
    fn unknown_free_memory_does_not_override_explicit_limit() {
        let (mut c, mut slots, _rx) = setup(4);
        c.initial.memory_source = "QUEUECUMBER_MEMORY_LIMIT";

        for _ in 0..4 {
            let mut s = Sample::idle(false);
            s.system.memory_mib = None;
            c.observe(s, &mut slots, true);
        }
        assert_eq!(c.pools["isolated"].target, 4);
        for _ in 0..2 {
            let mut high = Sample::idle(false);
            high.system.memory_mib = None;
            high.rss_mib = 3800;
            c.observe(high, &mut slots, true);
        }
        assert_eq!(c.pools["isolated"].target, 2);
    }
    #[test]
    fn slow_start_reserves_capacity_without_offering_slots() {
        let (mut c, mut slots, _rx) = setup(4);
        for _ in 0..12 {
            c.observe(Sample::idle(false), &mut slots, true);
        }
        slots[0].offer.take();
        for _ in 0..3 {
            c.observe(Sample::idle(false), &mut slots, true);
        }
        assert_eq!(c.pools["isolated"].target, 2);
        assert!(!*slots[1].stop.borrow());
        assert!(*slots[2].stop.borrow());
        c.observe(Sample::idle(false), &mut slots, true);
        c.apply(&mut slots);
        assert!(!slots[1].available());
        assert!(*slots[2].stop.borrow());
    }
    #[test]
    fn exhausted_restart_budget_clears_parked_readiness() {
        let (mut c, mut slots, _rx) = setup(3);
        for _ in 0..IDLE_WINDOWS {
            c.observe(Sample::idle(false), &mut slots, true);
        }
        assert!(slots[1].paused() && slots[1].ready());
        slots[0].offer.take();
        for _ in 0..3 {
            c.observe(Sample::idle(false), &mut slots, true);
        }
        assert_eq!(slots[1].state, SlotState::Waking);
        slots[1].failed(false);
        assert_eq!(slots[1].state, SlotState::Starting);
        slots[1].failed(true);
        c.observe(Sample::idle(false), &mut slots, true);
        c.apply(&mut slots);
        assert!(!slots[1].ready() && !slots[1].paused() && !slots[1].available());
        assert_eq!(slots[2].state, SlotState::Waking);
    }

    #[test]
    fn ac202_shared_process_follows_both_pools() {
        let (mut c, mut slots, _rx) = setup(6);
        c.pools = BTreeMap::from([
            ("async_io".into(), Limit::new(4)),
            ("workflow".into(), Limit::new(2)),
        ]);
        for group in slots.chunks_mut(3) {
            let stop = watch::channel(false).0;
            for (slot, name) in group.iter_mut().zip(["async_io", "async_io", "workflow"]) {
                slot.pool = name.into();
                slot.width = 3;
                slot.stop = stop.clone();
            }
        }
        // Async goes idle but workflow still needs both event loops.
        for _ in 0..IDLE_WINDOWS {
            c.claimed("workflow", true);
            c.observe(Sample::idle(false), &mut slots, true);
        }
        c.apply(&mut slots);
        assert!(slots.iter().all(|s| s.state == SlotState::Warm));
        assert_eq!(slots.iter().filter(|s| s.available()).count(), 3);
        for _ in 0..IDLE_WINDOWS {
            c.observe(Sample::idle(false), &mut slots, true);
        }
        assert!(
            slots[3..]
                .iter()
                .all(|s| s.state == SlotState::Parked && *s.stop.borrow())
        );
        for _ in 0..3 {
            c.claimed("workflow", true);
            c.observe(Sample::idle(false), &mut slots, true);
        }
        c.apply(&mut slots);
        assert!(
            slots[3..]
                .iter()
                .all(|s| s.state == SlotState::Waking && !*s.stop.borrow() && !s.available())
        );
        for s in &mut slots[3..] {
            s.state = SlotState::Warm;
        }
        // Busy work at the end prevents draining this process, even at the floor.
        slots[5].offer.take();
        for _ in 0..4 {
            c.observe(Sample::idle(true), &mut slots, true);
        }
        c.apply(&mut slots);
        assert!(slots[..3].iter().all(|s| *s.stop.borrow()));
        assert!(slots[3..].iter().all(|s| !*s.stop.borrow()));
        assert!(slots[5].busy() && slots[5].allowed);
        assert!(slots[3].available() && !slots[4].available());
        for _ in 0..6 {
            c.claimed("async_io", true);
            c.observe(Sample::idle(false), &mut slots, true);
        }
        assert!(slots[..3].iter().all(|s| s.state == SlotState::Waking));
    }

    #[test]
    fn ramp_after_idle() {
        let mut p = Limit::new(8);
        for _ in 0..12 {
            p.update(false, true, 0);
        }
        assert_eq!(p.target, 1);
        for expected in [2, 4, 8] {
            for _ in 0..3 {
                p.update(false, true, p.target);
            }
            assert_eq!(p.target, expected);
        }
    }
}
