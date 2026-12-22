use super::resources::{Resources, setting};
use queuecumber_core::journal::Session;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{Error, Result},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(untagged, deny_unknown_fields)]
enum PoolConfig {
    Count(usize),
    Detailed {
        processes: usize,
        #[serde(default = "default_slots")]
        slots: usize,
    },
}

fn default_slots() -> usize {
    1
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ProcessSpec {
    pub pool: String,
    pub slots: usize,
    pub lazy: bool,
}

fn build_pool_specs(
    init: &Session,
    mut counts: BTreeMap<String, PoolConfig>,
) -> Result<Vec<ProcessSpec>> {
    let defs = init
        .catalog
        .as_object()
        .ok_or(Error::other("missing catalog"))?;
    for def in defs.values() {
        let pool = def["pool"].as_str().ok_or(Error::other("missing pool"))?;
        counts.entry(pool.into()).or_insert(PoolConfig::Count(1));
    }
    let mut specs = vec![];
    let mut total_slots = 0usize;
    for (pool, cfg) in counts {
        if !defs.values().any(|d| d["pool"] == pool) {
            return Err(Error::other("invalid pool capacity"));
        }
        let (proc_count, slots, lazy) = match cfg {
            PoolConfig::Count(n) => {
                if n > 16 {
                    return Err(Error::other("invalid pool capacity"));
                }
                // Preserve ADR-002 semantics: integer counts run 1 slot per process.
                (n.max(1), 1, n == 0)
            }
            PoolConfig::Detailed { processes, slots } => {
                if slots == 0 || slots > 16 || (slots > 1 && pool != "async_io") {
                    return Err(Error::other("invalid pool capacity"));
                }
                let proc_count = processes.max(1);
                if proc_count.checked_mul(slots).is_none_or(|cap| cap > 16) {
                    return Err(Error::other("invalid pool capacity"));
                }
                (proc_count, slots, processes == 0)
            }
        };
        total_slots += proc_count * slots;
        specs.extend(std::iter::repeat_n(
            ProcessSpec { pool, slots, lazy },
            proc_count,
        ));
    }
    if total_slots > 32 {
        return Err(Error::other("slot limit"));
    }
    Ok(specs)
}

const SUPERVISOR_MIB: u64 = 64;
const PROCESS_MIB: u64 = 128;
const EXTRA_SLOT_MIB: u64 = 32;
const RESERVE_PERCENT: u64 = 20;

fn estimate(specs: &[ProcessSpec]) -> u64 {
    SUPERVISOR_MIB
        + specs
            .iter()
            .map(|s| PROCESS_MIB + (s.slots - 1) as u64 * EXTRA_SLOT_MIB)
            .sum::<u64>()
}

#[derive(serde::Serialize, Debug)]
pub(super) struct Plan {
    pub resources: Resources,
    pub automatic: BTreeSet<String>,
    pools: BTreeMap<String, PoolConfig>,
    pub capacity: BTreeMap<String, usize>,
    estimated_mib: u64,
    budget_mib: Option<u64>,
    notes: Vec<String>,
    #[serde(skip)]
    pub specs: Vec<ProcessSpec>,
}

impl Plan {
    pub fn from_env(init: &Session) -> Result<Self> {
        let raw = setting("QUEUECUMBER_POOLS")?;
        Self::build(
            init,
            raw.as_deref().unwrap_or("{}"),
            Resources::configured()?,
        )
    }

    fn build(init: &Session, raw: &str, resources: Resources) -> Result<Self> {
        let defs = init
            .catalog
            .as_object()
            .ok_or(Error::other("missing catalog"))?;
        let auto = raw.trim() == "auto";
        let invalid = || Error::other("invalid QUEUECUMBER_POOLS");
        let mut requested: BTreeMap<String, Value> = if auto {
            BTreeMap::new()
        } else {
            serde_json::from_str(raw).map_err(|_| invalid())?
        };
        for def in defs.values() {
            let name = def["pool"].as_str().ok_or(Error::other("missing pool"))?;
            requested
                .entry(name.to_owned())
                .or_insert_with(|| if auto { json!("auto") } else { json!(1) });
        }
        let mut pools = BTreeMap::new();
        let mut automatic = BTreeSet::new();
        for (pool, value) in requested {
            let config = if value == "auto" {
                automatic.insert(pool.clone());
                PoolConfig::Count(1)
            } else {
                serde_json::from_value(value).map_err(|_| invalid())?
            };
            pools.insert(pool, config);
        }
        let specs = build_pool_specs(init, pools.clone())?;
        let budget_mib = resources
            .memory_mib
            .map(|m| m * (100 - RESERVE_PERCENT) / 100);
        let mut p = Self {
            resources,
            automatic,
            pools,
            capacity: BTreeMap::new(),
            estimated_mib: estimate(&specs),
            budget_mib,
            notes: vec![],
            specs,
        };
        if let Some(budget) = budget_mib
            && p.estimated_mib > budget
        {
            let message = format!(
                "insufficient memory for {:?}: need {} MiB, budget {} MiB after reserve, short by {} MiB",
                p.pools.keys().collect::<Vec<_>>(),
                p.estimated_mib,
                budget,
                p.estimated_mib - budget
            );
            if !p.automatic.is_empty() {
                return Err(Error::other(message));
            }
            p.notes
                .push(format!("{message} (manual configuration retained)"));
        }
        if !p.automatic.is_empty() {
            if budget_mib.is_none() || resources.memory_pressure {
                p.notes.push(
                    "Memory is unknown or under pressure. Using minimum automatic pools.".into(),
                );
            } else {
                p.expand(init);
            }
        }
        for spec in &p.specs {
            *p.capacity.entry(spec.pool.clone()).or_default() += spec.slots;
        }
        Ok(p)
    }

    fn expand(&mut self, init: &Session) {
        let cpu = self.resources.cpu;
        let target = ((cpu * 2.) as usize).clamp(1, 8);
        // Reserve cheap slots on the first event loop before buying whole
        // compute processes. Otherwise spare CPUs can crowd out async work.
        if self.automatic.contains("async_io") && self.automatic.contains("isolated") {
            self.choose(
                init,
                "async_io",
                (2..=target.min(4)).rev().map(|slots| PoolConfig::Detailed {
                    processes: 1,
                    slots,
                }),
            );
        }
        if self.automatic.contains("isolated") {
            let n = ((cpu * 0.75) as usize).clamp(1, 16);
            self.choose(init, "isolated", (2..=n).rev().map(PoolConfig::Count));
        }
        if self.automatic.contains("async_io") {
            // Four event loops retained batch throughput in the orders bench.
            // If that exceeds the budget, try packing the same work more tightly.
            let candidates = [
                (4, 2),
                (2, 4),
                (3, 2),
                (2, 3),
                (2, 2),
                (1, 4),
                (1, 3),
                (1, 2),
            ]
            .into_iter()
            .filter(|(processes, slots)| processes * slots <= target)
            .map(|(processes, slots)| PoolConfig::Detailed { processes, slots });
            self.choose(init, "async_io", candidates);
        }
        if self.automatic.contains("blocking_io") && cpu >= 2. {
            self.choose(init, "blocking_io", [PoolConfig::Count(2)]);
        }
    }

    // Try largest layouts first. No candidate can alter an explicit or lazy pool.
    fn choose(
        &mut self,
        init: &Session,
        pool: &str,
        choices: impl IntoIterator<Item = PoolConfig>,
    ) {
        let mut denied = BTreeSet::new();
        for choice in choices {
            let mut pools = self.pools.clone();
            pools.insert(pool.to_owned(), choice);
            let Ok(specs) = build_pool_specs(init, pools.clone()) else {
                denied.insert("slot limit");
                continue;
            };
            let cost = estimate(&specs);
            if self.budget_mib.is_some_and(|budget| cost > budget) {
                denied.insert("memory budget");
                continue;
            }
            self.pools = pools;
            self.specs = specs;
            self.estimated_mib = cost;
            break;
        }
        for cause in denied {
            let note = format!("{pool} constrained by {cause}");
            if !self.notes.contains(&note) {
                self.notes.push(note);
            }
        }
    }

    pub fn report(&self) -> Value {
        let mut data = json!(self);
        data["assumptions"] = json!({"reserve_percent":RESERVE_PERCENT,"supervisor_mib":SUPERVISOR_MIB,"process_mib":PROCESS_MIB,"extra_slot_mib":EXTRA_SLOT_MIB});
        data["total_slots"] = json!(self.capacity.values().sum::<usize>());
        data
    }

    pub fn print(&self, json: bool) {
        if json {
            println!("{}", self.report());
            return;
        }
        let r = self.resources;
        println!("CPU: {} cores ({})", r.cpu, r.cpu_source);
        println!(
            "Memory: {} MiB ({})",
            r.memory_mib.map_or("unknown".into(), |m| m.to_string()),
            r.memory_source
        );
        println!(
            "{:<16} {:>10} {:>8} {:>10}  Mode",
            "Pool", "Processes", "Slots", "Capacity"
        );
        for (name, capacity) in &self.capacity {
            let n = self.specs.iter().filter(|s| s.pool == *name).count();
            let mode = if self.automatic.contains(name) {
                "auto"
            } else if self.specs.iter().any(|s| s.pool == *name && s.lazy) {
                "lazy"
            } else {
                "fixed"
            };
            println!(
                "{name:<16} {n:>10} {:>8} {capacity:>10}  {mode}",
                capacity / n
            );
        }
        println!(
            "Total: {} processes, {} slots. Estimated memory: {} MiB ({}% reserve).",
            self.specs.len(),
            self.capacity.values().sum::<usize>(),
            self.estimated_mib,
            RESERVE_PERCENT
        );
        println!("QUEUECUMBER_POOLS='{}'", json!(self.pools));
        for note in &self.notes {
            println!("{note}")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_catalog() -> Session {
        Session {
            session: "00000000-0000-4000-8000-000000000001".into(),
            catalog: json!({
                "wf": {"pool": "workflow"},
                "io": {"pool": "async_io"},
                "iso": {"pool": "isolated"},
                "blk": {"pool": "blocking_io"},
            }),
        }
    }

    #[test]
    fn pools_preserves_integer_count_single_slot_isolation() {
        let init = test_catalog();
        let mut counts = BTreeMap::new();
        counts.insert("workflow".to_string(), PoolConfig::Count(2));
        counts.insert("async_io".to_string(), PoolConfig::Count(2));
        counts.insert("isolated".to_string(), PoolConfig::Count(3));
        counts.insert("blocking_io".to_string(), PoolConfig::Count(2));
        let specs = build_pool_specs(&init, counts).unwrap();
        for (pool, expected) in [
            ("workflow", 2),
            ("async_io", 2),
            ("isolated", 3),
            ("blocking_io", 2),
        ] {
            let group: Vec<_> = specs.iter().filter(|s| s.pool == pool).collect();
            assert_eq!(group.len(), expected);
            assert!(group.iter().all(|s| s.slots == 1 && !s.lazy));
        }
    }

    #[test]
    fn pools_supports_explicit_multislot_async_io() {
        let init = test_catalog();
        let counts: BTreeMap<String, PoolConfig> = serde_json::from_str(
            r#"{"workflow":1,"async_io":{"processes":1,"slots":4},"isolated":1}"#,
        )
        .unwrap();
        let specs = build_pool_specs(&init, counts).unwrap();
        let async_io: Vec<_> = specs.iter().filter(|s| s.pool == "async_io").collect();
        assert_eq!(async_io.len(), 1);
        assert_eq!(async_io[0].slots, 4);
        assert!(!async_io[0].lazy);

        let mut multi = BTreeMap::new();
        multi.insert(
            "async_io".to_string(),
            PoolConfig::Detailed {
                processes: 2,
                slots: 4,
            },
        );
        let specs = build_pool_specs(&init, multi).unwrap();
        let async_io: Vec<_> = specs.iter().filter(|s| s.pool == "async_io").collect();
        assert_eq!(async_io.len(), 2);
        assert!(async_io.iter().all(|s| s.slots == 4 && !s.lazy));
    }

    #[test]
    fn pools_handles_zero_and_rejects_multislot_for_other_pools() {
        let init = test_catalog();
        let mut counts = BTreeMap::new();
        counts.insert("async_io".to_string(), PoolConfig::Count(0));
        let specs = build_pool_specs(&init, counts).unwrap();
        let async_io: Vec<_> = specs.iter().filter(|s| s.pool == "async_io").collect();
        assert_eq!(async_io.len(), 1);
        assert_eq!(async_io[0].slots, 1);
        assert!(async_io[0].lazy);

        let mut lazy_mux = BTreeMap::new();
        lazy_mux.insert(
            "async_io".to_string(),
            PoolConfig::Detailed {
                processes: 0,
                slots: 4,
            },
        );
        let specs = build_pool_specs(&init, lazy_mux).unwrap();
        let async_io: Vec<_> = specs.iter().filter(|s| s.pool == "async_io").collect();
        assert_eq!(async_io.len(), 1);
        assert_eq!(async_io[0].slots, 4);
        assert!(async_io[0].lazy);

        for pool in ["workflow", "isolated", "blocking_io"] {
            let mut bad = BTreeMap::new();
            bad.insert(
                pool.to_string(),
                PoolConfig::Detailed {
                    processes: 1,
                    slots: 2,
                },
            );
            assert!(build_pool_specs(&init, bad).is_err());
        }
    }
    fn resources(cpu: f64, mib: u64) -> Resources {
        Resources {
            cpu,
            memory_mib: Some(mib),
            cpu_source: "test",
            memory_source: "test",
            memory_pressure: false,
        }
    }
    #[test]
    fn spread_async_slots_and_protect_io_on_tight_budgets() {
        let catalog = test_catalog();
        for n in [2, 3, 4] {
            let p = Plan::build(&catalog, "auto", resources(n as f64, 2048)).unwrap();
            assert_eq!(
                p.report()["pools"]["async_io"],
                json!({"processes":n,"slots":2})
            );
        }
        let p = Plan::build(&catalog, "auto", resources(16., 1200)).unwrap();
        assert_eq!(p.capacity["async_io"], 4);
        assert_eq!(p.capacity["isolated"], 3);
        assert_eq!(p.estimated_mib, 928);
    }

    #[test]
    fn auto_mixed_and_manual_caps() {
        let catalog = test_catalog();
        let p = Plan::build(&catalog, "auto", resources(4., 1024)).unwrap();
        assert_eq!(p.estimated_mib, 800);
        assert_eq!(
            p.report()["capacity"],
            json!({"workflow":1,"isolated":2,"async_io":4,"blocking_io":1})
        );
        let q = Plan::build(&catalog, "auto", resources(4., 2048)).unwrap();
        assert_eq!(q.estimated_mib, 1472);
        assert_eq!(
            q.report()["capacity"],
            json!({"workflow":1,"isolated":3,"async_io":8,"blocking_io":2})
        );
        assert_eq!(
            q.report()["pools"]["async_io"],
            json!({"processes":4,"slots":2})
        );
        let small = Plan::build(&catalog, "auto", resources(4., 1440)).unwrap();
        assert_eq!(
            small.report()["pools"]["async_io"],
            json!({"processes":2,"slots":4})
        );
        let q = Plan::build(
            &catalog,
            r#"{"async_io":0,"isolated":"auto","workflow":2}"#,
            resources(8., 1100),
        )
        .unwrap();
        assert_eq!(q.capacity["isolated"], 2);
        assert!(q.specs.iter().any(|s| s.pool == "async_io" && s.lazy));
        assert_eq!(q.automatic.len(), 1);
        assert_eq!(q.capacity["blocking_io"], 1);
    }
    #[test]
    fn protect_manual_and_reject_invalid_auto() {
        let catalog = test_catalog();
        let limited = resources(1., 128);
        assert!(Plan::build(&catalog, "{}", limited).is_ok());
        assert!(
            Plan::build(&catalog, "auto", limited)
                .unwrap_err()
                .to_string()
                .contains("insufficient memory")
        );
        for bad in [
            r#"{"unknown":"auto"}"#,
            r#"{"isolated":"AUTO"}"#,
            r#"{"workflow":{"processes":1,"slots":2}}"#,
        ] {
            assert!(Plan::build(&catalog, bad, resources(4., 4096)).is_err());
        }
        let q = Plan::build(
            &catalog,
            r#"{"async_io":14,"workflow":16,"isolated":"auto"}"#,
            resources(64., 8192),
        )
        .unwrap();
        assert_eq!(q.capacity["isolated"], 1);
        assert_eq!(q.report()["total_slots"], 32);
    }
    #[test]
    fn auto_layouts_fit_and_round_trip() {
        let mut rejected = 0;
        for mask in 1..16 {
            let mut catalog = test_catalog();
            for (i, key) in ["wf", "io", "iso", "blk"].iter().enumerate() {
                if mask & (1 << i) == 0 {
                    catalog.catalog.as_object_mut().unwrap().remove(*key);
                }
            }
            for cpu in [0.25, 0.5, 1., 1.5, 2., 4., 8., 16., 24., 64.] {
                for ram in [128, 256, 384, 512, 768, 1024, 2048, 4096, 8192] {
                    let r = resources(cpu, ram);
                    match Plan::build(&catalog, "auto", r) {
                        Ok(p) => {
                            assert!(p.estimated_mib <= p.budget_mib.unwrap());
                            let fixed =
                                Plan::build(&catalog, &json!(p.pools).to_string(), r).unwrap();
                            assert_eq!(p.specs, fixed.specs);
                            assert_eq!(
                                p.automatic.len(),
                                catalog.catalog.as_object().unwrap().len()
                            );
                        }
                        Err(e) => {
                            assert!(e.to_string().contains("insufficient memory"));
                            rejected += 1;
                        }
                    }
                }
            }
        }
        assert_eq!(rejected, 420);
    }
}
