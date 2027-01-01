use super::resources::{Resources, setting};
use crate::subscriptions::supervisor;
use queuecumber_core::journal::Session;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{Error, Result},
};

#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct DetailedPoolConfig {
    processes: usize,
    #[serde(default = "default_slots")]
    slots: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct SharedPoolConfig {
    processes: usize,
    pools: BTreeMap<String, usize>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(untagged)]
enum PoolConfig {
    Count(usize),
    Shared(SharedPoolConfig),
    Detailed(DetailedPoolConfig),
}

fn default_slots() -> usize {
    1
}

const SHARED_POOL_KEY: &str = "shared";

fn shared_io(processes: usize, slots: usize) -> PoolConfig {
    PoolConfig::Shared(SharedPoolConfig {
        processes,
        pools: BTreeMap::from([("workflow".into(), 1), ("async_io".into(), slots)]),
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ProcessSpec {
    pub pool: String,
    pub pools: Vec<String>,
    pub pool_slots: BTreeMap<String, usize>,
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
    let mut covered: BTreeSet<String> = counts
        .keys()
        .filter(|k| k.as_str() != SHARED_POOL_KEY)
        .cloned()
        .collect();
    if let Some(cfg) = counts.get(SHARED_POOL_KEY) {
        let PoolConfig::Shared(SharedPoolConfig { pools, .. }) = cfg else {
            return Err(Error::other("invalid pool capacity"));
        };
        if pools.is_empty() {
            return Err(Error::other("invalid pool capacity"));
        }
        for name in pools.keys() {
            if name == "isolated"
                || covered.contains(name)
                || !defs.values().any(|d| d["pool"] == name.as_str())
            {
                return Err(Error::other("invalid pool capacity"));
            }
            covered.insert(name.clone());
        }
    }
    for def in defs.values() {
        let pool = def["pool"].as_str().ok_or(Error::other("missing pool"))?;
        if !covered.contains(pool) {
            counts.entry(pool.into()).or_insert(PoolConfig::Count(1));
            covered.insert(pool.into());
        }
    }
    let mut specs = vec![];
    let mut total_slots = 0usize;
    for (pool, cfg) in counts {
        if pool == SHARED_POOL_KEY {
            let PoolConfig::Shared(SharedPoolConfig { processes, pools }) = cfg else {
                return Err(Error::other("invalid pool capacity"));
            };
            let proc_count = processes.max(1);
            let mut proc_slots = 0usize;
            for &count in pools.values() {
                if count == 0 || proc_count.checked_mul(count).is_none_or(|cap| cap > 32) {
                    return Err(Error::other("invalid pool capacity"));
                }
                proc_slots = proc_slots
                    .checked_add(count)
                    .ok_or(Error::other("invalid pool capacity"))?;
            }
            if proc_count
                .checked_mul(proc_slots)
                .is_none_or(|cap| cap > 64)
            {
                return Err(Error::other("invalid pool capacity"));
            }
            let pool_names: Vec<String> = pools.keys().cloned().collect();
            let label = pool_names.join(",");
            let lazy = processes == 0;
            total_slots += proc_count * proc_slots;
            specs.extend(std::iter::repeat_n(
                ProcessSpec {
                    pool: label,
                    pools: pool_names,
                    pool_slots: pools,
                    slots: proc_slots,
                    lazy,
                },
                proc_count,
            ));
            continue;
        }
        if !defs.values().any(|d| d["pool"] == pool) {
            return Err(Error::other("invalid pool capacity"));
        }
        let (proc_count, slots, lazy) = match cfg {
            PoolConfig::Count(n) => {
                if n > 32 {
                    return Err(Error::other("invalid pool capacity"));
                }
                // Preserve ADR-002 semantics: integer counts run 1 slot per process.
                (n.max(1), 1, n == 0)
            }
            PoolConfig::Detailed(DetailedPoolConfig { processes, slots }) => {
                if slots == 0 || slots > 32 || (slots > 1 && pool == "isolated") {
                    return Err(Error::other("invalid pool capacity"));
                }
                let proc_count = processes.max(1);
                if proc_count.checked_mul(slots).is_none_or(|cap| cap > 32) {
                    return Err(Error::other("invalid pool capacity"));
                }
                (proc_count, slots, processes == 0)
            }
            PoolConfig::Shared(_) => return Err(Error::other("invalid pool capacity")),
        };
        total_slots += proc_count * slots;
        let pool_slots = BTreeMap::from([(pool.clone(), slots)]);
        let pool_names = vec![pool.clone()];
        specs.extend(std::iter::repeat_n(
            ProcessSpec {
                pool,
                pools: pool_names,
                pool_slots,
                slots,
                lazy,
            },
            proc_count,
        ));
    }
    if total_slots > 64 {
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
    #[serde(skip_serializing_if = "Option::is_none")]
    subscriptions: Option<supervisor::Limits>,
    #[serde(skip)]
    pub specs: Vec<ProcessSpec>,
}

impl Plan {
    pub fn dedicated() -> Result<Self> {
        Self::build(
            &Session {
                session: String::new(),
                catalog: json!({}),
            },
            "{}",
            Resources::configured()?,
        )
    }

    pub fn from_env(init: &Session) -> Result<Self> {
        let raw = setting("QUEUECUMBER_POOLS")?;
        Self::build(
            init,
            raw.as_deref().unwrap_or("auto"),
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
        let mut covered: BTreeSet<String> = requested
            .keys()
            .filter(|k| k.as_str() != SHARED_POOL_KEY)
            .cloned()
            .collect();
        if let Some(shared_val) = requested.get(SHARED_POOL_KEY) {
            if *shared_val == "auto" {
                return Err(invalid());
            }
            if let Some(pool_map) = shared_val.get("pools").and_then(Value::as_object) {
                covered.extend(pool_map.keys().cloned());
            }
        }
        for def in defs.values() {
            let name = def["pool"].as_str().ok_or(Error::other("missing pool"))?;
            if !covered.contains(name) {
                requested
                    .entry(name.to_owned())
                    .or_insert_with(|| if auto { json!("auto") } else { json!(1) });
                covered.insert(name.to_owned());
            }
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
        // Pack the minimum before checking memory. A fixed or lazy pool must
        // never be pulled into another process, even on a constrained host.
        if automatic.contains("workflow")
            && automatic.contains("async_io")
            && !pools.contains_key(SHARED_POOL_KEY)
        {
            pools.remove("workflow");
            pools.remove("async_io");
            pools.insert(SHARED_POOL_KEY.into(), shared_io(1, 1));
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
            subscriptions: None,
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
                // Keep the minimum executor set, then reserve space for broker
                // buffers before growing automatic pools.
                if supervisor::enabled() {
                    p.budget_mib = budget_mib.map(|m| {
                        m.saturating_sub(supervisor::BUFFER_MIB)
                            .max(p.estimated_mib)
                    });
                }
                p.expand(init);
                p.budget_mib = budget_mib;
            }
        }
        for spec in &p.specs {
            for (pool_name, count) in &spec.pool_slots {
                *p.capacity.entry(pool_name.clone()).or_default() += count;
            }
        }
        Ok(p)
    }

    fn expand(&mut self, init: &Session) {
        let cpu = self.resources.cpu;
        let target = ((cpu * 2.) as usize).clamp(1, 8);
        let shared = self.automatic.contains("async_io") && !self.pools.contains_key("async_io");
        let io_pool = if shared { SHARED_POOL_KEY } else { "async_io" };
        let io_layout = |(processes, slots)| {
            if shared {
                shared_io(processes, slots)
            } else {
                PoolConfig::Detailed(DetailedPoolConfig { processes, slots })
            }
        };
        // Reserve cheap slots on the first event loop before buying whole
        // compute processes. Otherwise spare CPUs can crowd out async work.
        if self.automatic.contains("async_io") && self.automatic.contains("isolated") {
            self.choose(
                init,
                io_pool,
                (2..=target.min(4)).rev().map(|n| io_layout((1, n))),
            );
        }
        if self.automatic.contains("isolated") {
            let n = ((cpu * 0.75) as usize).clamp(1, 16);
            self.choose(init, "isolated", (2..=n).rev().map(PoolConfig::Count));
        }
        if self.automatic.contains("async_io") {
            if shared {
                // Prefer one event loop per two cores. Try denser layouts at
                // the same capacity before reducing concurrency.
                let loops = (cpu / 2.).ceil().clamp(1., 4.) as usize;
                let choices = (2..=target).rev().flat_map(|n| {
                    (1..=loops)
                        .rev()
                        .filter(move |&k| n % k == 0)
                        .map(move |k| (k, n / k))
                });
                self.choose(init, io_pool, choices.map(io_layout));
            } else {
                // Retain the dedicated policy when the workflow pool is pinned.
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
                .map(io_layout);
                self.choose(init, io_pool, candidates);
            }
        }
        if self.automatic.contains("blocking_io") && cpu >= 2. {
            // Keep blocking calls off the event loops. Prefer separate
            // interpreters, then add a second thread per process.
            let choices = [(2, 2), (2, 1), (1, 2)]
                .into_iter()
                .filter(|(processes, slots)| (processes * slots) as f64 <= cpu)
                .map(|(processes, slots)| {
                    PoolConfig::Detailed(DetailedPoolConfig { processes, slots })
                });
            self.choose(init, "blocking_io", choices);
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
            if specs.iter().map(|s| s.slots).sum::<usize>() > 32 {
                denied.insert("slot limit");
                continue;
            }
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

    pub async fn plan_sources(&mut self, only: bool) -> Result<Option<supervisor::Setup>> {
        let limits = supervisor::Limits::configured(
            self.budget_mib
                .map(|m| m.saturating_sub(self.estimated_mib)),
            self.resources.cpu,
        );
        let setup = supervisor::setup(only, limits).await?;
        self.subscriptions = setup.as_ref().map(|s| s.limits);
        Ok(setup)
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
        if let Some(limits) = self.subscriptions {
            println!("Subscriptions: {}", json!(limits));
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
            let n = self
                .specs
                .iter()
                .filter(|s| s.pool_slots.contains_key(name))
                .count();
            let is_shared = self
                .specs
                .iter()
                .any(|s| s.pool_slots.contains_key(name) && s.pools.len() > 1);
            let is_lazy = self
                .specs
                .iter()
                .any(|s| s.pool_slots.contains_key(name) && s.lazy);
            let mode = if is_shared && self.automatic.contains(name) {
                "auto/shared"
            } else if self.automatic.contains(name) {
                "auto"
            } else if is_shared && is_lazy {
                "shared/lazy"
            } else if is_shared {
                "shared"
            } else if is_lazy {
                "lazy"
            } else {
                "fixed"
            };
            println!(
                "{name:<16} {n:>10} {:>8} {capacity:>10}  {mode}",
                capacity / n.max(1)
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
    #[cfg(feature = "source-amqp")]
    fn ac01_subscription_routes_do_not_consume_slots() {
        let session = Session {
            session: "test".into(),
            catalog: json!({"resources.wait.v1":{"pool":"workflow","queue":"default"}}),
        };
        let before = Plan::build(&session, "auto", resources(2., 2048))
            .unwrap()
            .report();
        let plan: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/plan.json")).unwrap();
        let manifest = json!({"handlers":{"resources.wait.v1":{"kind":"workflow","definition":session.catalog["resources.wait.v1"],"signals":plan["schemas"]}},"subscriptions":[plan]});
        let mut registry = crate::subscriptions::Registry::default();
        registry.install(&manifest).unwrap();
        let recovered = Session {
            session: "other".into(),
            catalog: Value::Object(
                manifest["handlers"]
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(n, h)| (n.clone(), h["definition"].clone()))
                    .collect(),
            ),
        };
        assert_eq!(session.catalog, recovered.catalog);
        assert_eq!(
            before,
            Plan::build(&recovered, "auto", resources(2., 2048))
                .unwrap()
                .report()
        );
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
            PoolConfig::Detailed(DetailedPoolConfig {
                processes: 2,
                slots: 4,
            }),
        );
        let specs = build_pool_specs(&init, multi).unwrap();
        let async_io: Vec<_> = specs.iter().filter(|s| s.pool == "async_io").collect();
        assert_eq!(async_io.len(), 2);
        assert!(async_io.iter().all(|s| s.slots == 4 && !s.lazy));
    }

    #[test]
    fn pools_handles_zero_and_rejects_multislot_for_isolated() {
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
            PoolConfig::Detailed(DetailedPoolConfig {
                processes: 0,
                slots: 4,
            }),
        );
        let specs = build_pool_specs(&init, lazy_mux).unwrap();
        let async_io: Vec<_> = specs.iter().filter(|s| s.pool == "async_io").collect();
        assert_eq!(async_io.len(), 1);
        assert_eq!(async_io[0].slots, 4);
        assert!(async_io[0].lazy);

        for pool in ["workflow", "blocking_io"] {
            let mut mux = BTreeMap::new();
            mux.insert(
                pool.to_string(),
                PoolConfig::Detailed(DetailedPoolConfig {
                    processes: 1,
                    slots: 4,
                }),
            );
            let specs = build_pool_specs(&init, mux).unwrap();
            let group: Vec<_> = specs.iter().filter(|s| s.pool == pool).collect();
            assert_eq!(group.len(), 1);
            assert_eq!(group[0].slots, 4);
        }

        let mut bad = BTreeMap::new();
        bad.insert(
            "isolated".to_string(),
            PoolConfig::Detailed(DetailedPoolConfig {
                processes: 1,
                slots: 2,
            }),
        );
        assert!(build_pool_specs(&init, bad).is_err());
    }

    #[test]
    fn shared_capacity_limits_include_every_process_and_implicit_pool() {
        let init = test_catalog();
        let valid = |processes: usize, slots: usize, extra: usize| {
            let raw = serde_json::json!({
                "shared": {"processes": processes, "pools": {"async_io": slots, "workflow": 1}},
                "blocking_io": extra
            });
            Plan::build(&init, &raw.to_string(), resources(4., 2048)).is_ok()
        };
        // 32 async + 2 workflow + 29 blocking + 1 implicit isolated.
        assert!(valid(2, 16, 29));
        assert!(!valid(2, 16, 30));
        assert!(!valid(2, 17, 1));
        assert!(!valid(2, 24, 1));
        assert!(!valid(usize::MAX, 2, 1));
        assert!(valid(0, 32, 1));
        assert!(!valid(0, 33, 1));
    }

    #[test]
    fn pools_supports_shared_multipool_and_rejects_invalid() {
        let init = test_catalog();
        let raw = r#"{"shared":{"processes":1,"pools":{"workflow":4,"async_io":8,"blocking_io":4}},"isolated":0}"#;
        let plan = Plan::build(&init, raw, resources(4., 2048)).unwrap();
        assert_eq!(plan.specs.len(), 2);
        let shared = plan.specs.iter().find(|s| s.pools.len() == 3).unwrap();
        assert_eq!(shared.pool, "async_io,blocking_io,workflow");
        assert_eq!(shared.slots, 16);
        assert!(!shared.lazy);
        assert_eq!(plan.capacity["workflow"], 4);
        assert_eq!(plan.capacity["async_io"], 8);
        assert_eq!(plan.capacity["blocking_io"], 4);
        assert_eq!(plan.capacity["isolated"], 1);
        assert!(plan.specs.iter().any(|s| s.pool == "isolated" && s.lazy));

        // Lazy shared process with processes: 0.
        let lazy = Plan::build(
            &init,
            r#"{"shared":{"processes":0,"pools":{"workflow":2,"async_io":2}}}"#,
            resources(2., 1024),
        )
        .unwrap();
        let shared_lazy = lazy.specs.iter().find(|s| s.pools.len() == 2).unwrap();
        assert!(shared_lazy.lazy);
        assert_eq!(shared_lazy.slots, 4);

        for bad in [
            r#"{"shared":"auto"}"#,
            r#"{"shared":{"processes":1,"pools":{"workflow":2,"isolated":1}}}"#,
            r#"{"workflow":1,"shared":{"processes":1,"pools":{"workflow":2,"async_io":2}}}"#,
            r#"{"workflow":{"processes":1,"pools":{"workflow":2}}}"#,
        ] {
            assert!(
                Plan::build(&init, bad, resources(4., 4096)).is_err(),
                "{bad}"
            );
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
    fn ac202_auto_shares_event_loops_and_charges_each_process_once() {
        let catalog = test_catalog();
        for (cpu, processes, slots) in [(1., 1, 2), (2., 1, 4), (3., 2, 3), (4., 2, 4), (8., 4, 2)]
        {
            let p = Plan::build(&catalog, "auto", resources(cpu, 4096)).unwrap();
            assert_eq!(
                p.report()["pools"]["shared"],
                json!({
                    "processes":processes,"pools":{"workflow":1,"async_io":slots}
                })
            );
            assert_eq!(p.capacity["workflow"], processes);
            assert_eq!(p.capacity["async_io"], processes * slots);
            assert!(
                p.specs
                    .iter()
                    .filter(|s| s.pool == "isolated")
                    .all(|s| s.slots == 1)
            );
        }
        let p = Plan::build(&catalog, "auto", resources(4., 2048)).unwrap();
        assert_eq!(p.specs.len(), 7);
        assert_eq!(p.estimated_mib, 1280);
        assert_eq!(
            p.report()["capacity"],
            json!({"workflow":2,"isolated":3,"async_io":8,"blocking_io":4})
        );
        assert_eq!(
            p.report()["pools"]["blocking_io"],
            json!({"processes":2,"slots":2})
        );
        let tight = Plan::build(&catalog, "auto", resources(4., 1440)).unwrap();
        assert_eq!(tight.report()["pools"]["shared"]["processes"], 2);
        assert_eq!(tight.estimated_mib, 1120);
        let small = Plan::build(&catalog, "auto", resources(4., 1024)).unwrap();
        assert_eq!(small.report()["pools"]["shared"]["processes"], 1);
        assert!(small.capacity["async_io"] >= 4);
        assert!(small.estimated_mib <= 819);
        let p = Plan::build(&catalog, "auto", resources(16., 1200)).unwrap();
        assert_eq!(p.capacity["async_io"], 4);
        assert_eq!(p.capacity["isolated"], 4);
        assert_eq!(p.estimated_mib, 960);
    }

    #[test]
    fn ac202_minimum_and_explicit_layouts() {
        let catalog = test_catalog();
        for resources in [
            resources(4., 600),
            Resources {
                memory_mib: None,
                ..resources(4., 2048)
            },
            Resources {
                memory_pressure: true,
                ..resources(4., 2048)
            },
        ] {
            let p = Plan::build(&catalog, "auto", resources).unwrap();
            assert_eq!(p.specs.len(), 3);
            assert_eq!(p.estimated_mib, 480);
            assert_eq!(p.report()["total_slots"], 4);
        }
        assert!(Plan::build(&catalog, "auto", resources(4., 599)).is_err());
        let fixed = Plan::build(&catalog, "{}", resources(4., 2048)).unwrap();
        assert_eq!(fixed.specs.len(), 4);
        assert!(fixed.automatic.is_empty());
        for raw in [
            r#"{"workflow":0,"async_io":"auto"}"#,
            r#"{"workflow":"auto","async_io":2}"#,
            r#"{"async_io":"auto"}"#,
        ] {
            let p = Plan::build(&catalog, raw, resources(4., 2048)).unwrap();
            assert!(p.specs.iter().all(|s| s.pools.len() == 1));
        }
        let p=Plan::build(&catalog,r#"{"shared":{"processes":0,"pools":{"blocking_io":2}},"workflow":"auto","async_io":"auto"}"#,resources(4.,2048)).unwrap();
        assert!(
            p.specs
                .iter()
                .any(|s| s.pool == "blocking_io" && s.lazy && s.slots == 2)
        );
        let p = Plan::build(
            &catalog,
            r#"{"workflow":"auto","async_io":"auto","isolated":0}"#,
            resources(4., 2048),
        )
        .unwrap();
        assert!(p.specs.iter().any(|s| s.pools.len() == 2));
        assert!(p.specs.iter().any(|s| s.pool == "isolated" && s.lazy));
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
            r#"{"isolated":{"processes":1,"slots":2}}"#,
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
                            assert_eq!(p.specs.iter().any(|s| s.pools.len() == 2), mask & 3 == 3);
                            assert!(p.capacity.values().sum::<usize>() <= 32);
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
                            let n = catalog.catalog.as_object().unwrap().len() as u64;
                            let saving = if mask & 3 == 3 {
                                PROCESS_MIB - EXTRA_SLOT_MIB
                            } else {
                                0
                            };
                            assert!(SUPERVISOR_MIB + n * PROCESS_MIB - saving > ram * 80 / 100);
                        }
                    }
                }
            }
        }
    }
}
