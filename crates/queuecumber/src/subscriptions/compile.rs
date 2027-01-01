use super::*;
use std::sync::LazyLock;

pub(super) fn schema(source: &str) -> jsonschema::Validator {
    jsonschema::validator_for(&serde_json::from_str(source).expect("bundled schema"))
        .expect("valid contract")
}
static IR: LazyLock<jsonschema::Validator> =
    LazyLock::new(|| schema(include_str!("../../contracts/plan.schema.json")));

#[derive(Clone, Copy, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Op {
    Lit,
    Path,
    Array,
    Object,
    Get,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    In,
    And,
    Or,
    Not,
    Exists,
    IsNull,
    IsString,
    IsObject,
    Coalesce,
    Default,
    Require,
    IfElse,
    ParseJson,
    DecodeBase64,
    Concat,
    Lower,
    Upper,
    StartsWith,
    Contains,
    Length,
    First,
    AsString,
    AsInt,
    AsBool,
    AsFloat,
    VersionMatches,
    Split,
    Replace,
}
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Any,
    Bool,
    String,
    Int,
    Float,
    Bytes,
    Array,
    Object,
    Null,
}

pub(super) struct Node {
    pub op: Op,
    pub path: String,
    pub data: Value,
    pub literal_bytes: u32,
    pub parse_id: u16,
    pub args: Vec<Node>,
    kind: Kind,
}
#[derive(Default)]
pub(super) struct Compiler {
    count: usize,
    parses: BTreeMap<Vec<u8>, (u16, usize)>,
}
impl Compiler {
    // All operations are pure. Equal plans have equal inputs for a delivery.
    // Retain one repeated decode, never a table of untrusted per-event values.
    pub fn repeated_parse(&self) -> Option<u16> {
        self.parses
            .values()
            .filter(|(_, count)| *count > 1)
            .max_by_key(|(_, count)| *count)
            .map(|(id, _)| *id)
    }
    pub fn expr(&mut self, v: &Value, depth: usize, path: &str) -> Result<Node> {
        self.count += 1;
        if depth > json::MAX_DEPTH || self.count > 2048 {
            return Err(Error::new("LimitExceeded", path));
        }
        let bad = || Error::new("InvalidExpression", path);
        let op: Op = serde_json::from_value(v["op"].clone()).map_err(|_| bad())?;
        let mut args = vec![];
        let mut parse_id = 0;
        let mut data = Value::Null;
        use Op::*;
        match op {
            Lit => data = v.get("value").ok_or_else(bad)?.clone(),
            Path => {
                let root = v["root"].as_str().ok_or_else(bad)?;
                if !matches!(
                    root,
                    "body" | "routing_key" | "headers" | "metadata" | "source_id"
                ) {
                    return Err(bad());
                }
                let segments = v["segments"].as_array().ok_or_else(bad)?;
                if segments.len() > 32 || segments.iter().any(|k| !k.is_string() && !k.is_u64()) {
                    return Err(bad());
                }
                data = Value::Array(
                    std::iter::once(Value::from(root))
                        .chain(segments.iter().cloned())
                        .collect(),
                );
            }
            Object => {
                let fields = v["fields"].as_object().ok_or_else(bad)?;
                data = Value::Array(fields.keys().cloned().map(Value::from).collect());
                for (i, x) in fields.values().enumerate() {
                    args.push(self.expr(x, depth + 1, &format!("{path}.fields[{i}]"))?)
                }
            }
            _ => {
                let key = if op == Array { "items" } else { "args" };
                let items = v[key].as_array().ok_or_else(bad)?;
                let range = match op {
                    Array => 0..=2048,
                    Coalesce | Concat => 1..=256,
                    IfElse | Replace => 3..=3,
                    Get | Eq | Ne | Lt | Le | Gt | Ge | In | And | Or | Default | StartsWith
                    | Contains | VersionMatches | Split => 2..=2,
                    _ => 1..=1,
                };
                if !range.contains(&items.len()) {
                    return Err(bad());
                }
                for (i, x) in items.iter().enumerate() {
                    args.push(self.expr(x, depth + 1, &format!("{path}.{key}[{i}]"))?)
                }
            }
        }
        let expect = |i: usize, kinds: &[Kind]| -> Result<()> {
            if args[i].kind != Kind::Any && !kinds.contains(&args[i].kind) {
                return Err(Error::new("TypeMismatch", &args[i].path));
            }
            Ok(())
        };
        let constant = |i: usize| {
            args[i]
                .data
                .as_str()
                .filter(|_| args[i].op == Lit)
                .ok_or_else(bad)
        };
        use Kind as K;
        let kind = match op {
            Lit if data.is_string() => K::String,
            Lit if data.is_boolean() => K::Bool,
            Lit if data.is_i64() => K::Int,
            Lit if data.is_f64() => K::Float,
            Lit if data.is_null() => K::Null,
            Lit => return Err(bad()),
            Path => K::Any,
            Array => K::Array,
            Object => K::Object,
            Get => {
                if args[1].op != Lit || !(args[1].data.is_string() || args[1].data.is_u64()) {
                    return Err(bad());
                }
                K::Any
            }
            Eq | Ne | Exists | IsNull | IsObject | IsString => K::Bool,
            Lt | Le | Gt | Ge => {
                for i in 0..2 {
                    expect(i, &[K::Int, K::Float, K::String])?
                }
                if args[0].kind != K::Any {
                    expect(1, &[args[0].kind])?
                }
                K::Bool
            }
            In => {
                expect(1, &[K::Array])?;
                K::Bool
            }
            And | Or | Not => {
                for i in 0..args.len() {
                    expect(i, &[K::Bool])?
                }
                K::Bool
            }
            IfElse => {
                expect(0, &[K::Bool])?;
                K::Any
            }
            Coalesce | Default | Require => K::Any,
            ParseJson => {
                // Use the entire expression, including literal types. The
                // compiler's node limit bounds the number of distinct IDs.
                let key = serde_json::to_vec(v).map_err(|_| bad())?;
                let next = self.parses.len() as u16;
                let (id, count) = self.parses.entry(key).or_insert((next, 0));
                *count += 1;
                parse_id = *id;
                expect(0, &[K::Bytes, K::String])?;
                K::Any
            }
            DecodeBase64 => {
                expect(0, &[K::String])?;
                K::Bytes
            }
            Lower | Upper | Concat | StartsWith => {
                for i in 0..args.len() {
                    expect(i, &[K::String])?
                }
                if op == StartsWith { K::Bool } else { K::String }
            }
            Contains => {
                expect(0, &[K::Array, K::String])?;
                K::Bool
            }
            Length => {
                expect(0, &[K::String, K::Array])?;
                K::Int
            }
            First => {
                expect(0, &[K::Array])?;
                K::Any
            }
            AsString => K::String,
            AsBool => K::Bool,
            AsInt => K::Int,
            AsFloat => K::Float,
            VersionMatches => {
                expect(0, &[K::String])?;
                if version(constant(1)?, true).is_none() {
                    return Err(bad());
                }
                K::Bool
            }
            Split | Replace => {
                expect(0, &[K::String])?;
                if constant(1)?.is_empty() {
                    return Err(bad());
                }
                if op == Split {
                    K::Array
                } else {
                    constant(2)?;
                    K::String
                }
            }
        };
        let literal_bytes = if op == Lit {
            json::size(&data, json::MAX_PLAN, path)? as u32
        } else {
            0
        };
        Ok(Node {
            op,
            literal_bytes,
            parse_id,
            data,
            args,
            path: path.into(),
            kind,
        })
    }
}
pub(super) fn version(s: &str, pattern: bool) -> Option<(u64, Option<u64>)> {
    let (a, b) = s.split_once('.')?;
    fn number(s: &str) -> Option<u64> {
        s.bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| s.parse().ok())
            .flatten()
    }
    Some((
        number(a)?,
        if pattern && b == "x" {
            None
        } else {
            Some(number(b)?)
        },
    ))
}

pub(super) enum Action {
    Signal {
        target: Box<Node>,
        direct: bool,
        guard: Option<Box<Node>>,
    },
    Start {
        workflow: String,
    },
}

pub(super) struct Rule {
    pub predicate: Node,
    pub id: Node,
    pub action: Action,
    pub payload: Node,
    pub schema_id: String,
}

pub(super) fn shape(schema: &Value, value: Option<&Value>, depth: usize) -> bool {
    if depth > 32 {
        return false;
    }
    let Some(s) = schema.as_object() else {
        return false;
    };
    match schema["type"].as_str() {
        Some("object") => {
            let Some(props) = schema["properties"].as_object() else {
                return false;
            };
            let Some(keys) = schema["required"].as_array() else {
                return false;
            };
            s.len() == 4
                && schema["additionalProperties"] == false
                && props.len() == keys.len()
                && props.keys().all(|k| keys.iter().any(|key| key == k))
                && value.is_none_or(|v| {
                    v.as_object().is_some_and(|o| {
                        o.len() == props.len() && props.keys().all(|k| o.contains_key(k))
                    })
                })
                && props
                    .iter()
                    .all(|(k, f)| shape(f, value.map(|v| &v[k]), depth + 1))
        }
        Some("array") => {
            s.len() == 2
                && match value {
                    None => shape(&schema["items"], None, depth + 1),
                    Some(v) => v.as_array().is_some_and(|a| {
                        a.iter()
                            .all(|x| shape(&schema["items"], Some(x), depth + 1))
                    }),
                }
        }
        Some("integer") => s.len() == 1 && value.is_none_or(Value::is_i64),
        Some("number") => s.len() == 1 && value.is_none_or(Value::is_f64),
        Some("boolean") => s.len() == 1 && value.is_none_or(Value::is_boolean),
        Some("string") => {
            s.len() == 1 && value.is_none_or(|v| v.as_str().is_some_and(|s| !s.contains('\0')))
        }
        _ => false,
    }
}
impl Program {
    pub fn compile(plan: &Value) -> Result<Self> {
        let mut e = Self::checked(plan);
        if let Err(err) = &mut e {
            err.identify(plan)
        }
        e
    }
    fn checked(plan: &Value) -> Result<Self> {
        json::size(plan, json::MAX_PLAN, "plan")?;
        if plan["ir_version"].as_i64() != Some(1) {
            return Err(Error::new("UnsupportedVersion", "ir_version"));
        }
        driver::validate(&plan["source"])?;
        let schemas = plan["schemas"]
            .as_object()
            .ok_or_else(|| Error::new("InvalidSchema", "schemas"))?;
        for (id, s) in schemas {
            if id.is_empty() || id.len() > 1024 || !shape(s, None, 1) {
                return Err(Error::new("InvalidSchema", "schemas"));
            }
        }
        let rules = plan["rules"]
            .as_array()
            .ok_or_else(|| Error::new("InvalidPlan", "rules"))?;
        if !(1..=64).contains(&rules.len()) {
            return Err(Error::new("LimitExceeded", "rules"));
        }
        let mut compiler = Compiler::default();
        let mut compiled = vec![];
        for (i, rule) in rules.iter().enumerate() {
            let prefix = format!("rules[{i}]");
            let mut expr = |v: &Value, key: &str| compiler.expr(v, 1, &format!("{prefix}.{key}"));
            let start = rule["start"].as_str();
            let schema_id = rule["schema_id"]
                .as_str()
                .filter(|s| schemas.contains_key(*s))
                .ok_or_else(|| {
                    let code = if start.is_some() {
                        "UnknownInput"
                    } else {
                        "UnknownSignal"
                    };
                    Error::new(code, &format!("{prefix}.schema_id"))
                })?;
            let predicate = expr(&rule["when"], "when")?;
            if !matches!(predicate.kind, Kind::Bool | Kind::Any) {
                return Err(Error::new("TypeMismatch", &predicate.path));
            }
            let (action, id, payload) = if let Some(workflow) = start {
                (
                    Action::Start {
                        workflow: workflow.to_owned(),
                    },
                    expr(&rule["event_id"], "event_id")?,
                    expr(&rule["input"], "input")?,
                )
            } else {
                let target = &rule["target"];
                let direct = target.get("run_id").is_some();
                let key = if direct { "run_id" } else { "workflow_id" };
                (
                    Action::Signal {
                        direct,
                        target: Box::new(expr(&target[key], &format!("target.{key}"))?),
                        guard: target
                            .get("expected_run_id")
                            .map(|v| expr(v, "target.expected_run_id").map(Box::new))
                            .transpose()?,
                    },
                    expr(&rule["signal_id"], "signal_id")?,
                    expr(&rule["payload"], "payload")?,
                )
            };
            compiled.push(Rule {
                predicate,
                id,
                action,
                payload,
                schema_id: schema_id.into(),
            });
        }
        if let Err(e) = IR.validate(plan) {
            return Err(Error::new(
                "InvalidPlan",
                &format!("plan{}", e.instance_path()),
            ));
        }
        let concurrency =
            plan.get("concurrency")
                .map_or(Some(1), Value::as_u64)
                .filter(|n| {
                    (1..=8).contains(n)
                        && *n <= plan["source"]["options"]["prefetch"].as_u64().unwrap_or(1)
                })
                .ok_or_else(|| Error::new("InvalidOptions", "concurrency"))? as usize;
        let mut ttls = BTreeMap::new();
        for r in rules {
            if let Some(target) = r["start"].as_str() {
                let ttl = r.get("ttl_ms");
                if ttl.is_some_and(|v| !v.is_u64())
                    || ttls
                        .insert(target, ttl)
                        .is_some_and(|previous| previous != ttl)
                {
                    return Err(Error::new("InvalidOptions", "ttl_ms"));
                }
            }
        }
        Ok(Self {
            concurrency,
            policy: delivery::DeliveryPolicy::from_plan(plan),
            plan: plan.clone(),
            rules: compiled,
            nodes: compiler.count,
            repeated_parse: compiler.repeated_parse(),
        })
    }
}
