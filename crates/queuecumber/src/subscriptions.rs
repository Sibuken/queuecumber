pub mod cli;
// Native subscription plans. No connection or Python runtime is needed to evaluate a plan.
mod compile;
#[cfg(feature = "source-amqp")]
pub(crate) mod credentials;
mod driver;
mod eval;
mod json;
mod policy;
#[cfg(test)]
mod tests;

#[cfg(test)]
use compile::Compiler;
use compile::Rule;
use eval::{Context, Observer, V};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Debug, serde::Serialize)]
pub struct Error {
    pub code: &'static str,
    pub path: String,
    pub definition: String,
}
type Result<T> = std::result::Result<T, Error>;
fn valid_name(s: &str) -> bool {
    (1..=128).contains(&s.len())
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
}
impl Error {
    fn new(code: &'static str, path: &str) -> Self {
        Self {
            code,
            path: path.into(),
            definition: String::new(),
        }
    }
    fn identify(&mut self, plan: &Value) {
        self.definition = plan["name"]
            .as_str()
            .filter(|s| valid_name(s))
            .unwrap_or("subscription")
            .into();
    }
}

pub struct Program {
    pub plan: Value,
    rules: Vec<Rule>,
    nodes: usize,
    repeated_parse: Option<u16>,
}
impl Program {
    fn decide(&self, ctx: &mut Context<impl Observer>) -> Result<Value> {
        ctx.repeated_parse = self.repeated_parse;
        for (index, rule) in self.rules.iter().enumerate() {
            ctx.observer.enter(index, "predicate");
            let flag = ctx.eval(&rule.predicate)?.json(&rule.predicate.path)?;
            if !flag
                .as_bool()
                .ok_or_else(|| Error::new("TypeMismatch", &rule.predicate.path))?
            {
                continue;
            }
            ctx.observer.enter(index, "signal_id");
            let event_id = ctx.eval(&rule.id)?.id("InvalidId", &rule.id.path)?;
            let id = json!([ctx.input["source_id"], event_id]).to_string();
            if id.len() > 1024 {
                return Err(Error::new("LimitExceeded", &rule.id.path));
            }
            ctx.observer.enter(index, "target");
            let target = ctx.eval(&rule.target)?.id("InvalidId", &rule.target.path)?;
            let mut out = json!({"outcome":"signal","schema_id":rule.schema_id,"signal_id":id});
            if rule.direct {
                out["run_id"] = uuid::Uuid::parse_str(&target)
                    .map_err(|_| Error::new("InvalidId", &rule.target.path))?
                    .to_string()
                    .into();
            } else {
                out["workflow_id"] = target.into();
                if let Some(guard) = &rule.guard {
                    let expected = ctx.eval(guard)?;
                    if expected != V::Missing {
                        let text = expected.id("InvalidGuard", &guard.path)?;
                        out["expected_run_id"] = uuid::Uuid::parse_str(&text)
                            .map_err(|_| Error::new("InvalidGuard", &guard.path))?
                            .to_string()
                            .into();
                    }
                }
            }
            ctx.observer.enter(index, "projection");
            let payload = ctx.eval(&rule.payload)?.json(&rule.payload.path)?;
            if !compile::shape(&self.plan["schemas"][&rule.schema_id], Some(&payload), 1) {
                return Err(Error::new("TypeMismatch", &rule.payload.path));
            }
            out["payload"] = payload;
            json::size(&out, json::MAX_PLAN, &rule.payload.path)?;
            return Ok(out);
        }
        Ok(json!({"outcome":"ignore"}))
    }
    pub fn project(&self, input: &Value) -> Value {
        Context::new(input)
            .and_then(|mut ctx| self.decide(&mut ctx))
            .unwrap_or_else(|e| invalid(&e))
    }
}
fn invalid(e: &Error) -> Value {
    json!({"outcome":"invalid","code":e.code,"path":e.path})
}

#[derive(Default)]
pub struct Registry {
    pub plans: BTreeMap<(String, String), Arc<Program>>,
    #[cfg(test)]
    compilations: usize,
}
impl Registry {
    pub fn install(&mut self, catalog: &Value) -> Result<()> {
        let Some(list) = catalog.get("subscriptions") else {
            self.plans.clear();
            return Ok(());
        };
        let mut next = BTreeMap::new();
        for plan in list
            .as_array()
            .ok_or_else(|| Error::new("InvalidPlan", "subscriptions"))?
        {
            let key = (
                plan["name"].as_str().unwrap_or_default().into(),
                plan["version"].as_str().unwrap_or_default().into(),
            );
            let mut err = Error::new("DefinitionConflict", "subscriptions");
            err.identify(plan);
            if next.contains_key(&key) {
                return Err(err);
            }
            let program = match self.plans.get(&key) {
                Some(current) if current.plan == *plan => current.clone(),
                old => {
                    let program = Program::compile(plan)?;
                    if old.is_some() {
                        return Err(err);
                    }
                    #[cfg(test)]
                    {
                        self.compilations += 1;
                    }
                    Arc::new(program)
                }
            };
            for (i, rule) in program.rules.iter().enumerate() {
                if !catalog["handlers"].as_object().is_some_and(|handlers| {
                    handlers.values().any(|h| {
                        h["kind"] == "workflow"
                            && h["signals"][&rule.schema_id] == plan["schemas"][&rule.schema_id]
                    })
                }) {
                    let mut e = Error::new("UnknownSignal", &format!("rules[{i}].schema_id"));
                    e.identify(plan);
                    return Err(e);
                }
            }
            next.insert(key, program);
        }
        self.plans = next;
        Ok(())
    }
}

#[cfg(feature = "source-amqp")]
mod amqp;

pub mod supervisor;
