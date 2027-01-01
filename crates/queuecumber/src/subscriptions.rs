pub mod cli;
// Native subscription plans. No connection or Python runtime is needed to evaluate a plan.
mod compile;
#[cfg(feature = "source-amqp")]
pub(crate) mod credentials;
mod delivery;
mod driver;
mod eval;
mod json;
mod policy;
#[cfg(test)]
mod tests;

#[cfg(test)]
use compile::Compiler;
use compile::{Action, Rule};
use eval::{Context, Observer, V};
use queuecumber_core::sources::{EventAction, SignalTarget};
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

enum Destination {
    Start(String, String),
    Signal(SignalTarget, String),
}

pub struct Program {
    policy: delivery::DeliveryPolicy,
    concurrency: usize,
    pub plan: Value,
    rules: Vec<Rule>,
    nodes: usize,
    repeated_parse: Option<u16>,
}
impl Program {
    fn decide(&self, ctx: &mut Context<impl Observer>) -> Result<Option<EventAction>> {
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
            ctx.observer.enter(
                index,
                match rule.action {
                    Action::Start { .. } => "event_id",
                    Action::Signal { .. } => "signal_id",
                },
            );
            let event_id = ctx.eval(&rule.id)?.id("InvalidId", &rule.id.path)?;
            let recipient = match &rule.action {
                Action::Start { workflow } => Destination::Start(workflow.clone(), event_id),
                Action::Signal {
                    target,
                    direct,
                    guard,
                } => {
                    let id = json!([ctx.input["source_id"], event_id]).to_string();
                    if id.len() > 1024 {
                        return Err(Error::new("LimitExceeded", &rule.id.path));
                    }
                    ctx.observer.enter(index, "target");
                    let address = ctx.eval(target)?.id("InvalidId", &target.path)?;
                    let route = if *direct {
                        SignalTarget::Run {
                            run_id: uuid::Uuid::parse_str(&address)
                                .map_err(|_| Error::new("InvalidId", &target.path))?,
                        }
                    } else {
                        let mut expected_run_id = None;
                        if let Some(guard) = guard {
                            let expected = ctx.eval(guard)?;
                            if expected != V::Missing {
                                let text = expected.id("InvalidGuard", &guard.path)?;
                                expected_run_id = Some(
                                    uuid::Uuid::parse_str(&text)
                                        .map_err(|_| Error::new("InvalidGuard", &guard.path))?,
                                );
                            }
                        }
                        SignalTarget::Workflow {
                            workflow_id: address,
                            expected_run_id,
                        }
                    };
                    Destination::Signal(route, id)
                }
            };
            ctx.observer.enter(index, "projection");
            let payload = ctx.eval(&rule.payload)?.json(&rule.payload.path)?;
            if !compile::shape(&self.plan["schemas"][&rule.schema_id], Some(&payload), 1) {
                return Err(Error::new("TypeMismatch", &rule.payload.path));
            }
            let schema_id = rule.schema_id.clone();
            let action = match recipient {
                Destination::Start(workflow, event_id) => EventAction::Start {
                    workflow,
                    event_id,
                    schema_id,
                    input: payload,
                },
                Destination::Signal(target, signal_id) => EventAction::Signal {
                    target,
                    signal_id,
                    schema_id,
                    payload,
                },
            };
            json::size(&action, json::MAX_PLAN, &rule.payload.path)?;
            return Ok(Some(action));
        }
        Ok(None)
    }
    fn evaluate(&self, input: &Value) -> Result<Option<EventAction>> {
        Context::new(input).and_then(|mut ctx| self.decide(&mut ctx))
    }

    pub fn project(&self, input: &Value) -> Value {
        match self.evaluate(input) {
            Ok(Some(action)) => json!(action),
            Ok(None) => json!({"outcome":"ignore"}),
            Err(e) => invalid(&e),
        }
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
                let schema = &plan["schemas"][&rule.schema_id];
                let handlers = &catalog["handlers"];
                let (valid, error) = match &rule.action {
                    Action::Signal { .. } => (
                        handlers.as_object().is_some_and(|hs| {
                            hs.values().any(|h| {
                                h["kind"] == "workflow" && h["signals"][&rule.schema_id] == *schema
                            })
                        }),
                        "UnknownSignal",
                    ),
                    Action::Start { workflow } => {
                        let h = &handlers[workflow];
                        (
                            h["kind"] == "workflow"
                                && h["input"] == *schema
                                && h["definition"]["input"] == rule.schema_id
                                && h["definition"].get("key_version").is_none(),
                            "UnknownWorkflow",
                        )
                    }
                };
                if !valid {
                    let mut e = Error::new(error, &format!("rules[{i}].schema_id"));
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
