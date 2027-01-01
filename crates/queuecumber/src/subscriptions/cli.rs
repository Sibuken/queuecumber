use super::*;
use std::io::{self, BufRead, Read};

fn read(file: &str, limit: usize, depth: usize, path: &str) -> Result<Value> {
    let mut buffer = vec![];
    let n = if file == "-" {
        io::stdin()
            .lock()
            .take(limit as u64 + 1)
            .read_until(b'\n', &mut buffer)
    } else {
        std::fs::File::open(file).and_then(|f| f.take(limit as u64 + 1).read_to_end(&mut buffer))
    }
    .map_err(|_| Error::new("InvalidInput", path))?;
    if n > limit && !(file == "-" && buffer.last() == Some(&b'\n')) {
        return Err(Error::new("LimitExceeded", path));
    }
    json::parse(&buffer, depth, path)
}

pub fn command(args: &[String]) -> i32 {
    let result = run(args);
    let (value, code) = match result {
        Ok(v) if v["outcome"] == "invalid" => (v, 2),
        Ok(v) => (v, 0),
        Err(e) => (json!(e), 3),
    };
    println!("{value}");
    code
}
fn run(args: &[String]) -> Result<Value> {
    #[cfg(feature = "source-amqp")]
    match args {
        [cmd, file] if cmd == "keygen" => return credentials::generate(file),
        [cmd] if cmd == "seal" => return credentials::seal(&read("-", 16384, 8, "credentials")?),
        _ => {}
    }
    let [cmd, plan_flag, plan, other @ ..] = args else {
        return Err(Error::new("Usage", "command"));
    };
    if plan_flag != "--plan" {
        return Err(Error::new("Usage", "plan"));
    }
    let raw = read(plan, json::MAX_PLAN, 100, "plan")?;
    let program = Program::compile(&raw)?;
    if cmd == "validate" && other.is_empty() {
        return Ok(json!({"valid":true}));
    }
    if let [flag, file] = other
        && matches!(cmd.as_str(), "test" | "explain")
        && flag == "--input"
    {
        let input = read(
            file,
            json::MAX_BODY + json::MAX_HEADERS + 16384,
            json::MAX_DEPTH + 1,
            "input",
        );
        return Ok(if cmd == "explain" {
            explain(&program, input)
        } else {
            input
                .map(|v| program.project(&v))
                .unwrap_or_else(|e| invalid(&e))
        });
    }
    Err(Error::new("Usage", "input"))
}

#[derive(Default)]
struct Trace {
    rule: Option<usize>,
    stage: Option<&'static str>,
    json_parses: usize,
    parsed_bytes: usize,
    json_reuses: usize,
    skipped_visits: usize,
    reason: Option<&'static str>,
    null_branch: Option<String>,
}

impl Observer for &mut Trace {
    fn enter(&mut self, index: usize, stage: &'static str) {
        self.rule = Some(index);
        self.stage = Some(stage);
    }
    fn parse(&mut self, bytes: usize) {
        self.json_parses += 1;
        self.parsed_bytes += bytes;
    }
    fn reuse(&mut self, visits: usize) {
        self.skipped_visits += visits;
        self.json_reuses += 1;
    }
    fn branch(&mut self, node: &compile::Node, yes: bool) {
        let fallback = &node.args[2];
        if !yes && fallback.op == compile::Op::Lit && fallback.data.is_null() {
            self.null_branch = Some(node.path.clone());
        }
    }
    fn reason(&mut self, reason: &'static str) {
        self.reason = Some(reason);
    }
}

// Resolve a plan path only after a failure. Never echo literal values or
// source keys. A projected field name must appear in the signal schema.
fn locate(node: &compile::Node, path: &str, schema: &Value, report: &mut Value) {
    if node.path == path {
        report["operator"] = json!(node.op);
        return;
    }
    for (index, child) in node.args.iter().enumerate() {
        if path.starts_with(&child.path) {
            if node.op == compile::Op::Object
                && let Some(field) = node.data[index].as_str().filter(|s| valid_name(s))
                && schema["properties"].get(field).is_some()
            {
                report["field"] = json!(field);
            }
            locate(child, path, schema, report);
            break;
        }
    }
}

fn explain(program: &Program, input: Result<Value>) -> Value {
    let mut trace = Trace::default();
    let (mut visits, mut charged_bytes) = (0, 0);
    let result = input.and_then(|value| {
        let mut ctx = Context::observe(&value, &mut trace)?;
        let decision = program.decide(&mut ctx);
        (visits, charged_bytes) = ctx.usage();
        decision
    });
    // Build an allowlist from scratch. A successful projection includes
    // identifiers and user data that must never appear in a diagnostic.
    let mut report = match result {
        Ok(None) => {
            trace.rule = None;
            json!({"outcome":"ignore"})
        }
        Ok(Some(EventAction::Start { .. })) => json!({"outcome":"start"}),
        Ok(Some(EventAction::Signal { .. })) => json!({"outcome":"signal"}),
        Err(e) => {
            let mut out = invalid(&e);
            if let Some(i) = trace.rule {
                let rule = &program.rules[i];
                let schema = &program.plan["schemas"][&rule.schema_id];
                let address = match &rule.action {
                    Action::Signal { target, guard, .. } => {
                        [Some(target.as_ref()), guard.as_deref()]
                    }
                    Action::Start { .. } => [None, None],
                };
                for root in [&rule.predicate, &rule.id, &rule.payload]
                    .into_iter()
                    .chain(address.into_iter().flatten())
                {
                    if e.path.starts_with(&root.path) {
                        locate(root, &e.path, schema, &mut out);
                        break;
                    }
                }
            }
            if let Some(reason) = trace.reason {
                out["reason"] = if trace.null_branch == Some(format!("{}.args[0]", e.path)) {
                    json!("check_failed")
                } else {
                    json!(reason)
                };
            }
            out
        }
    };
    report["rule"] = json!(trace.rule);
    report["stage"] = json!(trace.stage.unwrap_or("input"));
    report["nodes"] = json!(program.nodes);
    report["visits"] = json!(visits - trace.skipped_visits);
    report["charged_visits"] = json!(visits);
    report["charged_bytes"] = json!(charged_bytes);
    report["json_parses"] = json!(trace.json_parses);
    report["json_reuses"] = json!(trace.json_reuses);
    report["parsed_bytes"] = json!(trace.parsed_bytes);
    report
}
