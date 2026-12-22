//! Project a complete, ordered journal before crossing the executor boundary.
use crate::wire::check;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{Error, Result},
};

fn field<'a>(v: &'a Value, key: &str) -> Result<&'a str> {
    v[key]
        .as_str()
        .ok_or_else(|| Error::other(format!("invalid history field {key}")))
}

fn invocation(row: &Value, cat: &Value, kind: &str) -> Result<Value> {
    let name = field(row, "handler")?;
    let def = &cat[name];
    check(
        def["kind"] == kind
            && def["input"].is_string()
            && def["output"].is_string()
            && row.get("input").is_some(),
    )?;
    // Preserve the recorded fingerprint so the SDK can diagnose a changed definition.
    let registration = row.get("registration").unwrap_or(&def["registration"]);
    check(registration.is_string())?;
    Ok(
        json!({"step_id":field(row,"step_id")?,"handler":name,"input":row["input"],"registration":registration}),
    )
}

fn command(row: &Value, cat: &Value) -> Result<Value> {
    let step = field(row, "step_id")?;
    let mut cmd = json!({"step_id":step});
    match row.get("kind").map(Value::as_str) {
        None => cmd = invocation(row, cat, "activity")?,
        Some(Some(kind)) => {
            match kind {
                "sleep" => {
                    check(
                        row["duration_ms"]
                            .as_u64()
                            .is_some_and(|ms| i64::try_from(ms).is_ok()),
                    )?;
                    cmd["duration_ms"] = row["duration_ms"].clone();
                }
                "read_clock" | "compensate" => {}
                "start_child" => cmd = invocation(row, cat, "workflow")?,
                "wait_child" => cmd["start"] = json!(field(row, "start")?),
                "wait_signal" => {
                    cmd["schema"] = json!(field(row, "schema")?);
                    check(
                        row["timeout_ms"].is_null()
                            || row["timeout_ms"].as_i64().is_some_and(|ms| ms >= 0),
                    )?;
                    cmd["timeout_ms"] = row["timeout_ms"].clone();
                }
                "gather" => {
                    let branches = row["branches"]
                        .as_array()
                        .ok_or_else(|| Error::other("missing branches"))?;
                    check(
                        !branches.is_empty()
                            && row["concurrency"]
                                .as_u64()
                                .is_some_and(|n| n > 0 && i32::try_from(n).is_ok()),
                    )?;
                    let mut calls = Vec::with_capacity(branches.len());
                    for (n, b) in branches.iter().enumerate() {
                        check(field(b, "step_id")? == format!("{step}/b{n}"))?;
                        calls.push(invocation(b, cat, "workflow")?);
                    }
                    cmd["branches"] = Value::Array(calls);
                    cmd["concurrency"] = row["concurrency"].clone();
                }
                "defer_compensation" => {
                    cmd = invocation(row, cat, "activity")?;
                    check(matches!(field(row, "on_failure")?, "STOP" | "CONTINUE"))?;
                    cmd["on_failure"] = row["on_failure"].clone();
                }
                _ => return Err(Error::other("invalid stored command")),
            }
            cmd["kind"] = json!(kind);
        }
        _ => return Err(Error::other("invalid command kind")),
    }
    Ok(cmd)
}

/// New commands must match today's catalog, even when replaying an older run.
/// Comparing the canonical projection also rejects unrecognized routing fields.
fn decision(row: &Value, cat: &Value) -> Result<Value> {
    let mut cmd = command(row, cat)?;
    check(&cmd == row)?;
    let step = field(row, "step_id")?;
    check(
        step.strip_prefix('s')
            .and_then(|n| n.parse::<u64>().ok())
            .is_some_and(|n| n > 0 && step == format!("s{n}")),
    )?;
    let registration = |v: &Value| -> Result<()> {
        let name = field(v, "handler")?;
        check(field(v, "registration")? == field(&cat[name], "registration")?)
    };
    if row.get("handler").is_some() {
        registration(row)?;
    }
    if let Some(branches) = row["branches"].as_array() {
        for branch in branches {
            registration(branch)?;
        }
    }
    if row.get("kind").is_none() {
        // The journal pins activity registration on append.
        cmd.as_object_mut().unwrap().remove("registration");
    }
    Ok(cmd)
}

/// Only these facts from the projected journal are needed to check the reply.
pub struct Recorded {
    count: usize,
    children: Vec<String>,
}

pub struct Projection {
    pub json: Vec<u8>,
    pub recorded: Recorded,
}

#[derive(serde::Serialize)]
struct Answer<'a> {
    event: &'a str,
    // Preserve explicit JSON null, but omit the field for timers and timeouts.
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<&'a Value>,
}

/// Validate the whole batch before passing any command to the journal.
pub fn decisions(
    bytes: Option<&[u8]>,
    waiting: bool,
    history: &Recorded,
    cat: &Value,
    workflow: &Value,
) -> Result<(Vec<Value>, Option<Value>)> {
    let Some(bytes) = bytes else {
        check(!waiting)?;
        return Ok((Vec::new(), None));
    };
    let mut batch: Vec<Value> = serde_json::from_slice(bytes)?;
    check(!batch.is_empty())?;
    let last = batch.len() - 1;
    for (index, row) in batch.iter_mut().enumerate() {
        check(row["step_id"] == format!("s{}", history.count + index + 1))?;
        let deferred = !waiting || index < last;
        check((row["kind"] == "defer_compensation") == deferred)?;
        if row["kind"] == "wait_child" {
            let start = field(row, "start")?;
            check(history.children.iter().any(|id| id == start))?;
        }
        if row["kind"] == "wait_signal" {
            check(
                workflow["signals"]
                    .as_array()
                    .is_some_and(|signals| signals.contains(&row["schema"])),
            )?;
        }
        *row = decision(row, cat)?;
    }
    let next = if waiting { batch.pop() } else { None };
    Ok((batch, next))
}

pub fn project(base: u64, events: &[Value], cat: &Value) -> Result<Projection> {
    check(!events.is_empty() && base == events.len() as u64)?;
    let mut commands = Vec::new();
    let mut expected = BTreeMap::new();
    let mut answers = BTreeMap::<&str, Answer>::new();
    let mut children = Vec::new();
    for (index, row) in events.iter().enumerate() {
        let seq = index + 1;
        check(row["seq"].as_u64() == Some(seq as u64))?;
        let event = field(row, "event")?;
        check((index == 0) == (event == "WorkflowStarted"))?;
        match event {
            "CommandRecorded" => {
                let step = field(row, "step_id")?;
                let mut cmd = command(row, cat)?;
                cmd["event"] = json!("CommandRecorded");
                check(
                    expected
                        .insert(step, row["kind"].as_str().unwrap_or("activity"))
                        .is_none(),
                )?;
                if row["kind"] == "start_child" {
                    children.push(step.to_owned());
                }
                commands.push((seq, cmd));
            }
            "WorkflowStarted"
            | "RetryScheduled"
            | "Wake"
            | "NeedsReview"
            | "Resolved"
            | "SignalReceived"
            | "CompensationStopped"
            | "ChildFailed"
            | "ChildSucceeded" => {}
            "CompensationResumed" => {
                let step = field(row, "step_id")?;
                check(
                    answers
                        .remove(step)
                        .is_some_and(|a| a.event == "ActivityFailed"),
                )?;
                expected.insert(step, "defer_compensation");
            }
            _ => {
                let step = field(row, "step_id")?;
                let kind = expected
                    .remove(step)
                    .ok_or_else(|| Error::other("unexpected answer"))?;
                check(matches!(
                    (kind, event),
                    (
                        "activity" | "defer_compensation",
                        "ActivitySucceeded" | "ActivityFailed"
                    ) | ("sleep", "TimerFired")
                        | ("wait_signal", "SignalTimedOut" | "SignalConsumed")
                        | ("read_clock", "ClockRead")
                        | ("start_child", "ChildStarted")
                        | ("wait_child", "ChildResult")
                        | ("gather", "GatherCompleted")
                        | ("compensate", "Compensated")
                ))?;
                let value = if matches!(event, "TimerFired" | "SignalTimedOut") {
                    None
                } else {
                    if matches!(event, "ActivityFailed" | "ChildStarted") {
                        field(row, "value")?;
                    }
                    Some(
                        row.get("value")
                            .ok_or_else(|| Error::other("missing answer"))?,
                    )
                };
                answers.insert(step, Answer { event, value });
            }
        }
    }
    #[derive(serde::Serialize)]
    struct Replay<'a> {
        revision: usize,
        commands: Vec<(usize, Value)>,
        answers: BTreeMap<&'a str, Answer<'a>>,
    }
    let recorded = Recorded {
        count: commands.len(),
        children,
    };
    let json = serde_json::to_vec(&Replay {
        revision: events.len(),
        commands,
        answers,
    })?;
    Ok(Projection { json, recorded })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn project(job: &Value, cat: &Value) -> Result<Vec<u8>> {
        super::project(
            job["base"].as_u64().unwrap(),
            job["history"].as_array().unwrap(),
            cat,
        )
        .map(|projection| projection.json)
    }
    fn job() -> Value {
        json!({"base":3,"history":[{"seq":1,"event":"WorkflowStarted"},
            {"seq":2,"event":"CommandRecorded","step_id":"s1","handler":"a","input":42,"registration":"old","at":111,"attempt":"private"},
            {"seq":3,"event":"ActivitySucceeded","step_id":"s1","value":null}]})
    }
    fn catalog() -> Value {
        json!({"a":{"kind":"activity","registration":"current","input":"a.v1","output":"b.v1"}})
    }
    #[test]
    fn ac106_pinned_registration_and_null_result_survive_projection() {
        let v: Value = serde_json::from_slice(&project(&job(), &catalog()).unwrap()).unwrap();
        assert_eq!(
            v,
            json!({"revision":3,"commands":[[2,{"event":"CommandRecorded","step_id":"s1","handler":"a","input":42,"registration":"old"}]],
            "answers":{"s1":{"event":"ActivitySucceeded","value":null}}})
        );
    }
    #[test]
    fn ac106_timer_omits_value_and_cannot_be_waited_as_a_child() {
        let events = [
            json!({"seq":1,"event":"WorkflowStarted"}),
            json!({"seq":2,"event":"CommandRecorded","step_id":"s1","kind":"sleep","duration_ms":42}),
            json!({"seq":3,"event":"TimerFired","step_id":"s1","value":null}),
        ];
        let projection = super::project(3, &events, &catalog()).unwrap();
        let data: Value = serde_json::from_slice(&projection.json).unwrap();
        assert_eq!(data["answers"]["s1"], json!({"event":"TimerFired"}));
        let wait = br#"[{"step_id":"s2","kind":"wait_child","start":"s1"}]"#;
        assert!(
            decisions(
                Some(wait),
                true,
                &projection.recorded,
                &catalog(),
                &Value::Null
            )
            .is_err()
        );
    }
    #[test]
    fn ac106_rejects_gaps_duplicates_unknown_events_and_orphan_results() {
        for (index, key, value) in [
            (0, "event", json!("Unknown")),
            (1, "seq", json!(1)),
            (2, "seq", json!(4)),
            (2, "step_id", json!("s3")),
            (1, "handler", json!("missing")),
        ] {
            let mut j = job();
            j["history"][index][key] = value;
            assert!(project(&j, &catalog()).is_err());
        }
        let mut j = job();
        j["base"] = json!(4);
        assert!(project(&j, &catalog()).is_err());
    }
}

#[cfg(test)]
mod decision_tests {
    use super::*;
    #[test]
    fn ac106_decision_requires_exact_catalog_and_command_shape() {
        let catalog =
            json!({"a":{"kind":"activity","registration":"pin","input":"a.v1","output":"b.v1"}});
        let mut row = json!({"step_id":"s1","handler":"a","input":null,"registration":"pin"});
        assert_eq!(
            decision(&row, &catalog).unwrap(),
            json!({"step_id":"s1","handler":"a","input":null})
        );
        for (key, value) in [
            ("registration", json!("old")),
            ("queue", json!("other")),
            ("handler", json!("unknown")),
            ("kind", json!("invalid")),
            ("step_id", json!("")),
        ] {
            let mut bad = row.clone();
            bad[key] = value;
            assert!(decision(&bad, &catalog).is_err());
        }
        row.as_object_mut().unwrap().remove("registration");
        assert!(decision(&row, &catalog).is_err());
    }
    #[test]
    fn ac106_batches_preserve_order_and_validate_wait_targets() {
        let catalog =
            json!({"a":{"kind":"activity","registration":"pin","input":"a.v1","output":"b.v1"}});
        let history = project(3, &[
            json!({"seq":1,"event":"WorkflowStarted"}),
            json!({"seq":2,"event":"CommandRecorded","kind":"start_child","step_id":"s1","handler":"child","input":42}),
            json!({"seq":3,"event":"ChildStarted","step_id":"s1","value":"run"}),
        ], &json!({"child":{"kind":"workflow","input":"a","output":"b","registration":"pin"}})).unwrap().recorded;
        let workflow = json!({"signals":["approved"]});
        let parse = |rows: Value, waiting| {
            decisions(
                Some(rows.to_string().as_bytes()),
                waiting,
                &history,
                &catalog,
                &workflow,
            )
        };
        let defer = json!({"kind":"defer_compensation","step_id":"s2","handler":"a","input":42,"registration":"pin","on_failure":"STOP"});
        let wait = json!({"kind":"wait_child","step_id":"s3","start":"s1"});
        assert_eq!(
            parse(json!([defer, wait]), true).unwrap(),
            (vec![defer.clone()], Some(wait.clone()))
        );
        assert!(parse(json!([defer]), false).is_ok());
        assert!(parse(json!([defer]), true).is_err());
        assert!(parse(json!([defer, wait]), false).is_err());
        assert!(parse(json!([wait]), true).is_err());
        assert!(
            parse(
                json!([{"step_id":"s2","kind":"wait_child","start":"s2"}]),
                true
            )
            .is_err()
        );
        assert!(decisions(None, true, &history, &catalog, &workflow).is_err());
        let mut signal =
            json!({"step_id":"s2","kind":"wait_signal","schema":"approved","timeout_ms":null});
        assert!(parse(json!([signal]), true).is_ok());
        signal["timeout_ms"] = json!(u64::MAX);
        assert!(parse(json!([signal]), true).is_err());
        signal["timeout_ms"] = json!(1);
        signal["schema"] = json!("unknown");
        assert!(parse(json!([signal]), true).is_err());
    }
    #[test]
    fn ac106_rejects_malformed_branch_and_invalid_delays() {
        let catalog =
            json!({"w":{"kind":"workflow","registration":"pin","input":"a.v1","output":"b.v1"}});
        let mut row = json!({"step_id":"s1","kind":"gather","branches":[{"step_id":"s1/b0","handler":"w","registration":"pin","input":true}],"concurrency":1});
        assert_eq!(decision(&row, &catalog).unwrap(), row);
        row["branches"][0]["registration"] = json!("unpublished");
        assert!(decision(&row, &catalog).is_err());
        row["branches"][0]["registration"] = json!("pin");
        row["branches"][0]["step_id"] = json!("s1/b2");
        assert!(decision(&row, &catalog).is_err());
        for delay in [json!(-1), json!(false), json!(0.5), json!(u64::MAX)] {
            assert!(
                decision(
                    &json!({"step_id":"s1","kind":"sleep","duration_ms":delay}),
                    &catalog
                )
                .is_err()
            );
        }
    }
}
