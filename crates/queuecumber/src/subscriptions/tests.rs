use super::*;
use serde_json::json;

pub(super) fn reference() -> Value {
    serde_json::from_str(include_str!("../../tests/fixtures/plan.json")).unwrap()
}
fn compare(expected: &Value, actual: &Value, case: &Value) {
    for (field, value) in expected.as_object().unwrap() {
        assert_eq!(actual.get(field), Some(value), "{}", case["name"]);
    }
    if expected["outcome"] != "invalid" {
        assert_eq!(actual, expected, "{}", case["name"]);
    }
}

#[test]
fn ac03_expression_vectors() {
    let cases: Vec<Value> =
        serde_json::from_str(include_str!("../../tests/fixtures/expressions.json")).unwrap();
    assert_eq!(cases.len(), 28);
    for case in cases {
        let input = json!({"body":case["body"],"source_id":"east"});
        let mut ctx = Context::new(&input).unwrap();
        let result = Compiler::default()
            .expr(&case["expr"], 1, "test")
            .and_then(|node| ctx.eval(&node))
            .and_then(|v| v.json("test"));
        let actual = match result {
            Ok(v) => json!({"value":v}),
            Err(e) => json!({"error":e.code}),
        };
        compare(&case["expect"], &actual, &case);
    }
}

#[test]
#[cfg(feature = "source-amqp")]
fn ac04_delivery_vectors() {
    let program = Program::compile(&reference()).unwrap();
    let cases: Vec<Value> =
        serde_json::from_str(include_str!("../../tests/fixtures/deliveries.json")).unwrap();
    assert_eq!(cases.len(), 17);
    for case in cases {
        let actual = program.project(&case["input"]);
        compare(&case["expect"], &actual, &case);
    }
}

#[test]
#[cfg(feature = "source-amqp")]
fn ac01_ac02_ac06_shared_program_and_atomic_manifest() {
    let plan = reference();
    let id = plan["rules"][0]["schema_id"].as_str().unwrap();
    let manifest = json!({"handlers":{"wait":{"kind":"workflow","signals":{id:plan["schemas"][id]}}},"subscriptions":[plan]});
    let mut registry = Registry::default();
    registry.install(&manifest).unwrap();
    let key = ("resources".to_owned(), "1".to_owned());
    let previous = registry.plans[&key].clone();
    for n in 0..100 {
        registry.install(&manifest).unwrap();
        assert!(std::sync::Arc::ptr_eq(&previous, &registry.plans[&key]));
        let result=previous.project(&json!({"source_id":format!("s{n}"),"body":{"type":"resource.ready","event_id":"x","resource":{"id":"a","state":"OK"}}}));
        assert_eq!(result["workflow_id"], format!("resource/s{n}/a"));
    }
    assert_eq!(registry.compilations, 1);
    for (path, bad) in [
        ("/ir_version", json!(2)),
        ("/rules/0/schema_id", json!("unknown")),
        ("/rules/0/when/op", json!("eval")),
        ("/rules/0/when/args", json!([])),
        ("/rules/0/target", json!({})),
        ("/source/driver_id", json!("unavailable")),
        ("/source/settings_version", json!(2)),
        ("/source/options/prefetch", json!(0)),
        (
            "/rules/0/when/args/0",
            json!({"op":"path","root":"secret","segments":[]}),
        ),
    ] {
        let mut next = manifest.clone();
        *next["subscriptions"][0].pointer_mut(path).unwrap() = bad;
        let err = registry.install(&next).unwrap_err();
        assert_eq!(err.definition, "resources");
        assert!(
            err.path.contains(path.split('/').nth(1).unwrap()),
            "{err:?}"
        );
        assert!(std::sync::Arc::ptr_eq(&previous, &registry.plans[&key]));
    }
}

#[test]
#[cfg(feature = "source-amqp")]
fn es01_start_requires_a_fixed_handler_and_explicit_worker_permission() {
    let mut plan = reference();
    let first = &plan["rules"][0];
    let id = first["schema_id"].as_str().unwrap().to_owned();
    plan["rules"] = json!([{
        "when":first["when"], "start":"import", "event_id":first["signal_id"],
        "schema_id":id, "input":first["payload"]
    }]);
    let manifest = json!({"subscriptions":[plan], "handlers":{"import":{
        "kind":"workflow", "definition":{"input":id}, "input":plan["schemas"][&id]
    }}});
    let mut registry = Registry::default();
    registry.install(&manifest).unwrap();
    let program = registry.plans.values().next().unwrap();
    let mut binding = json!({
        "namespace":"cloud", "tenant":"org", "id":"a", "name":"resources",
        "targets":["import"], "inline":true,
        "endpoint":{"host":"broker","port":5671,"virtual_host":"/","tls_profile":"default"}
    });
    let allows = |value| {
        serde_json::from_value::<policy::Binding>(value)
            .unwrap()
            .allows(program)
    };
    assert!(!allows(binding.clone()));
    binding["start_targets"] = json!(["other"]);
    assert!(!allows(binding.clone()));
    binding["start_targets"] = json!(["import"]);
    assert!(allows(binding));

    for (field, bad) in [
        ("kind", json!("activity")),
        ("definition", json!({"input":"unexpected"})),
        ("definition", json!({"input":id,"key_version":"custom"})),
        ("input", json!({"type":"boolean"})),
    ] {
        let mut next = manifest.clone();
        next["handlers"]["import"][field] = bad;
        assert_eq!(registry.install(&next).unwrap_err().code, "UnknownWorkflow");
    }
    let mut ambiguous = plan.clone();
    ambiguous["rules"][0]["signal_id"] = plan["rules"][0]["event_id"].clone();
    assert!(Program::compile(&ambiguous).is_err());
    plan["rules"][0]["schema_id"] = json!("unknown");
    assert_eq!(Program::compile(&plan).err().unwrap().code, "UnknownInput");
}

#[test]
#[cfg(not(feature = "source-amqp"))]
fn ac06_disabled_driver() {
    assert_eq!(
        Program::compile(&reference()).err().unwrap().code,
        "UnsupportedDriver"
    );
}

#[test]
fn ac03_limits_and_strict_values() {
    for (depth, valid) in [(31, true), (32, false)] {
        let text = format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
        assert_eq!(json::parse(text.as_bytes(), 32, "body").is_ok(), valid);
        let mut tree = json!({"op":"lit","value":true});
        for _ in 0..depth {
            tree = json!({"op":"not","args":[tree]})
        }
        assert_eq!(Compiler::default().expr(&tree, 1, "when").is_ok(), valid);
    }
    for n in [65536, 65537] {
        let input = format!("[{}0]", "0,".repeat(n - 1));
        assert_eq!(
            json::parse(input.as_bytes(), 32, "body").is_ok(),
            n == 65536
        );
    }
    for bad in [
        br#"{"x":0,"\u0078":1}"#.as_slice(),
        b"\xff",
        b"18446744073709551616",
        b"1e500",
    ] {
        assert!(json::parse(bad, 32, "body").is_err())
    }
    for n in [json::MAX_BODY, json::MAX_BODY + 1] {
        let input = json!({"source_id":"A","body":"x".repeat(n-2)});
        assert_eq!(Context::new(&input).is_ok(), n == json::MAX_BODY);
    }
}

#[cfg(feature = "source-amqp")]
#[test]
fn ac04_order_and_limits() {
    let mut plan = reference();
    let rule = &mut plan["rules"][0];
    rule["when"] = json!({"op":"lit","value":true});
    rule["payload"] = json!({"op":"path","root":"body","segments":["payload"]});
    rule["target"] = json!({"workflow_id":{"op":"lit","value":"first"}});
    rule["signal_id"] = json!({"op":"path","root":"body","segments":["id"]});
    plan["rules"][1] = plan["rules"][0].clone();
    plan["rules"][1]["target"]["workflow_id"]["value"] = json!("second");
    let program = Program::compile(&plan).unwrap();
    let mut input = json!({"source_id":"A","body":{"id":"x".repeat(1016),"payload":{"resource_id":"r","state":"ok"}}});
    assert_eq!(program.project(&input)["workflow_id"], "first");
    input["body"]["id"] = json!("x".repeat(1017));
    assert_eq!(program.project(&input)["code"], "LimitExceeded");
    for n in [64, 65] {
        plan["rules"] = Value::Array(vec![plan["rules"][0].clone(); n]);
        assert_eq!(Program::compile(&plan).is_ok(), n == 64);
    }
}

#[test]
fn ac03_binary_header_decoding_uses_the_same_budget_as_body_fields() {
    let input = json!({
        "source_id":"A","body":{}, "headers":{"blob":[{"$binary":"AAAA".repeat(4096)}]}
    });
    let path = json!({"op":"path","root":"headers","segments":["blob", 0]});
    let node = Compiler::default().expr(&path, 1, "header").unwrap();
    let mut ctx = Context::new(&input).unwrap();
    for _ in 0..512 {
        assert!(matches!(ctx.eval(&node), Ok(V::Bytes(_))));
    }
    assert_eq!(ctx.eval(&node).unwrap_err().code, "LimitExceeded");
}

#[test]
fn ac03_scalar_casts_only_accept_the_requested_json_type() {
    let input = json!({"source_id":"A","body":{}});
    for (op, text, expected) in [
        ("as_int", "-0", Some(json!(0))),
        ("as_int", "9223372036854775807", Some(json!(i64::MAX))),
        ("as_int", "9223372036854775808", None),
        ("as_int", "01", None),
        ("as_int", "1.0", None),
        ("as_float", "1e-2", Some(json!(0.01))),
        ("as_float", "[1]", None),
        ("as_bool", "false", Some(json!(false))),
        ("as_bool", " true", None),
    ] {
        let expr = json!({"op":op,"args":[{"op":"lit","value":text}]});
        let node = Compiler::default().expr(&expr, 1, "cast").unwrap();
        let actual = Context::new(&input).unwrap().eval(&node).ok();
        assert_eq!(actual, expected.map(V::Json), "{op} {text}");
    }
}

#[test]
fn ac03_independent_nested_json_and_limits() {
    // The same compiled expression runs against separate deliveries. An
    // intervening different value must never reuse the previous parse.
    let left = json!({"op":"parse_json","args":[{"op":"path","root":"body","segments":["a"]}]});
    let right = json!({"op":"parse_json","args":[{"op":"path","root":"body","segments":["b"]}]});
    let expr = json!({"op":"array","items":[left,left,right,left]});
    let mut compiler = Compiler::default();
    let node = compiler.expr(&expr, 1, "test").unwrap();
    for (a, b) in [("1", "2"), ("2", "1"), ("3", "4")] {
        let input = json!({"source_id":"A","body":{"a":a,"b":b}});
        let mut ctx = Context::new(&input).unwrap();
        ctx.repeated_parse = compiler.repeated_parse();
        let value = ctx.eval(&node).unwrap().json("test").unwrap();
        let x = a.parse::<u32>().unwrap();
        let y = b.parse::<u32>().unwrap();
        assert_eq!(value, json!([x, x, y, x]));
        assert_eq!(ctx.usage(), (9, 16));
    }
    let body = format!("\"{}\"", "x".repeat(512 * 1024));
    let input = json!({"source_id":"A","body":{"a":body}});
    let expr = json!({"op":"array","items":vec![left;9]});
    let mut compiler = Compiler::default();
    let node = compiler.expr(&expr, 1, "test").unwrap();
    let mut ctx = Context::new(&input).unwrap();
    ctx.repeated_parse = compiler.repeated_parse();
    let err = ctx.eval(&node).unwrap_err();
    assert_eq!(err.code, "LimitExceeded");
    assert_eq!(err.path, "test.items[7]");
}
