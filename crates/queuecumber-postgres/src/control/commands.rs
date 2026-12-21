//! Write the command, audit row and reusable receipts in one transaction.
use super::database;
use queuecumber_core::management::*;
use serde_json::{Value, json};
use tokio_postgres::Transaction;
use uuid::Uuid;

async fn registered<'a>(tx: &Transaction<'_>, r: &Operation<'a>, name: &str) -> Outcome<&'a Value> {
    let h = &r.registry[name];
    let registration = h["registration"]
        .as_str()
        .ok_or(failure(422, "UNREGISTERED"))?;
    require(
        tx.query_opt(
            "select 1 from catalog where name=$1 and registration_id=$2",
            &[&name, &registration],
        )
        .await
        .map_err(database)?
        .is_some(),
        failure(422, "UNREGISTERED"),
    )?;
    Ok(h)
}

async fn action(
    tx: &Transaction<'_>,
    r: &Operation<'_>,
    op: &str,
    mut args: Value,
) -> Outcome<Value> {
    args["namespace"] = json!(r.scope.namespace);
    args["tenant"] = json!(r.scope.tenant);
    Ok(tx
        .query_one("select apply($1,$2)", &[&op, &args])
        .await
        .map_err(database)?
        .get(0))
}

async fn review(tx: &Transaction<'_>, r: &Operation<'_>, receipt: &str) -> Outcome<()> {
    let b = r.data;
    let run = r.run().ok_or(MISSING)?;
    let row = tx
        .query_one(
            "select status,revision from runs where run_id=$1::text::uuid for update",
            &[&run],
        )
        .await
        .map_err(database)?;
    require(
        row.get::<_, &str>(0) == "NEEDS_REVIEW"
            && Some(row.get::<_, i64>(1)) == b["expected_revision"].as_i64(),
        failure(409, "STALE_REVISION"),
    )?;
    let step = b["step_id"].as_str();
    let attempt = b["attempt_id"].as_str();
    let sql = "select handler from open_reviews where run_id=$1::text::uuid and step_id=$2 and
        attempt_id=$3::text::uuid and effect_id=$4";
    let item = tx
        .query_opt(sql, &[&run, &step, &attempt, &b["effect_id"].as_str()])
        .await
        .map_err(database)?
        .ok_or(failure(409, "CASE_MISMATCH"))?;
    let outcome = if b["decision"] == "confirm_success" {
        let h = registered(tx, r, item.get(0)).await?;
        validate(&h["output"], &b["result"])?;
        json!({"success":b["result"]})
    } else {
        require(
            b["error_code"]
                .as_str()
                .is_some_and(|s| !s.trim().is_empty()),
            INVALID,
        )?;
        json!({"failure":b["error_code"]})
    };
    let sql = "insert into audit(decision,run_id,step_id,actor,reason,request)
        values($1::text::uuid,$2::text::uuid,$3,$4,$5,$6)";
    tx.execute(
        sql,
        &[&receipt, &run, &step, &r.user, &b["reason"].as_str(), b],
    )
    .await
    .map_err(database)?;
    let event = json!({"event":"Resolved","step_id":step,"effect_id":b["effect_id"],"decision":receipt,"outcome":b["decision"]});
    tx.query_one(
        "select emit($1::text::uuid,$2,$3::text::uuid)",
        &[&run, &event, &attempt],
    )
    .await
    .map_err(database)?;
    tx.query_one(
        "select activity_result($1::text::uuid,$2,$3,null)",
        &[&run, &step, &outcome],
    )
    .await
    .map_err(database)?;
    Ok(())
}

async fn signal(
    tx: &Transaction<'_>,
    r: &Operation<'_>,
    binding: &Value,
) -> Outcome<Option<Value>> {
    let b = r.data;
    let run = r.run().ok_or(MISSING)?;
    let row = tx
        .query_one(
            "select workflow from runs where run_id=$1::text::uuid for update",
            &[&run],
        )
        .await
        .map_err(database)?;
    let old = tx
        .query_opt(
            "select response from audit where binding=$1 and signal_id=$2 for update",
            &[binding, &b["signal_id"].as_str()],
        )
        .await
        .map_err(database)?;
    if old.is_none() {
        let h = registered(tx, r, row.get(0)).await?;
        let schema = h["signals"]
            .get(b["signal_type"].as_str().ok_or(INVALID)?)
            .ok_or(INVALID)?;
        validate(schema, &b["payload"])?;
    }
    action(
        tx,
        r,
        "signal",
        json!({"run":run,"id":b["signal_id"],"schema":b["signal_type"],"value":b["payload"]}),
    )
    .await?;
    Ok(old.map(|row| row.get(0)))
}

async fn schedule(tx: &Transaction<'_>, r: &Operation<'_>, target: &str) -> Outcome<()> {
    let b = r.data;
    let ns = &r.scope.namespace;
    let tenant = &r.scope.tenant;
    tx.query_one(
        "select pg_advisory_xact_lock(hashtextextended($1,5))",
        &[&target],
    )
    .await
    .map_err(database)?;
    let sql = "select version,owner from schedules where name=$1 and
        definition->>'namespace'=$2 and definition->>'tenant'=$3 for update";
    let current = tx
        .query_opt(sql, &[&target, ns, tenant])
        .await
        .map_err(database)?;
    require(current.is_some() || r.name == "applySchedule", MISSING)?;
    let version = current.as_ref().map_or(0, |x| x.get::<_, i64>(0));
    require(
        b["expected_version"] == version,
        failure(409, "STALE_VERSION"),
    )?;
    if r.name == "applySchedule" {
        let workflow = b["workflow"].as_str().ok_or(INVALID)?;
        let h = registered(tx, r, workflow).await?;
        require(
            h["kind"] == "workflow" && h["version"] == b["version"],
            INVALID,
        )?;
        validate(&h["input"], &b["input"])?;
        require(
            current.is_none_or(|x| x.get::<_, &str>(1) == "api"),
            failure(409, "CODE_OWNED"),
        )?;
        let mut d = json!({"name":target,"namespace":ns,"tenant":tenant,"registration":h["registration"],"start":b["at"]});
        for k in [
            "input",
            "workflow",
            "zone",
            "misfire",
            "overlap",
            "catch_up",
            "cron",
            "interval_ms",
        ] {
            if let Some(v) = b.get(k) {
                d[k] = v.clone();
            }
        }
        action(tx, r, "schedule", json!({"name":target,"definition":d})).await?;
    } else {
        action(
            tx,
            r,
            "pause_schedule",
            json!({"name":target,"paused":r.name=="pauseSchedule"}),
        )
        .await?;
    }
    Ok(())
}

async fn infrastructure(
    tx: &Transaction<'_>,
    r: &Operation<'_>,
    target: &str,
    receipt: &str,
) -> Outcome<(u16, Value)> {
    let b = r.data;
    let generation = b["expected_generation"].as_i64().ok_or(INVALID)?;
    let activate = r.name == "activateBuild";
    let (op, params) = if activate {
        (
            "activate",
            json!({"generation":generation,"group":target,"build":b["build_id"],"key":receipt}),
        )
    } else {
        let sql = "select 1 from deployments where namespace=$1 and worker_group='cloud' and
            generation=$2 for update";
        require(
            tx.query_opt(sql, &[&r.scope.namespace, &generation])
                .await
                .map_err(database)?
                .is_some(),
            failure(409, "STALE_GENERATION"),
        )?;
        ("drain", json!({"generation":generation,"session":target}))
    };
    let value: Value = tx
        .query_one("select runtime($1,$2)", &[&op, &params])
        .await
        .map_err(database)?
        .get(0);
    if activate {
        Ok((
            200,
            json!({"group":target,"build_id":b["build_id"],"generation":value}),
        ))
    } else {
        Ok((202, json!({"receipt_id":receipt,"state":value})))
    }
}

pub(super) async fn apply(
    tx: &Transaction<'_>,
    r: &Operation<'_>,
    fingerprint: &[u8],
) -> Outcome<(u16, Value)> {
    let b = r.data;
    let scope = r.scope;
    let target = r.target().ok_or(INVALID)?;
    let key = r.key.ok_or(INVALID)?;
    let binding = json!([scope, r.name, target]);
    let sql = "select
        pg_advisory_xact_lock(hashtextextended(jsonb_build_array($1::jsonb,$2::text)::text,7))";
    tx.query_one(sql, &[&binding, &key])
        .await
        .map_err(database)?;
    if let Some(row) = tx
        .query_opt(
            "select decode(request_hashes->>$2::text,'hex'),status,response
            from audit where binding=$1 and request_hashes ? $2",
            &[&binding, &key],
        )
        .await
        .map_err(database)?
    {
        require(
            row.get::<_, &[u8]>(0) == fingerprint,
            failure(409, "IDEMPOTENCY_CONFLICT"),
        )?;
        return Ok((row.get::<_, i32>(1) as u16, row.get(2)));
    }
    let mut receipt = Uuid::new_v4().to_string();
    let (mut status, mut result) = (202, json!({"receipt_id":receipt}));
    let mut reused = false;
    match r.name {
        "resolveReview" => review(tx, r, &receipt).await?,
        "cancelRun" => require(
            action(tx, r, "cancel", json!({"run":target})).await? == true,
            failure(409, "CLOSED"),
        )?,
        "rerun" => result["run_id"] = action(
            tx,
            r,
            "rerun",
            json!({"run":target,"reason":b["reason"],"key":receipt,"failed_only":b["failed_only"]}),
        )
        .await?,
        "sendSignal" => {
            if let Some(old) = signal(tx, r, &binding).await? {
                receipt = old["receipt_id"].as_str().ok_or(INTERNAL)?.into();
                result = old;
                reused = true;
            }
        }
        "activateBuild" | "drainWorker" => {
            (status, result) = infrastructure(tx, r, target, &receipt).await?
        }
        "applySchedule" | "pauseSchedule" | "resumeSchedule" => schedule(tx, r, target).await?,
        _ => return Err(MISSING),
    }
    if reused {
        tx.execute(
            "update audit set request_hashes=request_hashes ||
                jsonb_build_object($1::text,encode($2,'hex'))
                where decision=$3::text::uuid",
            &[&key, &fingerprint, &receipt],
        )
        .await
        .map_err(database)?;
    } else {
        // A review already has a decision row with its run, step and evidence.
        let sql = "insert into audit(decision,actor,reason,binding,request_hashes,signal_id,status,response,outcome)
            values($1::text::uuid,$2,$3,$4,jsonb_build_object($5::text,encode($7,'hex')),$6,$8,$9,'accepted')
            on conflict(decision) do update set binding=excluded.binding,
            request_hashes=excluded.request_hashes,
            status=excluded.status,response=excluded.response,outcome=excluded.outcome";
        tx.execute(
            sql,
            &[
                &receipt,
                &r.user,
                &b["reason"].as_str(),
                &binding,
                &key,
                &b["signal_id"].as_str(),
                &fingerprint,
                &i32::from(status),
                &result,
            ],
        )
        .await
        .map_err(database)?;
    }
    Ok((status, result))
}
