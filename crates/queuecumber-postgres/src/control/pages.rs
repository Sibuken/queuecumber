//! A page, its cursor and its revision are computed in one consistent snapshot.
use super::{Views, commands, database};
use async_trait::async_trait;
use queuecumber_core::management::*;
use serde_json::{Value, json};
use tokio_postgres::{Row, Transaction};

pub(super) const SETTINGS: &str = "set local search_path=queuecumber,pg_catalog;
    set local statement_timeout=3000;set local timezone='UTC'";

#[async_trait]
impl Management for Views {
    async fn changes(
        &self,
        dsn: &str,
        notify: &mut (dyn FnMut(bool) + Send),
    ) -> std::io::Result<()> {
        crate::subscribe(dsn, crate::Topic::Changes, notify).await
    }
    fn manual_module(&self) -> Option<&'static str> {
        Some("queuecumber._runtime.manual")
    }
    async fn ping(&self) -> Outcome<()> {
        let c = self.0.get().await.map_err(|_| OFFLINE)?;
        c.simple_query("select 1").await.map_err(database)?;
        c.recycle();
        Ok(())
    }
    async fn start_receipt(
        &self,
        binding: &Value,
        key: &str,
        fingerprint: &[u8],
    ) -> Outcome<Option<Value>> {
        let c = self.0.get().await.map_err(|_| OFFLINE)?;
        let prior = c
            .query_opt(
                "select decode(request_hashes->>$2::text,'hex'), response, exists(
                select from queuecumber.history where run_id=(response->>'run_id')::uuid
             ) from queuecumber.command_receipts where binding=$1 and request_hashes ? $2",
                &[binding, &key],
            )
            .await
            .map_err(database)?;
        c.recycle();
        let Some(row) = prior else { return Ok(None) };
        require(
            row.get::<_, Option<&[u8]>>(0) == Some(fingerprint),
            failure(409, "IDEMPOTENCY_CONFLICT"),
        )?;
        let mut result: Value = row.get(1);
        result["outcome"] = json!("reused");
        result["history_available"] = json!(row.get::<_, bool>(2));
        Ok(Some(result))
    }

    async fn read_page(&self, r: &Operation<'_>) -> Outcome<Value> {
        let mut c = self.0.get().await.map_err(|_| OFFLINE)?;
        let tx = c
            .build_transaction()
            .read_only(true)
            .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
            .start()
            .await
            .map_err(database)?;
        tx.batch_execute(SETTINGS).await.map_err(database)?;
        let result = read(&tx, r).await?;
        tx.commit().await.map_err(database)?;
        c.recycle();
        Ok(result)
    }
    async fn command(&self, r: &Operation<'_>, fingerprint: &[u8]) -> Outcome<(u16, Value)> {
        let mut c = self.0.get().await.map_err(|_| OFFLINE)?;
        let tx = c.transaction().await.map_err(database)?;
        tx.batch_execute(SETTINGS).await.map_err(database)?;
        if let Some(id) = r.run() {
            scoped(&tx, r, id).await?;
        }
        let result = commands::apply(&tx, r, fingerprint).await?;
        tx.commit().await.map_err(database)?;
        c.recycle();
        Ok(result)
    }
}

async fn scoped(tx: &Transaction<'_>, r: &Operation<'_>, id: &str) -> Outcome<Row> {
    let sql = "select status,revision from runs where run_id=$1::text::uuid and namespace=$2
        and tenant=$3";
    tx.query_opt(sql, &[&id, &r.scope.namespace, &r.scope.tenant])
        .await
        .map_err(database)?
        .ok_or(MISSING)
}

fn clean(mut v: Value) -> Value {
    if let Some(o) = v.as_object_mut() {
        o.retain(|_, val| !val.is_null())
    }
    v
}

async fn read(tx: &Transaction<'_>, r: &Operation<'_>) -> Outcome<Value> {
    match r.name {
        "getAttention" => return super::dashboard::attention(tx, r).await,
        "getCapacity" => return super::dashboard::capacity(tx, r).await,
        "previewSchedule" => return super::dashboard::preview(tx, r).await,
        _ => {}
    }
    let id = r.run();
    let mut result = json!({});
    if let Some(run) = id {
        let row = scoped(tx, r, run).await?;
        match r.name {
            "getRun" => {
                let status: &str = row.get(0);
                if matches!(status, "SUCCEEDED" | "FAILED" | "TIMED_OUT" | "CANCELLED") {
                    let sql = "select 1 from history where run_id=$1::text::uuid limit 1";
                    require(
                        tx.query_opt(sql, &[&run])
                            .await
                            .map_err(database)?
                            .is_some(),
                        failure(410, "HISTORY_REMOVED"),
                    )?;
                }
                let sql = "select to_jsonb(c) || jsonb_build_object('last_failure',
                case when c.state not in ('SUCCEEDED','CANCELLED') then (
                    select jsonb_strip_nulls(jsonb_build_object(
                        'step_id',a.step_id,'attempt_id',a.attempt_id,
                        'error_code',case when a.state='LOST' then 'LOST' when a.step_id='' then 'WORKFLOW_FAILED'
                            else coalesce(a.message->'outcome'->>'failure','UNKNOWN') end,
                        'retry_at',(select greatest(q.due_at,q.retry_at) from commands q
                            where q.run_id=a.run_id and q.step_id=a.step_id and q.state='READY'
                            and q.dispatch_no>1 and greatest(q.due_at,q.retry_at)>now()
                            order by q.dispatch_no desc limit 1)))
                    from attempts a where a.run_id=c.run_id and a.step_id is not null
                     and (a.state='LOST' or a.message->'outcome' ?| array['failure','unknown'])
                     and not exists(select from attempts newer where newer.run_id=a.run_id
                        and newer.step_id=a.step_id and newer.epoch>a.epoch)
                    order by (a.step_id=''),a.ended_at desc nulls last,a.began_at desc limit 1
                ) end) from run_cards c where run_id=$1::text::uuid";
                let mut card = clean(
                    tx.query_opt(sql, &[&run])
                        .await
                        .map_err(database)?
                        .ok_or(MISSING)?
                        .get(0),
                );
                card["cluster_id"] = json!(r.scope.cluster);
                return Ok(card);
            }
            "getInput" | "getResult" => {
                let sql = "select jsonb_build_object('value',case when $2 then input else
                    result end) from runs where run_id=$1::text::uuid";
                return Ok(tx
                    .query_one(sql, &[&run, &(r.name == "getInput")])
                    .await
                    .map_err(database)?
                    .get(0));
            }
            "getHistory" | "getGraph" => result["revision"] = json!(row.get::<_, i64>(1)),
            _ => (),
        }
    }
    let q = r.query;
    let limit = q["limit"].as_i64().unwrap_or(50);
    let pos = &q["cursor"];
    let offset = pos.as_i64().unwrap_or(0);
    let count = limit + 1;
    let mut items = match r.name {
        "listWorkflows" => workflows(tx, r, offset).await?,
        "listRuns" | "watchClusters" | "watchEvents" => runs(tx, r, pos, count).await?,
        "getHistory" => history(tx, id, offset, count).await?,
        "getGraph" => graph(tx, r, offset, count).await?,
        "getAttemptLogs" => logs(tx, r, offset, &mut result).await?,
        _ => return Err(MISSING),
    };
    let field = if r.name == "getGraph" {
        "nodes"
    } else {
        "items"
    };
    if matches!(
        r.name,
        "listRuns" | "watchClusters" | "watchEvents" | "getGraph"
    ) {
        result["as_of"] = tx
            .query_one("select to_jsonb(transaction_timestamp())", &[])
            .await
            .map_err(database)?
            .get(0);
    }
    if items.len() > limit as usize && !r.name.starts_with("watch") {
        let last = &items[limit as usize - 1];
        let next = match r.name {
            "listRuns" => json!([last["created_at"], last["run_id"]]),
            "getHistory" => last["seq"].clone(),
            _ => json!(offset + limit),
        };
        result["next_cursor"] = next;
    }
    items.truncate(limit as usize);
    result[field] = Value::Array(items.into_iter().map(clean).collect());
    Ok(result)
}

async fn workflows(tx: &Transaction<'_>, r: &Operation<'_>, offset: i64) -> Outcome<Vec<Value>> {
    let mut list = Vec::new();
    let sql = "select name,registration_id from catalog where name=any($1) and
    definition->>'kind'='workflow' and
    ($2::text is null or strpos(lower(name), lower($2)) > 0) order by name";
    for row in tx
        .query(sql, &[&r.grant.workflows, &r.query["search"].as_str()])
        .await
        .map_err(database)?
    {
        let name: &str = row.get(0);
        let h = &r.registry[name];
        if h["registration"] == row.get::<_, &str>(1) {
            list.push(json!({
                "workflow": name,
                "version": h["version"],
                "manual_start": h["manual"] == true && r.grant.rights.contains("runs.start"),
                "input_schema": h["input"],
                "signals": h["signals"]
            }));
        }
    }
    Ok(list.into_iter().skip(offset as usize).collect())
}

async fn runs(
    tx: &Transaction<'_>,
    r: &Operation<'_>,
    pos: &Value,
    count: i64,
) -> Outcome<Vec<Value>> {
    let q = r.query;
    let id = r.run();
    let parent = q["parent_run_id"].as_str();
    let view = q["view"].as_str().unwrap_or("roots");
    require(
        (view == "children") == parent.is_some(),
        failure(400, "INVALID_REQUEST"),
    )?;
    if let Some(parent) = parent {
        scoped(tx, r, parent).await?;
    }
    let mut list = Vec::new();
    let sql = "select to_jsonb(c) from run_cards c where namespace=$1 and tenant_id=$2
    and ($3::boolean or parent_run_id is not distinct from ($4::jsonb->>'parent_run_id')::uuid)
    and workflow=coalesce($4::jsonb->>'workflow',workflow)
    and state=coalesce($4::jsonb->>'state',state)
    and run_id=coalesce($5::text::uuid,run_id)
    and has_errors=coalesce(($4::jsonb->>'has_errors')::boolean,has_errors)
    and created_at>=coalesce(($4::jsonb->>'since')::timestamptz,'-infinity')
    and created_at<coalesce(($4::jsonb->>'until')::timestamptz,'infinity')
    and (created_at,run_id)<(
        coalesce(($6::jsonb->>0)::timestamptz,'infinity'),
        coalesce(($6::jsonb->>1)::uuid,'ffffffff-ffff-ffff-ffff-ffffffffffff'))
    order by created_at desc,run_id desc limit $7";
    for row in tx
        .query(
            sql,
            &[
                &r.scope.namespace,
                &r.scope.tenant,
                &(id.is_some() || view == "flat"),
                q,
                &id,
                pos,
                &count,
            ],
        )
        .await
        .map_err(database)?
    {
        let mut v: Value = row.get(0);
        v["cluster_id"] = json!(r.scope.cluster);
        list.push(v)
    }
    Ok(list)
}

async fn history(
    tx: &Transaction<'_>,
    id: Option<&str>,
    offset: i64,
    count: i64,
) -> Outcome<Vec<Value>> {
    let sql = "select to_jsonb(h) from (select seq,data->>'event' kind,at occurred_at,
    nullif(data->>'step_id','') step_id,attempt_id,data->>'effect_id'
    effect_id,
    data->>'child_run_id' child_run_id from history where
    run_id=$1::text::uuid and seq>$2::bigint order by seq limit $3) h";
    let rows = tx
        .query(sql, &[&id, &offset, &count])
        .await
        .map_err(database)?;
    Ok(rows.iter().map(|row| row.get(0)).collect())
}

async fn graph(
    tx: &Transaction<'_>,
    r: &Operation<'_>,
    offset: i64,
    count: i64,
) -> Outcome<Vec<Value>> {
    let q = r.query;
    let id = r.run();

    // A workflow attempt uses the empty step ID, which the regular graph omits.
    if let Some(attempt) = q["attempt_id"].as_str() {
        let sql = "select jsonb_build_object('step_id','workflow','label',r.workflow,
            'predecessors','[]'::jsonb,'intervals',jsonb_build_array(jsonb_strip_nulls(
            jsonb_build_object('kind','RUNNING','start_at',a.began_at,'end_at',a.ended_at,
            'outcome',a.state,'attempt_id',a.attempt_id,'trace_id',a.trace_id,
            'worker_session_id',a.session_id,'build_id',a.build)))) from attempts a
            join runs r using(run_id) where a.run_id=$1::text::uuid and a.attempt_id=$2::text::uuid
            and a.step_id='' and r.purged_at is null
            and a.began_at<coalesce($3::text::timestamptz,'infinity')
            and coalesce(a.ended_at,now())>coalesce($4::text::timestamptz,'-infinity')";
        if let Some(row) = tx
            .query_opt(
                sql,
                &[&id, &attempt, &q["until"].as_str(), &q["since"].as_str()],
            )
            .await
            .map_err(database)?
        {
            return Ok(vec![row.get(0)]);
        }
    }

    let sql = "select to_jsonb(g) from (select
    step_id,label,predecessors,child_run_id,intervals from execution_graph
    where run_id=$1::text::uuid and ($6::text is null or step_id=(
        select step_id from attempts where run_id=$1::text::uuid and attempt_id=$6::text::uuid))
    and (($2::text is null and $3::text is
    null) or exists(select 1 from jsonb_array_elements(intervals) i
    where
    (i->>'start_at')::timestamptz<coalesce($3::text::timestamptz,'infinity')
    and
    coalesce((i->>'end_at')::timestamptz,now())>coalesce($2::text::timestamptz,'-infinity')))
    order by step_id limit $4 offset $5) g";
    Ok(tx
        .query(
            sql,
            &[
                &id,
                &q["since"].as_str(),
                &q["until"].as_str(),
                &count,
                &offset,
                &q["attempt_id"].as_str(),
            ],
        )
        .await
        .map_err(database)?
        .iter()
        .map(|row| row.get(0))
        .collect())
}

async fn logs(
    tx: &Transaction<'_>,
    r: &Operation<'_>,
    offset: i64,
    result: &mut Value,
) -> Outcome<Vec<Value>> {
    let id = r.run();
    let sql = "select case
      when log_max_bytes=0 then 'disabled'
      when a.ended_at<=now()-logs or l.expires_at<=now() then 'expired'
      when l.evicted then 'evicted'
      when l.entries is null then 'unavailable'
      when l.incomplete is not false then 'partial'
      else 'available' end,
      case when log_max_bytes>0 and (a.ended_at is null or a.ended_at>now()-logs)
           and (l.expires_at is null or l.expires_at>now()) and not l.evicted
           then to_jsonb(l) end
    from attempts a cross join retention left join log_buffers l on l.attempt_id=a.attempt_id
    where a.run_id=$1::text::uuid and a.attempt_id=$2::text::uuid";
    let row = tx
        .query_opt(sql, &[&id, &r.path["attempt_id"].as_str()])
        .await
        .map_err(database)?
        .ok_or(MISSING)?;
    result["availability"] = json!(row.get::<_, &str>(0));
    let mut record: Value = row.get::<_, Option<Value>>(1).unwrap_or_default();
    result["incomplete"] = json!(record["incomplete"].as_bool().unwrap_or(true));
    if !record["last_batch_at"].is_null() {
        result["last_batch_at"] = record["last_batch_at"].take();
    }
    Ok(record["entries"]
        .as_array_mut()
        .map(|a| {
            std::mem::take(a)
                .into_iter()
                .skip(offset as usize)
                .collect()
        })
        .unwrap_or_default())
}
