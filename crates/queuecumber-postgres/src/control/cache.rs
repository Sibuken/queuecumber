//! Last known cluster snapshots shared by gateway replicas.
use super::{Views, database};
use async_trait::async_trait;
use queuecumber_core::management::*;
use serde_json::Value;

#[async_trait]
impl ClusterCache for Views {
    async fn last_sync(&self, cluster: &str, online: bool) -> Outcome<Option<Value>> {
        let c = self.0.get().await.map_err(|_| OFFLINE)?;
        let sql = if online {
            "insert into queuecumber.cluster_sync values($1,now()) on conflict(cluster) do update set last_sync=excluded.last_sync returning to_jsonb(last_sync)"
        } else {
            "select to_jsonb(last_sync) from queuecumber.cluster_sync where cluster=$1"
        };
        let row = c.query_opt(sql, &[&cluster]).await.map_err(database)?;
        c.recycle();
        Ok(row.map(|r| r.get(0)))
    }
    async fn save_page(&self, user: &str, scope: &Scope, page: &Value) -> Outcome<()> {
        let c = self.0.get().await.map_err(|_| OFFLINE)?;
        let sql = "insert into queuecumber.cluster_pages as p
            values($1,$2,$3,$4,$5::text::timestamptz,$6)
            on conflict(subject,cluster,namespace,tenant) do update set
            items=excluded.items,last_sync=excluded.last_sync
            where p.last_sync<excluded.last_sync and (p.items<>excluded.items or
            p.last_sync<now()-interval '5 seconds')";
        c.execute(
            sql,
            &[
                &user,
                &scope.cluster,
                &scope.namespace,
                &scope.tenant,
                &page["as_of"].as_str(),
                &page["items"],
            ],
        )
        .await
        .map_err(database)?;
        c.recycle();
        Ok(())
    }
    async fn cached_page(&self, user: &str, scope: &Scope) -> Outcome<Option<Value>> {
        let c = self.0.get().await.map_err(|_| OFFLINE)?;
        let sql = "select jsonb_build_object('last_sync',last_sync,'items',items) from
            queuecumber.cluster_pages where subject=$1 and cluster=$2 and namespace=$3
            and tenant=$4";
        let row = c
            .query_opt(
                sql,
                &[&user, &scope.cluster, &scope.namespace, &scope.tenant],
            )
            .await
            .map_err(database)?;
        c.recycle();
        Ok(row.map(|r| r.get(0)))
    }
}
