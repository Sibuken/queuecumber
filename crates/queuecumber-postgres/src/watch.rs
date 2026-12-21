use crate::pool::Pool;
use async_trait::async_trait;
use queuecumber_core::Demand;
use std::{
    io::{Error, Result},
    time::SystemTime,
};
use tokio_postgres::types::Type;

pub struct Watcher(Pool);
impl Watcher {
    pub fn new(dsn: String) -> Self {
        Self(Pool::new(dsn.into(), 1).named("qc-watcher"))
    }
}
#[async_trait]
impl Demand for Watcher {
    async fn poll(
        &self,
        project: &str,
        build: &str,
        continuous: bool,
    ) -> Result<Option<SystemTime>> {
        let c = self.0.get().await?;
        if continuous {
            c.query_typed(
                "insert into queuecumber.watchers values($1,$2,now()+interval '10 seconds')
           on conflict(project,build) do update set expires_at=excluded.expires_at",
                &[(&project, Type::TEXT), (&build, Type::TEXT)],
            )
            .await
            .map_err(Error::other)?;
        }
        let rows = c
            .query_typed(
                "select clock_timestamp() from queuecumber.deployments
           where namespace='cloud' and worker_group='cloud' and build=$1
           and queuecumber.wake_demand('default',null)>0",
                &[(&build, Type::TEXT)],
            )
            .await
            .map_err(Error::other)?;
        c.recycle();
        Ok(rows.first().map(|r| r.get(0)))
    }
    async fn registered(&self, project: &str, build: &str) -> Result<bool> {
        let c = self.0.get().await?;
        let rows = c
            .query_typed(
                "select 1 from queuecumber.watchers
           where project=$1 and build=$2 and expires_at>now()",
                &[(&project, Type::TEXT), (&build, Type::TEXT)],
            )
            .await
            .map_err(Error::other)?;
        c.recycle();
        Ok(!rows.is_empty())
    }
}
