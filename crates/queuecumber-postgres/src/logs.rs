use crate::Postgres;
use async_trait::async_trait;
use queuecumber_core::{LogBatch, LogSink};
use std::io::{Error, Result};
use tokio_postgres::types::{Json, Type};

#[async_trait]
impl LogSink for Postgres {
    async fn store(&self, batch: &LogBatch) -> Result<()> {
        let mut c = self.logs.get().await?;
        let tx = c.transaction().await.map_err(Error::other)?;
        tx.batch_execute("set local statement_timeout=500")
            .await
            .map_err(Error::other)?;
        tx.query_typed(
            "insert into queuecumber.log_buffers(attempt_id,last_batch_at,incomplete,entries)
            select attempt_id,clock_timestamp(),$1,$2 from
                queuecumber.attempts cross join queuecumber.retention
            where attempt_id=$3::text::uuid and (ended_at is null or ended_at>now()-logs)
            on conflict(attempt_id) do update set entries=excluded.entries,
                last_batch_at=excluded.last_batch_at,incomplete=excluded.incomplete",
            &[
                (&batch.incomplete, Type::BOOL),
                (&Json(&batch.entries), Type::JSONB),
                (&batch.attempt_id, Type::TEXT),
            ],
        )
        .await
        .map_err(Error::other)?;
        tx.commit().await.map_err(Error::other)?;
        c.recycle();
        Ok(())
    }
}
