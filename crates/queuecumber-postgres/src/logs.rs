use crate::Postgres;
use async_trait::async_trait;
use queuecumber_core::{LogBatch, LogSink};
use std::io::{Error, Result};
use tokio_postgres::types::{Json, Type};

#[async_trait]
impl LogSink for Postgres {
    fn stores_logs(&self) -> bool {
        self.stores_logs.load(std::sync::atomic::Ordering::Relaxed)
    }

    async fn store(&self, batch: &LogBatch) -> Result<()> {
        self.store_many(std::slice::from_ref(batch)).await
    }

    async fn store_many(&self, batches: &[LogBatch]) -> Result<()> {
        if !self.stores_logs() || batches.is_empty() {
            return Ok(());
        }
        let mut c = self.logs.get().await?;
        let _timer = self.sql["log_batch"].timer();
        let tx = c.transaction().await.map_err(Error::other)?;
        // Logs are best-effort: batch dirty attempts into one transaction with
        // synchronous_commit=off so flushes do not wait on WAL fsync.
        tx.batch_execute("set local statement_timeout=500; set local synchronous_commit=off")
            .await
            .map_err(Error::other)?;
        // Send one set of snapshots per flush. Entries stay borrowed until the
        // driver encodes the arrays. If an attempt repeats, its last snapshot wins.
        let mut ids = Vec::with_capacity(batches.len());
        let mut gaps = Vec::with_capacity(batches.len());
        let mut entries = Vec::with_capacity(batches.len());
        for batch in batches {
            ids.push(batch.attempt_id.as_str());
            gaps.push(batch.incomplete);
            entries.push(Json(&batch.entries));
        }
        tx.query_typed(
            "insert into queuecumber.log_buffers(attempt_id,last_batch_at,incomplete,entries)
             select a.attempt_id,clock_timestamp(),b.gap,b.entries
             from (
                 select distinct on (id::uuid) id::uuid as attempt_id,gap,entries
                 from unnest($1,$2,$3) with ordinality as data(id,gap,entries,pos)
                 order by id::uuid,pos desc
             ) b
             join queuecumber.attempts a using (attempt_id)
             cross join queuecumber.retention
             where log_max_bytes>0 and (a.ended_at is null or a.ended_at>now()-logs)
             on conflict(attempt_id) do update set entries=excluded.entries,
                last_batch_at=excluded.last_batch_at,incomplete=excluded.incomplete
             where not log_buffers.evicted",
            &[
                (&ids, Type::TEXT_ARRAY),
                (&gaps, Type::BOOL_ARRAY),
                (&entries, Type::JSONB_ARRAY),
            ],
        )
        .await
        .map_err(Error::other)?;
        tx.commit().await.map_err(Error::other)?;
        c.recycle();
        Ok(())
    }
}
