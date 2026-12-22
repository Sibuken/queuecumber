use queuecumber_core::{LogBatch, LogSink};
use serde_json::Value;
use std::{collections::VecDeque, sync::Mutex, time::Duration};
use tokio::time::timeout;

const ATTEMPTS: usize = 32;
// Leave room for arrivals while the database writes the previous batch.
const FLUSH_AT: usize = ATTEMPTS * 3 / 4;
const ENTRIES: usize = 500;
const BYTES: usize = 256 * 1024;

#[derive(Default)]
struct Attempt {
    id: String,
    entries: VecDeque<(Value, usize)>,
    bytes: usize,
    incomplete: bool,
    dirty: bool,
}

#[derive(Default)]
pub(super) struct Buffers(VecDeque<Attempt>);

impl Buffers {
    pub(super) fn record(&mut self, id: &str, row: Option<Value>, gap: bool) -> bool {
        let index = self.0.iter().position(|a| a.id == id);
        let mut a = index
            .and_then(|i| self.0.remove(i))
            .unwrap_or_else(|| Attempt {
                id: id.into(),
                ..Default::default()
            });
        let newly_dirty = !a.dirty;
        a.dirty = true;
        a.incomplete |= gap;
        if let Some(row) = row {
            // JSONB text adds a space after each colon and comma in our flat row.
            // Count the array delimiters or the separator as another two bytes.
            let size = row.to_string().len() + 2 * row.as_object().map_or(0, |v| v.len()) + 2;
            a.bytes += size;
            a.entries.push_back((row, size));
            while a.entries.len() > ENTRIES || a.bytes > BYTES {
                a.bytes -= a.entries.pop_front().unwrap().1;
                a.incomplete = true;
            }
        }
        self.0.push_back(a);
        if self.0.len() > ATTEMPTS {
            self.0.pop_front();
        }
        newly_dirty
            && self.0.len() >= FLUSH_AT
            && self.0.iter().filter(|a| a.dirty).count() == FLUSH_AT
    }

    fn pending(&mut self) -> Vec<LogBatch> {
        self.0
            .iter_mut()
            .filter(|a| a.dirty)
            .map(|a| {
                a.dirty = false;
                LogBatch {
                    attempt_id: a.id.clone(),
                    entries: a.entries.iter().map(|(row, _)| row.clone()).collect(),
                    incomplete: a.incomplete,
                }
            })
            .collect()
    }
}

pub(super) async fn flush(buffers: &Mutex<Buffers>, sink: &dyn LogSink) {
    // No lock across I/O. A concurrent append dirties the next snapshot.
    let pending = buffers.lock().unwrap().pending();
    if pending.is_empty() {
        return;
    }
    if !matches!(
        timeout(Duration::from_secs(3), sink.store_many(&pending)).await,
        Ok(Ok(()))
    ) {
        let mut guard = buffers.lock().unwrap();
        for batch in &pending {
            if let Some(a) = guard.0.iter_mut().find(|a| a.id == batch.attempt_id) {
                a.incomplete = true;
                a.dirty = true;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::{Error, Result};

    #[test]
    fn ac601_caps_each_attempt_by_count_and_postgres_text_size() {
        let mut buffers = Buffers::default();
        for n in 0..1000 {
            buffers.record("a", Some(json!({"n":n})), false);
            buffers.record("b", Some(json!({"n":n,"message":"🍏".repeat(512)})), false);
        }
        let batches = buffers.pending();
        assert_eq!(batches[0].entries.len(), ENTRIES);
        assert!(batches[1].entries.len() < ENTRIES);
        for b in batches {
            assert!(b.incomplete);
            assert_eq!(b.entries.last().unwrap()["n"], 999);
            assert!(serde_json::to_vec(&b.entries).unwrap().len() + 4 * b.entries.len() <= BYTES);
        }
        assert!(buffers.pending().is_empty());
        for id in 0..50 {
            buffers.record(&id.to_string(), None, true);
        }
        assert_eq!(buffers.pending().len(), ATTEMPTS);
    }

    #[test]
    fn ac601_flush_on_distinct_dirty_attempts_before_eviction() {
        let mut buffers = Buffers::default();
        for round in 0..3 {
            for i in 1..=FLUSH_AT {
                let id = format!("{round}-{i}");
                assert_eq!(
                    buffers.record(&id, Some(json!({"n":1})), false),
                    i == FLUSH_AT
                );
                assert!(!buffers.record(&id, Some(json!({"n":2})), false));
            }
            let batch = buffers.pending();
            assert_eq!(batch.len(), FLUSH_AT);
            assert!(batch.iter().all(|b| b.entries.len() == 2));
            assert!(buffers.0.len() <= ATTEMPTS);
        }
    }

    struct Busy;
    #[async_trait::async_trait]
    impl LogSink for Busy {
        async fn store(&self, _: &LogBatch) -> Result<()> {
            Err(Error::other("busy"))
        }
    }
    #[tokio::test]
    async fn ac601_failed_snapshot_is_retried_with_new_entries_and_gap() {
        let buffers = Mutex::new(Buffers::default());
        buffers
            .lock()
            .unwrap()
            .record("a", Some(json!({"n":1})), false);
        flush(&buffers, &Busy).await;
        let mut b = buffers.lock().unwrap();
        b.record("a", Some(json!({"n":2})), false);
        let batch = b.pending().pop().unwrap();
        assert!(batch.incomplete);
        assert_eq!(batch.entries.len(), 2);
    }

    struct Recording {
        calls: Mutex<Vec<Vec<String>>>,
        fail: bool,
    }
    #[async_trait::async_trait]
    impl LogSink for Recording {
        async fn store(&self, _: &LogBatch) -> Result<()> {
            panic!("flush must use store_many")
        }
        async fn store_many(&self, batches: &[LogBatch]) -> Result<()> {
            self.calls
                .lock()
                .unwrap()
                .push(batches.iter().map(|b| b.attempt_id.clone()).collect());
            if self.fail {
                Err(Error::other("busy"))
            } else {
                Ok(())
            }
        }
    }

    #[tokio::test]
    async fn flush_batches_multiple_attempts_and_redirties_all_on_failure() {
        let buffers = Mutex::new(Buffers::default());
        {
            let mut b = buffers.lock().unwrap();
            b.record("a", Some(json!({"n":1})), false);
            b.record("b", Some(json!({"n":2})), false);
        }
        let ok_sink = Recording {
            calls: Mutex::new(Vec::new()),
            fail: false,
        };
        flush(&buffers, &ok_sink).await;
        assert_eq!(*ok_sink.calls.lock().unwrap(), vec![vec!["a", "b"]]);
        assert!(buffers.lock().unwrap().pending().is_empty());

        {
            let mut b = buffers.lock().unwrap();
            b.record("a", Some(json!({"n":3})), false);
            b.record("b", Some(json!({"n":4})), false);
        }
        let bad_sink = Recording {
            calls: Mutex::new(Vec::new()),
            fail: true,
        };
        flush(&buffers, &bad_sink).await;
        assert_eq!(*bad_sink.calls.lock().unwrap(), vec![vec!["a", "b"]]);
        let retried = buffers.lock().unwrap().pending();
        assert_eq!(retried.len(), 2);
        assert!(retried.iter().all(|b| b.incomplete));
    }
}
