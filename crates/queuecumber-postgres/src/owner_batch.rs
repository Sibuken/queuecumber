//! Coalesce concurrent ownership checks within a worker. There is no background
//! task. If the caller driving the query goes away another waiter can retry it.
use queuecumber_core::journal::Owner;
use std::{
    io::{Error, Result},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    sync::OnceCell,
    time::{Instant, sleep_until},
};

const MAX_OWNERS: usize = 128;

struct Window {
    deadline: Instant,
    owners: Mutex<Vec<Weak<Owner>>>,
    result: OnceCell<Result<Vec<bool>>>,
}

#[derive(Default)]
pub(super) struct Batch(Mutex<Weak<Window>>);

impl Batch {
    fn join(&self, owner: &Arc<Owner>, delay: Duration) -> (Arc<Window>, usize) {
        let mut current = self.0.lock().unwrap();
        let now = Instant::now();
        if let Some(window) = current.upgrade()
            && now < window.deadline
        {
            let mut owners = window.owners.lock().unwrap();
            let index = owners.len();
            if index < MAX_OWNERS {
                owners.push(Arc::downgrade(owner));
                drop(owners);
                return (window, index);
            }
        }
        let window = Arc::new(Window {
            deadline: now + delay,
            owners: Mutex::new(vec![Arc::downgrade(owner)]),
            result: OnceCell::new(),
        });
        *current = Arc::downgrade(&window);
        (window, 0)
    }

    pub(super) async fn check(
        &self,
        owner: &Owner,
        delay: Duration,
        send: impl AsyncFnOnce(&[Option<&Owner>]) -> Result<Vec<bool>>,
    ) -> Result<bool> {
        let owner = Arc::new(owner.clone());
        let (window, index) = self.join(&owner, delay);
        let result = window
            .result
            .get_or_init(|| async {
                sleep_until(window.deadline).await;
                // Close admission before collecting. Exclude callers that left
                // during the window, keeping ordinal positions for the response.
                let active: Vec<_> = {
                    let mut current = self.0.lock().unwrap();
                    if current.ptr_eq(&Arc::downgrade(&window)) {
                        *current = Weak::new();
                    }
                    window
                        .owners
                        .lock()
                        .unwrap()
                        .iter()
                        .map(Weak::upgrade)
                        .collect()
                };
                let requests: Vec<_> = active.iter().map(Option::as_deref).collect();
                let replies = send(&requests).await?;
                if replies.len() != requests.len() {
                    return Err(Error::other("incomplete ownership response"));
                }
                Ok(replies)
            })
            .await;
        drop(owner);
        match result {
            Ok(values) => Ok(values[index]),
            Err(e) => Err(Error::new(e.kind(), e.to_string())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn owner(id: &str) -> Owner {
        serde_json::from_value(serde_json::json!({
            "session":"worker", "token":{"attempt_id":id,"namespace":"n","tenant_id":"t",
            "step_id":"s","run_id":"r","command_id":"c","epoch":1}
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn concurrent_callers_receive_only_their_own_result() {
        let batch = Batch::default();
        let calls = AtomicUsize::new(0);
        let send = async |items: &[Option<&Owner>]| {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok(items
                .iter()
                .map(|o| o.unwrap().token.attempt_id == "a")
                .collect())
        };
        let (a, b) = (owner("a"), owner("b"));
        let delay = Duration::from_millis(5);
        let (x, y) = tokio::join!(batch.check(&a, delay, send), batch.check(&b, delay, send));
        assert!(x.unwrap());
        assert!(!y.unwrap());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert!(batch.check(&a, delay, async |_| Ok(vec![])).await.is_err());
    }

    #[tokio::test]
    async fn cancelled_leader_does_not_renew_or_strand_followers() {
        let batch = Batch::default();
        let a = owner("a");
        let b = owner("b");
        let delay = Duration::from_millis(10);
        let mut leader = Box::pin(batch.check(&a, delay, async |_| panic!("dropped")));
        let mut follower = Box::pin(batch.check(&b, delay, async |items| {
            assert!(items[0].is_none());
            assert_eq!(items[1], Some(&b));
            Ok(vec![false, true])
        }));
        tokio::select! {
            biased;
            _ = &mut leader => panic!("early result"),
            _ = &mut follower => panic!("early result"),
            _ = std::future::ready(()) => {}
        }
        drop(leader);
        assert!(follower.await.unwrap());
    }

    #[test]
    fn windows_are_bounded_and_do_not_mix_batches() {
        let batch = Batch::default();
        let a = Arc::new(owner("a"));
        let delay = Duration::from_secs(60);
        let (first, _) = batch.join(&a, delay);
        for i in 1..MAX_OWNERS {
            assert_eq!(batch.join(&a, delay).1, i);
        }
        let (next, index) = batch.join(&a, delay);
        assert_eq!(index, 0);
        assert!(!Arc::ptr_eq(&first, &next));
    }
}
