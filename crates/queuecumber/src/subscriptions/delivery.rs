//! Terminal delivery decisions are independent of SQL errors and broker handles.
use queuecumber_core::sources::{DispatchError, DispatchOutcome, Rejection};

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Decision {
    Accept,
    Ignore,
    Reject,
    Hold(&'static str),
    Wait,
    Retry,
    Stop,
}

pub(super) struct DeliveryPolicy {
    reject_invalid: bool,
    reject_conflict: bool,
    ignore_unmatched: bool,
}

impl DeliveryPolicy {
    pub fn from_plan(plan: &serde_json::Value) -> Self {
        let reject_invalid = plan["on_invalid"] == "reject";
        Self {
            reject_invalid,
            reject_conflict: plan
                .get("on_conflict")
                .map_or(reject_invalid, |p| p == "reject"),
            ignore_unmatched: plan["on_unmatched"] == "ack",
        }
    }

    pub fn unmatched(&self) -> Decision {
        if self.ignore_unmatched {
            Decision::Ignore
        } else {
            Decision::Hold("unmatched")
        }
    }

    pub fn decide(
        &self,
        outcome: Result<DispatchOutcome, DispatchError>,
        can_wait: bool,
    ) -> Decision {
        use DispatchOutcome::*;
        let reason = match outcome {
            Err(_) => return Decision::Retry,
            Ok(Fenced) => return Decision::Stop,
            Ok(Started(_) | Signaled(_) | Duplicate(_)) => return Decision::Accept,
            Ok(Rejected(Rejection::Missing)) if can_wait => return Decision::Wait,
            Ok(Rejected(reason)) => reason,
        };
        let (reject, code) = match reason {
            Rejection::Conflict => (self.reject_conflict, "conflict"),
            Rejection::ResourceConflict => (self.reject_conflict, "resource_conflict"),
            Rejection::SchedulingKey => (self.reject_invalid, "scheduling_key"),
            Rejection::Invalid => (self.reject_invalid, "invalid"),
            Rejection::Denied => (self.reject_invalid, "denied"),
            Rejection::RunChanged => (self.reject_invalid, "run_changed"),
            Rejection::Missing => (self.reject_invalid, "missing"),
            Rejection::Ambiguous => (self.reject_invalid, "ambiguous"),
            Rejection::Unavailable => (self.reject_invalid, "unavailable"),
        };
        if reject {
            Decision::Reject
        } else {
            Decision::Hold(code)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_durable_success_can_accept_a_matching_action() {
        let policy =
            DeliveryPolicy::from_plan(&json!({"on_invalid":"reject","on_conflict":"hold"}));
        for err in [
            DispatchError::Timeout,
            DispatchError::Unavailable,
            DispatchError::CommitUnknown,
            DispatchError::InvalidReceipt,
        ] {
            assert_eq!(policy.decide(Err(err), false), Decision::Retry);
        }
        let reject = |r| Ok(DispatchOutcome::Rejected(r));
        assert_eq!(
            policy.decide(Ok(DispatchOutcome::Fenced), false),
            Decision::Stop
        );
        assert_eq!(
            policy.decide(reject(Rejection::Conflict), false),
            Decision::Hold("conflict")
        );
        assert_eq!(
            policy.decide(reject(Rejection::ResourceConflict), false),
            Decision::Hold("resource_conflict")
        );
        assert_eq!(
            policy.decide(reject(Rejection::SchedulingKey), false),
            Decision::Reject
        );
        assert_eq!(
            policy.decide(reject(Rejection::Missing), true),
            Decision::Wait
        );
        assert_eq!(
            policy.decide(reject(Rejection::Missing), false),
            Decision::Reject
        );
    }
}
