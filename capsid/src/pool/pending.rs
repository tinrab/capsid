use std::collections::HashMap;

use capsid_model::{
    RequestId,
    pool::{Claim, ClaimState, End},
};
use capsid_store::{ControllerStore, StoreError};

use crate::controller::Reply;

const MAX_PENDING_REPLIES: usize = 128;

#[derive(Default)]
pub(crate) struct Pending {
    replies: HashMap<RequestId, Vec<Reply<Claim>>>,
}

impl Pending {
    pub(crate) fn full(&self) -> bool {
        self.replies.values().map(Vec::len).sum::<usize>() >= MAX_PENDING_REPLIES
    }

    pub(crate) fn hold(&mut self, request: RequestId, reply: Reply<Claim>) {
        self.replies.entry(request).or_default().push(reply);
    }

    fn disconnected(&self) -> Vec<RequestId> {
        self.replies
            .iter()
            .filter_map(|(request, replies)| {
                replies
                    .iter()
                    .all(|reply| reply.is_closed())
                    .then_some(*request)
            })
            .collect()
    }

    pub(crate) fn cancel_disconnected(
        &mut self,
        store: &mut ControllerStore,
    ) -> Result<(), StoreError> {
        for request in self.disconnected() {
            store.end_pool_claim(&request.to_string(), End::Cancelled, None)?;
            self.replies.remove(&request);
        }

        for replies in self.replies.values_mut() {
            replies.retain(|reply| !reply.is_closed());
        }
        Ok(())
    }

    pub(crate) fn finish(&mut self, store: &ControllerStore) -> Result<(), StoreError> {
        let requests: Vec<_> = self.replies.keys().copied().collect();
        for request in requests {
            let claim = store.find_pool_claim(request)?;
            if matches!(
                claim.state,
                ClaimState::Waiting { .. } | ClaimState::Reserved { .. }
            ) {
                continue;
            }

            if let Some(replies) = self.replies.remove(&request) {
                for reply in replies {
                    let _ = reply.send(Ok(claim.clone()));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::oneshot;

    use super::*;

    #[test]
    fn test_pool_disconnected_replies_need_no_control_queue_capacity() {
        let mut pending = Pending::default();
        for _ in 0..MAX_PENDING_REPLIES {
            let (reply, response) = oneshot::channel();
            pending.hold(RequestId::new(), reply);
            drop(response);
        }
        assert!(pending.full());
        assert_eq!(pending.disconnected().len(), MAX_PENDING_REPLIES);
    }

    #[test]
    fn test_pool_duplicate_waiters_cancel_only_after_every_caller_disconnects() {
        let mut pending = Pending::default();
        let request = RequestId::new();
        let (first, first_response) = oneshot::channel();
        let (second, second_response) = oneshot::channel();
        pending.hold(request, first);
        pending.hold(request, second);
        drop(first_response);
        assert!(pending.disconnected().is_empty());
        drop(second_response);
        assert_eq!(pending.disconnected(), vec![request]);
    }
}
