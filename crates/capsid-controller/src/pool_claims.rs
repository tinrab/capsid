use std::collections::HashMap;

use capsid_error::Result;
use capsid_model::{
    RequestId,
    pool::{Claim, End},
};
use capsid_store::ControllerStore;
use tokio::sync::oneshot;

use crate::Reply;

const MAX_PENDING_REPLIES: usize = 128;

#[derive(Default)]
pub struct PoolClaimWaiters {
    replies: HashMap<RequestId, Vec<Reply<Claim>>>,
}

impl PoolClaimWaiters {
    // The callers of claims that another leader now answers.
    pub fn clear(&mut self) {
        self.replies.clear();
    }

    pub fn full(&self) -> bool {
        self.replies.values().map(Vec::len).sum::<usize>() >= MAX_PENDING_REPLIES
    }

    pub fn hold(&mut self, request: RequestId, reply: Reply<Claim>) {
        self.replies.entry(request).or_default().push(reply);
    }

    fn disconnected(&self) -> Vec<RequestId> {
        self.replies
            .iter()
            .filter_map(|(request, replies)| {
                replies
                    .iter()
                    .all(oneshot::Sender::is_closed)
                    .then_some(*request)
            })
            .collect()
    }

    pub fn cancel_disconnected(&mut self, store: &mut ControllerStore) -> Result<()> {
        for request in self.disconnected() {
            store.end_pool_claim(request, End::Cancelled, None)?;
            self.replies.remove(&request);
        }

        for replies in self.replies.values_mut() {
            replies.retain(|reply| !reply.is_closed());
        }
        Ok(())
    }

    pub fn finish(&mut self, store: &ControllerStore) -> Result<()> {
        let requests: Vec<_> = self.replies.keys().copied().collect();
        for request in requests {
            let claim = match store.find_pool_claim(request) {
                Ok(claim) if !claim.settled() => continue,
                Ok(claim) => claim,
                // It ended among so many others that its record is gone; its
                // callers learn that from their closed replies.
                Err(error) if error.is_not_found() => {
                    self.replies.remove(&request);
                    continue;
                }
                Err(error) => return Err(error.into()),
            };

            if let Some(replies) = self.replies.remove(&request) {
                for reply in replies {
                    let _ = reply.send(Ok(claim.clone()));
                }
            }
        }
        Ok(())
    }
}
