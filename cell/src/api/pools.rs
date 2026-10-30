//! Local pool operations share the existing authenticated administrative boundary.

use super::{Action, ApiError, ApiState};
use crate::{
    domain::{AttemptId, RequestId},
    pool::{ClaimRequest, ClaimState, CreateRequest, End, MutationRequest},
    store::{ControllerStore, StoreError},
};
use axum::{
    Json,
    extract::{Path, State},
};
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use tokio::sync::oneshot;

pub(super) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::PoolCreate(request)).await
}
pub(super) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    state.call(Action::Pools).await
}
pub(super) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::Pool(target)).await
}
pub(super) async fn mutate(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<MutationRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::PoolMutate(target, request)).await
}

pub(super) async fn claim(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<ClaimRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::PoolClaim(target, request)).await
}

type Reply = oneshot::Sender<Result<Value, ApiError>>;
const MAX_PENDING_REPLIES: usize = 128;

/// The actor owns claim replies until commit or cancellation. Closed receivers
/// remain observable even when no message can enter the full control queue.
#[derive(Default)]
pub(super) struct Pending {
    replies: HashMap<RequestId, Vec<Reply>>,
}
impl Pending {
    pub(super) fn full(&self) -> bool {
        self.replies.values().map(Vec::len).sum::<usize>() >= MAX_PENDING_REPLIES
    }

    pub(super) fn hold(&mut self, request: RequestId, reply: Reply) {
        self.replies.entry(request).or_default().push(reply);
    }

    fn disconnected(&self) -> Vec<RequestId> {
        self.replies
            .iter()
            .filter_map(|(request, replies)| {
                replies.iter().all(Reply::is_closed).then_some(*request)
            })
            .collect()
    }

    pub(super) fn cancel_disconnected(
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

    pub(super) fn finish(&mut self, store: &ControllerStore) -> Result<(), StoreError> {
        let requests: Vec<_> = self.replies.keys().copied().collect();
        for request in requests {
            let claim = store.pool_claim(&request.to_string())?;
            if matches!(
                claim.state,
                ClaimState::Waiting { .. } | ClaimState::Reserved { .. }
            ) {
                continue;
            }
            let value = serde_json::to_value(&claim)?;
            if let Some(replies) = self.replies.remove(&request) {
                for reply in replies {
                    let _ = reply.send(Ok(value.clone()));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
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

pub(super) async fn inspect_claim(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::PoolClaimLookup(target)).await
}
pub(super) async fn cancel_claim(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::PoolClaimCancel(target)).await
}

/// Release is fenced by the captured boot, even after the original lease ended.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Release {
    expected_attempt: AttemptId,
}
pub(super) async fn release(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<Release>,
) -> Result<Json<Value>, ApiError> {
    state
        .call(Action::PoolRelease(target, request.expected_attempt))
        .await
}
