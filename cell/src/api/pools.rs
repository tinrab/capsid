use std::collections::HashMap;

use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::oneshot;

use super::{Action, ApiState, Error, PoolAction};
use crate::{
    domain::{AttemptId, RequestId},
    error::Result,
    pool::{ChangeRequest, ClaimRequest, ClaimState, CreateRequest, End},
    store::{ControllerStore, StoreError},
};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Pool(PoolAction::Create { request }))
        .await
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    state.call(Action::Pool(PoolAction::List)).await
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state.call(Action::Pool(PoolAction::Get { target })).await
}

pub(crate) async fn mutate(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<ChangeRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Pool(PoolAction::Change { target, request }))
        .await
}

pub(crate) async fn claim(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<ClaimRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Pool(PoolAction::Claim { target, request }))
        .await
}

type Reply = oneshot::Sender<Result<Value, Error>>;

const MAX_PENDING_REPLIES: usize = 128;

#[derive(Default)]
pub(crate) struct Pending {
    replies: HashMap<RequestId, Vec<Reply>>,
}

impl Pending {
    pub(crate) fn full(&self) -> bool {
        self.replies.values().map(Vec::len).sum::<usize>() >= MAX_PENDING_REPLIES
    }

    pub(crate) fn hold(&mut self, request: RequestId, reply: Reply) {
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

pub(crate) async fn inspect_claim(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Pool(PoolAction::ClaimStatus { target }))
        .await
}

pub(crate) async fn cancel_claim(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Pool(PoolAction::ClaimCancel { target }))
        .await
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Release {
    pub expected_attempt: AttemptId,
}

pub(crate) async fn release(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<Release>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Pool(PoolAction::Release {
            target,
            attempt: request.expected_attempt,
        }))
        .await
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route("/v1/pools", get(list).post(create))
        .route("/v1/pools/{target}", get(inspect))
        .route("/v1/pools/{target}/mutate", post(mutate))
        .route("/v1/pools/{target}/claim", post(claim))
        .route("/v1/pool-claims/{target}", get(inspect_claim))
        .route("/v1/pool-claims/{target}/cancel", post(cancel_claim))
        .route("/v1/pool-claims/{target}/release", post(release))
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
