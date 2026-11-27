use std::collections::HashMap;

use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use cell_model::{AttemptId, RequestId};
use serde::{Deserialize, Serialize};

use super::{
    ApiState, Error,
    control::{Reply, pools as control},
};
use crate::{
    client::route,
    error::Result,
    pool::{ChangeRequest, Claim, ClaimRequest, ClaimState, CreateRequest, End, Inspection, Pool},
    store::{ControllerStore, StoreError},
};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Inspection>, Error> {
    state.call(control::Create { request }).await.map(Json)
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Vec<Pool>>, Error> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Inspection>, Error> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn mutate(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<ChangeRequest>,
) -> Result<Json<Pool>, Error> {
    state
        .call(control::Change { target, request })
        .await
        .map(Json)
}

pub(crate) async fn claim(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<ClaimRequest>,
) -> Result<Json<Claim>, Error> {
    state
        .call(control::Claim { target, request })
        .await
        .map(Json)
}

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

pub(crate) async fn inspect_claim(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Claim>, Error> {
    state.call(control::ClaimStatus { target }).await.map(Json)
}

pub(crate) async fn cancel_claim(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Claim>, Error> {
    state.call(control::ClaimCancel { target }).await.map(Json)
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimRelease {
    pub expected_attempt: AttemptId,
}

pub(crate) async fn release(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<ClaimRelease>,
) -> Result<Json<Claim>, Error> {
    state
        .call(control::Release {
            target,
            attempt: request.expected_attempt,
        })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::POOLS, get(list).post(create))
        .route("/v1/pools/{target}", get(inspect))
        .route("/v1/pools/{target}/mutate", post(mutate))
        .route("/v1/pools/{target}/claim", post(claim))
        .route("/v1/pool-claims/{target}", get(inspect_claim))
        .route("/v1/pool-claims/{target}/cancel", post(cancel_claim))
        .route("/v1/pool-claims/{target}/release", post(release))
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
