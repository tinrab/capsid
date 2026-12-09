use axum::{
    Json,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    access::ObjectKind,
    admission::{Hook, PutHook},
    api::route,
};

use crate::{
    ApiState,
    access::{Routes, collection},
    control::hooks as control,
};

async fn put(
    state: ApiState,
    Path(name): Path<String>,
    Json(request): Json<PutHook>,
) -> Result<Json<Hook>> {
    state
        .reply(control::Put {
            name,
            spec: request.spec,
        })
        .await
}

async fn list(state: ApiState) -> Result<Json<Vec<Hook>>> {
    state.reply(control::List).await
}

async fn remove(state: ApiState, Path(name): Path<String>) -> Result<Json<Hook>> {
    state.reply(control::Remove { name }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::HOOKS, collection(ObjectKind::Hook), get(list))
        .route(route::HOOK, collection(ObjectKind::Hook), post(put))
        .route(
            route::HOOK_REMOVE,
            collection(ObjectKind::Hook),
            post(remove),
        )
}
