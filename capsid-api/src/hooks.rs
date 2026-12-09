use axum::{
    Json, Router,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    admission::{Hook, PutHook, validate_hook_name},
    api::route,
};

use crate::{ApiState, control::hooks as control};

async fn put(
    state: ApiState,
    Path(name): Path<String>,
    Json(request): Json<PutHook>,
) -> Result<Json<Hook>> {
    validate_hook_name(&name)?;
    state
        .call(control::Put {
            name,
            spec: request.spec,
        })
        .await
        .map(Json)
}

async fn list(state: ApiState) -> Result<Json<Vec<Hook>>> {
    state.call(control::List).await.map(Json)
}

async fn remove(state: ApiState, Path(name): Path<String>) -> Result<Json<Hook>> {
    validate_hook_name(&name)?;
    state.call(control::Remove { name }).await.map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::HOOKS, get(list))
        .route(route::HOOK, post(put))
        .route(route::HOOK_REMOVE, post(remove))
}
