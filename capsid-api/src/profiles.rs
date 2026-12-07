use axum::{
    Json, Router,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    api::route,
    profile::{Profile, ProfileList, ProfileUpdate},
};

use crate::{ApiState, control::profiles as control};

async fn list(state: ApiState) -> Result<Json<ProfileList>> {
    state.call(control::List).await.map(Json)
}

async fn inspect(state: ApiState, Path(name): Path<String>) -> Result<Json<Profile>> {
    state.call(control::Get { name }).await.map(Json)
}

async fn put(
    state: ApiState,
    Path(name): Path<String>,
    Json(update): Json<ProfileUpdate>,
) -> Result<Json<Profile>> {
    state.call(control::Put { name, update }).await.map(Json)
}

async fn remove(state: ApiState, Path(name): Path<String>) -> Result<Json<Profile>> {
    state.call(control::Remove { name }).await.map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::PROFILES, get(list))
        .route(route::PROFILE, get(inspect).post(put))
        .route(route::PROFILE_REMOVE, post(remove))
}
