use axum::{
    Json, Router,
    extract::{Path, Query},
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    access::OwnerQuery,
    api::route,
    profile::{Profile, ProfileList, ProfileUpdate},
};

use crate::{ApiState, control::profiles as control};

async fn list(state: ApiState, Query(query): Query<OwnerQuery>) -> Result<Json<ProfileList>> {
    let caller = state.caller()?.clone();
    state
        .call(control::List {
            caller,
            owner: query.owner,
        })
        .await
        .map(Json)
}

async fn inspect(
    state: ApiState,
    Path(name): Path<String>,
    Query(query): Query<OwnerQuery>,
) -> Result<Json<Profile>> {
    let caller = state.caller()?.clone();
    state
        .call(control::Get {
            caller,
            owner: query.owner,
            name,
        })
        .await
        .map(Json)
}

async fn put(
    state: ApiState,
    Path(name): Path<String>,
    Query(query): Query<OwnerQuery>,
    Json(update): Json<ProfileUpdate>,
) -> Result<Json<Profile>> {
    let caller = state.caller()?.clone();
    state
        .call(control::Put {
            caller,
            owner: query.owner,
            name,
            update,
        })
        .await
        .map(Json)
}

async fn remove(
    state: ApiState,
    Path(name): Path<String>,
    Query(query): Query<OwnerQuery>,
) -> Result<Json<Profile>> {
    let caller = state.caller()?.clone();
    state
        .call(control::Remove {
            caller,
            owner: query.owner,
            name,
        })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::PROFILES, get(list))
        .route(route::PROFILE, get(inspect).post(put))
        .route(route::PROFILE_REMOVE, post(remove))
}
