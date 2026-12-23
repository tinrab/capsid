use axum::{
    Json,
    extract::{Path, Query},
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    Name,
    access::OwnerQuery,
    api::route,
    profile::{Profile, ProfileList, ProfileUpdate},
};

use crate::{
    ApiState,
    access::{Access, Routes},
    control::profiles as control,
};

async fn list(state: ApiState, Query(query): Query<OwnerQuery>) -> Result<Json<ProfileList>> {
    let caller = state.caller()?.clone();
    state
        .reply(control::List {
            caller,
            owner: query.owner,
        })
        .await
}

async fn inspect(
    state: ApiState,
    Path(name): Path<Name>,
    Query(query): Query<OwnerQuery>,
) -> Result<Json<Profile>> {
    let caller = state.caller()?.clone();
    state
        .reply(control::Get {
            caller,
            owner: query.owner,
            name,
        })
        .await
}

async fn put(
    state: ApiState,
    Path(name): Path<Name>,
    Query(query): Query<OwnerQuery>,
    Json(update): Json<ProfileUpdate>,
) -> Result<Json<Profile>> {
    let caller = state.caller()?.clone();
    state
        .reply(control::Put {
            caller,
            owner: query.owner,
            name,
            update,
        })
        .await
}

async fn remove(
    state: ApiState,
    Path(name): Path<Name>,
    Query(query): Query<OwnerQuery>,
) -> Result<Json<Profile>> {
    let caller = state.caller()?.clone();
    state
        .reply(control::Remove {
            caller,
            owner: query.owner,
            name,
        })
        .await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::PROFILES, Access::Authenticated, get(list))
        .route(
            route::PROFILE,
            Access::Authenticated,
            get(inspect).post(put),
        )
        .route(route::PROFILE_REMOVE, Access::Authenticated, post(remove))
}
