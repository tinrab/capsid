use axum::{
    Json, Router,
    extract::{Path, Query},
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    access::{
        AccessQuery, GrantRequest, OwnerQuery, PutRoleRequest, Relationship, RevokeRequest, Role,
    },
    api::route,
};

use crate::{ApiState, control::access as control};

async fn list(
    state: ApiState,
    Query(query): Query<AccessQuery>,
) -> Result<Json<Vec<Relationship>>> {
    let caller = state.caller()?.clone();
    state.call(control::List { caller, query }).await.map(Json)
}

async fn grant(state: ApiState, Json(request): Json<GrantRequest>) -> Result<Json<Relationship>> {
    let caller = state.caller()?.clone();
    state
        .call(control::Grant { caller, request })
        .await
        .map(Json)
}

async fn revoke(state: ApiState, Json(request): Json<RevokeRequest>) -> Result<Json<()>> {
    let caller = state.caller()?.clone();
    state
        .call(control::Revoke { caller, request })
        .await
        .map(Json)
}

async fn roles(state: ApiState, Query(query): Query<OwnerQuery>) -> Result<Json<Vec<Role>>> {
    let caller = state.caller()?.clone();
    state
        .call(control::Roles {
            caller,
            owner: query.owner,
        })
        .await
        .map(Json)
}

async fn role(
    state: ApiState,
    Path(name): Path<String>,
    Query(query): Query<OwnerQuery>,
) -> Result<Json<Role>> {
    let caller = state.caller()?.clone();
    state
        .call(control::GetRole {
            caller,
            owner: query.owner,
            name,
        })
        .await
        .map(Json)
}

async fn put_role(
    state: ApiState,
    Query(query): Query<OwnerQuery>,
    Json(request): Json<PutRoleRequest>,
) -> Result<Json<Role>> {
    let caller = state.caller()?.clone();
    state
        .call(control::PutRole {
            caller,
            owner: query.owner,
            request,
        })
        .await
        .map(Json)
}

async fn remove_role(
    state: ApiState,
    Path(name): Path<String>,
    Query(query): Query<OwnerQuery>,
) -> Result<Json<Role>> {
    let caller = state.caller()?.clone();
    state
        .call(control::RemoveRole {
            caller,
            owner: query.owner,
            name,
        })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::ACCESS, get(list).post(grant))
        .route(route::ACCESS_REVOKE, post(revoke))
        .route(route::ROLES, get(roles).post(put_role))
        .route(route::ROLE, get(role))
        .route(route::ROLE_REMOVE, post(remove_role))
}
