use axum::{
    Json,
    extract::{Path, Query},
    http::StatusCode,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    Name,
    access::{
        AccessQuery, GrantRequest, OwnerQuery, PutRoleRequest, Relationship, RevokeRequest, Role,
    },
    api::route,
};

use crate::{
    ApiState,
    access::{Access, Routes},
    control::access as control,
};

async fn list(
    state: ApiState,
    Query(query): Query<AccessQuery>,
) -> Result<Json<Vec<Relationship>>> {
    let caller = state.caller()?.clone();
    state.reply(control::List { caller, query }).await
}

async fn grant(state: ApiState, Json(request): Json<GrantRequest>) -> Result<Json<Relationship>> {
    let caller = state.caller()?.clone();
    state.reply(control::Grant { caller, request }).await
}

async fn revoke(state: ApiState, Json(request): Json<RevokeRequest>) -> Result<StatusCode> {
    let caller = state.caller()?.clone();
    state.call(control::Revoke { caller, request }).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_roles(state: ApiState, Query(query): Query<OwnerQuery>) -> Result<Json<Vec<Role>>> {
    let caller = state.caller()?.clone();
    state
        .reply(control::ListRoles {
            caller,
            owner: query.owner,
        })
        .await
}

async fn inspect_role(
    state: ApiState,
    Path(name): Path<Name>,
    Query(query): Query<OwnerQuery>,
) -> Result<Json<Role>> {
    let caller = state.caller()?.clone();
    state
        .reply(control::GetRole {
            caller,
            owner: query.owner,
            name,
        })
        .await
}

async fn put_role(
    state: ApiState,
    Path(name): Path<Name>,
    Query(query): Query<OwnerQuery>,
    Json(request): Json<PutRoleRequest>,
) -> Result<Json<Role>> {
    let caller = state.caller()?.clone();
    state
        .reply(control::PutRole {
            caller,
            owner: query.owner,
            name,
            request,
        })
        .await
}

async fn remove_role(
    state: ApiState,
    Path(name): Path<Name>,
    Query(query): Query<OwnerQuery>,
) -> Result<Json<Role>> {
    let caller = state.caller()?.clone();
    state
        .reply(control::RemoveRole {
            caller,
            owner: query.owner,
            name,
        })
        .await
}

// Grants check the objects they touch themselves, and role lists show what
// the caller can see.
pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::ACCESS, Access::Authenticated, get(list).post(grant))
        .route(route::ACCESS_REVOKE, Access::Authenticated, post(revoke))
        .route(route::ROLES, Access::Authenticated, get(list_roles))
        .route(
            route::ROLE,
            Access::Authenticated,
            get(inspect_role).post(put_role),
        )
        .route(route::ROLE_REMOVE, Access::Authenticated, post(remove_role))
}
