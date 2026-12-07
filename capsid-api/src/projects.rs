use axum::{
    Json, Router,
    extract::{Path, Query},
    routing::{get, post},
};
use capsid_error::Result;
use capsid_identity::Identity;
use capsid_model::{
    access::{CreateTokenRequest, Created, Token, Whoami},
    api::route,
    keyring::ProjectKey,
    profile::{LimitsUpdate, Terms},
    project::{
        CreateRequest, Inspection, ListQuery, Project, RemoveRequest, Transition, UpdateRequest,
    },
};

use crate::{
    ApiState,
    control::{cluster, projects as control, tokens},
};

async fn list(state: ApiState, Query(query): Query<ListQuery>) -> Result<Json<Vec<Project>>> {
    let caller = state.caller()?.clone();
    let selector = query.selector.as_deref().unwrap_or_default().parse()?;
    state
        .call(control::List { caller, selector })
        .await
        .map(Json)
}

async fn create(state: ApiState, Json(request): Json<CreateRequest>) -> Result<Json<Project>> {
    let caller = state.caller()?.clone();
    state
        .call(control::Create { caller, request })
        .await
        .map(Json)
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Inspection>> {
    let caller = state.caller()?.clone();
    let mut inspection = state.call(control::Get { caller, target }).await?;
    // Sessions live in this daemon, not in the store.
    inspection.usage.sessions = state.open_sessions.open(inspection.project.id);
    Ok(Json(inspection))
}

async fn update(
    state: ApiState,
    Path(target): Path<String>,
    Json(update): Json<UpdateRequest>,
) -> Result<Json<Project>> {
    let caller = state.caller()?.clone();
    state
        .call(control::Update {
            caller,
            target,
            update,
        })
        .await
        .map(Json)
}

async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<Project>> {
    let caller = state.caller()?.clone();
    state
        .call(control::Remove {
            caller,
            target,
            request,
        })
        .await
        .map(Json)
}

async fn suspend(state: ApiState, Path(target): Path<String>) -> Result<Json<Transition>> {
    let caller = state.caller()?.clone();
    state
        .call(control::Suspend { caller, target })
        .await
        .map(Json)
}

async fn rotate_key(state: ApiState, Path(target): Path<String>) -> Result<Json<ProjectKey>> {
    let caller = state.caller()?.clone();
    state
        .call(control::RotateKey { caller, target })
        .await
        .map(Json)
}

async fn resume(state: ApiState, Path(target): Path<String>) -> Result<Json<Transition>> {
    let caller = state.caller()?.clone();
    state
        .call(control::Resume { caller, target })
        .await
        .map(Json)
}

async fn limits(state: ApiState) -> Result<Json<Terms>> {
    state.call(control::Limits).await.map(Json)
}

async fn restrict(state: ApiState, Json(update): Json<LimitsUpdate>) -> Result<Json<Terms>> {
    state.call(control::Restrict { update }).await.map(Json)
}

async fn whoami(state: ApiState) -> Result<Json<Whoami>> {
    let caller = state.caller()?.clone();
    let mut whoami = state.call(control::Identify { caller }).await?;
    if let Some(identity) = Identity::load_if_present(&state.root)? {
        whoami.controller = Some(identity.node);
        whoami.api_endpoints = state.call(cluster::ApiEndpoints).await?;
    }
    Ok(Json(whoami))
}

async fn list_tokens(state: ApiState) -> Result<Json<Vec<Token>>> {
    let caller = state.caller()?.clone();
    state.call(tokens::List { caller }).await.map(Json)
}

async fn create_token(
    state: ApiState,
    Json(request): Json<CreateTokenRequest>,
) -> Result<Json<Created>> {
    let caller = state.caller()?.clone();
    state
        .call(tokens::Create { caller, request })
        .await
        .map(Json)
}

async fn inspect_token(state: ApiState, Path(target): Path<String>) -> Result<Json<Token>> {
    let caller = state.caller()?.clone();
    state.call(tokens::Get { caller, target }).await.map(Json)
}

async fn revoke_token(state: ApiState, Path(target): Path<String>) -> Result<Json<Token>> {
    let caller = state.caller()?.clone();
    state
        .call(tokens::Revoke { caller, target })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::PROJECTS, get(list).post(create))
        .route(route::PROJECT, get(inspect).post(update))
        .route(route::PROJECT_REMOVE, post(remove))
        .route(route::PROJECT_SUSPEND, post(suspend))
        .route(route::PROJECT_RESUME, post(resume))
        .route(route::PROJECT_ROTATE_KEY, post(rotate_key))
        .route(route::RESTRICTION, get(limits).post(restrict))
        .route(route::WHOAMI, get(whoami))
        .route(route::TOKENS, get(list_tokens).post(create_token))
        .route(route::TOKEN, get(inspect_token))
        .route(route::TOKEN_REVOKE, post(revoke_token))
}
