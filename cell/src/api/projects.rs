use axum::{
    Json, Router,
    extract::Path,
    routing::{get, post},
};
use cell_identity::Identity;
use cell_model::{
    access::{ApiEndpoint, CreateTokenRequest, Created, Token, Whoami},
    api::route,
    project::{CreateRequest, Inspection, Project, UpdateRequest},
};

use super::{ApiState, control::projects as control};
use crate::{
    access::{CreateToken, InspectToken, ListTokens, RevokeToken},
    error::Result,
};

async fn list(state: ApiState) -> Result<Json<Vec<Project>>> {
    let caller = state.caller()?.clone();
    state.call(control::List { caller }).await.map(Json)
}

async fn create(state: ApiState, Json(request): Json<CreateRequest>) -> Result<Json<Project>> {
    state.call(control::Create { request }).await.map(Json)
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Inspection>> {
    let caller = state.caller()?.clone();
    let mut inspection = state.call(control::Inspect { caller, target }).await?;
    // Sessions live in this daemon, not in the store.
    inspection.usage.sessions = state.open_sessions.open(inspection.project.id);
    Ok(Json(inspection))
}

async fn update(
    state: ApiState,
    Path(target): Path<String>,
    Json(update): Json<UpdateRequest>,
) -> Result<Json<Project>> {
    state
        .call(control::Update { target, update })
        .await
        .map(Json)
}

async fn remove(state: ApiState, Path(target): Path<String>) -> Result<Json<Project>> {
    state.call(control::Remove { target }).await.map(Json)
}

async fn whoami(state: ApiState) -> Result<Json<Whoami>> {
    let caller = state.caller()?.clone();
    let mut whoami = state.call(control::Identify { caller }).await?;
    // This controller's own network API; credentials list the others.
    if let Some(identity) = Identity::load_if_present(&state.root)? {
        whoami.controller = Some(identity.node);
        whoami.api_endpoints = state
            .api_listen
            .map(|address| ApiEndpoint {
                node: identity.node,
                address: address.to_string(),
            })
            .into_iter()
            .collect();
    }
    Ok(Json(whoami))
}

async fn list_tokens(state: ApiState) -> Result<Json<Vec<Token>>> {
    let caller = state.caller()?.clone();
    state.call(ListTokens { caller }).await.map(Json)
}

async fn create_token(
    state: ApiState,
    Json(request): Json<CreateTokenRequest>,
) -> Result<Json<Created>> {
    let caller = state.caller()?.clone();
    state.call(CreateToken { caller, request }).await.map(Json)
}

async fn inspect_token(state: ApiState, Path(target): Path<String>) -> Result<Json<Token>> {
    let caller = state.caller()?.clone();
    state.call(InspectToken { caller, target }).await.map(Json)
}

async fn revoke_token(state: ApiState, Path(target): Path<String>) -> Result<Json<Token>> {
    let caller = state.caller()?.clone();
    state.call(RevokeToken { caller, target }).await.map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::PROJECTS, get(list).post(create))
        .route(route::PROJECT, get(inspect).post(update))
        .route(route::PROJECT_REMOVE, post(remove))
        .route(route::WHOAMI, get(whoami))
        .route(route::TOKENS, get(list_tokens).post(create_token))
        .route(route::TOKEN, get(inspect_token))
        .route(route::TOKEN_REVOKE, post(revoke_token))
}
