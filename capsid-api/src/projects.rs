use axum::{
    Json,
    extract::{Path, Query},
    routing::{get, post},
};
use capsid_error::Result;
use capsid_identity::Identity;
use capsid_model::{
    access::{CreateTokenRequest, Created, ObjectKind, Token, Whoami},
    api::route,
    keyring::ProjectKey,
    profile::{LimitsUpdate, Terms},
    project::{
        CreateRequest, Inspection, Limit, ListQuery, Project, RemoveRequest, Transition,
        UpdateRequest,
    },
};

use crate::{
    ApiState,
    access::{Access, Routes, collection},
    control::{cluster, projects as control, tokens},
};

async fn list(state: ApiState, Query(query): Query<ListQuery>) -> Result<Json<Vec<Project>>> {
    let caller = state.caller()?.clone();
    let selector = query.selector.as_deref().unwrap_or_default().parse()?;
    state.reply(control::List { caller, selector }).await
}

async fn create(state: ApiState, Json(request): Json<CreateRequest>) -> Result<Json<Project>> {
    let caller = state.caller()?.clone();
    state.reply(control::Create { caller, request }).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Inspection>> {
    let caller = state.caller()?.clone();
    let mut inspection = state.call(control::Get { caller, target }).await?;
    // Sessions live in this daemon, not in the store.
    inspection.usage.set(
        Limit::Sessions,
        state.open_sessions.open(inspection.project.id),
    );
    Ok(Json(inspection))
}

async fn update(
    state: ApiState,
    Path(target): Path<String>,
    Json(update): Json<UpdateRequest>,
) -> Result<Json<Project>> {
    let caller = state.caller()?.clone();
    state
        .reply(control::Update {
            caller,
            target,
            update,
        })
        .await
}

async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<Project>> {
    let caller = state.caller()?.clone();
    state
        .reply(control::Remove {
            caller,
            target,
            request,
        })
        .await
}

async fn suspend(state: ApiState, Path(target): Path<String>) -> Result<Json<Transition>> {
    let caller = state.caller()?.clone();
    state.reply(control::Suspend { caller, target }).await
}

async fn rotate_key(state: ApiState, Path(target): Path<String>) -> Result<Json<ProjectKey>> {
    let caller = state.caller()?.clone();
    state.reply(control::RotateKey { caller, target }).await
}

async fn resume(state: ApiState, Path(target): Path<String>) -> Result<Json<Transition>> {
    let caller = state.caller()?.clone();
    state.reply(control::Resume { caller, target }).await
}

async fn limits(state: ApiState) -> Result<Json<Terms>> {
    state.reply(control::Limits).await
}

async fn restrict(state: ApiState, Json(update): Json<LimitsUpdate>) -> Result<Json<Terms>> {
    state.reply(control::Restrict { update }).await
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
    state.reply(tokens::List { caller }).await
}

async fn create_token(
    state: ApiState,
    Json(request): Json<CreateTokenRequest>,
) -> Result<Json<Created>> {
    let caller = state.caller()?.clone();
    state.reply(tokens::Create { caller, request }).await
}

async fn inspect_token(state: ApiState, Path(target): Path<String>) -> Result<Json<Token>> {
    let caller = state.caller()?.clone();
    state.reply(tokens::Get { caller, target }).await
}

async fn revoke_token(state: ApiState, Path(target): Path<String>) -> Result<Json<Token>> {
    let caller = state.caller()?.clone();
    state.reply(tokens::Revoke { caller, target }).await
}

// Projects check the project they hang from, tokens the objects they touch,
// and lists show what the caller can see.
pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::PROJECTS,
            Access::Authenticated,
            get(list).post(create),
        )
        .route(
            route::PROJECT,
            Access::Authenticated,
            get(inspect).post(update),
        )
        .route(route::PROJECT_REMOVE, Access::Authenticated, post(remove))
        .route(route::PROJECT_SUSPEND, Access::Authenticated, post(suspend))
        .route(route::PROJECT_RESUME, Access::Authenticated, post(resume))
        .route(
            route::PROJECT_ROTATE_KEY,
            Access::Authenticated,
            post(rotate_key),
        )
        .route(
            route::RESTRICTION,
            collection(ObjectKind::Restriction),
            get(limits).post(restrict),
        )
        .route(route::WHOAMI, Access::Authenticated, get(whoami))
        .route(
            route::TOKENS,
            Access::Authenticated,
            get(list_tokens).post(create_token),
        )
        .route(route::TOKEN, Access::Authenticated, get(inspect_token))
        .route(
            route::TOKEN_REVOKE,
            Access::Authenticated,
            post(revoke_token),
        )
}
