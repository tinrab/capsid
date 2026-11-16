use axum::{
    Json,
    extract::{Path, State},
};
use serde_json::Value;

use super::{Action, ApiState, Error};
use crate::{domain::IdempotentRequest, error::Result, template::CreateRequest};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Value>, Error> {
    state.call(Action::TemplateCreate(request)).await
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    state.call(Action::Templates).await
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state.call(Action::Template(target)).await
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Value>, Error> {
    state.call(Action::TemplateRemove(target, request)).await
}
