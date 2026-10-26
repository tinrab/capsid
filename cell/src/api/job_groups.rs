//! Group management remains on the protected controller management API.

use super::*;

pub(super) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<crate::job_group::CreateRequest>,
) -> Result<Json<Value>, ApiError> {
    request.spec.validate()?;
    state.call(Action::GroupCreate(request)).await
}

pub(super) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    state.call(Action::Groups).await
}

pub(super) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::Group(target)).await
}

pub(super) async fn submit(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<crate::job_group::SubmitRequest>,
) -> Result<Json<Value>, ApiError> {
    request.spec.validate()?;
    state.call(Action::GroupSubmit(target, request)).await
}

pub(super) async fn cancel(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<crate::job_group::MutationRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::GroupCancel(target, request)).await
}

pub(super) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<crate::job_group::MutationRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::GroupRemove(target, request)).await
}
