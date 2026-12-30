use axum::{
    Json,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    RequestId,
    access::ObjectKind,
    admission::Operation,
    api::route,
    image::build::{Build, BuildRequest},
};

use crate::{
    ApiState,
    access::{Routes, collection},
    admission,
    control::image_builds::{self as control, Composed},
};

async fn build(state: ApiState, Json(request): Json<BuildRequest>) -> Result<Json<Build>> {
    let composed = state
        .call(control::Compose {
            caller: state.caller()?.clone(),
            request: request.clone(),
        })
        .await?;
    let mut sandbox = match composed {
        Composed::Accepted(build) => return Ok(Json(*build)),
        Composed::New(sandbox) => *sandbox,
    };
    sandbox.run = admission::admit(
        &state,
        Operation::Run,
        request.request_id,
        sandbox.run.name.to_string(),
        sandbox.run,
    )
    .await?;
    state.reply(control::Accept { request, sandbox }).await
}

async fn list(state: ApiState) -> Result<Json<Vec<Build>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(id): Path<RequestId>) -> Result<Json<Build>> {
    state.reply(control::Get { id }).await
}

async fn cancel(state: ApiState, Path(id): Path<RequestId>) -> Result<Json<Build>> {
    state.reply(control::Cancel { id }).await
}

pub(crate) fn routes() -> Routes {
    let builds = || collection(ObjectKind::Image).on_leader();
    Routes::new()
        .route(route::IMAGE_BUILDS, builds(), get(list).post(build))
        .route(route::IMAGE_BUILD, builds(), get(inspect))
        .route(route::IMAGE_BUILD_CANCEL, builds(), post(cancel))
}
