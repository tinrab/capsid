use std::time::Duration;

use axum::{
    Json, Router,
    extract::Path,
    routing::{get, post},
};
use capsid_error::{Error, Result};
use capsid_model::{
    api::route,
    durable::{ClassRequest, Durable, DurableClass, Inspection},
};
use tokio::time::{Instant, sleep};

use crate::{ApiState, control::durables as control};

// How often an activation checks whether its sandbox became ready.
const READY_POLL: Duration = Duration::from_millis(100);

pub(crate) async fn create_class(
    state: ApiState,
    Json(request): Json<ClassRequest>,
) -> Result<Json<DurableClass>> {
    state.call(control::CreateClass { request }).await.map(Json)
}

pub(crate) async fn list_classes(state: ApiState) -> Result<Json<Vec<DurableClass>>> {
    state.call(control::ListClasses).await.map(Json)
}

pub(crate) async fn inspect_class(
    state: ApiState,
    Path(target): Path<String>,
) -> Result<Json<DurableClass>> {
    state.call(control::GetClass { target }).await.map(Json)
}

pub(crate) async fn update_class(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ClassRequest>,
) -> Result<Json<DurableClass>> {
    state
        .call(control::UpdateClass { target, request })
        .await
        .map(Json)
}

pub(crate) async fn remove_class(
    state: ApiState,
    Path(target): Path<String>,
) -> Result<Json<DurableClass>> {
    state.call(control::RemoveClass { target }).await.map(Json)
}

pub(crate) async fn list(state: ApiState, Path(class): Path<String>) -> Result<Json<Vec<Durable>>> {
    state.call(control::List { class }).await.map(Json)
}

pub(crate) async fn inspect(
    state: ApiState,
    Path((class, key)): Path<(String, String)>,
) -> Result<Json<Inspection>> {
    state.call(control::Get { class, key }).await.map(Json)
}

// Keeps the sandbox up for the class's idle time and answers once it is ready,
// or when the class's ready timeout passes.
pub(crate) async fn activate(
    state: ApiState,
    Path((class, key)): Path<(String, String)>,
) -> Result<Json<Inspection>> {
    let timeout = state
        .call(control::GetClass {
            target: class.clone(),
        })
        .await?
        .spec
        .ready_timeout_ms;
    let deadline = Instant::now() + Duration::from_millis(timeout);
    let mut inspection = state
        .call(control::Activate {
            class: class.clone(),
            key: key.clone(),
        })
        .await?;
    while !inspection.ready() {
        if Instant::now() >= deadline {
            return Err(not_ready(&inspection));
        }

        sleep(READY_POLL).await;
        inspection = state
            .call(control::Get {
                class: class.clone(),
                key: key.clone(),
            })
            .await?;
    }
    Ok(Json(inspection))
}

fn not_ready(inspection: &Inspection) -> Error {
    let reason = inspection
        .durable
        .blocked
        .as_deref()
        .unwrap_or("it is still starting");
    Error::timed_out(format!(
        "durable sandbox {} is not ready: {reason}",
        inspection.durable.key
    ))
}

pub(crate) async fn restart(
    state: ApiState,
    Path((class, key)): Path<(String, String)>,
) -> Result<Json<Durable>> {
    state.call(control::Restart { class, key }).await.map(Json)
}

pub(crate) async fn remove(
    state: ApiState,
    Path((class, key)): Path<(String, String)>,
) -> Result<Json<Durable>> {
    state.call(control::Remove { class, key }).await.map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::DURABLE_CLASSES, get(list_classes).post(create_class))
        .route(route::DURABLE_CLASS, get(inspect_class))
        .route(route::DURABLE_CLASS_UPDATE, post(update_class))
        .route(route::DURABLE_CLASS_REMOVE, post(remove_class))
        .route(route::DURABLES, get(list))
        .route(route::DURABLE, get(inspect))
        .route(route::DURABLE_ACTIVATE, post(activate))
        .route(route::DURABLE_RESTART, post(restart))
        .route(route::DURABLE_REMOVE, post(remove))
}
