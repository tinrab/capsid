use std::time::Duration;

use axum::{
    Json,
    extract::Path,
    routing::{get, post},
};
use capsid_error::{Error, Result};
use capsid_model::{
    access::ObjectKind,
    api::route,
    durable::{ClassRequest, Durable, DurableClass, Inspection, Shard},
};
use tokio::time::{Instant, sleep};

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::durables as control,
};

// How often an activation checks whether its sandbox became ready.
const READY_POLL: Duration = Duration::from_millis(100);

async fn create_class(
    state: ApiState,
    Json(request): Json<ClassRequest>,
) -> Result<Json<DurableClass>> {
    state.reply(control::CreateClass { request }).await
}

async fn list_classes(state: ApiState) -> Result<Json<Vec<DurableClass>>> {
    state.reply(control::ListClasses).await
}

async fn inspect_class(state: ApiState, Path(target): Path<String>) -> Result<Json<DurableClass>> {
    state.reply(control::GetClass { target }).await
}

async fn update_class(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ClassRequest>,
) -> Result<Json<DurableClass>> {
    state.reply(control::UpdateClass { target, request }).await
}

async fn remove_class(state: ApiState, Path(target): Path<String>) -> Result<Json<DurableClass>> {
    state.reply(control::RemoveClass { target }).await
}

async fn shards(state: ApiState, Path(target): Path<String>) -> Result<Json<Vec<Shard>>> {
    state.reply(control::Shards { target }).await
}

async fn list(state: ApiState, Path(class): Path<String>) -> Result<Json<Vec<Durable>>> {
    state.reply(control::List { class }).await
}

async fn inspect(
    state: ApiState,
    Path((class, key)): Path<(String, String)>,
) -> Result<Json<Inspection>> {
    state.reply(control::Get { class, key }).await
}

// Keeps the sandbox up for the class's idle time and answers once it is ready,
// or when the class's ready timeout passes.
async fn activate(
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

async fn restart(
    state: ApiState,
    Path((class, key)): Path<(String, String)>,
) -> Result<Json<Durable>> {
    state.reply(control::Restart { class, key }).await
}

async fn remove(
    state: ApiState,
    Path((class, key)): Path<(String, String)>,
) -> Result<Json<Durable>> {
    state.reply(control::Remove { class, key }).await
}

// A sandbox is reached through its class, which grants cover.
pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::DURABLE_CLASSES,
            collection(ObjectKind::Durable),
            get(list_classes).post(create_class),
        )
        .route(
            route::DURABLE_CLASS,
            record(ObjectKind::Durable),
            get(inspect_class),
        )
        .route(
            route::DURABLE_CLASS_UPDATE,
            record(ObjectKind::Durable),
            post(update_class),
        )
        .route(
            route::DURABLE_CLASS_REMOVE,
            record(ObjectKind::Durable),
            post(remove_class),
        )
        .route(
            route::DURABLE_CLASS_SHARDS,
            record(ObjectKind::Durable),
            get(shards),
        )
        .route(route::DURABLES, record(ObjectKind::Durable), get(list))
        .route(route::DURABLE, record(ObjectKind::Durable), get(inspect))
        .route(
            route::DURABLE_ACTIVATE,
            record(ObjectKind::Durable),
            post(activate),
        )
        .route(
            route::DURABLE_RESTART,
            record(ObjectKind::Durable),
            post(restart),
        )
        .route(
            route::DURABLE_REMOVE,
            record(ObjectKind::Durable),
            post(remove),
        )
}
