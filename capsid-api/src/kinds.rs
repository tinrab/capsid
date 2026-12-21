use axum::{
    Json,
    extract::Path,
    http::HeaderMap,
    routing::{get, post},
};
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::{
    access::{ObjectKind, Principal},
    admission::Operation,
    api::route,
    kind::{ApplyObject, CustomObject, Kind, OWNER_HEADER, PutKind, RemoveObject},
};

use crate::{
    ApiState,
    access::{Routes, collection, custom_object, kind_objects, record},
    admission,
    control::kinds::{self as control, Owner},
};

// The owner a request names in `OWNER_HEADER`, which only a script may name.
pub(crate) fn owner(state: &ApiState, headers: &HeaderMap) -> Result<Option<Owner>> {
    let Some(object) = net::header(headers, OWNER_HEADER, "owner object ID")? else {
        return Ok(None);
    };
    match state.caller()?.principal {
        Principal::Script { id, .. } => Ok(Some(Owner { script: id, object })),
        _ => Err(Error::denied("only the script of a kind names an owner")),
    }
}

async fn put(
    state: ApiState,
    Path(name): Path<String>,
    Json(request): Json<PutKind>,
) -> Result<Json<Kind>> {
    state
        .reply(control::Put {
            name,
            spec: request.spec,
        })
        .await
}

async fn list(state: ApiState) -> Result<Json<Vec<Kind>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(name): Path<String>) -> Result<Json<Kind>> {
    state.reply(control::Get { name }).await
}

async fn remove(state: ApiState, Path(name): Path<String>) -> Result<Json<Kind>> {
    state.reply(control::Remove { name }).await
}

// An object's spec meets the admission hooks along its project's path before
// the kind's schema checks it.
async fn apply(
    state: ApiState,
    Path((kind, name)): Path<(String, String)>,
    Json(mut request): Json<ApplyObject>,
) -> Result<Json<CustomObject>> {
    request.spec = admission::admit(
        &state,
        Operation::Object,
        request.request_id,
        format!("{kind}/{name}"),
        request.spec,
    )
    .await?;
    state
        .reply(control::Apply {
            kind,
            name,
            request,
        })
        .await
}

async fn inspect_object(
    state: ApiState,
    Path((kind, name)): Path<(String, String)>,
) -> Result<Json<CustomObject>> {
    state.reply(control::GetObject { kind, name }).await
}

async fn list_objects(
    state: ApiState,
    Path(kind): Path<String>,
) -> Result<Json<Vec<CustomObject>>> {
    state.reply(control::ListObjects { kind }).await
}

async fn remove_object(
    state: ApiState,
    Path((kind, name)): Path<(String, String)>,
    Json(request): Json<RemoveObject>,
) -> Result<Json<CustomObject>> {
    state
        .reply(control::RemoveObject {
            kind,
            name,
            force: request.force,
            caller: state.caller()?.clone(),
        })
        .await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::KINDS, collection(ObjectKind::Kind), get(list))
        .route(
            route::KIND,
            record(ObjectKind::Kind),
            get(inspect).post(put),
        )
        .route(route::KIND_REMOVE, record(ObjectKind::Kind), post(remove))
        .route(route::KIND_OBJECTS, kind_objects(), get(list_objects))
        .route(
            route::KIND_OBJECT,
            custom_object(),
            get(inspect_object).post(apply),
        )
        .route(
            route::KIND_OBJECT_REMOVE,
            custom_object(),
            post(remove_object),
        )
}
