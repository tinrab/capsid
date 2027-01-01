use std::{fs::File, io::Cursor, sync::Arc, time::Duration};

use axum::{
    Json,
    body::Body,
    extract::Path,
    routing::{get, post, put},
};
use capsid_bundle as bundle;
use capsid_core::units::bytes_usize;
use capsid_error::Result;
use capsid_host::net::read_body;
use capsid_image::artifact::{ArtifactKind, EMPTY_CONFIG};
use capsid_model::{
    access::ObjectKind,
    api::route,
    bundle::{Bundle, PullRequest, PushRequest},
    image::version::PushReceipt,
};
use capsid_protocol::ContentDigest;
use capsid_store::RemovedBundle;
use tokio::{fs, task};

use crate::{
    ApiState,
    access::{Routes, collection},
    control::bundles as control,
    registry::{open_push, pull_layer},
};

const UPLOAD_TIMEOUT: Duration = Duration::from_secs(120);

async fn import(
    state: ApiState,
    Path(id): Path<ContentDigest>,
    body: Body,
) -> Result<Json<Bundle>> {
    capsid_host::with_deadline(UPLOAD_TIMEOUT, "bundle import", async move {
        let bytes = read_body(body, bytes_usize(bundle::MAX_ARCHIVE_BYTES), "a bundle").await?;
        let root = Arc::clone(&state.root);
        let bundle =
            task::spawn_blocking(move || bundle::store(&root, &id, &mut Cursor::new(bytes)))
                .await??;
        state.reply(control::Record { bundle }).await
    })
    .await?
}

// Pushes a stored bundle's canonical tar as the one layer of a bundle
// artifact, under the reference's tag.
async fn push(state: ApiState, Json(request): Json<PushRequest>) -> Result<Json<PushReceipt>> {
    state
        .call(control::Held {
            id: request.bundle.clone(),
        })
        .await?;
    let mut push = open_push(&state, &request.reference, "bundle").await?;
    let path = state.root.bundle(&request.bundle);
    let size = fs::metadata(&path).await?.len();
    let manifest = push
        .session
        .push_artifact(
            ArtifactKind::Bundle,
            EMPTY_CONFIG,
            &path,
            &request.bundle,
            size,
        )
        .await?;
    Ok(Json(PushReceipt {
        reference: request.reference,
        manifest,
    }))
}

// Pulls a bundle artifact into the project; its layer must be a canonical
// tar, whose digest becomes the bundle's ID.
async fn pull(state: ApiState, Json(request): Json<PullRequest>) -> Result<Json<Bundle>> {
    let pulled = pull_layer(
        &state,
        request.reference,
        ArtifactKind::Bundle,
        bundle::MAX_ARCHIVE_BYTES,
    )
    .await?;
    let (id, layer) = (pulled.digest.clone(), pulled.path.clone());
    let root = Arc::clone(&state.root);
    let bundle =
        task::spawn_blocking(move || bundle::store(&root, &id, &mut File::open(&layer)?)).await??;
    state.reply(control::Record { bundle }).await
}

async fn list(state: ApiState) -> Result<Json<Vec<Bundle>>> {
    state.reply(control::List).await
}

// Other controllers delete their copies when their sweep finds no record.
async fn remove(state: ApiState, Path(id): Path<ContentDigest>) -> Result<Json<Bundle>> {
    let RemovedBundle {
        bundle: removed,
        held,
    } = state.call(control::Remove { id: id.clone() }).await?;
    if !held {
        let root = Arc::clone(&state.root);
        task::spawn_blocking(move || bundle::remove(&root, &id)).await??;
    }
    Ok(Json(removed))
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::BUNDLES, collection(ObjectKind::Bundle), get(list))
        .route(route::BUNDLE, collection(ObjectKind::Bundle), put(import))
        .route(
            route::BUNDLE_REMOVE,
            collection(ObjectKind::Bundle),
            post(remove),
        )
        .route(
            route::BUNDLE_PUSHES,
            collection(ObjectKind::Bundle),
            post(push),
        )
        .route(
            route::BUNDLE_PULLS,
            collection(ObjectKind::Bundle),
            post(pull),
        )
}
