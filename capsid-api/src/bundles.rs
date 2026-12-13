use std::{fs::File, io::Cursor, sync::Arc, time::Duration};

use axum::{
    Json,
    body::{self, Body},
    extract::Path,
    routing::{get, post, put},
};
use capsid_bundle as bundle;
use capsid_core::units::MIB;
use capsid_error::{Error, Result};
use capsid_image::{
    artifact::{ArtifactKind, EMPTY_CONFIG},
    selection::check_descriptor,
};
use capsid_model::{
    access::ObjectKind,
    api::route,
    bundle::{Bundle, MAX_BYTES, PullRequest, PushRequest},
    image::PushReceipt,
};
use capsid_protocol::ContentDigest;
use tokio::{fs, task};

use crate::{
    ApiState,
    access::{Routes, collection},
    control::{bundles as control, registry},
    conversion::to_usize,
    scratch,
};

const UPLOAD_TIMEOUT: Duration = Duration::from_secs(120);

async fn import(
    state: ApiState,
    Path(id): Path<ContentDigest>,
    body: Body,
) -> Result<Json<Bundle>> {
    capsid_host::with_deadline(UPLOAD_TIMEOUT, "bundle import", async move {
        let bytes = body::to_bytes(
            body,
            to_usize(bundle::MAX_ARCHIVE_BYTES, "bundle archive limit")?,
        )
        .await
        .map_err(|error| {
            Error::quota_exceeded(format!(
                "a bundle holds at most {} MiB; put data in a volume",
                MAX_BYTES / MIB
            ))
            .with_source(error)
        })?;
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
    if request.reference.digest().is_some() {
        return Err(Error::invalid("push a bundle to a tag, not a digest"));
    }

    let _permit = state.session(&state.uploads, "bundle push")?;
    state
        .call(control::Held {
            id: request.bundle.clone(),
        })
        .await?;
    let access = state
        .call(registry::Access {
            reference: request.reference.clone(),
        })
        .await?;
    let path = state.root.bundle(&request.bundle);
    let size = fs::metadata(&path).await?.len();
    let mut session = access
        .client
        .push_session(request.reference.clone(), access.credentials.as_ref())?;
    let manifest = session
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
    let _permit = state.session(&state.uploads, "bundle pull")?;
    let access = state
        .call(registry::Access {
            reference: request.reference.clone(),
        })
        .await?;
    let mut session = access
        .client
        .session(request.reference, access.credentials.as_ref())?;
    let artifact = session
        .resolve_artifact(ArtifactKind::Bundle, bundle::MAX_ARCHIVE_BYTES)
        .await?;
    let id = check_descriptor(&artifact.layer, bundle::MAX_ARCHIVE_BYTES)?;
    let scratch = scratch::create(&state.root, "bundle-pull")?;
    let layer = scratch.path().join("layer.tar");
    session.download(&artifact.layer, &layer).await?;
    let root = Arc::clone(&state.root);
    let bundle =
        task::spawn_blocking(move || bundle::store(&root, &id, &mut File::open(&layer)?)).await??;
    state.reply(control::Record { bundle }).await
}

async fn list(state: ApiState) -> Result<Json<Vec<Bundle>>> {
    state.reply(control::List).await
}

// Other controllers delete their copies when their sweep finds no record.
async fn remove(state: ApiState, Path(id): Path<ContentDigest>) -> Result<Json<ContentDigest>> {
    let held = state.call(control::Remove { id: id.clone() }).await?;
    if !held {
        let root = Arc::clone(&state.root);
        let removed = id.clone();
        task::spawn_blocking(move || bundle::remove(&root, &removed)).await??;
    }
    Ok(Json(id))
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
