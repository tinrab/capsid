use std::{io::Cursor, sync::Arc, time::Duration};

use axum::{
    Json,
    body::{self, Body},
    extract::Path,
    routing::{get, post, put},
};
use capsid_bundle as bundle;
use capsid_error::{Error, Result};
use capsid_model::{
    access::ObjectKind,
    api::route,
    bundle::{Bundle, MAX_BYTES},
};
use capsid_protocol::ContentDigest;
use tokio::task;

use crate::{
    ApiState,
    access::{Routes, collection},
    control::bundles as control,
    conversion::to_usize,
};

const UPLOAD_TIMEOUT: Duration = Duration::from_secs(120);

// The snapshot stream carries each entry's path and metadata beside its bytes.
// Room for the request framing around the largest bundle.
const STREAM_OVERHEAD_BYTES: u64 = 16 * 1024 * 1024;

async fn push(state: ApiState, Path(id): Path<ContentDigest>, body: Body) -> Result<Json<Bundle>> {
    capsid_host::with_deadline(UPLOAD_TIMEOUT, "bundle upload", async move {
        let bytes = body::to_bytes(
            body,
            to_usize(MAX_BYTES + STREAM_OVERHEAD_BYTES, "bundle stream limit")?,
        )
        .await
        .map_err(|_| Error::quota_exceeded("a bundle upload exceeds 64 MiB"))?;
        let root = Arc::clone(&state.root);
        let bundle =
            task::spawn_blocking(move || bundle::store(&root, &id, &mut Cursor::new(bytes)))
                .await??;
        state.reply(control::Record { bundle }).await
    })
    .await?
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
        .route(route::BUNDLE, collection(ObjectKind::Bundle), put(push))
        .route(
            route::BUNDLE_REMOVE,
            collection(ObjectKind::Bundle),
            post(remove),
        )
}
