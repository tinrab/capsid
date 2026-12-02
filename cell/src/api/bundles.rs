use std::{io::Cursor, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::{self, Body},
    extract::{Path, State},
    routing::{get, post, put},
};
use cell_model::{
    api::route,
    bundle::{Bundle, MAX_BYTES},
};
use cell_protocol::ContentDigest;

use super::ApiState;
use crate::{
    bundle,
    error::{Error, Result},
};

const UPLOAD_TIMEOUT: Duration = Duration::from_secs(120);

// The snapshot stream carries each entry's path and metadata beside its bytes.
const MAX_STREAM_BYTES: usize = MAX_BYTES as usize + 16 * 1024 * 1024;

pub(crate) async fn push(
    State(state): State<ApiState>,
    Path(id): Path<ContentDigest>,
    body: Body,
) -> Result<Json<Bundle>> {
    cell_host::with_deadline(UPLOAD_TIMEOUT, "bundle upload", async move {
        let bytes = body::to_bytes(body, MAX_STREAM_BYTES)
            .await
            .map_err(|_| Error::quota("a bundle upload exceeds 64 MiB"))?;
        let root = Arc::clone(&state.root);
        tokio::task::spawn_blocking(move || bundle::store(&root, &id, &mut Cursor::new(bytes)))
            .await?
            .map(Json)
    })
    .await?
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Vec<Bundle>>> {
    let root = Arc::clone(&state.root);
    tokio::task::spawn_blocking(move || bundle::list(&root))
        .await?
        .map(Json)
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(id): Path<ContentDigest>,
) -> Result<Json<ContentDigest>> {
    let root = Arc::clone(&state.root);
    tokio::task::spawn_blocking(move || bundle::remove(&root, &id).map(|()| id))
        .await?
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::BUNDLES, get(list))
        .route(route::BUNDLE, put(push))
        .route(route::BUNDLE_REMOVE, post(remove))
}
