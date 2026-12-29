use axum::{Json, routing::get};
use capsid_error::{Error, Result};
use capsid_model::api::{CacheUsage, route};
use capsid_supervisor::snapshot;
use tokio::task;

use crate::{
    ApiState,
    access::{CLUSTER_WIDE, Routes},
};

async fn usage(state: ApiState) -> Result<Json<CacheUsage>> {
    let (cache, root) = (state.cache, state.root);
    let usage = task::spawn_blocking(move || {
        let usage = cache.lock()?.usage()?;
        let (snapshots, snapshot_bytes) = snapshot::usage(&root)?;
        Ok::<_, Error>(CacheUsage {
            limit_bytes: usage.limit_bytes,
            used_bytes: usage.used_bytes,
            reserved_bytes: usage.reserved_bytes,
            leases: usage.leases,
            objects: usage.objects,
            reserved_objects: usage.reserved_objects,
            snapshots,
            snapshot_bytes,
        })
    })
    .await??;
    Ok(Json(usage))
}

pub(crate) fn routes() -> Routes {
    Routes::new().route(route::CACHE, CLUSTER_WIDE, get(usage))
}
