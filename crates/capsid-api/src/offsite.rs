use axum::{
    Json,
    routing::{get, post},
};
use capsid_error::{Error, Result};
use capsid_identity::Identity;
use capsid_model::{
    Valid,
    api::route,
    offsite::{Backup, Offsite, Spec},
};
use capsid_offsite::{Bucket, check};

use crate::{
    ApiState,
    access::{CLUSTER_WIDE, Routes},
    control::{cluster::Controllers, offsite as control},
};

async fn put(state: ApiState, Json(spec): Json<Spec>) -> Result<Json<Offsite>> {
    if Identity::load_if_present(&state.root)?.is_none() {
        return Err(Error::conflict(
            "backups are of a cluster's controllers; run `capsid cluster init` first",
        ));
    }

    let spec = Valid::create(spec)?;
    // Nothing is written for a restored cluster that nobody has accepted.
    let held = state.call(Controllers).await?.held_since.is_some();
    check(&Bucket::create(&spec.location, &spec.credentials)?, !held).await?;
    state.reply(control::Put { spec }).await
}

async fn inspect(state: ApiState) -> Result<Json<Offsite>> {
    state.reply(control::Get).await
}

async fn remove(state: ApiState) -> Result<Json<Offsite>> {
    state.reply(control::Remove).await
}

async fn start(state: ApiState) -> Result<Json<Offsite>> {
    state.reply(control::Start).await
}

async fn list(state: ApiState) -> Result<Json<Vec<Backup>>> {
    let access = state.call(control::Open).await?;
    Ok(Json(capsid_cluster::repository(access)?.list().await?))
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::CLUSTER_BACKUP, CLUSTER_WIDE, get(inspect).post(put))
        .route(route::CLUSTER_BACKUP_REMOVE, CLUSTER_WIDE, post(remove))
        .route(route::CLUSTER_BACKUPS, CLUSTER_WIDE, get(list).post(start))
}
