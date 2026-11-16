use std::{os::fd::OwnedFd, sync::Arc, time::Duration};

use axum::{
    Json,
    extract::{Path, State},
};
use serde_json::Value;

use super::{Action, ApiState, Error, ImageAction};
use crate::{
    domain::{PreparationId, TransferId},
    error::Result,
};

pub(crate) async fn cache_usage(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    let cache = state.cache;
    let usage = tokio::task::spawn_blocking(move || cache.lock()?.usage()).await??;
    Ok(Json(serde_json::to_value(usage)?))
}

pub(crate) async fn release_transfer(
    State(state): State<ApiState>,
    Path(id): Path<TransferId>,
) -> Result<Json<Value>, Error> {
    tokio::task::spawn_blocking(move || state.cache.lock()?.consume(id)).await??;
    Ok(Json(serde_json::json!({"released":id})))
}

pub(crate) async fn image_list(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    state.call(Action::Image(ImageAction::List)).await
}

pub(crate) async fn image_inspect(
    State(state): State<ApiState>,
    Path(name): Path<String>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Image(ImageAction::Get { target: name }))
        .await
}

pub(crate) async fn preparation(
    State(state): State<ApiState>,
    Path(id): Path<PreparationId>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Image(ImageAction::Preparation { id }))
        .await
}

pub(crate) async fn client_disconnected(descriptor: Arc<OwnedFd>) -> Result<()> {
    loop {
        let mut poll = [rustix::event::PollFd::new(
            descriptor.as_ref(),
            rustix::event::PollFlags::RDHUP,
        )];
        rustix::event::poll(
            &mut poll,
            Some(&rustix::event::Timespec {
                tv_sec: 0,
                tv_nsec: 0,
            }),
        )?;
        if poll[0].revents().intersects(
            rustix::event::PollFlags::RDHUP
                | rustix::event::PollFlags::HUP
                | rustix::event::PollFlags::ERR,
        ) {
            return Ok::<(), Error>(());
        }

        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
