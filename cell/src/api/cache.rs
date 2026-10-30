//! HTTP handlers for cache.
use super::{Action, ApiError, ApiState};
use crate::domain::{PreparationId, TransferId};
use axum::{
    Json,
    extract::{Path, State},
};
use serde_json::Value;
use std::{io, os::fd::OwnedFd, sync::Arc, time::Duration};

pub(super) async fn cache_usage(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    let cache = state.cache;
    let usage = tokio::task::spawn_blocking(move || cache.lock()?.usage())
        .await
        .map_err(io::Error::other)??;
    Ok(Json(serde_json::to_value(usage).map_err(io::Error::other)?))
}

pub(super) async fn release_transfer(
    State(state): State<ApiState>,
    Path(id): Path<TransferId>,
) -> Result<Json<Value>, ApiError> {
    tokio::task::spawn_blocking(move || state.cache.lock()?.consume(id))
        .await
        .map_err(io::Error::other)??;
    Ok(Json(serde_json::json!({"released":id})))
}
pub(super) async fn image_list(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    state.call(Action::Images).await
}
pub(super) async fn image_inspect(
    State(state): State<ApiState>,
    Path(name): Path<String>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::Image(name)).await
}
pub(super) async fn preparation(
    State(state): State<ApiState>,
    Path(id): Path<PreparationId>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::Preparation(id)).await
}

pub(super) async fn client_disconnected(descriptor: Arc<OwnedFd>) -> io::Result<()> {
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
            return Ok::<(), io::Error>(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
