use std::time::Duration;

use axum::{Json, Router, extract::Query, routing::get};
use capsid_authority::MAX_READ_WAIT;
use capsid_error::Result;
use capsid_model::{
    api::route,
    event::{Page, Query as EventQuery},
};
use tokio::time::{Instant, timeout_at};

use crate::{ApiState, control::events as control};

// A long poll: with `wait_ms`, an empty page waits for the next commit that
// adds a matching event, for at most `MAX_READ_WAIT`.
async fn list(state: ApiState, Query(query): Query<EventQuery>) -> Result<Json<Page>> {
    let caller = state.caller()?.clone();
    let wait = Duration::from_millis(query.wait_ms.unwrap_or_default()).min(MAX_READ_WAIT);
    let deadline = Instant::now() + wait;
    let mut query = query;
    loop {
        let mut changes = state.commits.changes();
        let page = state
            .call(control::List {
                caller: caller.clone(),
                query: query.clone(),
            })
            .await?;
        if !page.events.is_empty() || page.truncated || Instant::now() >= deadline {
            return Ok(Json(page));
        }

        // Later reads skip what this one already passed over.
        query.after = Some(page.next);
        let _ = timeout_at(deadline, changes.changed()).await;
    }
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new().route(route::EVENTS, get(list))
}
