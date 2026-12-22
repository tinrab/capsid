use std::{future::Future, time::Duration};

use axum::{
    Json,
    body::Body,
    extract::{Query, rejection::QueryRejection},
    http::HeaderMap,
};
use capsid_authority::READ_WAIT_TIMEOUT;
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::RequestId;
use capsid_protocol::guest::REQUEST_HEADER;
use serde::de::DeserializeOwned;
use tokio::time::{self, Instant};

use crate::{DECISION_TIMEOUT, read_body};

pub(crate) type Parameters<T> = Result<Query<T>, QueryRejection>;

pub(crate) type Reply<T> = Result<Json<T>>;

// Asks until `done` holds or the deadline passes, answering with the last
// value. An ask the authority decides may wait there for the time left, at
// most `DECISION_TIMEOUT`; one that answers at once pauses between asks.
pub(crate) async fn long_poll<T, F>(
    deadline: Instant,
    pause: Duration,
    mut ask: impl FnMut(u64) -> F,
    done: impl Fn(&T) -> bool,
) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let value = ask(millis(remaining.min(DECISION_TIMEOUT))).await?;
        if done(&value) || Instant::now() >= deadline {
            return Ok(value);
        }

        if !pause.is_zero() {
            time::sleep(pause).await;
        }
    }
}

pub(crate) fn parameters<T>(query: Parameters<T>) -> Result<T> {
    query
        .map(|Query(value)| value)
        .map_err(|rejection| Error::invalid("invalid query").with_source(rejection))
}

pub(crate) fn deadline(wait_ms: u64) -> Instant {
    Instant::now() + Duration::from_millis(wait_ms).min(READ_WAIT_TIMEOUT)
}

pub(crate) fn request_id(headers: &HeaderMap) -> Result<RequestId> {
    Ok(net::header(headers, REQUEST_HEADER, "request ID")?.unwrap_or_else(RequestId::new))
}

pub(crate) async fn json_body<T: DeserializeOwned>(
    body: Body,
    limit: usize,
    invalid: &str,
) -> Result<T> {
    let body = read_body(body, limit, "the request body").await?;
    serde_json::from_slice(&body)
        .map_err(|error| Error::invalid(invalid.to_owned()).with_source(error))
}
