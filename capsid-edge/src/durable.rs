use std::time::Duration;

use capsid_client::Attachment;
use capsid_model::{
    DURABLE_KEY,
    durable::{ObjectCall, SHARD_WAIT_MS, shard_of},
    edge::{Destination, KeySource, TableRoute},
};
use hyper::HeaderMap;
use tokio::time::{self, Instant};

use crate::{
    admission::{Admission, RETRY_INTERVAL, destination},
    refusal::Refusal,
    upstream::{Connected, Upstream},
};

const SHARD_WAIT: Duration = Duration::from_millis(SHARD_WAIT_MS);

// The key of the durable a request to `path` reaches through a route at
// `route_path`: the first path segment below it, or the value of the header
// that `source` names.
pub(crate) fn key(
    source: &KeySource,
    route_path: &str,
    path: &str,
    headers: &HeaderMap,
) -> Result<String, Refusal> {
    let key = match source {
        KeySource::Path => {
            let below = if route_path == "/" {
                Some(path)
            } else {
                path.strip_prefix(route_path)
            };
            below
                .and_then(|below| below.strip_prefix('/'))
                .and_then(|below| below.split('/').next())
        }
        KeySource::Header { header } => {
            let mut values = headers.get_all(header.as_str()).iter();
            match (values.next(), values.next()) {
                (Some(value), None) => value.to_str().ok(),
                _ => None,
            }
        }
    };
    let key = key.ok_or(Refusal::Key)?;
    // no-slop-allow: no-discarded-error -- the client's answer names the key it sent, not why it failed
    DURABLE_KEY.validate(key).map_err(|_| Refusal::Key)?;
    Ok(key.to_owned())
}

// Connects to the worker of the owner of the key's shard, as the edge's
// table has it. A shard without an owner, or whose owner's worker answers
// that it moved, waits for the table to change, for at most `SHARD_WAIT`.
pub(crate) async fn enter(
    upstream: &dyn Upstream,
    admission: &Admission,
    route: &TableRoute,
    key: &str,
    deadline: Option<Instant>,
) -> Result<Attachment, Refusal> {
    let patience = Instant::now() + SHARD_WAIT.min(route.limits.wait_timeout());
    let patience = deadline.map_or(patience, |deadline| deadline.min(patience));
    let mut table = upstream.table();
    let mut queued = None;
    loop {
        let current = destination(&table.borrow_and_update(), route.id);
        let Some(Destination::Durable { class, shards, .. }) = current else {
            return Err(Refusal::Unavailable);
        };
        // no-slop-allow: no-discarded-error -- the table never compiles more shards than a u16 counts
        let count = u16::try_from(shards.len()).map_err(|_| Refusal::Unavailable)?;
        let index = shard_of(key, count);
        let shard = shards
            .get(usize::from(index))
            .copied()
            .ok_or(Refusal::Unavailable)?;
        if let Some(owner) = shard.owner {
            let call = ObjectCall {
                class,
                key: key.to_owned(),
                shard: index,
                generation: shard.generation,
            };
            // Nothing was sent yet, so the request can go to a newer owner.
            match upstream.connect_durable(owner, call).await {
                Ok(Connected::Open(stream)) => return Ok(stream),
                Ok(Connected::Moved | Connected::Full) => {}
                Err(error) => admission.report(&error),
            }
        }

        if queued.is_none() {
            queued = Some(admission.queue(route)?);
        }

        tokio::select! {
            _ = table.changed() => {}
            () = time::sleep(RETRY_INTERVAL) => {}
            () = time::sleep_until(patience) => return Err(Refusal::Moving),
        }
    }
}

#[cfg(test)]
mod tests {
    use hyper::header::{HeaderName, HeaderValue};

    use super::*;

    fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in pairs {
            headers.append(
                HeaderName::from_static(name),
                HeaderValue::from_static(value),
            );
        }
        headers
    }

    #[test]
    fn test_a_key_is_the_first_segment_below_the_routes_path() {
        let none = HeaderMap::new();
        let key = |route: &str, path: &str| key(&KeySource::Path, route, path, &none).ok();
        assert_eq!(key("/", "/room-1"), Some("room-1".to_owned()));
        assert_eq!(key("/", "/room-1/messages"), Some("room-1".to_owned()));
        assert_eq!(key("/rooms", "/rooms/room-1"), Some("room-1".to_owned()));
        assert_eq!(key("/rooms", "/rooms/room-1/x"), Some("room-1".to_owned()));
        assert_eq!(key("/rooms", "/rooms"), None);
        assert_eq!(key("/rooms", "/rooms/"), None);
        assert_eq!(key("/", "/"), None);
        assert_eq!(key("/", "/bad:key"), None);
    }

    #[test]
    fn test_a_key_header_names_one_valid_key() {
        let source = KeySource::Header {
            header: "x-room".to_owned(),
        };
        let key = |pairs: &[(&'static str, &'static str)]| {
            key(&source, "/", "/anything", &headers(pairs)).ok()
        };
        assert_eq!(key(&[("x-room", "lobby")]), Some("lobby".to_owned()));
        assert_eq!(key(&[]), None);
        assert_eq!(key(&[("x-room", "a"), ("x-room", "b")]), None);
        assert_eq!(key(&[("x-room", "two words")]), None);
    }
}
