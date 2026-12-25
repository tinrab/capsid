use capsid_client::Attachment;
use capsid_model::{
    DURABLE_KEY,
    durable::{ObjectCall, SHARD_TIMEOUT, shard_of},
    edge::{Destination, KeySource, TableRoute},
};
use hyper::HeaderMap;
use tokio::time::Instant;

use crate::{
    admission::Admission,
    attempts::Attempts,
    refusal::Refusal,
    upstream::{Connected, Upstream},
};

// What `path` has after the path of the route and a slash.
pub(crate) fn below<'a>(route_path: &str, path: &'a str) -> Option<&'a str> {
    let rest = if route_path == "/" {
        path
    } else {
        path.strip_prefix(route_path)?
    };
    rest.strip_prefix('/')
}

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
        KeySource::Path => below(route_path, path).and_then(|below| below.split('/').next()),
        KeySource::Header { header } => {
            let mut values = headers.get_all(header.as_str()).iter();
            match (values.next(), values.next()) {
                (Some(value), None) => value.to_str().ok(),
                _ => None,
            }
        }
    };
    let key = key.ok_or(Refusal::Key)?;
    if DURABLE_KEY.validate(key).is_err() {
        return Err(Refusal::Key);
    }
    Ok(key.to_owned())
}

// Connects to the worker of the owner of the key's shard, as the edge's
// table has it. A shard without an owner, or whose owner's worker answers
// that it moved, waits for the table to change, for at most `SHARD_TIMEOUT`.
pub(crate) async fn enter(
    upstream: &dyn Upstream,
    admission: &Admission,
    route: &TableRoute,
    key: &str,
    deadline: Option<Instant>,
) -> Result<Attachment, Refusal> {
    let patience = SHARD_TIMEOUT.min(route.limits.wait_timeout());
    let mut attempts = Attempts::start(upstream, route, patience, deadline);
    let mut queued = None;
    loop {
        let Some(Destination::Durable { class, shards, .. }) = attempts.destination() else {
            return Err(Refusal::Unavailable);
        };
        let Ok(count) = u16::try_from(shards.len()) else {
            return Err(Refusal::Unavailable);
        };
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

        if !attempts.another().await {
            return Err(Refusal::Moving);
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
