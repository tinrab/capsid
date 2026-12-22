use std::time::Duration;

use capsid_model::{WAKE_WAIT_MS, durable, function, ledger};
use capsid_protocol::copy;
use hyper::{Method, header::HeaderMap};

pub(crate) const CONTROL_TIMEOUT: Duration = Duration::from_secs(30);

// The daemon holds a call to a sleeping sandbox until that is awake.
pub(crate) const WAKE_TIMEOUT: Duration = waiting(WAKE_WAIT_MS);

// A ledger snapshot, or a fork's copy, moves in parts, each held by a
// majority of the replicas before the next.
pub(crate) const LEDGER_SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(600);

// As long as the daemon takes the body of an image, a bundle, or a piece of a
// file.
const UPLOAD_TIMEOUT: Duration = Duration::from_secs(120);

// A commit reads the sandbox's layer and packs the image before it answers,
// and a push uploads every layer.
const COMMIT_TIMEOUT: Duration = copy::LAYER_DEADLINE.saturating_add(Duration::from_secs(300));

// The parts of a request that stay the same when it is sent again.
#[derive(Debug, Clone)]
pub(crate) struct Call<'a> {
    pub(crate) method: Method,

    pub(crate) path: &'a str,

    pub(crate) headers: HeaderMap,

    // How long the daemon may take to answer.
    pub(crate) timeout: Duration,
}

impl<'a> Call<'a> {
    pub(crate) fn new(method: Method, path: &'a str) -> Self {
        let timeout = answer_timeout(&method, path);
        Self {
            method,
            path,
            headers: HeaderMap::new(),
            timeout,
        }
    }

    pub(crate) fn with_headers(mut self, headers: HeaderMap) -> Self {
        self.headers = headers;
        self
    }

    pub(crate) fn within(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

// For a route whose answer the daemon holds back for up to `wait_ms`.
const fn waiting(wait_ms: u64) -> Duration {
    Duration::from_millis(wait_ms).saturating_add(CONTROL_TIMEOUT)
}

// The routes that take longer to answer than a change of a record.
fn answer_timeout(method: &Method, path: &str) -> Duration {
    let path = path.split_once('?').map_or(path, |(path, _)| path);
    let segments: Vec<&str> = path.split('/').skip(2).collect();
    match (method.as_str(), segments.as_slice()) {
        (
            "POST",
            ["instances", _, "commit"]
            | [
                "image-pushes" | "bundle-pushes" | "bundle-pulls" | "script-pushes"
                | "script-pulls",
            ],
        ) => COMMIT_TIMEOUT,
        ("POST", ["instances", _, ..]) => WAKE_TIMEOUT,
        (
            "PUT",
            ["artifacts" | "bundles", _] | ["datasets", _, "files"] | ["buckets", _, "blobs"],
        ) => UPLOAD_TIMEOUT,
        ("POST", ["durable-classes", _, "durables", _, "activate"]) => {
            waiting(durable::MAX_READY_TIMEOUT_MS)
        }
        (_, ["functions", _, "answers"]) => waiting(function::MAX_WAIT_MS),
        ("GET", ["ledgers", _, "entries"]) => waiting(ledger::MAX_WAIT_MS),
        (_, ["ledgers", _, "snapshots", _] | ["ledgers", _, "fork"]) => LEDGER_SNAPSHOT_TIMEOUT,
        _ => CONTROL_TIMEOUT,
    }
}

#[cfg(test)]
mod tests {
    use capsid_model::api::route;

    use super::*;

    #[test]
    fn test_a_slow_route_has_a_longer_timeout() {
        for (method, path, expected) in [
            (Method::GET, route::instance("box"), CONTROL_TIMEOUT),
            (Method::POST, route::INSTANCES.to_owned(), CONTROL_TIMEOUT),
            (Method::POST, route::instance_exec("box"), WAKE_TIMEOUT),
            (Method::POST, route::instance_commit("box"), COMMIT_TIMEOUT),
            (Method::POST, route::IMAGE_PUSHES.to_owned(), COMMIT_TIMEOUT),
            (
                Method::POST,
                route::BUNDLE_PUSHES.to_owned(),
                COMMIT_TIMEOUT,
            ),
            (Method::POST, route::BUNDLE_PULLS.to_owned(), COMMIT_TIMEOUT),
            (
                Method::POST,
                route::SCRIPT_PUSHES.to_owned(),
                COMMIT_TIMEOUT,
            ),
            (Method::POST, route::SCRIPT_PULLS.to_owned(), COMMIT_TIMEOUT),
            (Method::PUT, route::artifact("id"), UPLOAD_TIMEOUT),
            (Method::PUT, route::bundle("id"), UPLOAD_TIMEOUT),
            (Method::GET, route::bundle("id"), CONTROL_TIMEOUT),
            (Method::PUT, route::dataset_files("set"), UPLOAD_TIMEOUT),
            (
                Method::PUT,
                format!("{}?offset=0", route::bucket_blobs("files")),
                UPLOAD_TIMEOUT,
            ),
            (
                Method::POST,
                route::durable_activate("room", "a"),
                waiting(durable::MAX_READY_TIMEOUT_MS),
            ),
            (
                Method::POST,
                route::function_answers("resize"),
                waiting(function::MAX_WAIT_MS),
            ),
            (
                Method::GET,
                format!("{}?wait_ms=1", route::ledger_entries("log")),
                waiting(ledger::MAX_WAIT_MS),
            ),
            (Method::POST, route::ledger_entries("log"), CONTROL_TIMEOUT),
            (
                Method::PUT,
                route::ledger_snapshot("log", 7),
                LEDGER_SNAPSHOT_TIMEOUT,
            ),
            (
                Method::POST,
                route::ledger_fork("log"),
                LEDGER_SNAPSHOT_TIMEOUT,
            ),
        ] {
            assert_eq!(answer_timeout(&method, &path), expected, "{method} {path}");
        }
    }
}
