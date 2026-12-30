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

// The leader first writes the whole snapshot of the controllers to a file.
pub(crate) const CLUSTER_SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(600);

// The leader tries a bucket that doesn't answer several times, and reads the
// index of every backup for a list of them.
const CLUSTER_BACKUP_TIMEOUT: Duration = Duration::from_secs(120);

// As long as the daemon takes the body of a bundle or a piece of a file.
const UPLOAD_TIMEOUT: Duration = Duration::from_secs(120);

// The daemon takes the archive of an image for as long as it goes on arriving.
const IMAGE_UPLOAD_TIMEOUT: Duration = Duration::from_hours(1);

// A step's commit and the packages of an environment make their layer before
// they answer, and a push uploads every layer.
const LAYER_TIMEOUT: Duration = copy::LAYER_TIMEOUT.saturating_add(Duration::from_secs(300));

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
            ["instances", _, "commit-step"]
            | [
                "image-pushes" | "nix-layers" | "bundle-pushes" | "bundle-pulls" | "script-pushes"
                | "script-pulls",
            ],
        ) => LAYER_TIMEOUT,
        ("POST", ["instances", _, ..]) => WAKE_TIMEOUT,
        ("PUT", ["bundles", _] | ["datasets", _, "files"] | ["buckets", _, "blobs"]) => {
            UPLOAD_TIMEOUT
        }
        ("PUT", ["image-uploads", _]) => IMAGE_UPLOAD_TIMEOUT,
        ("POST", ["durable-classes", _, "durables", _, "activate"]) => {
            waiting(durable::MAX_READY_TIMEOUT_MS)
        }
        (_, ["functions", _, "answers"]) => waiting(function::MAX_WAIT_MS),
        ("GET", ["ledgers", _, "entries"]) => waiting(ledger::MAX_WAIT_MS),
        (_, ["ledgers", _, "snapshots", _] | ["ledgers", _, "fork"]) => LEDGER_SNAPSHOT_TIMEOUT,
        ("POST", ["cluster", "backup"]) | ("GET", ["cluster", "backups"]) => CLUSTER_BACKUP_TIMEOUT,
        _ => CONTROL_TIMEOUT,
    }
}
