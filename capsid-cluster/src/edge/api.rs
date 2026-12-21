use std::net::IpAddr;

use capsid_model::cluster::WorkerSession;
use serde::{Deserialize, Serialize};

// An edge's connection to the API for one request to `host` from a client at
// `client`.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EdgeApiRequest {
    pub session: WorkerSession,

    pub host: String,

    pub client: IpAddr,
}
