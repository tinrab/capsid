use std::net::IpAddr;

use capsid_model::cluster::WorkerSession;
use serde::{Deserialize, Serialize};

// An edge's connection to the API for one request to `host` from a client at
// `client`, which reached the edge at `origin`, such as https://HOST:8443.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EdgeApiRequest {
    pub session: WorkerSession,

    pub host: String,

    pub origin: String,

    pub client: IpAddr,
}

impl EdgeApiRequest {
    // Whether the origin is the host's, with a scheme and maybe a port.
    pub(crate) fn names_host(&self) -> bool {
        let Some(authority) = ["https://", "http://"]
            .iter()
            .find_map(|scheme| self.origin.strip_prefix(scheme))
        else {
            return false;
        };
        match authority.strip_prefix(self.host.as_str()) {
            Some("") => true,
            Some(port) => port
                .strip_prefix(':')
                .is_some_and(|port| port.parse::<u16>().is_ok()),
            None => false,
        }
    }
}
