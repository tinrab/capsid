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
    pub(crate) fn names_host(&self) -> bool {
        names_host(&self.host, &self.origin)
    }
}

// Whether the origin is the host's, with a scheme and maybe a port.
fn names_host(host: &str, origin: &str) -> bool {
    let Some(authority) = ["https://", "http://"]
        .iter()
        .find_map(|scheme| origin.strip_prefix(scheme))
    else {
        return false;
    };
    match authority.strip_prefix(host) {
        Some("") => true,
        Some(port) => port
            .strip_prefix(':')
            .is_some_and(|port| port.parse::<u16>().is_ok()),
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_an_edge_names_an_origin_at_the_routes_host() {
        for (origin, named) in [
            ("https://capsid.example", true),
            ("http://capsid.example", true),
            ("https://capsid.example:8443", true),
            ("https://capsid.example:", false),
            ("https://capsid.example:99999", false),
            ("https://capsid.example.evil", false),
            ("https://capsid.example@evil.example", false),
            ("capsid.example", false),
            ("ftp://capsid.example", false),
        ] {
            assert_eq!(names_host("capsid.example", origin), named, "{origin}");
        }
    }
}
