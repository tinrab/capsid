use std::collections::{BTreeMap, BTreeSet};

use capsid_protocol::named_enum;
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, InstanceId, ProcessIdentity, RevisionId,
    error::{Error, Result},
    time::BootTime,
    versions,
    workload::MAX_REPLICAS,
};

pub const MAX_ROUTED_ATTEMPTS: usize = MAX_REPLICAS as usize;

// How old a publisher's connection sample may be before observers ignore it.
pub const SAMPLE_MAX_AGE_MS: u64 = 5_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Http {
    pub max_connections: u32,

    pub max_waiting: u32,

    pub max_active: u32,

    pub header_bytes: u32,

    pub body_bytes: u32,

    pub buffer_bytes: u32,

    pub header_timeout_ms: u64,

    pub body_timeout_ms: u64,

    pub activation_timeout_ms: u64,

    pub upstream_timeout_ms: u64,

    pub response_timeout_ms: u64,
}

impl Default for Http {
    fn default() -> Self {
        Self {
            max_connections: 64,
            max_waiting: 32,
            max_active: 16,
            header_bytes: 16 * 1024,
            body_bytes: 1024 * 1024,
            buffer_bytes: 8 * 1024 * 1024,
            header_timeout_ms: 10_000,
            body_timeout_ms: 30_000,
            activation_timeout_ms: 60_000,
            upstream_timeout_ms: 30_000,
            response_timeout_ms: 300_000,
        }
    }
}

impl Http {
    pub fn validate(&self) -> Result<()> {
        if !(1..=128).contains(&self.max_connections)
            || !(1..=128).contains(&self.max_waiting)
            || !(1..=64).contains(&self.max_active)
            || !(8192..=65536).contains(&self.header_bytes)
            || !(1..=8 * 1024 * 1024).contains(&self.body_bytes)
            || !(self.body_bytes..=16 * 1024 * 1024).contains(&self.buffer_bytes)
            || [
                self.header_timeout_ms,
                self.body_timeout_ms,
                self.activation_timeout_ms,
                self.upstream_timeout_ms,
                self.response_timeout_ms,
            ]
            .iter()
            .any(|value| !(1..=3_600_000).contains(value))
        {
            return Err(Error::invalid(
                "invalid HTTP admission limits, body budget, or deadlines",
            ));
        }
        Ok(())
    }

    pub fn memory_mib(&self) -> u64 {
        // Body collection may temporarily retain both the parser frame and its copy.
        (2 * u64::from(self.buffer_bytes)
            + u64::from(self.max_connections) * (u64::from(self.header_bytes) + 128 * 1024))
            .div_ceil(1024 * 1024)
    }
}

named_enum! {
    // Why an HTTP publisher refused or lost a request, as counted in its inspection.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    pub enum Failure {
        ConnectionLimit = "connection_limit",
        ConnectionClosed = "connection_closed",
        ConnectionDeadline = "connection_deadline",
        HttpVersion = "http_version",
        HttpUpgrade = "http_upgrade",
        OriginFormRequired = "origin_form_required",
        BodyLimit = "body_limit",
        Admission = "admission",
        RequestBody = "request_body",
        BodyTimeout = "body_timeout",
        ServiceUnavailable = "service_unavailable",
        ActivationTimeout = "activation_timeout",
        RequestTrailers = "request_trailers",
        UpstreamFailed = "upstream_failed",
        UpstreamTimeout = "upstream_timeout",
        GuestHandshake = "guest_handshake",
        HttpHandshake = "http_handshake",
        InvalidHeaders = "invalid_headers",
        UpstreamDriver = "upstream_driver",
        UpstreamCanceled = "upstream_canceled",
        UpstreamIncomplete = "upstream_incomplete",
        UpstreamParse = "upstream_parse",
        UpstreamRequest = "upstream_request",
        UpstreamClosed = "upstream_closed",
        UpstreamHeaders = "upstream_headers",
        UpstreamBody = "upstream_body",
        ResponseTimeout = "response_timeout",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpInspection {
    pub limits: Http,

    pub policy_generation: u64,

    pub accepting: bool,

    pub waiting: u32,

    pub active: BTreeMap<AttemptId, u32>,

    pub failures: BTreeMap<Failure, u64>,

    pub last_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationTarget {
    pub revision: RevisionId,

    pub instance: InstanceId,

    pub attempt: AttemptId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Publication {
    pub sampled_at: Option<BootTime>,

    pub http: Option<HttpInspection>,

    pub generation: Option<u64>,

    pub targets: Vec<PublicationTarget>,

    pub bound: bool,

    pub process: Option<ProcessIdentity>,

    pub connections: BTreeMap<AttemptId, u32>,

    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub version: u32,
    pub generation: u64,
    pub targets: Vec<PublicationTarget>,
}

impl Route {
    pub fn valid(&self) -> bool {
        if self.version != versions::STATE_RECORD || self.targets.len() > MAX_ROUTED_ATTEMPTS {
            return false;
        }

        let mut attempts = BTreeSet::new();
        let mut instances = BTreeSet::new();
        self.targets
            .iter()
            .all(|target| attempts.insert(target.attempt) && instances.insert(target.instance))
    }

    pub fn follows(&self, previous: Option<&Self>) -> bool {
        self.version == versions::STATE_RECORD
            && previous.is_none_or(|old| self.generation > old.generation || self == old)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target() -> PublicationTarget {
        PublicationTarget {
            revision: RevisionId::new(),
            instance: InstanceId::new(),
            attempt: AttemptId::new(),
        }
    }

    #[test]
    fn test_route_generations_reject_backwards_and_same_generation_target_changes() {
        let current = Route {
            version: versions::STATE_RECORD,
            generation: 4,
            targets: vec![target()],
        };
        assert!(current.follows(Some(&current)));
        assert!(
            !Route {
                generation: 3,
                ..current.clone()
            }
            .follows(Some(&current))
        );
        assert!(
            !Route {
                targets: Vec::new(),
                ..current.clone()
            }
            .follows(Some(&current))
        );
        assert!(
            Route {
                generation: 5,
                targets: Vec::new(),
                ..current.clone()
            }
            .follows(Some(&current))
        );
        assert!(
            !Route {
                version: versions::STATE_RECORD + 1,
                generation: 5,
                ..current.clone()
            }
            .follows(Some(&current))
        );
    }
}
