// What the helper of an attempt asks the leader, through its worker.

use std::{collections::BTreeMap, fmt};

use capsid_core::is_default;
use capsid_model::{
    AttemptId, InstanceId, SecretName,
    egress::{HostTraffic, Refusal, Status, host::Hostname},
};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use crate::access::Policy;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Owner {
    pub instance: InstanceId,

    pub attempt: AttemptId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Question {
    pub owner: Owner,

    pub ask: Ask,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Ask {
    // Renews the lease, and brings the terms if they aren't those of `known`.
    Lease {
        known: Option<ContentDigest>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        seen: Option<Seen>,
    },

    // Takes a part of what the policy's limits leave.
    Take(Portion),

    GiveBack(Portion),

    // Signs a certificate signing request in PEM for a host with a secret.
    Certify {
        host: Hostname,
        request: String,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Answer {
    // The worker doesn't run that attempt any more.
    Ended,

    Lease {
        version: ContentDigest,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        terms: Option<Box<Terms>>,

        // The leader knows nothing of what the attempt saw.
        #[serde(default, skip_serializing_if = "is_default")]
        unseen: bool,
    },

    Taken(Portion),

    GivenBack,

    // The leaf with its authority, in PEM.
    Certificate(String),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Portion {
    pub requests: u64,

    pub bytes: u64,
}

// What an attempt reached and what it was refused since its helper started.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Seen {
    pub hosts: Vec<HostTraffic>,

    pub refusals: Vec<Refusal>,

    pub refused: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Terms {
    pub policy: Policy,

    pub secrets: BTreeMap<SecretName, Credential>,

    // The certificate, in PEM, that the sandbox has to trust. Absent while the
    // cluster has no keyring.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub certificate: Option<String>,
}

impl From<Seen> for Status {
    fn from(seen: Seen) -> Self {
        Self {
            hosts: seen.hosts,
            refusals: seen.refusals,
            refused: seen.refused,
            ..Self::default()
        }
    }
}

impl Terms {
    pub(crate) fn closed() -> Self {
        Self {
            policy: Policy::closed(),
            secrets: BTreeMap::new(),
            certificate: None,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Credential(Zeroizing<String>);

impl Credential {
    pub fn new(value: Zeroizing<String>) -> Self {
        Self(value)
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Credential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Credential([redacted])")
    }
}
