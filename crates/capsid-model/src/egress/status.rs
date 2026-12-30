use std::num::NonZeroU16;

use capsid_core::named_enum;
use serde::{Deserialize, Serialize};

use crate::{PolicyReference, time::UnixMillis};

// The refusals that are kept of one instance.
pub const MAX_REFUSALS: usize = 32;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "EgressTraffic"))]
#[serde(deny_unknown_fields)]
pub struct Traffic {
    pub connections: u64,

    // Requests at a host with a secret, and connections elsewhere.
    pub requests: u64,

    pub bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "EgressHostTraffic"))]
#[serde(deny_unknown_fields)]
pub struct HostTraffic {
    pub host: String,

    pub port: NonZeroU16,

    pub traffic: Traffic,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "EgressRefusalReason"))]
    pub enum RefusalReason {
        // Nothing allows the host, or that port of it.
        NotAllowed = "not_allowed",
        // The host has a secret, but no rule covers the request.
        NoRule = "no_rule",
        // The program didn't accept the certificate of Capsid's authority.
        CertificateRefused = "certificate_refused",
        // The name leads to an address that no sandbox may reach.
        ProtectedAddress = "protected_address",
        LimitReached = "limit_reached",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "EgressRefusal"))]
#[serde(deny_unknown_fields)]
pub struct Refusal {
    pub at: UnixMillis,

    pub host: String,

    // Absent if the name was looked up and nothing connected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<NonZeroU16>,

    pub reason: RefusalReason,
}

// What is left of a policy's limits for one instance.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "EgressLeft"))]
#[serde(deny_unknown_fields)]
pub struct Left {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requests: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
}

// What the current attempt of an instance reached under its policy, as its
// worker last reported it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "EgressStatus"))]
#[serde(deny_unknown_fields)]
pub struct Status {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy: Option<PolicyReference>,

    pub hosts: Vec<HostTraffic>,

    // The newest last.
    pub refusals: Vec<Refusal>,

    pub refused: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left: Option<Left>,
}
