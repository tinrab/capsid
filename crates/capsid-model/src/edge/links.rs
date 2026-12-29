use std::{collections::BTreeSet, time::Duration};

use capsid_core::{millis, named_enum, range, units::MINUTE_MS};
use serde::{Deserialize, Serialize};

use super::{passes::PASS_TTL, validate_host};
use crate::{
    InstanceId, LinkId, ProjectId, Validate,
    access::Principal,
    error::{Error, Result},
    time::UnixMillis,
};

// The parameter in the query of a URL that holds the link.
pub const LINK_PARAMETER: &str = "link";

// What follows the sandbox's name in the path of a link to its DevTools.
pub const DEVTOOLS_SEGMENT: &str = "devtools";

const DEFAULT_LINK_TTL: Duration = Duration::from_hours(1);

// The keys that sign links are retired as those of passes are.
const MAX_LINK_TTL: Duration = PASS_TTL;

const MAX_ORIGINS: usize = 4;

named_enum! {
    // What whoever has a link may do with its sandbox.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum LinkKind {
        // See the screen.
        View = "view",
        // See the screen, and use its mouse and keyboard.
        Control = "control",
        // Speak to its browser over the DevTools protocol.
        Devtools = "devtools",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateLink {
    pub kind: LinkKind,

    #[serde(default = "default_ttl")]
    pub ttl_ms: u64,

    // The origins whose pages may show the screen in a frame.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub embed: BTreeSet<String>,
}

fn default_ttl() -> u64 {
    millis(DEFAULT_LINK_TTL)
}

impl Validate for CreateLink {
    fn validate(&self) -> Result<()> {
        range::check("ttl_ms", self.ttl_ms, MINUTE_MS..=millis(MAX_LINK_TTL))?;
        if self.kind == LinkKind::Devtools && !self.embed.is_empty() {
            return Err(Error::invalid(
                "a link to DevTools has no page that another one could embed",
            ));
        }

        if self.embed.len() > MAX_ORIGINS {
            return Err(Error::invalid(format!(
                "at most {MAX_ORIGINS} origins can embed a link"
            )));
        }

        self.embed
            .iter()
            .try_for_each(|origin| validate_origin(origin))
    }
}

// They go into the page's policy as they are.
fn validate_origin(origin: &str) -> Result<()> {
    let authority = origin
        .strip_prefix("https://")
        .or_else(|| origin.strip_prefix("http://"));
    let valid = authority.is_some_and(|authority| {
        let (host, port) = authority
            .rsplit_once(':')
            .map_or((authority, None), |(host, port)| (host, Some(port)));
        (host == "localhost" || validate_host(host).is_ok())
            && port.is_none_or(|port| port.parse::<u16>().is_ok())
    });
    if !valid {
        return Err(Error::invalid(format!(
            "{origin:?} isn't an origin, such as https://app.example.com"
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Link {
    pub id: LinkId,

    pub url: String,

    pub expires_at: UnixMillis,
}

// A link that still works. The leader doesn't keep its URL.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LiveLink {
    pub id: LinkId,

    pub kind: LinkKind,

    pub created_by: Principal,

    pub created_at: UnixMillis,

    pub expires_at: UnixMillis,
}

// What a link says. Whoever has it can read it, so it doesn't name who made it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LinkClaims {
    pub jti: LinkId,

    // The host.
    pub aud: String,

    pub iat: u64,

    pub exp: u64,

    pub project: ProjectId,

    pub instance: InstanceId,

    pub kind: LinkKind,

    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub embed: BTreeSet<String>,
}
