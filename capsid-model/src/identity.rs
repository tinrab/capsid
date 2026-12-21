use capsid_core::{is_default, named_enum};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    AttemptId, InstanceId, NodeId, ProjectId, Validate,
    api::route::IDENTITY_JWKS,
    error::{Error, Result},
    time::UnixMillis,
};

pub const ALGORITHM: &str = "ES256";

const DEFAULT_LIFETIME_SECONDS: u32 = 15 * 60;

pub const MAX_LIFETIME_SECONDS: u32 = 60 * 60;

const MIN_LIFETIME_SECONDS: u32 = 10;

const MAX_TRUST_DOMAIN_BYTES: usize = 255;

const MAX_ISSUER_BYTES: usize = 512;

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum KeyKind {
        Token = "token",
        Certificate = "certificate",
    }
}

#[cfg(feature = "sql")]
capsid_core::sql_text!(KeyKind);

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum KeyState {
        // Published, not yet signing.
        Next = "next",
        Active = "active",
        // Published until what it signed has expired.
        Retired = "retired",
    }
}

#[cfg(feature = "sql")]
capsid_core::sql_text!(KeyState);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub trust_domain: String,

    // The `iss` of every token; verifiers outside Capsid need an HTTPS URL
    // that serves the discovery document.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,

    pub default_lifetime_seconds: u32,

    pub max_lifetime_seconds: u32,
}

impl Settings {
    pub fn defaults(trust_domain: String) -> Self {
        Self {
            trust_domain,
            issuer: None,
            default_lifetime_seconds: DEFAULT_LIFETIME_SECONDS,
            max_lifetime_seconds: MAX_LIFETIME_SECONDS,
        }
    }

    // The `iss` tokens carry: the issuer URL, or the trust domain's SPIFFE
    // URI while there is none.
    pub fn token_issuer(&self) -> String {
        self.issuer
            .clone()
            .unwrap_or_else(|| format!("spiffe://{}", self.trust_domain))
    }

    pub fn lifetime_seconds(&self, requested: Option<u32>) -> Result<u32> {
        let lifetime = requested.unwrap_or(self.default_lifetime_seconds);
        if lifetime < MIN_LIFETIME_SECONDS || lifetime > self.max_lifetime_seconds {
            return Err(Error::invalid(format!(
                "an identity lifetime is {MIN_LIFETIME_SECONDS} to {} seconds",
                self.max_lifetime_seconds
            )));
        }
        Ok(lifetime)
    }
}

impl Validate for Settings {
    fn validate(&self) -> Result<()> {
        validate_trust_domain(&self.trust_domain)?;
        if let Some(issuer) = &self.issuer {
            validate_issuer(issuer)?;
        }

        if self.max_lifetime_seconds < MIN_LIFETIME_SECONDS
            || self.max_lifetime_seconds > MAX_LIFETIME_SECONDS
        {
            return Err(Error::invalid(format!(
                "the longest identity lifetime is {MIN_LIFETIME_SECONDS} to {MAX_LIFETIME_SECONDS} seconds"
            )));
        }

        if self.default_lifetime_seconds < MIN_LIFETIME_SECONDS
            || self.default_lifetime_seconds > self.max_lifetime_seconds
        {
            return Err(Error::invalid(
                "the default identity lifetime must not exceed the longest",
            ));
        }
        Ok(())
    }
}

fn validate_trust_domain(domain: &str) -> Result<()> {
    if domain.is_empty()
        || domain.len() > MAX_TRUST_DOMAIN_BYTES
        || !domain.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'-' | b'_')
        })
    {
        return Err(Error::invalid(
            "a trust domain is lowercase letters, digits, dots, dashes, and underscores",
        ));
    }
    Ok(())
}

fn validate_issuer(issuer: &str) -> Result<()> {
    let Some(rest) = issuer.strip_prefix("https://") else {
        return Err(Error::invalid("an issuer is an HTTPS URL"));
    };
    if rest.is_empty()
        || issuer.len() > MAX_ISSUER_BYTES
        || issuer.ends_with('/')
        || issuer
            .chars()
            .any(|character| character.is_control() || matches!(character, ' ' | '?' | '#'))
    {
        return Err(Error::invalid(
            "an issuer is an HTTPS URL without a query, a fragment, or a trailing slash",
        ));
    }
    Ok(())
}

// A change to the settings; a field left out keeps its value.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SettingsUpdate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust_domain: Option<String>,

    // An empty issuer removes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_lifetime_seconds: Option<u32>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_lifetime_seconds: Option<u32>,
}

impl SettingsUpdate {
    pub fn apply(&self, mut settings: Settings) -> Result<Settings> {
        if let Some(domain) = &self.trust_domain {
            settings.trust_domain.clone_from(domain);
        }

        if let Some(issuer) = &self.issuer {
            settings.issuer = (!issuer.is_empty()).then(|| issuer.clone());
        }

        if let Some(lifetime) = self.max_lifetime_seconds {
            settings.max_lifetime_seconds = lifetime;
        }

        if let Some(lifetime) = self.default_lifetime_seconds {
            settings.default_lifetime_seconds = lifetime;
        }

        settings.validate()?;
        Ok(settings)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Key {
    pub id: Uuid,

    pub kind: KeyKind,

    pub state: KeyState,

    pub created_at: UnixMillis,

    pub changed_at: UnixMillis,

    // When a retired key leaves the published set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<UnixMillis>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Status {
    pub settings: Settings,

    pub keys: Vec<Key>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RotateRequest {
    // Both kinds when none is named.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<KeyKind>,

    // Signs with the new key at once, instead of after the publish delay;
    // for a key that leaked.
    #[serde(default, skip_serializing_if = "is_default")]
    pub now: bool,
}

// A P-256 public key in JWK form (RFC 7517, RFC 7518 section 6.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Jwk {
    pub kty: String,

    pub crv: String,

    pub x: String,

    pub y: String,

    pub kid: String,

    pub alg: String,

    #[serde(rename = "use")]
    pub usage: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Jwks {
    pub keys: Vec<Jwk>,
}

// The OpenID provider metadata a verifier reads (OpenID Connect Discovery
// 1.0, section 3), with only what verifying a token needs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Discovery {
    pub issuer: String,

    pub jwks_uri: String,

    pub response_types_supported: Vec<String>,

    pub subject_types_supported: Vec<String>,

    pub id_token_signing_alg_values_supported: Vec<String>,
}

impl Discovery {
    pub fn for_issuer(issuer: &str) -> Self {
        Self {
            issuer: issuer.to_owned(),
            jwks_uri: format!("{issuer}{IDENTITY_JWKS}"),
            response_types_supported: vec!["id_token".to_owned()],
            subject_types_supported: vec!["public".to_owned()],
            id_token_signing_alg_values_supported: vec![ALGORITHM.to_owned()],
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Claims {
    pub iss: String,

    // The SPIFFE ID.
    pub sub: String,

    pub aud: String,

    pub iat: u64,

    pub nbf: u64,

    pub exp: u64,

    pub jti: String,

    pub capsid: AttemptClaims,
}

// The attempt a credential names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct AttemptClaims {
    pub project: ProjectId,

    pub project_path: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workload: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub function: Option<String>,

    pub instance: InstanceId,

    pub instance_name: String,

    pub attempt: AttemptId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<NodeId>,
}

impl AttemptClaims {
    // `spiffe://<domain>/project/<path>/workload/<name>`, `/function/<name>`, or
    // `/instance/<name>` for what belongs to neither.
    pub fn spiffe_id(&self, trust_domain: &str) -> String {
        let (kind, name) = match (&self.workload, &self.function) {
            (Some(workload), _) => ("workload", workload),
            (None, Some(function)) => ("function", function),
            (None, None) => ("instance", &self.instance_name),
        };
        format!(
            "spiffe://{trust_domain}/project/{}/{kind}/{name}",
            self.project_path
        )
    }
}
