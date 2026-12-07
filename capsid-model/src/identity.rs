use std::str::FromStr;

use capsid_protocol::named_enum;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    AttemptId, InstanceId, NodeId, ProjectId,
    error::{Error, Result},
    time::UnixMillis,
};

pub const ALGORITHM: &str = "ES256";

pub const DEFAULT_LIFETIME_SECS: u32 = 15 * 60;

pub const MAX_LIFETIME_SECS: u32 = 60 * 60;

pub const MIN_LIFETIME_SECS: u32 = 10;

// Where verifiers find the discovery document and the keys, under the issuer.
pub const DISCOVERY_PATH: &str = "/.well-known/openid-configuration";

pub const JWKS_PATH: &str = "/.well-known/jwks.json";

const MAX_TRUST_DOMAIN_BYTES: usize = 255;

const MAX_ISSUER_BYTES: usize = 512;

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    pub enum KeyKind {
        Token = "token",
        Certificate = "certificate",
    }
}

impl FromStr for KeyKind {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::from_name(value)
            .ok_or_else(|| Error::invalid("identity key kind must be token or certificate"))
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    pub enum KeyState {
        // Published, not yet signing.
        Next = "next",
        Active = "active",
        // Published until what it signed has expired.
        Retired = "retired",
    }
}

impl FromStr for KeyState {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::from_name(value)
            .ok_or_else(|| Error::invalid("identity key state must be next, active, or retired"))
    }
}

macro_rules! sql_name {
    ($type:ty) => {
        #[cfg(feature = "sql")]
        impl rusqlite::ToSql for $type {
            fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
                Ok(rusqlite::types::ToSqlOutput::from(self.as_str()))
            }
        }

        #[cfg(feature = "sql")]
        impl rusqlite::types::FromSql for $type {
            fn column_result(
                value: rusqlite::types::ValueRef<'_>,
            ) -> rusqlite::types::FromSqlResult<Self> {
                value
                    .as_str()?
                    .parse()
                    .map_err(|error| rusqlite::types::FromSqlError::Other(Box::new(error)))
            }
        }
    };
}

sql_name!(KeyKind);

sql_name!(KeyState);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub trust_domain: String,

    // The `iss` of every token; verifiers outside Capsid need an HTTPS URL
    // that serves the discovery document.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,

    pub default_lifetime_secs: u32,

    pub max_lifetime_secs: u32,
}

impl Settings {
    pub fn defaults(trust_domain: String) -> Self {
        Self {
            trust_domain,
            issuer: None,
            default_lifetime_secs: DEFAULT_LIFETIME_SECS,
            max_lifetime_secs: MAX_LIFETIME_SECS,
        }
    }

    // The `iss` tokens carry: the issuer URL, or the trust domain's SPIFFE
    // URI while there is none.
    pub fn token_issuer(&self) -> String {
        self.issuer
            .clone()
            .unwrap_or_else(|| format!("spiffe://{}", self.trust_domain))
    }

    pub fn lifetime_secs(&self, requested: Option<u32>) -> Result<u32> {
        let lifetime = requested.unwrap_or(self.default_lifetime_secs);
        if lifetime < MIN_LIFETIME_SECS || lifetime > self.max_lifetime_secs {
            return Err(Error::invalid(format!(
                "an identity lifetime is {MIN_LIFETIME_SECS} to {} seconds",
                self.max_lifetime_secs
            )));
        }
        Ok(lifetime)
    }

    pub fn validate(&self) -> Result<()> {
        validate_trust_domain(&self.trust_domain)?;
        if let Some(issuer) = &self.issuer {
            validate_issuer(issuer)?;
        }

        if self.max_lifetime_secs < MIN_LIFETIME_SECS || self.max_lifetime_secs > MAX_LIFETIME_SECS
        {
            return Err(Error::invalid(format!(
                "the longest identity lifetime is {MIN_LIFETIME_SECS} to {MAX_LIFETIME_SECS} seconds"
            )));
        }

        if self.default_lifetime_secs < MIN_LIFETIME_SECS
            || self.default_lifetime_secs > self.max_lifetime_secs
        {
            return Err(Error::invalid(
                "the default identity lifetime must not exceed the longest",
            ));
        }
        Ok(())
    }
}

pub fn validate_trust_domain(domain: &str) -> Result<()> {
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

pub fn validate_issuer(issuer: &str) -> Result<()> {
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
#[serde(deny_unknown_fields)]
pub struct SettingsUpdate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust_domain: Option<String>,

    // An empty issuer removes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_lifetime_secs: Option<u32>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_lifetime_secs: Option<u32>,
}

impl SettingsUpdate {
    pub fn apply(&self, mut settings: Settings) -> Result<Settings> {
        if let Some(domain) = &self.trust_domain {
            settings.trust_domain.clone_from(domain);
        }

        if let Some(issuer) = &self.issuer {
            settings.issuer = (!issuer.is_empty()).then(|| issuer.clone());
        }

        if let Some(lifetime) = self.max_lifetime_secs {
            settings.max_lifetime_secs = lifetime;
        }

        if let Some(lifetime) = self.default_lifetime_secs {
            settings.default_lifetime_secs = lifetime;
        }
        settings.validate()?;
        Ok(settings)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
#[serde(deny_unknown_fields)]
pub struct Status {
    pub settings: Settings,

    pub keys: Vec<Key>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RotateRequest {
    // Both kinds when none is named.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<KeyKind>,

    // Signs with the new key at once, instead of after the publish delay;
    // for a key that leaked.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub now: bool,
}

// A P-256 public key in JWK form (RFC 7517, RFC 7518 section 6.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
pub struct Jwks {
    pub keys: Vec<Jwk>,
}

// The OpenID provider metadata a verifier reads (OpenID Connect Discovery
// 1.0, section 3), with only what verifying a token needs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
            jwks_uri: format!("{issuer}{JWKS_PATH}"),
            response_types_supported: vec!["id_token".to_owned()],
            subject_types_supported: vec!["public".to_owned()],
            id_token_signing_alg_values_supported: vec![ALGORITHM.to_owned()],
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
pub struct AttemptClaims {
    pub project: ProjectId,

    pub project_path: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workload: Option<String>,

    pub instance: InstanceId,

    pub instance_name: String,

    pub attempt: AttemptId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<NodeId>,
}

impl AttemptClaims {
    // `spiffe://<domain>/project/<path>/workload/<name>`, or `/instance/<name>`
    // outside a workload.
    pub fn spiffe_id(&self, trust_domain: &str) -> String {
        match &self.workload {
            Some(workload) => format!(
                "spiffe://{trust_domain}/project/{}/workload/{workload}",
                self.project_path
            ),
            None => format!(
                "spiffe://{trust_domain}/project/{}/instance/{}",
                self.project_path, self.instance_name
            ),
        }
    }
}
