use std::fmt;

use capsid_core::{
    Category, is_default, len_u64,
    units::{DAY_MS, HOUR_MS, KIB, MINUTE_MS},
};
use serde::{Deserialize, Serialize};

use crate::{
    Name, OidcId, ProjectId, SessionId, Validate,
    access::Principal,
    error::{Error, Result},
    oauth::Grant,
    time::UnixMillis,
};

// Providers of one project, or of the cluster.
pub const MAX_PROVIDERS: u64 = 16;

pub const DEFAULT_SESSION_TTL_MS: u64 = 12 * HOUR_MS;

pub const MAX_SESSION_TTL_MS: u64 = 7 * DAY_MS;

const MIN_SESSION_TTL_MS: u64 = 5 * MINUTE_MS;

// A person's live sessions; a sign-in past this revokes the oldest.
pub const MAX_SESSIONS_PER_PERSON: usize = 16;

pub const DEFAULT_NAME_CLAIM: &str = "email";

// What `capsid logout` revokes in place of a session ID: the caller's own.
pub const CURRENT_SESSION: &str = "current";

const MAX_DOMAINS: usize = 32;

const MAX_SCOPES: usize = 16;

const MAX_FIELD_BYTES: usize = 256;

const MAX_URL_BYTES: usize = 2048;

const MAX_SECRET_BYTES: usize = 1024;

const MAX_ROOTS_BYTES: u64 = 64 * KIB;

// An OpenID Connect provider that people sign in through.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Provider {
    pub id: OidcId,

    pub name: Name,

    // The project whose people sign in through it, who reach nothing above
    // it; `None` for the cluster's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<ProjectId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_name: Option<String>,

    pub issuer: String,

    pub client_id: String,

    // The secret itself is sealed apart and never shown.
    pub has_secret: bool,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scopes: Vec<String>,

    pub name_claim: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub groups_claim: Option<String>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub domains: Vec<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub roots: Option<String>,

    pub session_ttl_ms: u64,

    // People sign in through it in a browser too: its application lets the
    // browser come back to the API's `/oauth/callback`.
    #[serde(default, skip_serializing_if = "is_default")]
    pub browser: bool,

    pub created_at: UnixMillis,

    pub created_by: Principal,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ProviderSpec {
    pub name: Name,

    pub issuer: String,

    pub client_id: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<String>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scopes: Vec<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name_claim: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub groups_claim: Option<String>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub domains: Vec<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub roots: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_ttl_ms: Option<u64>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub browser: bool,
}

impl fmt::Debug for ProviderSpec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProviderSpec")
            .field("name", &self.name)
            .field("issuer", &self.issuer)
            .field("client_id", &self.client_id)
            .finish_non_exhaustive()
    }
}

impl Validate for ProviderSpec {
    fn validate(&self) -> Result<()> {
        validate_issuer(&self.issuer)?;
        validate_field("client ID", &self.client_id)?;
        validate_secret(self.client_secret.as_deref())?;
        validate_settings(
            &self.scopes,
            self.name_claim.as_deref(),
            self.groups_claim.as_deref(),
            &self.domains,
            self.roots.as_deref(),
            self.session_ttl_ms,
        )
    }
}

// What `capsid oidc set` changes; a list replaces the old one, and an empty
// groups claim removes it.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ProviderUpdate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scopes: Option<Vec<String>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name_claim: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub groups_claim: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub domains: Option<Vec<String>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub roots: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_ttl_ms: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub browser: Option<bool>,
}

impl fmt::Debug for ProviderUpdate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProviderUpdate")
            .field("client_id", &self.client_id)
            .finish_non_exhaustive()
    }
}

impl ProviderUpdate {
    // Applies the update to `provider`, which is then checked as a whole.
    pub fn apply(&self, provider: &mut Provider) -> Result<()> {
        if let Some(client_id) = &self.client_id {
            validate_field("client ID", client_id)?;
            provider.client_id.clone_from(client_id);
        }

        validate_secret(self.client_secret.as_deref())?;
        if self.client_secret.is_some() {
            provider.has_secret = true;
        }

        if let Some(scopes) = &self.scopes {
            provider.scopes.clone_from(scopes);
        }

        if let Some(claim) = &self.name_claim {
            provider.name_claim.clone_from(claim);
        }

        if let Some(claim) = &self.groups_claim {
            provider.groups_claim = (!claim.is_empty()).then(|| claim.clone());
        }

        if let Some(domains) = &self.domains {
            provider.domains.clone_from(domains);
        }

        if let Some(roots) = &self.roots {
            provider.roots = (!roots.is_empty()).then(|| roots.clone());
        }

        if let Some(ttl) = self.session_ttl_ms {
            provider.session_ttl_ms = ttl;
        }

        if let Some(browser) = self.browser {
            provider.browser = browser;
        }

        validate_settings(
            &provider.scopes,
            Some(&provider.name_claim),
            provider.groups_claim.as_deref(),
            &provider.domains,
            provider.roots.as_deref(),
            Some(provider.session_ttl_ms),
        )
    }
}

fn validate_issuer(issuer: &str) -> Result<()> {
    if !issuer.starts_with("https://") || issuer.len() > MAX_URL_BYTES || issuer.contains(' ') {
        return Err(Error::invalid(format!(
            "an issuer is an https URL of at most {MAX_URL_BYTES} bytes: {issuer}"
        )));
    }
    Ok(())
}

fn validate_field(what: &str, value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > MAX_FIELD_BYTES
        || value
            .chars()
            .any(|character| character.is_whitespace() || character.is_control())
    {
        return Err(Error::invalid(format!(
            "a {what} is 1 to {MAX_FIELD_BYTES} bytes without spaces"
        )));
    }
    Ok(())
}

fn validate_secret(secret: Option<&str>) -> Result<()> {
    if secret.is_some_and(|secret| secret.is_empty() || secret.len() > MAX_SECRET_BYTES) {
        return Err(Error::invalid(format!(
            "a client secret is 1 to {MAX_SECRET_BYTES} bytes"
        )));
    }
    Ok(())
}

fn validate_settings(
    scopes: &[String],
    name_claim: Option<&str>,
    groups_claim: Option<&str>,
    domains: &[String],
    roots: Option<&str>,
    session_ttl_ms: Option<u64>,
) -> Result<()> {
    if scopes.len() > MAX_SCOPES {
        return Err(Error::invalid(format!(
            "a provider asks for at most {MAX_SCOPES} scopes"
        )));
    }

    for scope in scopes {
        validate_field("scope", scope)?;
    }

    for claim in name_claim.into_iter().chain(groups_claim) {
        validate_field("claim", claim)?;
    }

    if domains.len() > MAX_DOMAINS {
        return Err(Error::invalid(format!(
            "a provider admits at most {MAX_DOMAINS} domains"
        )));
    }

    for domain in domains {
        validate_field("domain", domain)?;
        if domain.contains('@') {
            return Err(Error::invalid(format!(
                "a domain is the part after @, such as acme.example: {domain}"
            )));
        }
    }

    if roots.is_some_and(|roots| {
        len_u64(roots.len()) > MAX_ROOTS_BYTES || !roots.contains("-----BEGIN CERTIFICATE-----")
    }) {
        return Err(Error::invalid(format!(
            "roots are PEM certificates of at most {} KiB",
            MAX_ROOTS_BYTES / KIB
        )));
    }

    if session_ttl_ms.is_some_and(|ttl| !(MIN_SESSION_TTL_MS..=MAX_SESSION_TTL_MS).contains(&ttl)) {
        return Err(Error::invalid(format!(
            "a session lives between {} minutes and {} days",
            MIN_SESSION_TTL_MS / MINUTE_MS,
            MAX_SESSION_TTL_MS / DAY_MS
        )));
    }
    Ok(())
}

// A person signed in through a provider, as the bearer of a session acts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Session {
    pub id: SessionId,

    pub provider: OidcId,

    pub provider_name: String,

    // The provider's project, where the person is at home.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<ProjectId>,

    pub person: String,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub groups: Vec<String>,

    pub created_at: UnixMillis,

    pub expires_at: UnixMillis,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_at: Option<UnixMillis>,

    // The address the sign-in came from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer: Option<String>,

    // The OAuth client the person let act for them, and the resource it
    // asked for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant: Option<Grant>,

    // Until when the current access token works, when it ends before the
    // session; the client gets the next with its refresh token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_expires_at: Option<UnixMillis>,
}

impl Session {
    pub fn usable(&self, now: UnixMillis) -> bool {
        self.revoked_at.is_none() && now < self.expires_at
    }

    // Whether the session's current access token works at `now`.
    pub fn accessible(&self, now: UnixMillis) -> bool {
        self.usable(now) && self.access_expires_at.is_none_or(|expires| now < expires)
    }
}

// A sign-in through the provider of that name in `project`, or among the
// cluster's providers when the project is absent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SignInRequest {
    pub provider: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
}

// One line of a sign-in's streamed reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SignInLine {
    // What the person enters at the provider, and until when.
    Code {
        user_code: String,

        verification_uri: String,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        verification_uri_complete: Option<String>,

        expires_at: UnixMillis,
    },

    // The session, with its bearer, shown only here.
    Session {
        session: Box<Session>,

        bearer: String,
    },

    Failed {
        failure: Category,

        reason: String,
    },
}

// A key for the session's SSH certificate, as an OpenSSH public key line.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SshCertificateRequest {
    pub public_key: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::valid_name;

    fn spec() -> ProviderSpec {
        ProviderSpec {
            name: valid_name("okta"),
            issuer: "https://acme.okta.example".to_owned(),
            client_id: "0oa1".to_owned(),
            client_secret: None,
            scopes: vec!["groups".to_owned()],
            name_claim: None,
            groups_claim: Some("groups".to_owned()),
            domains: vec!["acme.example".to_owned()],
            roots: None,
            session_ttl_ms: None,
            browser: false,
        }
    }

    #[test]
    fn test_provider_specs_are_checked() {
        assert!(spec().validate().is_ok());
        let wrong = [
            ProviderSpec {
                issuer: "http://acme.okta.example".to_owned(),
                ..spec()
            },
            ProviderSpec {
                client_id: "a b".to_owned(),
                ..spec()
            },
            ProviderSpec {
                domains: vec!["@acme.example".to_owned()],
                ..spec()
            },
            ProviderSpec {
                roots: Some("not a certificate".to_owned()),
                ..spec()
            },
            ProviderSpec {
                session_ttl_ms: Some(8 * DAY_MS),
                ..spec()
            },
            ProviderSpec {
                client_secret: Some(String::new()),
                ..spec()
            },
        ];
        for spec in wrong {
            assert!(spec.validate().is_err(), "{spec:?}");
        }
    }

    #[test]
    fn test_sign_in_lines_carry_their_kind() {
        let line = SignInLine::Failed {
            failure: Category::PermissionDenied,
            reason: "no role".to_owned(),
        };
        let text = serde_json::to_string(&line).unwrap_or_default();
        assert_eq!(
            text,
            r#"{"kind":"failed","failure":"permission_denied","reason":"no role"}"#
        );
    }
}
