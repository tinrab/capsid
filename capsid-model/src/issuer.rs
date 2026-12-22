use std::{collections::BTreeSet, fmt};

use capsid_core::{
    named_enum,
    units::{DAY_MS, HOUR_MS, MINUTE_MS},
};
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::{
    AttemptId, CredentialId, InstanceId, IssuerId, NAME, ProjectId, SECRET_NAME, Validate,
    error::{Error, Result},
    time::UnixMillis,
};

pub const MAX_ISSUERS: u64 = 32;

const MAX_ROLES: usize = 8;

const MAX_ROLE_BYTES: usize = 63;

pub const DEFAULT_LEASE_MS: u64 = HOUR_MS;

const MIN_LEASE_MS: u64 = 5 * MINUTE_MS;

const MAX_LEASE_MS: u64 = DAY_MS;

pub const DEFAULT_MAX_LIVE: u16 = 100;

const MAX_LIVE: u16 = 1000;

const POSTGRES_PORT: u16 = 5432;

// How an issuer creates a credential for each attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum IssuerSpec {
    Postgres(PostgresIssuer),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PostgresIssuer {
    // A secret of the project whose value is the URL of a role with
    // CREATEROLE: `postgres://USER:PASSWORD@HOST:PORT/DATABASE`.
    pub admin_secret: String,

    // Existing roles each issued user joins, which hold its grants.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub roles: Vec<String>,

    // How long an issued user is valid unless the controller renews it.
    #[serde(default = "default_lease_ms")]
    pub lease_ms: u64,

    // The most users the issuer has at once.
    #[serde(default = "default_max_live")]
    pub max_live: u16,

    // The HOST:PORT guests reach the database at, for the URL they get, when
    // it differs from the admin URL's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub guest_address: Option<String>,
}

fn default_lease_ms() -> u64 {
    DEFAULT_LEASE_MS
}

fn default_max_live() -> u16 {
    DEFAULT_MAX_LIVE
}

impl IssuerSpec {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Postgres(_) => "postgres",
        }
    }

    pub fn guest_address(&self) -> Option<&str> {
        let Self::Postgres(postgres) = self;
        postgres.guest_address.as_deref()
    }

    pub fn admin_secret(&self) -> &str {
        let Self::Postgres(postgres) = self;
        &postgres.admin_secret
    }

    pub fn lease_ms(&self) -> u64 {
        let Self::Postgres(postgres) = self;
        postgres.lease_ms
    }

    pub fn max_live(&self) -> u16 {
        let Self::Postgres(postgres) = self;
        postgres.max_live
    }

    pub fn roles(&self) -> &[String] {
        let Self::Postgres(postgres) = self;
        &postgres.roles
    }
}

impl Validate for IssuerSpec {
    fn validate(&self) -> Result<()> {
        let Self::Postgres(postgres) = self;
        SECRET_NAME.validate(&postgres.admin_secret)?;
        if postgres.roles.len() > MAX_ROLES
            || postgres.roles.iter().any(|role| {
                role.is_empty()
                    || role.len() > MAX_ROLE_BYTES
                    || !role
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
            })
            || postgres.roles.iter().collect::<BTreeSet<_>>().len() != postgres.roles.len()
        {
            return Err(Error::invalid(
                "an issuer takes at most 8 distinct roles of up to 63 letters, digits, '_', or '-'",
            ));
        }

        if !(MIN_LEASE_MS..=MAX_LEASE_MS).contains(&postgres.lease_ms) {
            return Err(Error::invalid(
                "an issuer's lease_ms is 300000 to 86400000 (5 minutes to a day)",
            ));
        }

        if !(1..=MAX_LIVE).contains(&postgres.max_live) {
            return Err(Error::invalid("an issuer's max_live is 1 to 1000"));
        }

        if let Some(address) = &postgres.guest_address {
            split_address(address)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Issuer {
    pub id: IssuerId,

    pub project: ProjectId,

    pub name: String,

    pub spec: IssuerSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PutIssuer {
    pub spec: IssuerSpec,
}

pub fn validate_issuer_name(name: &str) -> Result<()> {
    Ok(NAME.validate(name)?)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct IssuerInspection {
    pub issuer: Issuer,

    // Users that exist or may exist in the database: issued, or not yet
    // revoked.
    pub live: u64,

    // The credentials not yet revoked, newest first.
    pub credentials: Vec<Credential>,
}

// A user an issuer creates for one attempt and binding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Credential {
    pub id: CredentialId,

    pub project: ProjectId,

    pub issuer: IssuerId,

    pub issuer_name: String,

    pub instance: InstanceId,

    pub attempt: AttemptId,

    // The spec's name for it.
    pub binding: String,

    pub username: String,

    pub lease_ms: u64,

    pub created: UnixMillis,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_until: Option<UnixMillis>,

    // When the user was dropped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked: Option<UnixMillis>,

    pub state: CredentialState,

    // Failed tries of the current operation, and when the next one is due.
    #[serde(default, skip_serializing_if = "capsid_core::is_default")]
    pub failures: u32,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_at: Option<UnixMillis>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl Credential {
    // The database name for the credential's user; it holds no tenant input.
    pub fn username(id: CredentialId) -> String {
        let simple = id.as_uuid().simple().to_string();
        format!("capsid_{}", &simple[..20])
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum CredentialState {
        // Created in the store; the user may not exist yet.
        Issuing = "issuing",
        Issued = "issued",
        // The attempt ended; the user is being dropped.
        Revoking = "revoking",
        Revoked = "revoked",
    }
}

// A PostgreSQL connection URL, `postgres://USER:PASSWORD@HOST:PORT/DATABASE`
// with optional query parameters.
#[derive(Clone)]
pub struct PostgresUrl(Url);

impl PostgresUrl {
    pub fn parse(value: &str) -> Result<Self> {
        let invalid = || {
            Error::invalid(
                "an issuer's admin secret is a URL such as postgres://USER:PASSWORD@HOST:5432/DATABASE",
            )
        };
        let url = Url::parse(value).map_err(|_| invalid())?;
        if !matches!(url.scheme(), "postgres" | "postgresql")
            || url.username().is_empty()
            || url.password().is_none()
            || url.host_str().is_none_or(str::is_empty)
            || url.path().trim_start_matches('/').is_empty()
            || url.fragment().is_some()
        {
            return Err(invalid());
        }
        Ok(Self(url))
    }

    pub fn host(&self) -> &str {
        self.0.host_str().unwrap_or_default()
    }

    pub fn port(&self) -> u16 {
        self.0.port().unwrap_or(POSTGRES_PORT)
    }

    pub fn user(&self) -> String {
        decode(self.0.username())
    }

    pub fn password(&self) -> String {
        decode(self.0.password().unwrap_or_default())
    }

    pub fn database(&self) -> String {
        decode(self.0.path().trim_start_matches('/'))
    }

    // The same database logging in as `user`, at `address` instead of the
    // admin URL's host and port when one is given.
    pub fn with_login(&self, user: &str, password: &str, address: Option<&str>) -> Result<String> {
        let mut url = self.0.clone();
        url.set_username(user)
            .and_then(|()| url.set_password(Some(password)))
            .map_err(|()| Error::invalid("the admin URL takes no login"))?;
        if let Some(address) = address {
            let (host, port) = split_address(address)?;
            url.set_host(Some(host)).map_err(|_| invalid_address())?;
            url.set_port(Some(port)).map_err(|()| invalid_address())?;
        }
        Ok(url.into())
    }
}

// The URL holds a password, so its `Debug` names only the server.
impl fmt::Debug for PostgresUrl {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PostgresUrl")
            .field("host", &self.host())
            .field("port", &self.port())
            .finish_non_exhaustive()
    }
}

fn split_address(address: &str) -> Result<(&str, u16)> {
    let (host, port) = address.rsplit_once(':').ok_or_else(invalid_address)?;
    let port = port
        .parse()
        .ok()
        .filter(|port| *port > 0)
        .ok_or_else(invalid_address)?;
    if host.is_empty() || host.contains(|c: char| c.is_whitespace() || "/@?#".contains(c)) {
        return Err(invalid_address());
    }
    Ok((host, port))
}

fn invalid_address() -> Error {
    Error::invalid("an issuer's guest_address is HOST:PORT")
}

fn decode(value: &str) -> String {
    percent_decode_str(value).decode_utf8_lossy().into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_admin_urls_need_a_login_host_and_database() -> Result<()> {
        let url =
            PostgresUrl::parse("postgres://admin:p%40ss@db.example:6432/orders?sslmode=disable")?;
        assert_eq!(
            (
                url.user(),
                url.password(),
                url.host(),
                url.port(),
                url.database()
            ),
            (
                "admin".to_owned(),
                "p@ss".to_owned(),
                "db.example",
                6432,
                "orders".to_owned()
            )
        );
        assert_eq!(
            url.with_login("capsid_ab", "secret", None)?,
            "postgres://capsid_ab:secret@db.example:6432/orders?sslmode=disable"
        );
        assert_eq!(
            url.with_login("capsid_ab", "secret", Some("db.internal:5432"))?,
            "postgres://capsid_ab:secret@db.internal:5432/orders?sslmode=disable"
        );
        assert_eq!(PostgresUrl::parse("postgresql://a:b@db/x")?.port(), 5432);
        for invalid in [
            "mysql://a:b@db/x",
            "postgres://a@db/x",
            "postgres://a:b@db/",
            "postgres://a:b@/x",
            "not a url",
        ] {
            assert!(PostgresUrl::parse(invalid).is_err(), "{invalid}");
        }
        Ok(())
    }

    #[test]
    fn test_issuer_specs_bound_roles_leases_and_users() {
        let spec = |roles: &[&str], lease_ms, max_live| {
            IssuerSpec::Postgres(PostgresIssuer {
                admin_secret: "orders-admin".into(),
                roles: roles.iter().map(|role| (*role).to_owned()).collect(),
                lease_ms,
                max_live,
                guest_address: None,
            })
        };
        assert!(
            spec(&["readers", "app-write"], DEFAULT_LEASE_MS, 10)
                .validate()
                .is_ok()
        );
        assert!(
            spec(&["drop table"], DEFAULT_LEASE_MS, 10)
                .validate()
                .is_err()
        );
        assert!(spec(&["a", "a"], DEFAULT_LEASE_MS, 10).validate().is_err());
        assert!(spec(&[], 1_000, 10).validate().is_err());
        assert!(spec(&[], DEFAULT_LEASE_MS, 0).validate().is_err());
        let username = Credential::username(CredentialId::new());
        assert!(username.starts_with("capsid_") && username.len() == 27);
    }
}
