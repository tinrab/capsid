use std::{fmt, str::FromStr};

use capsid_protocol::named_enum;
use serde::{Deserialize, Serialize};

use crate::{
    InstanceId, NAME, NodeId, ProjectId, RequestId, TokenId, Validate,
    error::{Error, Result},
    time::UnixMillis,
};

const TOKEN_PREFIX: &str = "capsid_";

pub const DEFAULT_TOKEN_TTL_MS: u64 = 90 * 24 * 60 * 60 * 1000;

const MAX_TOKEN_TTL_MS: u64 = 365 * 24 * 60 * 60 * 1000;

pub const MAX_TOKENS: u64 = 4096;

pub const TOKEN_SECRET_BYTES: usize = 32;

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    pub enum Role {
        Viewer = "viewer",
        Member = "member",
        Admin = "admin",
    }
}

impl FromStr for Role {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::from_name(value).ok_or_else(|| Error::invalid("a role is viewer, member, or admin"))
    }
}

// What a route needs from its caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Permission {
    // Reads within the caller's project.
    Read,

    // Application output in the caller's project: logs, results, and exec
    // output, which often carry secrets.
    Output,

    // Changes within the caller's project.
    Write,

    // The project's tokens and activity.
    ProjectAdmin,

    // Projects, nodes, and everything outside projects.
    ClusterAdmin,

    // Daemons on this host only; never served on the network.
    Internal,
}

// A token's reach: one project with a role, or the whole cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Grant {
    Project { project: ProjectId, role: Role },

    Cluster,
}

impl Grant {
    pub fn allows(self, permission: Permission) -> bool {
        match (self, permission) {
            (_, Permission::Internal) => false,
            (Self::Cluster, _) => true,
            (Self::Project { .. }, Permission::ClusterAdmin) => false,
            (Self::Project { role, .. }, Permission::Read) => role >= Role::Viewer,
            (Self::Project { role, .. }, Permission::Output | Permission::Write) => {
                role >= Role::Member
            }
            (Self::Project { role, .. }, Permission::ProjectAdmin) => role >= Role::Admin,
        }
    }

    // A token minted with another never reaches further than it.
    pub fn within(self, parent: Self) -> bool {
        match (self, parent) {
            (_, Self::Cluster) => true,
            (Self::Cluster, Self::Project { .. }) => false,
            (
                Self::Project { project, role },
                Self::Project {
                    project: parent_project,
                    role: parent_role,
                },
            ) => project == parent_project && role <= parent_role,
        }
    }
}

// The bearer form `capsid_<id>_<secret>` split into its parts.
#[derive(Clone, PartialEq, Eq)]
pub struct Bearer {
    pub id: TokenId,

    pub secret: String,
}

impl fmt::Debug for Bearer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Bearer")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl Bearer {
    pub fn parse(value: &str) -> Result<Self> {
        let invalid = || Error::denied("invalid or expired token");
        let rest = value.strip_prefix(TOKEN_PREFIX).ok_or_else(invalid)?;
        let (id, secret) = rest.split_once('_').ok_or_else(invalid)?;
        let id = id.parse::<TokenId>().map_err(|_| invalid())?;
        if secret.is_empty()
            || secret.len() > 128
            || !secret
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
        {
            return Err(invalid());
        }
        Ok(Self {
            id,
            secret: secret.to_owned(),
        })
    }

    pub fn encode(&self) -> String {
        format!("{TOKEN_PREFIX}{}_{}", self.id.simple(), self.secret)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Token {
    pub id: TokenId,

    pub name: String,

    pub grant: Grant,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_name: Option<String>,

    pub created_at: UnixMillis,

    pub expires_at: UnixMillis,

    pub created_by: Principal,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_at: Option<UnixMillis>,
}

impl Token {
    pub fn usable(&self, now: UnixMillis) -> bool {
        self.revoked_at.is_none() && now < self.expires_at
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateTokenRequest {
    pub request_id: RequestId,

    pub name: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<Role>,

    pub ttl_ms: u64,
}

impl Validate for CreateTokenRequest {
    type Error = Error;

    fn validate(&self) -> Result<()> {
        NAME.validate(&self.name)?;
        if self.ttl_ms == 0 || self.ttl_ms > MAX_TOKEN_TTL_MS {
            return Err(Error::invalid(
                "a token lives between 1 millisecond and 365 days",
            ));
        }

        if self.project.is_some() != self.role.is_some() {
            return Err(Error::invalid(
                "a project token needs both a project and a role; a cluster admin token has neither",
            ));
        }
        Ok(())
    }
}

// A created token with its secret; the daemon returns it once.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Created {
    pub token: Token,

    pub bearer: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Principal {
    Root,

    Token { id: TokenId, name: String },

    Guest { instance: InstanceId },
}

impl fmt::Display for Principal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Root => formatter.write_str("root"),
            Self::Token { id, name } => write!(formatter, "token {name} ({id})"),
            Self::Guest { instance } => write!(formatter, "instance {instance}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Whoami {
    pub principal: Principal,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<Role>,

    pub cluster_admin: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<UnixMillis>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub controller: Option<NodeId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub api_endpoints: Vec<ApiEndpoint>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiEndpoint {
    pub node: NodeId,

    pub address: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_roles_grant_in_order_and_never_internal_routes() {
        let viewer = Grant::Project {
            project: ProjectId::new(),
            role: Role::Viewer,
        };
        assert!(viewer.allows(Permission::Read));
        assert!(!viewer.allows(Permission::Write));
        assert!(!viewer.allows(Permission::ClusterAdmin));
        assert!(Grant::Cluster.allows(Permission::ClusterAdmin));
        assert!(!Grant::Cluster.allows(Permission::Internal));
    }

    #[test]
    fn test_a_minted_token_stays_within_its_parent() {
        let project = ProjectId::new();
        let admin = Grant::Project {
            project,
            role: Role::Admin,
        };
        let member = Grant::Project {
            project,
            role: Role::Member,
        };
        let other = Grant::Project {
            project: ProjectId::new(),
            role: Role::Viewer,
        };
        assert!(member.within(admin));
        assert!(!admin.within(member));
        assert!(!other.within(admin));
        assert!(!Grant::Cluster.within(admin));
        assert!(admin.within(Grant::Cluster));
    }

    #[test]
    fn test_bearers_round_trip_and_reject_malformed_values() -> Result<()> {
        let bearer = Bearer {
            id: TokenId::new(),
            secret: "abc-DEF_123".into(),
        };
        assert_eq!(Bearer::parse(&bearer.encode())?, bearer);
        assert!(Bearer::parse("capsid_nothex_secret").is_err());
        assert!(Bearer::parse("token").is_err());
        assert!(Bearer::parse(&format!("capsid_{}_", TokenId::new().simple())).is_err());
        Ok(())
    }
}
