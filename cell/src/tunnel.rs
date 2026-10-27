//! Standalone, private HTTP publication over connector-initiated connections.
//!
//! Relay ownership is independent of cluster enrollment. Destinations are selected
//! by the credential holder and dialed only on that connector's machine.

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::{
    io,
    net::SocketAddr,
    num::NonZeroU16,
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

mod connector;
mod registry;
mod relay;
mod traffic;
mod transport;
mod visitor;

pub use connector::{Connector, Destination};
pub use relay::{Relay, Tls};

/// Standalone HTTP upgrade and durable registry format version.
pub const VERSION: u32 = 1;
const PROTOCOL: &str = "cell-tunnel-v1";
const DEADLINE: Duration = Duration::from_secs(10);
const CONTROL_LIMIT: usize = 16 * 1024;

/// Operator-issued authority for exactly one owned hostname. Keep this file private.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Credential {
    /// Standalone protocol version.
    pub version: u32,
    /// Stable route and connector identity.
    pub id: Uuid,
    /// Operator-selected owner.
    pub owner: String,
    /// Exact hostname this credential may publish.
    pub hostname: String,
    token: String,
}

impl Credential {
    /// Read a bounded, owned, mode-0600 credential file without following symlinks.
    pub fn read(path: &Path) -> io::Result<Self> {
        let value: Self = crate::cluster::private_read(path)?;
        if value.version != VERSION || value.token.len() != 64 {
            return Err(invalid("unsupported or invalid tunnel credential"));
        }
        Ok(value)
    }
}

/// Independently issued visitor access secret, never sent to the application.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VisitorCredential {
    /// Stable route identity.
    pub id: Uuid,
    /// Paste this value into the route's login form or X-Cell-Tunnel-Access header.
    pub access: String,
}

/// Fixed upstream selection recorded on the relay at the first registration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Target {
    /// Address resolved and dialed by the invoking connector.
    Local {
        /// Host and TCP port, without a URL scheme.
        address: String,
    },
    /// Authorized attachment through an explicitly selected Cell daemon context.
    Instance {
        /// Stable instance identity; each connection authorizes the current attempt.
        instance: crate::domain::InstanceId,
        /// Declared guest TCP port.
        port: NonZeroU16,
        /// Human-readable daemon selection, independent of relay selection.
        context: String,
    },
}

impl Target {
    fn validate(&self) -> io::Result<()> {
        match self {
            Self::Local { address } => {
                let uri = url::Url::parse(&format!("http://{address}"))
                    .map_err(|_| invalid("local destination requires HOST:PORT"))?;
                let port = address
                    .parse::<axum::http::uri::Authority>()
                    .ok()
                    .and_then(|authority| authority.port_u16());
                if uri.host_str().is_none()
                    || !port.is_some_and(|port| port > 0)
                    || uri.path() != "/"
                    || !uri.username().is_empty()
                    || uri.password().is_some()
                    || uri.query().is_some()
                    || uri.fragment().is_some()
                    || address.len() > 255
                {
                    return Err(invalid("local destination requires HOST:PORT"));
                }
            }
            Self::Instance { context, .. } if context.is_empty() || context.len() > 1024 => {
                return Err(invalid(
                    "instance destination requires an explicit Cell context",
                ));
            }
            Self::Instance { .. } => {}
        }
        Ok(())
    }
}

/// Durable desired state plus this relay process's current connection observations.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Status {
    /// Stable route identity.
    pub id: Uuid,
    /// Owner assigned by the relay operator.
    pub owner: String,
    /// Optional display name.
    pub name: Option<String>,
    /// Application hostname.
    pub hostname: String,
    /// URL advertised by the relay, including its application listener port.
    pub endpoint: String,
    /// Upstream registered by the connector; absent before first registration.
    pub destination: Option<Target>,
    /// Whether anonymous visitors are allowed. New routes are private.
    pub public: bool,
    /// Whether new sessions are permitted.
    pub enabled: bool,
    /// Whether the operator revoked the connector credential.
    pub revoked: bool,
    /// Whether an acknowledged connector session is live.
    pub connected: bool,
    /// Currently forwarding application streams.
    pub active_streams: u64,
    /// Bytes sent toward the application, including HTTP framing.
    pub bytes_to_upstream: u64,
    /// Bytes received from the application, including HTTP framing.
    pub bytes_from_upstream: u64,
    /// Last operational failure, without credentials or application payloads.
    pub last_error: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Register {
    version: u32,
    incarnation: Uuid,
    target: Target,
    public: bool,
    name: Option<String>,
}

/// Reserve one hostname and issue separate connector and visitor credentials.
/// The caller must publish both returned files privately and avoid logging them.
pub fn issue(
    root: &Path,
    owner: &str,
    hostname: &str,
) -> io::Result<(Credential, VisitorCredential)> {
    hostname_valid(hostname)?;
    if owner.is_empty() || owner.len() > 128 || owner.chars().any(char::is_control) {
        return Err(invalid("owner must be 1..128 printable characters"));
    }
    let credential = Credential {
        version: VERSION,
        id: Uuid::new_v4(),
        owner: owner.into(),
        hostname: hostname.into(),
        token: token()?,
    };
    let visitor = VisitorCredential {
        id: credential.id,
        access: token()?,
    };
    registry::Registry::open(root)?.issue(&credential, &visitor)?;
    Ok((credential, visitor))
}

/// Revoke a connector locally. A running relay closes its session within one second.
pub fn revoke(root: &Path, id: Uuid) -> io::Result<()> {
    registry::Registry::open(root)?.revoke(id)
}

fn hostname_valid(host: &str) -> io::Result<()> {
    if host.is_empty()
        || host.len() > 253
        || host != host.to_ascii_lowercase()
        || !host.split('.').all(|part| {
            !part.is_empty()
                && part.len() <= 63
                && !part.starts_with('-')
                && !part.ends_with('-')
                && part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
        })
    {
        return Err(invalid("hostname must be an exact lowercase DNS name"));
    }
    Ok(())
}

fn token() -> io::Result<String> {
    let mut bytes = [0; 32];
    aws_lc_rs::rand::fill(&mut bytes)
        .map_err(|_| io::Error::other("credential generation failed"))?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}
fn digest(value: &str) -> String {
    format!("{:x}", Sha256::digest(value.as_bytes()))
}
fn now() -> io::Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)?
        .as_secs())
}
fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "tunnel credential rejected",
    )
}

fn loopback(address: SocketAddr) -> io::Result<()> {
    if !address.ip().is_loopback() {
        return Err(invalid(
            "plaintext tunnel listeners require a loopback address",
        ));
    }
    Ok(())
}
