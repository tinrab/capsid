use std::{
    fmt,
    fs::OpenOptions,
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use capsid_core::io_category;
use capsid_host::{secret::read_private, with_deadline};
use capsid_model::{NodeId, time::UnixMillis};
use serde::{Deserialize, Serialize};
use tokio::net::TcpStream;
use tokio_rustls::{
    TlsConnector,
    rustls::{ClientConfig, pki_types::ServerName},
};
use zeroize::Zeroizing;

use crate::{Attachment, Error, Result};

const CREDENTIALS_VERSION: u32 = 1;

const MAX_CREDENTIALS_BYTES: u64 = 64 * 1024;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Server {
    pub node: NodeId,

    pub address: String,
}

// The provider a person signs in through, and the project that names it,
// absent for a provider of the cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignIn {
    pub provider: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
}

// What a remote client needs to reach a cluster's network API: the CA that
// signs controller certificates, the controllers' API addresses, and a token.
// A sign-in file has no token, only the provider to sign in through; signing
// in adds the session's bearer and when it expires.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Credentials {
    pub version: u32,

    pub ca_certificate: String,

    pub servers: Vec<Server>,

    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub token: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sign_in: Option<SignIn>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<UnixMillis>,
}

impl fmt::Debug for Credentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Credentials")
            .field("servers", &self.servers)
            .field("project", &self.project)
            .field("sign_in", &self.sign_in)
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}

impl Credentials {
    pub fn new(
        ca_certificate: String,
        servers: Vec<Server>,
        token: String,
        project: Option<String>,
    ) -> Self {
        Self {
            version: CREDENTIALS_VERSION,
            ca_certificate,
            servers,
            token,
            project,
            sign_in: None,
            expires_at: None,
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.version != CREDENTIALS_VERSION {
            return Err(Error::invalid(format!(
                "credentials version {} is not {CREDENTIALS_VERSION}",
                self.version
            )));
        }

        if self.servers.is_empty() {
            return Err(Error::invalid("credentials name no API server"));
        }

        if self.token.is_empty() && self.sign_in.is_none() {
            return Err(Error::invalid(
                "credentials hold neither a token nor a provider to sign in through",
            ));
        }
        Ok(())
    }

    pub fn read(path: &Path) -> Result<Self> {
        let bytes = read_private(path, MAX_CREDENTIALS_BYTES).map_err(|error| {
            Error::failure(error.category(), format!("read {}", path.display())).with_source(error)
        })?;
        let credentials: Self = serde_json::from_slice(&bytes)?;
        credentials.validate()?;
        Ok(credentials)
    }

    // Writes a new file that only its owner can read.
    pub fn write(&self, path: &Path) -> Result<()> {
        let bytes = Zeroizing::new(serde_json::to_vec_pretty(self)?);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .map_err(|error| {
                Error::failure(io_category(&error), format!("create {}", path.display()))
                    .with_source(error)
            })?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        Ok(())
    }
}

// The network API of a cluster's controllers.
pub(crate) struct Https {
    servers: Vec<Server>,
    config: Arc<ClientConfig>,
    token: Zeroizing<String>,
    current: AtomicUsize,
}

impl Https {
    pub(crate) fn create(credentials: &Credentials) -> Result<Self> {
        credentials.validate()?;
        let config = capsid_identity::api_client(&credentials.ca_certificate).map_err(|error| {
            Error::invalid("credentials hold an invalid CA certificate").with_source(error)
        })?;
        Ok(Self {
            servers: credentials.servers.clone(),
            config: Arc::new(config),
            token: Zeroizing::new(credentials.token.clone()),
            current: AtomicUsize::new(0),
        })
    }

    pub(crate) fn token(&self) -> &str {
        &self.token
    }

    pub(crate) fn servers(&self) -> usize {
        self.servers.len()
    }

    // After a follower refused a request: moves to the leader it named when
    // the credentials list that node, otherwise to the next controller. The
    // client keeps using that controller for its later requests.
    pub(crate) fn follow(&self, leader: Option<NodeId>) {
        let next = leader
            .and_then(|node| self.servers.iter().position(|server| server.node == node))
            .unwrap_or_else(|| (self.current.load(Ordering::Relaxed) + 1) % self.servers.len());
        self.current.store(next, Ordering::Relaxed);
    }

    // Connects to the current controller, or the next one that answers.
    pub(crate) async fn connect(&self) -> Result<Attachment> {
        let first = self.current.load(Ordering::Relaxed);
        let mut failure = None;
        for offset in 0..self.servers.len() {
            let index = (first + offset) % self.servers.len();
            match self.connect_to(&self.servers[index]).await {
                Ok(stream) => {
                    self.current.store(index, Ordering::Relaxed);
                    return Ok(stream);
                }
                Err(error) => failure = Some(error),
            }
        }
        Err(failure.unwrap_or_else(|| Error::invalid("credentials name no API server")))
    }

    async fn connect_to(&self, server: &Server) -> Result<Attachment> {
        let name = ServerName::try_from(capsid_identity::controller_name(server.node))
            .map_err(|error| Error::invalid("invalid controller name").with_source(error))?;
        let stream = with_deadline(
            CONNECT_TIMEOUT,
            &format!("connect to {}", server.address),
            TcpStream::connect(&server.address),
        )
        .await?
        .map_err(|error| {
            Error::failure(
                io_category(&error),
                format!("connect to {}", server.address),
            )
            .with_source(error)
        })?;
        let stream = with_deadline(
            CONNECT_TIMEOUT,
            &format!("TLS with {}", server.address),
            TlsConnector::from(Arc::clone(&self.config)).connect(name, stream),
        )
        .await?
        .map_err(|error| {
            Error::denied(format!(
                "{} did not prove it is controller {}",
                server.address, server.node
            ))
            .with_source(error)
        })?;
        Ok(Box::new(stream))
    }
}

#[cfg(test)]
mod tests;
