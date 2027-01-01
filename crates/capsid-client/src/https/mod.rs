use std::{
    fmt,
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use capsid_core::{io_category, len_u64, units::KIB};
use capsid_host::{secret::read_private, with_deadline};
use capsid_model::NodeId;
use serde::{Deserialize, Serialize};
use tokio::net::TcpStream;
use tokio_rustls::{
    TlsConnector,
    rustls::{ClientConfig, pki_types::ServerName},
};
use url::{Position, Url};
use zeroize::Zeroizing;

use crate::{Attachment, Error, Result};

const CREDENTIALS_VERSION: u32 = 1;

const MAX_CREDENTIALS_BYTES: u64 = 64 * KIB;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Server {
    pub node: NodeId,

    pub address: String,
}

// The provider a person signs in through with a device code, and the
// project that names it, absent for a provider of the cluster. Without a
// provider, the person signs in in a browser at the API's URL, through the
// cluster's providers or the project's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignIn {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
}

// What a remote client needs to reach a cluster's API: either the URL of the
// route to it at an edge, whose certificate the host's trusted roots check,
// or the CA that signs controller certificates with the controllers' API
// addresses; and a token. A sign-in file has no token, only the provider to
// sign in through; signing in adds the session's bearer.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Credentials {
    pub version: u32,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_certificate: Option<String>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub servers: Vec<Server>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sign_in: Option<SignIn>,
}

impl fmt::Debug for Credentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Credentials")
            .field("url", &self.url)
            .field("servers", &self.servers)
            .field("project", &self.project)
            .field("sign_in", &self.sign_in)
            .finish_non_exhaustive()
    }
}

impl Credentials {
    pub fn new(
        ca_certificate: String,
        servers: Vec<Server>,
        token: Option<String>,
        project: Option<String>,
    ) -> Self {
        Self {
            version: CREDENTIALS_VERSION,
            url: None,
            ca_certificate: Some(ca_certificate),
            servers,
            token,
            project,
            sign_in: None,
        }
    }

    // For the route to the API at `url`, such as https://capsid.example.
    pub fn at(url: String, token: Option<String>, project: Option<String>) -> Self {
        Self {
            version: CREDENTIALS_VERSION,
            url: Some(url),
            ca_certificate: None,
            servers: Vec::new(),
            token,
            project,
            sign_in: None,
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.version != CREDENTIALS_VERSION {
            return Err(Error::invalid(format!(
                "credentials version {} is not {CREDENTIALS_VERSION}",
                self.version
            )));
        }

        match (&self.url, &self.ca_certificate) {
            (Some(url), None) if self.servers.is_empty() => {
                Edge::parse(url)?;
            }
            (None, Some(_)) if !self.servers.is_empty() => {}
            _ => {
                return Err(Error::invalid(
                    "credentials name the API's URL, or its CA certificate and servers",
                ));
            }
        }

        if self.token.is_none() && self.sign_in.is_none() {
            return Err(Error::invalid(
                "credentials hold neither a token nor a provider to sign in through",
            ));
        }

        if self
            .sign_in
            .as_ref()
            .is_some_and(|sign_in| sign_in.provider.is_none() && self.url.is_none())
        {
            return Err(Error::invalid(
                "a sign-in in a browser needs the URL of the route to the API",
            ));
        }
        Ok(())
    }

    pub fn read(path: &Path) -> Result<Self> {
        let bytes = read_private(path, MAX_CREDENTIALS_BYTES).map_err(|error| {
            Error::failure(io_category(&error), format!("read {}", path.display()))
                .with_source(error)
        })?;
        Self::parse(path, &bytes)
    }

    fn parse(path: &Path, bytes: &[u8]) -> Result<Self> {
        let credentials: Self = serde_json::from_slice(bytes).map_err(|error| {
            Error::invalid(format!("{} is not a credentials file", path.display()))
                .with_source(error)
        })?;
        credentials.validate()?;
        Ok(credentials)
    }

    // A sign-in file, which holds no secret and so may be readable by anyone,
    // as a download from a wiki page is.
    pub fn read_sign_in(path: &Path) -> Result<Self> {
        let read = || -> io::Result<Vec<u8>> {
            let mut bytes = Vec::new();
            File::open(path)?
                .take(MAX_CREDENTIALS_BYTES + 1)
                .read_to_end(&mut bytes)?;
            Ok(bytes)
        };
        let bytes = read().map_err(|error| {
            Error::failure(io_category(&error), format!("read {}", path.display()))
                .with_source(error)
        })?;
        if len_u64(bytes.len()) > MAX_CREDENTIALS_BYTES {
            return Err(Error::invalid(format!("{} is too large", path.display())));
        }

        let credentials = Self::parse(path, &bytes)?;
        if credentials.token.is_some() || credentials.sign_in.is_none() {
            return Err(Error::invalid(format!(
                "{} is not a sign-in file: it holds a token, or no provider",
                path.display()
            )));
        }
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

// The route to the API at an edge.
#[derive(Debug, PartialEq, Eq)]
struct Edge {
    host: String,

    port: u16,

    // The host, with the port unless it's 443, as the edge names the API's
    // origin by it.
    authority: String,
}

impl Edge {
    fn parse(url: &str) -> Result<Self> {
        let invalid = || {
            Error::invalid(format!(
                "{url} is not the URL of an API, such as https://capsid.example"
            ))
        };
        let parsed = Url::parse(url).map_err(|error| invalid().with_source(error))?;
        if parsed.scheme() != "https"
            || !parsed.username().is_empty()
            || parsed.password().is_some()
            || !matches!(parsed.path(), "" | "/")
            || parsed.query().is_some()
            || parsed.fragment().is_some()
        {
            return Err(invalid());
        }

        let host = parsed.host_str().ok_or_else(invalid)?.to_owned();
        let port = parsed.port_or_known_default().ok_or_else(invalid)?;
        let authority = parsed[Position::BeforeHost..Position::AfterPort].to_owned();
        Ok(Self {
            host,
            port,
            authority,
        })
    }
}

// The network API of a cluster: its controllers, or the route to it.
pub(crate) struct Https {
    edge: Option<Edge>,

    servers: Vec<Server>,

    config: Arc<ClientConfig>,

    token: Option<Zeroizing<String>>,

    current: AtomicUsize,
}

impl Https {
    pub(crate) fn create(credentials: &Credentials) -> Result<Self> {
        credentials.validate()?;
        let edge = credentials.url.as_deref().map(Edge::parse).transpose()?;
        let config = match &credentials.ca_certificate {
            Some(ca) => capsid_identity::api_client(ca).map_err(|error| {
                Error::invalid("credentials hold an invalid CA certificate").with_source(error)
            })?,
            None => capsid_identity::public_client().map_err(|error| {
                Error::failure(error.category(), "the host's trusted TLS roots").with_source(error)
            })?,
        };
        Ok(Self {
            edge,
            servers: credentials.servers.clone(),
            config: Arc::new(config),
            token: credentials.token.clone().map(Zeroizing::new),
            current: AtomicUsize::new(0),
        })
    }

    pub(crate) fn token(&self) -> Option<&str> {
        self.token.as_deref().map(String::as_str)
    }

    // The name an edge finds the route to the API by.
    pub(crate) fn authority(&self) -> Option<&str> {
        self.edge.as_ref().map(|edge| edge.authority.as_str())
    }

    // A request may try each controller once, or the edge once.
    pub(crate) fn attempts(&self) -> usize {
        self.servers.len().max(1)
    }

    // After a follower refused a request: moves to the leader it named when
    // the credentials list that node, otherwise to the next controller. The
    // client keeps using that controller for its later requests.
    pub(crate) fn follow(&self, leader: Option<NodeId>) {
        if self.servers.is_empty() {
            return;
        }

        let next = leader
            .and_then(|node| self.servers.iter().position(|server| server.node == node))
            .unwrap_or_else(|| (self.current.load(Ordering::Relaxed) + 1) % self.servers.len());
        self.current.store(next, Ordering::Relaxed);
    }

    // Connects to the current controller, or the next one that answers.
    pub(crate) async fn connect(&self) -> Result<Attachment> {
        if let Some(edge) = &self.edge {
            return self.connect_edge(edge).await;
        }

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

    async fn connect_edge(&self, edge: &Edge) -> Result<Attachment> {
        let name = ServerName::try_from(edge.host.clone())
            .map_err(|error| Error::invalid("invalid API host").with_source(error))?;
        let address = format!("{}:{}", edge.host, edge.port);
        self.dial(&address, name, &edge.host).await
    }

    async fn connect_to(&self, server: &Server) -> Result<Attachment> {
        let name = ServerName::try_from(capsid_identity::controller_name(server.node))
            .map_err(|error| Error::invalid("invalid controller name").with_source(error))?;
        let claimed = format!("controller {}", server.node);
        self.dial(&server.address, name, &claimed).await
    }

    // Connects to `address`, then checks over TLS that it is the server
    // `name` names.
    async fn dial(
        &self,
        address: &str,
        name: ServerName<'static>,
        claimed: &str,
    ) -> Result<Attachment> {
        let stream = with_deadline(
            CONNECT_TIMEOUT,
            &format!("connect to {address}"),
            TcpStream::connect(address),
        )
        .await?
        .map_err(|error| {
            Error::failure(io_category(&error), format!("connect to {address}")).with_source(error)
        })?;
        let stream = with_deadline(
            CONNECT_TIMEOUT,
            &format!("TLS with {address}"),
            TlsConnector::from(Arc::clone(&self.config)).connect(name, stream),
        )
        .await?
        .map_err(|error| {
            Error::denied(format!("{address} did not prove it is {claimed}")).with_source(error)
        })?;
        Ok(Box::new(stream))
    }
}

#[cfg(test)]
mod tests;
