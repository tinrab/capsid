//! Foreground connector, fixed upstream selection, reconnect, and route controls.

use super::{
    Credential, PROTOCOL, Register, Status, Target, VERSION, invalid,
    transport::{self, Remote},
};
use crate::cluster::outbound::multiplex;
use axum::{
    body::Body,
    http::{Method, Request, StatusCode, header},
};
use hyper_util::rt::TokioIo;
use std::{io, sync::Arc};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpStream,
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

/// Explicit connector-side destination. Visitors cannot supply or replace it.
pub enum Destination {
    /// Local address, resolved by this process when each stream arrives.
    Local(String),
    /// A selected Cell client and immutable instance identity with declared port.
    Instance {
        /// Authorized API transport for the invoking Cell context.
        client: Arc<crate::client::Client>,
        /// Registered target identity and context label.
        target: Target,
    },
}
impl Destination {
    fn target(&self) -> io::Result<Target> {
        match self {
            Self::Local(address) => {
                let target = Target::Local {
                    address: address.clone(),
                };
                target.validate()?;
                Ok(target)
            }
            Self::Instance { target, .. } if matches!(target, Target::Instance { .. }) => {
                Ok(target.clone())
            }
            Self::Instance { .. } => Err(invalid(
                "instance destination requires a Cell instance target",
            )),
        }
    }
    async fn connect(&self) -> io::Result<transport::Socket> {
        transport::deadline(async {
            match self {
                Self::Local(address) => {
                    let socket = TcpStream::connect(address).await?;
                    transport::configure(&socket)?;
                    Ok(Box::new(socket) as transport::Socket)
                }
                Self::Instance {
                    client,
                    target: Target::Instance { instance, port, .. },
                } => client.attach_tcp(*instance, *port).await,
                Self::Instance { .. } => Err(invalid("invalid instance target")),
            }
        })
        .await
    }
}

/// A route-scoped client for publication and its management commands.
pub struct Connector {
    remote: Remote,
    credential: Credential,
}
impl Connector {
    /// Select the connector listener and independently read its route credential.
    pub fn new(
        relay: &str,
        ca: Option<&std::path::Path>,
        insecure_loopback: bool,
        credential: Credential,
    ) -> io::Result<Self> {
        Ok(Self {
            remote: Remote::new(relay, ca, insecure_loopback)?,
            credential,
        })
    }
    fn request(&self, method: Method, path: &str) -> io::Result<Request<Body>> {
        Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, self.remote.host())
            .header(
                header::AUTHORIZATION,
                format!("Bearer {}", self.credential.token),
            )
            .body(Body::empty())
            .map_err(io::Error::other)
    }
    /// List only the route authorized by this credential.
    pub async fn list(&self) -> io::Result<Vec<Status>> {
        self.control(Method::GET, "/v1/tunnels").await
    }
    /// Inspect this route's durable desired state and current relay observations.
    pub async fn inspect(&self) -> io::Result<Status> {
        self.control(Method::GET, "/v1/tunnel").await
    }
    /// Stop the route and close its streams, leaving the upstream application alive.
    pub async fn stop(&self) -> io::Result<Status> {
        self.control(Method::DELETE, "/v1/tunnel").await
    }
    async fn control<T: serde::de::DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
    ) -> io::Result<T> {
        let (response, mut tasks) = self.remote.exchange(self.request(method, path)?).await?;
        let status = response.status();
        let bytes = transport::body(response.into_body()).await?;
        tasks.shutdown().await;
        accepted(status)?;
        serde_json::from_slice(&bytes).map_err(|_| invalid("invalid tunnel control response"))
    }
    /// Register, await acknowledgement, forward streams, and reconnect with bounded backoff.
    /// Interrupted application requests are never replayed.
    pub async fn run(
        &self,
        destination: Destination,
        public: bool,
        name: Option<String>,
        stop: CancellationToken,
    ) -> io::Result<()> {
        let register = Register {
            version: VERSION,
            incarnation: uuid::Uuid::new_v4(),
            target: destination.target()?,
            public,
            name,
        };
        let destination = Arc::new(destination);
        let mut backoff = 1;
        loop {
            if stop.is_cancelled() {
                return Ok(());
            }
            let result = self
                .session(Arc::clone(&destination), &register, stop.child_token())
                .await;
            match result {
                Ok(()) if stop.is_cancelled() => return Ok(()),
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::PermissionDenied
                            | io::ErrorKind::AlreadyExists
                            | io::ErrorKind::InvalidInput
                    ) =>
                {
                    return Err(error);
                }
                _ => eprintln!(
                    "Tunnel {} disconnected; reconnecting in {backoff}s",
                    self.credential.id
                ),
            }
            tokio::select! { _ = stop.cancelled() => return Ok(()), _ = tokio::time::sleep(std::time::Duration::from_secs(backoff)) => {} }
            backoff = (backoff * 2).min(16);
        }
    }
    async fn session(
        &self,
        destination: Arc<Destination>,
        register: &Register,
        stop: CancellationToken,
    ) -> io::Result<()> {
        let mut request = self.request(Method::POST, "/v1/connect")?;
        request.headers_mut().insert(
            header::CONNECTION,
            header::HeaderValue::from_static("upgrade"),
        );
        request
            .headers_mut()
            .insert(header::UPGRADE, header::HeaderValue::from_static(PROTOCOL));
        request.headers_mut().insert(
            "x-cell-tunnel-registration",
            header::HeaderValue::from_str(
                &serde_json::to_string(register).map_err(io::Error::other)?,
            )
            .map_err(io::Error::other)?,
        );
        let (mut response, mut http_tasks) = self.remote.exchange(request).await?;
        if response.status() != StatusCode::SWITCHING_PROTOCOLS {
            let status = response.status();
            http_tasks.shutdown().await;
            accepted(status)?;
            return Err(invalid("relay did not acknowledge the tunnel upgrade"));
        }
        if !response
            .headers()
            .get(header::UPGRADE)
            .is_some_and(|value| value == PROTOCOL)
        {
            http_tasks.shutdown().await;
            return Err(invalid("unsupported relay tunnel protocol"));
        }
        let upgraded = transport::deadline(async {
            hyper::upgrade::on(&mut response)
                .await
                .map_err(io::Error::other)
        })
        .await;
        http_tasks.shutdown().await;
        let mut socket = TokioIo::new(upgraded?);
        let acknowledged: Status = transport::read_control(&mut socket).await?;
        if acknowledged.id != self.credential.id
            || acknowledged.hostname != self.credential.hostname
            || !acknowledged.connected
        {
            return Err(invalid("relay acknowledged a different or inactive route"));
        }
        eprintln!(
            "Tunnel {} ready: {} ({})",
            acknowledged.id,
            acknowledged.endpoint,
            if acknowledged.public {
                "public"
            } else {
                "private; sign in with the visitor credential"
            }
        );
        let (_handle, mut streams, driver) = multiplex::channel();
        let driver = driver.run(socket, yamux::Mode::Client);
        tokio::pin!(driver);
        let mut tasks: JoinSet<io::Result<()>> = JoinSet::new();
        let result = loop {
            tokio::select! {
                _ = stop.cancelled() => break Ok(()),
                result = &mut driver => break result,
                Some(result) = tasks.join_next(), if !tasks.is_empty() => {
                    match result {
                        Ok(Ok(())) => {},
                        Ok(Err(error)) => eprintln!("Tunnel upstream stream ended: {:?}", error.kind()),
                        Err(_) => eprintln!("Tunnel upstream task failed"),
                    }
                }
                stream = streams.recv() => {
                    let Some(mut stream) = stream else { break Err(io::ErrorKind::ConnectionReset.into()); };
                    // Every task owns a bounded multiplex stream permit.
                    let destination = Arc::clone(&destination);
                    tasks.spawn(async move {
                        transport::deadline(async {
                            if stream.read_u8().await? != 0 { return Err(invalid("invalid application stream preface")); }
                            Ok(())
                        }).await?;
                        match destination.connect().await {
                            Ok(mut upstream) => {
                                stream.write_u8(0).await?;
                                stream.flush().await?;
                                tokio::io::copy_bidirectional(&mut stream, &mut upstream).await?;
                                Ok(())
                            }
                            Err(error) => {
                                stream.write_u8(1).await?;
                                stream.shutdown().await?;
                                Err(error)
                            }
                        }
                    });
                }
            }
        };
        tasks.shutdown().await;
        result
    }
}

fn accepted(status: StatusCode) -> io::Result<()> {
    if status.is_success() {
        return Ok(());
    }
    let (kind, message) = match status {
        StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED => (
            io::ErrorKind::PermissionDenied,
            "tunnel credential rejected or route stopped",
        ),
        StatusCode::CONFLICT => (
            io::ErrorKind::AlreadyExists,
            "route destination or access mode conflicts with its owner",
        ),
        StatusCode::NOT_FOUND => (io::ErrorKind::NotFound, "tunnel route not found"),
        StatusCode::BAD_REQUEST => (io::ErrorKind::InvalidInput, "invalid tunnel registration"),
        StatusCode::SERVICE_UNAVAILABLE => {
            (io::ErrorKind::WouldBlock, "relay resource capacity reached")
        }
        _ => (
            io::ErrorKind::ConnectionAborted,
            "relay control operation failed",
        ),
    };
    Err(io::Error::new(kind, message))
}
