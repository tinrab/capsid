//! TLS configuration and owned HTTP connection drivers shared by both endpoints.

use super::{CONTROL_LIMIT, DEADLINE, invalid};
use axum::{
    body::Body,
    http::{Request, Response},
};
use http_body_util::{BodyExt as _, Limited};
use hyper::{body::Incoming, client::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use rustls::{
    RootCertStore,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject as _},
};
use std::{future::Future, io, net::SocketAddr, path::Path, pin::Pin, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _},
    net::TcpStream,
    sync::mpsc,
    task::JoinSet,
};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tokio_util::sync::CancellationToken;

pub(super) type Work = Pin<Box<dyn Future<Output = io::Result<()>> + Send>>;
pub(super) type Jobs = mpsc::Sender<Work>;
pub(super) type Socket = crate::client::Attachment;

pub(super) fn submit(
    jobs: &Jobs,
    work: impl Future<Output = io::Result<()>> + Send + 'static,
) -> io::Result<()> {
    jobs.try_send(Box::pin(work)).map_err(|_| {
        io::Error::new(
            io::ErrorKind::WouldBlock,
            "tunnel operation capacity reached",
        )
    })
}

pub(super) fn acceptor(certificate: &Path, key: &Path) -> io::Result<TlsAcceptor> {
    let certificates = CertificateDer::pem_file_iter(certificate)
        .map_err(io::Error::other)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(io::Error::other)?;
    let key = PrivateKeyDer::from_pem_file(key).map_err(io::Error::other)?;
    let mut config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(io::Error::other)?
    .with_no_client_auth()
    .with_single_cert(certificates, key)
    .map_err(io::Error::other)?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(config)))
}

pub(super) struct Remote {
    url: url::Url,
    tls: Option<TlsConnector>,
}
impl Remote {
    pub fn new(endpoint: &str, ca: Option<&Path>, insecure_loopback: bool) -> io::Result<Self> {
        let url =
            url::Url::parse(endpoint).map_err(|_| invalid("relay must be an https:// URL"))?;
        if url.host_str().is_none()
            || url.path() != "/"
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(invalid(
                "relay URL requires only a scheme, hostname, and optional port",
            ));
        }
        let tls = match url.scheme() {
            "https" => {
                let mut roots = RootCertStore::empty();
                let certificates = if let Some(ca) = ca {
                    CertificateDer::pem_file_iter(ca)
                        .map_err(io::Error::other)?
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(io::Error::other)?
                } else {
                    rustls_native_certs::load_native_certs().certs
                };
                for certificate in certificates {
                    roots.add(certificate).map_err(io::Error::other)?;
                }
                if roots.is_empty() {
                    return Err(invalid("no TLS trust roots available; provide --ca"));
                }
                let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(
                    rustls::crypto::aws_lc_rs::default_provider(),
                ))
                .with_safe_default_protocol_versions()
                .map_err(io::Error::other)?
                .with_root_certificates(roots)
                .with_no_client_auth();
                config.alpn_protocols = vec![b"http/1.1".to_vec()];
                Some(TlsConnector::from(Arc::new(config)))
            }
            "http" if insecure_loopback => {
                let address = url
                    .host_str()
                    .and_then(|host| {
                        host.trim_matches(['[', ']'])
                            .parse::<std::net::IpAddr>()
                            .ok()
                    })
                    .ok_or_else(|| invalid("plaintext relay requires a literal loopback IP"))?;
                super::loopback(SocketAddr::new(
                    address,
                    url.port_or_known_default().unwrap_or(80),
                ))?;
                None
            }
            _ => {
                return Err(invalid(
                    "relay requires TLS, or explicit --insecure-loopback with http://127.0.0.1:PORT",
                ));
            }
        };
        Ok(Self { url, tls })
    }
    pub fn host(&self) -> String {
        self.url[url::Position::BeforeHost..url::Position::AfterPort].to_owned()
    }
    pub async fn connect(&self) -> io::Result<Socket> {
        deadline(async {
            let host = self
                .url
                .host_str()
                .ok_or_else(|| invalid("relay hostname missing"))?
                .trim_matches(['[', ']']);
            let port = self
                .url
                .port_or_known_default()
                .ok_or_else(|| invalid("relay port missing"))?;
            let socket = TcpStream::connect((host, port)).await?;
            configure(&socket)?;
            if let Some(tls) = &self.tls {
                let name = ServerName::try_from(host.to_owned()).map_err(io::Error::other)?;
                Ok(Box::new(tls.connect(name, socket).await?) as Socket)
            } else {
                Ok(Box::new(socket) as Socket)
            }
        })
        .await
    }
    pub async fn exchange(
        &self,
        request: Request<Body>,
    ) -> io::Result<(Response<Incoming>, JoinSet<io::Result<()>>)> {
        deadline(async {
            let (mut sender, connection) = http1::handshake(TokioIo::new(self.connect().await?))
                .await
                .map_err(io::Error::other)?;
            let mut tasks = JoinSet::new();
            tasks.spawn(async move { connection.with_upgrades().await.map_err(io::Error::other) });
            let response = sender
                .send_request(request)
                .await
                .map_err(io::Error::other)?;
            Ok((response, tasks))
        })
        .await
    }
}

pub(super) async fn write_control<T: serde::Serialize>(
    socket: &mut (impl AsyncWrite + Unpin),
    value: &T,
) -> io::Result<()> {
    let bytes = serde_json::to_vec(value).map_err(io::Error::other)?;
    if bytes.len() > CONTROL_LIMIT {
        return Err(invalid("oversized tunnel acknowledgement"));
    }
    deadline(async {
        socket
            .write_u32(u32::try_from(bytes.len()).map_err(io::Error::other)?)
            .await?;
        socket.write_all(&bytes).await?;
        socket.flush().await
    })
    .await
}

pub(super) async fn read_control<T: serde::de::DeserializeOwned>(
    socket: &mut (impl AsyncRead + Unpin),
) -> io::Result<T> {
    deadline(async {
        let size = socket.read_u32().await? as usize;
        if size > CONTROL_LIMIT {
            return Err(invalid("oversized tunnel acknowledgement"));
        }
        let mut bytes = vec![0; size];
        socket.read_exact(&mut bytes).await?;
        serde_json::from_slice(&bytes).map_err(|_| invalid("invalid tunnel acknowledgement"))
    })
    .await
}

pub(super) async fn body(body: Incoming) -> io::Result<Vec<u8>> {
    deadline(async {
        Ok(Limited::new(body, CONTROL_LIMIT)
            .collect()
            .await
            .map_err(|_| invalid("invalid or oversized tunnel control body"))?
            .to_bytes()
            .to_vec())
    })
    .await
}

pub(super) async fn deadline<T>(work: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    tokio::time::timeout(DEADLINE, work)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "tunnel operation timed out"))?
}

pub(super) fn configure(socket: &TcpStream) -> io::Result<()> {
    let options = socket2::SockRef::from(socket);
    options.set_tcp_nodelay(true)?;
    options.set_tcp_keepalive(
        &socket2::TcpKeepalive::new()
            .with_time(Duration::from_secs(3))
            .with_interval(Duration::from_secs(1))
            .with_retries(3),
    )?;
    options.set_tcp_user_timeout(Some(Duration::from_secs(10)))
}

pub(super) async fn serve<F, Fut>(
    socket: Socket,
    stop: CancellationToken,
    handle: F,
) -> io::Result<()>
where
    F: Fn(Request<Incoming>) -> Fut + Send + 'static,
    Fut: Future<Output = Response<Body>> + Send,
{
    let connection = hyper::server::conn::http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(DEADLINE)
        .max_buf_size(32 * 1024)
        .serve_connection(
            TokioIo::new(socket),
            service_fn(move |request| {
                let response = handle(request);
                async { Ok::<_, std::convert::Infallible>(response.await) }
            }),
        )
        .with_upgrades();
    tokio::select! { _ = stop.cancelled() => Ok(()), result = connection => result.map_err(io::Error::other) }
}
