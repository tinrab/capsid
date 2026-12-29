use std::{
    convert::Infallible,
    future, io,
    net::{IpAddr, Ipv6Addr, SocketAddr},
    path::PathBuf,
    pin::pin,
    sync::Arc,
    time::Duration,
};

use capsid_client::Stream;
use capsid_core::{ErrorReport as _, Place, Places, diagnostic};
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, net, net::Accept};
use capsid_identity::acme;
use capsid_model::{
    certificate::EdgeTls,
    edge::{Entrance, HTTPS_PORT},
};
use hyper::service::service_fn;
use hyper_util::{
    rt::{TokioExecutor, TokioIo, TokioTimer},
    server::conn::auto,
};
use rustls::{
    ServerConfig,
    crypto::aws_lc_rs,
    server::{Acceptor, ClientHello},
    sign::{CertifiedKey, SingleCertAndKey},
};
use tokio::{io::AsyncWriteExt as _, net::TcpListener, sync::watch, time};
use tokio_rustls::{LazyConfigAcceptor, server::TlsStream};
use tokio_util::sync::CancellationToken;

use crate::{
    activity::Activity,
    admission::Admission,
    callers::Callers,
    certificates::Certificates,
    memory::Memory,
    request::{self, Client, Context, MAX_HEADER_BYTES},
    shared::{SharedAddresses, Visit, Visiting},
    upstream::Upstream,
};

const MAX_CONNECTIONS: usize = 16_384;

// From one address, so that one client can't take every connection.
const MAX_CONNECTIONS_PER_ADDRESS: usize = 1024;

// A provider gives one customer at least this much of an IPv6 address.
const IPV6_PREFIX: u32 = 64;

const MAX_HEADER_LIST_BYTES: u32 = 32_768;

const MAX_HEADERS: usize = 128;

// On one HTTP/2 connection.
const MAX_STREAMS: u32 = 256;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

const HEADER_TIMEOUT: Duration = Duration::from_secs(10);

const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(30);

const REFRESH_INTERVAL: Duration = Duration::from_secs(5);

// The ALPN protocol of the TLS-ALPN-01 challenge, RFC 8737.
const ACME_TLS: &[u8] = b"acme-tls/1";

#[derive(Debug, Clone)]
pub struct Listen {
    pub address: SocketAddr,

    // The operator's certificates. Without them or ACME, the edge speaks
    // plain HTTP.
    pub certificates: Option<PathBuf>,

    // The edge serves the certificates the leader gets from an ACME CA, and
    // answers the CA's TLS-ALPN-01 challenges.
    pub acme: bool,

    // A load balancer takes the clients' connections and ends TLS, so it says
    // who they are.
    pub behind_tls: bool,

    // The worker may have addresses that it shares with other edges.
    pub shared: bool,
}

// The HTTP entrance for the routes of every project.
pub struct Edge {
    address: SocketAddr,

    entrance: Entrance,

    acme: bool,

    certificates: Option<Arc<Certificates>>,

    shared: SharedAddresses,

    task: ServiceTask<Error>,
}

struct Listener {
    listener: TcpListener,

    shared: SharedAddresses,
}

impl Accept for Listener {
    type Stream = (Visiting, SocketAddr);

    async fn accept(&mut self) -> io::Result<Self::Stream> {
        let (stream, address) = self.shared.accept(&self.listener).await?;
        let visit = self.shared.enter(&stream);
        Ok((
            Visiting {
                stream,
                guard: visit,
            },
            address,
        ))
    }
}

// What a TLS edge answers with.
#[derive(Clone)]
struct Tls {
    config: Arc<ServerConfig>,

    acme: bool,
}

impl Edge {
    pub async fn start(listen: &Listen, upstream: Arc<dyn Upstream>) -> Result<Self> {
        let certificates = (listen.certificates.is_some() || listen.acme)
            .then(|| Certificates::open(listen.certificates.as_deref()))
            .transpose()?;
        let tls = certificates
            .as_ref()
            .map(|certificates| -> Result<Tls> {
                Ok(Tls {
                    config: Arc::new(certificates.server()?),
                    acme: listen.acme,
                })
            })
            .transpose()?;
        let listener = TcpListener::bind(listen.address).await?;
        let address = listener.local_addr()?;
        let behind_tls = listen.behind_tls;
        let shared = SharedAddresses::new(address.port(), listen.acme, Arc::clone(&upstream));
        let context = Arc::new(Context {
            upstream,
            admission: Admission::default(),
            callers: Callers::default(),
            memory: Memory::default(),
        });
        let refreshed = certificates.clone();
        let acme = listen.acme;
        let listener = Listener {
            listener,
            shared: shared.clone(),
        };
        let places = Places::default();
        let task = ServiceTask::spawn("edge", move |stop| async move {
            let refreshing = refresh(Arc::clone(&context), refreshed, acme, stop.clone());
            let serving = net::serve_connections(
                listener,
                MAX_CONNECTIONS,
                stop,
                "edge connection",
                move |(stream, address)| {
                    let client = Client {
                        address: address.ip(),
                        tls: tls.is_some(),
                        fronted: behind_tls,
                    };
                    let place = enter(&places, client);
                    let serving = accept(stream, client, tls.clone(), Arc::clone(&context));
                    async move {
                        let _place = place?;
                        serving.await
                    }
                },
            );
            tokio::join!(serving, refreshing);
            Ok(())
        });
        let entrance = if behind_tls {
            Entrance {
                port: HTTPS_PORT,
                secure: true,
            }
        } else {
            Entrance {
                port: address.port(),
                secure: certificates.is_some(),
            }
        };
        Ok(Self {
            address,
            entrance,
            acme,
            certificates,
            shared,
            task,
        })
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }

    pub fn entrance(&self) -> Entrance {
        self.entrance
    }

    pub fn shared(&self) -> SharedAddresses {
        self.shared.clone()
    }

    // What the edge tells the leader about its certificates.
    pub fn tls(&self) -> Option<EdgeTls> {
        let certificates = self.certificates.as_ref()?;
        Some(EdgeTls {
            acme: self.acme,
            covered: certificates.covered(),
        })
    }

    pub fn check(&self) -> Result<()> {
        Ok(self.task.check()?)
    }

    pub async fn shutdown(self) -> Result<()> {
        self.task.shutdown().await
    }
}

async fn refresh(
    context: Arc<Context>,
    certificates: Option<Arc<Certificates>>,
    acme: bool,
    stop: CancellationToken,
) {
    let mut managed = context.upstream.certificates();
    managed.mark_changed();
    let mut interval = time::interval(REFRESH_INTERVAL);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = interval.tick() => {}
        }
        if let Some(certificates) = &certificates {
            certificates.refresh();
            if acme {
                if let Err(error) = context.upstream.sync_certificates().await {
                    diagnostic::warning!("the edge's ACME certificates: {}", error.report());
                }

                if managed.has_changed().unwrap_or_default() {
                    certificates.manage(&managed.borrow_and_update());
                }
            }
        }

        let table = Arc::clone(&context.upstream.table().borrow());
        context.callers.forget_removed(&table);
    }
}

// A place among the connections of the client's address. All clients behind
// another TLS server come from the address of that server.
fn enter(places: &Places<IpAddr>, client: Client) -> Result<Option<Place<IpAddr>>> {
    if client.fronted {
        return Ok(None);
    }

    let customer = match client.address.to_canonical() {
        IpAddr::V6(address) => {
            let host = u128::MAX >> IPV6_PREFIX;
            IpAddr::V6(Ipv6Addr::from_bits(address.to_bits() & !host))
        }
        address @ IpAddr::V4(_) => address,
    };
    let place = places.take(customer, MAX_CONNECTIONS_PER_ADDRESS);
    place.map(Some).ok_or_else(|| {
        Error::busy(format!(
            "{customer} has {MAX_CONNECTIONS_PER_ADDRESS} connections open already"
        ))
    })
}

async fn accept(
    stream: Visiting,
    client: Client,
    tls: Option<Tls>,
    context: Arc<Context>,
) -> Result<()> {
    net::configure_socket(&stream.stream)?;
    let leaving = stream.guard.as_ref().map(Visit::leaving);
    match tls {
        Some(tls) => {
            // Anyone can connect and say nothing, or something else.
            let handshake = handshake(stream, &tls, &context);
            if let Ok(Ok(Some(stream))) = time::timeout(HANDSHAKE_TIMEOUT, handshake).await {
                serve(stream, client, leaving, context).await;
            }
        }
        None => serve(stream, client, leaving, context).await,
    }
    Ok(())
}

// Reads the client's hello first: a CA that checks a TLS-ALPN-01 challenge
// gets the challenge's certificate and nothing else.
async fn handshake(
    stream: Visiting,
    tls: &Tls,
    context: &Context,
) -> Result<Option<TlsStream<Visiting>>> {
    let start = LazyConfigAcceptor::new(Acceptor::default(), stream).await?;
    let hello = start.client_hello();
    if !(tls.acme && is_challenge(&hello)) {
        return Ok(Some(start.into_stream(Arc::clone(&tls.config)).await?));
    }

    let Some(host) = hello.server_name().map(str::to_ascii_lowercase) else {
        return Ok(None);
    };
    let Some(digest) = context.upstream.challenge(host.clone()).await? else {
        return Ok(None);
    };
    let (certificate, key) = acme::challenge_certificate(&host, &digest)?;
    let key = aws_lc_rs::sign::any_supported_type(&key)
        .map_err(|error| Error::internal("the challenge key was refused").with_source(error))?;
    // Not through `with_single_cert`, which refuses the certificate's critical
    // acmeIdentifier extension.
    let challenge = SingleCertAndKey::from(CertifiedKey::new(vec![certificate], key));
    let mut config = capsid_identity::server_builder()?
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(challenge));
    config.alpn_protocols = vec![ACME_TLS.to_vec()];
    let mut stream = start.into_stream(Arc::new(config)).await?;
    // The CA only looks at the certificate.
    let _ = stream.shutdown().await;
    Ok(None)
}

fn is_challenge(hello: &ClientHello<'_>) -> bool {
    hello.alpn().is_some_and(|mut protocols| {
        protocols.next() == Some(ACME_TLS) && protocols.next().is_none()
    })
}

// `leaving` says when the clients of the address that the connection came to
// are to go to another edge.
async fn serve(
    stream: impl Stream + 'static,
    client: Client,
    leaving: Option<watch::Receiver<bool>>,
    context: Arc<Context>,
) {
    let activity = Activity::start();
    let requests = activity.clone();
    let service = service_fn(move |request| {
        let context = Arc::clone(&context);
        let busy = requests.request();
        async move {
            let response = request::answer(context, client, request).await;
            Ok::<_, Infallible>(busy.until_sent(response))
        }
    });
    let mut builder = auto::Builder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_TIMEOUT)
        .max_headers(MAX_HEADERS)
        .max_buf_size(MAX_HEADER_BYTES)
        .half_close(false);
    builder
        .http2()
        .timer(TokioTimer::new())
        .max_header_list_size(MAX_HEADER_LIST_BYTES)
        .max_concurrent_streams(MAX_STREAMS)
        .keep_alive_interval(KEEP_ALIVE_INTERVAL);
    let connection = builder.serve_connection_with_upgrades(TokioIo::new(stream), service);
    let mut connection = pin!(connection);
    tokio::select! {
        // A client that goes away or sends nonsense is no failure of the edge.
        _ = connection.as_mut() => return,
        () = activity.ended() => return,
        () = left(leaving, &activity) => connection.as_mut().graceful_shutdown(),
    }
    tokio::select! {
        _ = connection => {}
        () = activity.ended() => {}
    }
}

// Returns once the client is to go. One that has just connected first gets an
// answer.
async fn left(leaving: Option<watch::Receiver<bool>>, activity: &Activity) {
    let Some(mut leaving) = leaving else {
        return future::pending().await;
    };
    if leaving.wait_for(|leaving| *leaving).await.is_err() {
        return future::pending().await;
    }

    activity.used().await;
}

#[cfg(test)]
mod tests;
