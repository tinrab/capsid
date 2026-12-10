use std::{convert::Infallible, io, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use capsid_client::Stream;
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, net, net::Accept};
use capsid_model::edge::{Entrance, HTTPS_PORT};
use hyper::service::service_fn;
use hyper_util::{
    rt::{TokioExecutor, TokioIo, TokioTimer},
    server::conn::auto,
};
use tokio::{
    net::{TcpListener, TcpStream},
    time,
};
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;

use crate::{
    activity::Activity,
    admission::Admission,
    callers::Callers,
    certificates::Certificates,
    memory::Memory,
    request::{self, Client, Context, MAX_HEADER_BYTES},
    upstream::Upstream,
};

const MAX_CONNECTIONS: usize = 16 * 1024;

const MAX_HEADER_LIST_BYTES: u32 = 32 * 1024;

const MAX_HEADERS: usize = 128;

// On one HTTP/2 connection.
const MAX_STREAMS: u32 = 256;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

const HEADER_TIMEOUT: Duration = Duration::from_secs(10);

const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(30);

const REFRESH_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub struct Listen {
    pub address: SocketAddr,

    // Without one, the edge speaks plain HTTP.
    pub certificates: Option<PathBuf>,

    // A load balancer takes the clients' connections and ends TLS, so it says
    // who they are.
    pub behind_tls: bool,
}

// The HTTP entrance for the routes of every project.
pub struct Edge {
    address: SocketAddr,
    entrance: Entrance,
    task: ServiceTask<Error>,
}

struct Listener(TcpListener);

impl Accept for Listener {
    type Stream = (TcpStream, SocketAddr);

    async fn accept(&mut self) -> io::Result<Self::Stream> {
        self.0.accept().await
    }
}

impl Edge {
    pub async fn start(listen: &Listen, upstream: Arc<dyn Upstream>) -> Result<Self> {
        let certificates = listen
            .certificates
            .as_deref()
            .map(Certificates::open)
            .transpose()?;
        let tls = certificates
            .as_ref()
            .map(Certificates::server)
            .transpose()?
            .map(|config| TlsAcceptor::from(Arc::new(config)));
        let listener = TcpListener::bind(listen.address).await?;
        let address = listener.local_addr()?;
        let behind_tls = listen.behind_tls;
        let context = Arc::new(Context {
            upstream,
            admission: Admission::default(),
            callers: Callers::default(),
            memory: Memory::default(),
        });
        let task = ServiceTask::spawn("edge", move |stop| async move {
            let refreshing = refresh(Arc::clone(&context), certificates, stop.clone());
            let serving = net::serve_connections(
                Listener(listener),
                MAX_CONNECTIONS,
                stop,
                "edge connection",
                move |(stream, address)| {
                    let client = Client {
                        address: address.ip(),
                        tls: tls.is_some(),
                        fronted: behind_tls,
                    };
                    accept(stream, client, tls.clone(), Arc::clone(&context))
                },
            );
            let (served, ()) = tokio::join!(serving, refreshing);
            Ok(served?)
        });
        let entrance = if behind_tls {
            Entrance {
                port: HTTPS_PORT,
                secure: true,
            }
        } else {
            Entrance {
                port: address.port(),
                secure: listen.certificates.is_some(),
            }
        };
        Ok(Self {
            address,
            entrance,
            task,
        })
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }

    pub fn entrance(&self) -> Entrance {
        self.entrance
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
    stop: CancellationToken,
) {
    let mut interval = time::interval(REFRESH_INTERVAL);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = interval.tick() => {}
        }
        if let Some(certificates) = &certificates {
            certificates.refresh();
        }

        let table = Arc::clone(&context.upstream.table().borrow());
        context.callers.forget_removed(&table);
    }
}

async fn accept(
    stream: TcpStream,
    client: Client,
    tls: Option<TlsAcceptor>,
    context: Arc<Context>,
) -> Result<()> {
    net::configure_socket(&stream)?;
    match tls {
        Some(tls) => {
            // Anyone can connect and say nothing, or something else.
            if let Ok(Ok(stream)) = time::timeout(HANDSHAKE_TIMEOUT, tls.accept(stream)).await {
                serve(stream, client, context).await;
            }
        }
        None => serve(stream, client, context).await,
    }
    Ok(())
}

async fn serve(stream: impl Stream + 'static, client: Client, context: Arc<Context>) {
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
    tokio::select! {
        // A client that goes away or sends nonsense is no failure of the edge.
        _ = connection => {}
        () = activity.ended() => {}
    }
}

#[cfg(test)]
mod tests;
