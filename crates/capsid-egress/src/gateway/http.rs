use std::{
    convert::Infallible,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_core::{
    Category,
    sync::lock,
    units::{KIB, bytes_usize},
};
use capsid_host::{
    net::{
        self,
        body::{Body, full, passed},
        hop::{self, Switch, Switched},
    },
    with_deadline,
};
use capsid_model::{api::FailureBody, egress::RefusalReason};
use capsid_protocol::reason;
use hyper::{
    Method, Request, Response, StatusCode, Uri, Version,
    body::Incoming,
    client::conn::{http1 as client_http1, http2 as client_http2},
    header::{self, HeaderName, HeaderValue},
    http::uri::{self, PathAndQuery, Scheme},
    rt::Executor,
    server::conn::{http1 as server_http1, http2 as server_http2},
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use rustls::{
    AlertDescription, Error as TlsError,
    server::{Acceptor, ClientHello},
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::Mutex as AsyncMutex,
    task::JoinSet,
};
use tokio_rustls::LazyConfigAcceptor;

use crate::{
    access::{Destination, Request as RuleRequest, SecretRule, overrides_method},
    error::{Error, Result},
    gateway::{
        Authority, Gateway, credential,
        record::Counted,
        tls::{HANDSHAKE_TIMEOUT, Protocol},
    },
};

pub(crate) const MAX_HEADERS: usize = 128;

const MAX_HEADER_BYTES: u32 = 1 << 16;

const MAX_STREAMS: u32 = 128;

// With the windows of the standard, the many small frames of a git push stall.
const STREAM_WINDOW_BYTES: u32 = 1 << 17;

const CONNECTION_WINDOW_BYTES: u32 = 1 << 22;

const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);

const API_KEY: HeaderName = HeaderName::from_static("x-api-key");

// The tasks of one connection, which end with it.
#[derive(Clone, Default)]
struct Tasks(Arc<Mutex<JoinSet<()>>>);

impl<F: Future<Output = ()> + Send + 'static> Executor<F> for Tasks {
    fn execute(&self, task: F) {
        let mut tasks = lock(&self.0);
        while tasks.try_join_next().is_some() {}
        tasks.spawn(task);
    }
}

struct Ending(Tasks);

impl Drop for Ending {
    fn drop(&mut self) {
        lock(&self.0.0).abort_all();
    }
}

enum Sender {
    Http1(client_http1::SendRequest<Incoming>),

    Http2(client_http2::SendRequest<Incoming>),
}

// One connection of a program to a host with a secret, and the one of the
// gateway behind it.
struct Session<A> {
    gateway: Arc<Gateway<A>>,

    to: Destination,

    protocol: Protocol,

    traffic: Arc<Counted>,

    sender: AsyncMutex<Option<Sender>>,

    switched: Mutex<Option<Switched>>,

    tasks: Tasks,
}

// Ends the program's TLS and sends each of its requests on with the secret.
pub(crate) async fn serve<A, S>(
    gateway: &Arc<Gateway<A>>,
    stream: S,
    to: &Destination,
    traffic: &Arc<Counted>,
) -> Result<()>
where
    A: Authority,
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let hello = with_deadline(
        HANDSHAKE_TIMEOUT,
        "TLS handshake of a program",
        LazyConfigAcceptor::new(Acceptor::default(), stream),
    )
    .await??;
    let offered = offered(&hello.client_hello(), to)?;
    let tasks = Tasks::default();
    let _ending = Ending(tasks.clone());
    // First to the host, since the program has to speak what the host does. A
    // host that isn't reached answers each request with the reason.
    let (sender, protocol) = match gateway.open(to, &offered, &tasks).await {
        Ok((sender, protocol)) => (Some(sender), protocol),
        Err(_) => (None, offered[0]),
    };
    let config = gateway
        .certificates
        .config(&to.host, protocol, &gateway.authority)
        .await?;
    let accepted = with_deadline(
        HANDSHAKE_TIMEOUT,
        "TLS handshake of a program",
        hello.into_stream(config),
    )
    .await?;
    let stream = accepted.inspect_err(|error| {
        if refuses_certificate(error) {
            gateway.record.refuse(
                to.host.as_str(),
                Some(to.port),
                RefusalReason::CertificateRefused,
            );
        }
    })?;
    let session = Arc::new(Session {
        gateway: Arc::clone(gateway),
        to: to.clone(),
        protocol,
        traffic: Arc::clone(traffic),
        sender: AsyncMutex::new(sender),
        switched: Mutex::default(),
        tasks: tasks.clone(),
    });
    let service = service_fn({
        let session = Arc::clone(&session);
        move |request| {
            let session = Arc::clone(&session);
            async move { Ok::<_, Infallible>(session.answer(request).await) }
        }
    });
    let ended = |error| Error::internal("a program's connection ended").with_source(error);
    let stream = TokioIo::new(stream);
    match protocol {
        Protocol::Http1 => server_http1::Builder::new()
            .timer(TokioTimer::new())
            .header_read_timeout(HEADER_READ_TIMEOUT)
            .max_headers(MAX_HEADERS)
            .max_buf_size(bytes_usize(64 * KIB))
            .half_close(true)
            .serve_connection(stream, service)
            .with_upgrades()
            .await
            .map_err(ended)?,
        Protocol::Http2 => server_http2::Builder::new(tasks)
            .max_header_list_size(MAX_HEADER_BYTES)
            .max_concurrent_streams(MAX_STREAMS)
            .initial_stream_window_size(STREAM_WINDOW_BYTES)
            .initial_connection_window_size(CONNECTION_WINDOW_BYTES)
            .serve_connection(stream, service)
            .await
            .map_err(ended)?,
    }

    let switched = lock(&session.switched).take();
    if let Some(switched) = switched {
        let (mut program, mut host) = switched.streams().await?;
        net::copy(&mut program, &mut host).await?;
    }
    Ok(())
}

// The protocols that a program offers, the one it prefers first.
fn offered(hello: &ClientHello<'_>, to: &Destination) -> Result<Vec<Protocol>> {
    if let Some(name) = hello.server_name()
        && !name.eq_ignore_ascii_case(to.host.as_str())
    {
        return Err(Error::denied(format!(
            "a connection to {} asks for another host",
            to.host
        )));
    }

    let Some(names) = hello.alpn() else {
        return Ok(vec![Protocol::Http1]);
    };
    let offered: Vec<_> = names.filter_map(Protocol::from_name).collect();
    if offered.is_empty() {
        return Err(Error::unsupported(format!(
            "a program offers {} no protocol that carries a secret",
            to.host
        )));
    }
    Ok(offered)
}

fn refuses_certificate(error: &io::Error) -> bool {
    matches!(
        error.get_ref().and_then(|error| error.downcast_ref()),
        Some(TlsError::AlertReceived(
            AlertDescription::BadCertificate
                | AlertDescription::UnsupportedCertificate
                | AlertDescription::CertificateUnknown
                | AlertDescription::UnknownCA
                | AlertDescription::AccessDenied
        ))
    )
}

impl<A: Authority> Gateway<A> {
    async fn open(
        &self,
        to: &Destination,
        offered: &[Protocol],
        tasks: &Tasks,
    ) -> Result<(Sender, Protocol)> {
        let stream = self.dial(to).await?;
        let (stream, protocol) = self.connector.connect(&to.host, offered, stream).await?;
        let failed = |error| Error::internal("HTTP handshake failed").with_source(error);
        let stream = TokioIo::new(stream);
        let sender = match protocol {
            Protocol::Http1 => {
                let (sender, connection) = client_http1::Builder::new()
                    .max_headers(MAX_HEADERS)
                    .max_buf_size(bytes_usize(64 * KIB))
                    .handshake(stream)
                    .await
                    .map_err(failed)?;
                // The request that a broken connection interrupts reports it.
                tasks.execute(async move {
                    let _ = connection.with_upgrades().await;
                });
                Sender::Http1(sender)
            }
            Protocol::Http2 => {
                let (sender, connection) = client_http2::Builder::new(tasks.clone())
                    .max_header_list_size(MAX_HEADER_BYTES)
                    .initial_stream_window_size(STREAM_WINDOW_BYTES)
                    .initial_connection_window_size(CONNECTION_WINDOW_BYTES)
                    .handshake(stream)
                    .await
                    .map_err(failed)?;
                tasks.execute(async move {
                    let _ = connection.await;
                });
                Sender::Http2(sender)
            }
        };
        Ok((sender, protocol))
    }
}

struct Refused {
    status: StatusCode,

    category: Category,

    reason: String,
}

impl Refused {
    fn new(status: StatusCode, category: Category, reason: impl Into<String>) -> Self {
        Self {
            status,
            category,
            reason: reason.into(),
        }
    }

    fn denied(reason: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, Category::PermissionDenied, reason)
    }

    fn unreachable(to: &Destination, error: &Error) -> Self {
        Self::new(
            StatusCode::BAD_GATEWAY,
            error.category(),
            format!("{} isn't reached: {error}", to.host),
        )
    }

    fn response(self) -> Response<Body> {
        let body = serde_json::to_vec(&FailureBody {
            failure: self.category,
            reason: self.reason.into(),
        })
        .unwrap_or_default();
        let mut response = Response::new(full(body));
        *response.status_mut() = self.status;
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        response
    }
}

impl<A: Authority> Session<A> {
    async fn answer(&self, request: Request<Incoming>) -> Response<Body> {
        self.forward(request)
            .await
            .unwrap_or_else(Refused::response)
    }

    async fn forward(&self, mut request: Request<Incoming>) -> Result<Response<Body>, Refused> {
        let switch = (self.protocol == Protocol::Http1)
            .then(|| Switch::take(&mut request))
            .flatten();
        self.prepare(&mut request)?;
        self.gateway
            .request(&self.to, &self.traffic)
            .await
            .map_err(|error| {
                Refused::new(
                    StatusCode::TOO_MANY_REQUESTS,
                    Category::QuotaExceeded,
                    reason::of(&error),
                )
            })?;
        if let Some(switch) = &switch {
            hop::announce(request.headers_mut(), switch.protocol());
        }

        let unreachable = |error| Refused::unreachable(&self.to, &error);
        let mut response = self.send(request).await.map_err(unreachable)?;
        if let Some(switched) = hop::switched(&mut response, switch)
            .map_err(Error::from)
            .map_err(unreachable)?
        {
            *lock(&self.switched) = Some(switched);
        }
        Ok(response.map(passed))
    }

    // Checks a request and puts the secret into it.
    fn prepare(&self, request: &mut Request<Incoming>) -> Result<(), Refused> {
        let invalid =
            |reason: String| Refused::new(StatusCode::BAD_REQUEST, Category::InvalidInput, reason);
        if !names(request, &self.to) {
            return Err(Refused::new(
                StatusCode::MISDIRECTED_REQUEST,
                Category::InvalidInput,
                format!("this connection is to {} only", self.to.authority()),
            ));
        }

        let terms = self.gateway.terms();
        let rules = terms.policy.rules_for(
            &self.to,
            RuleRequest {
                method: request.method().as_str(),
                path: request.uri().path(),
            },
        );
        if rules.is_empty() || request.method() == Method::CONNECT {
            self.gateway.record.refuse(
                self.to.host.as_str(),
                Some(self.to.port),
                RefusalReason::NoRule,
            );
            return Err(Refused::denied(format!(
                "no rule of the egress policy covers this request at {}",
                self.to.host
            )));
        }

        let mut own = terms
            .policy
            .secrets
            .iter()
            .filter(|rule| rule.is_at(&self.to));
        if own.clone().any(SecretRule::is_partial) && overrides_method(request.headers()) {
            return Err(Refused::denied(
                "a request under rules for methods or paths can't override its own",
            ));
        }

        let takes_trailers = self.protocol == Protocol::Http2
            && request
                .headers()
                .get(header::TE)
                .is_some_and(|value| value == "trailers");
        let headers = request.headers_mut();
        hop::strip(headers).map_err(|error| invalid(reason::of(&error)))?;
        if takes_trailers {
            headers.insert(header::TE, HeaderValue::from_static("trailers"));
        }

        // hyper has asked the program for its body already.
        headers.remove(header::EXPECT);
        // What a program sent of its own is another account's, or a
        // placeholder.
        headers.remove(header::AUTHORIZATION);
        headers.remove(header::PROXY_AUTHORIZATION);
        headers.remove(API_KEY);
        own.by_ref().for_each(|rule| {
            headers.remove(rule.form.header());
        });
        for rule in rules {
            let (name, value) = credential::header(&terms, &rule.secret, &rule.form)
                .map_err(|error| Refused::unreachable(&self.to, &error))?;
            headers.insert(name, value);
        }

        self.address(request)
            .map_err(|error| invalid(reason::of(&error)))
    }

    // Names the host as its own protocol does.
    fn address(&self, request: &mut Request<Incoming>) -> Result<()> {
        let authority = self.to.authority();
        let path = request.uri().path_and_query().cloned();
        let mut uri = Uri::builder();
        match self.protocol {
            Protocol::Http1 => {
                *request.version_mut() = Version::HTTP_11;
                let host = HeaderValue::from_str(&authority)
                    .map_err(|error| Error::internal("invalid host header").with_source(error))?;
                request.headers_mut().insert(header::HOST, host);
            }
            Protocol::Http2 => {
                request.headers_mut().remove(header::HOST);
                uri = uri.scheme(Scheme::HTTPS).authority(authority);
            }
        }

        *request.uri_mut() = uri
            .path_and_query(path.unwrap_or_else(|| PathAndQuery::from_static("/")))
            .build()?;
        Ok(())
    }

    // Sends on the open connection, or on a new one if the host has closed it
    // before the request left.
    async fn send(&self, mut request: Request<Incoming>) -> Result<Response<Incoming>> {
        let lost = |error| Error::internal("the host ended the request").with_source(error);
        for _ in 0..2 {
            let failed = match self.sender().await? {
                Sender::Http1(mut sender) => match sender.try_send_request(request).await {
                    Ok(response) => {
                        *self.sender.lock().await = Some(Sender::Http1(sender));
                        return Ok(response);
                    }
                    Err(failed) => failed,
                },
                Sender::Http2(mut sender) => match sender.try_send_request(request).await {
                    Ok(response) => return Ok(response),
                    Err(failed) => failed,
                },
            };
            let mut failed = failed;
            match failed.take_message() {
                Some(unsent) => request = unsent,
                None => return Err(lost(failed.into_error())),
            }
        }
        Err(Error::internal("the host closes every connection"))
    }

    async fn sender(&self) -> Result<Sender> {
        let mut open = self.sender.lock().await;
        match open.take() {
            Some(Sender::Http1(mut sender)) => {
                if sender.ready().await.is_ok() {
                    return Ok(Sender::Http1(sender));
                }
            }
            Some(Sender::Http2(mut sender)) => {
                if sender.ready().await.is_ok() {
                    *open = Some(Sender::Http2(sender.clone()));
                    return Ok(Sender::Http2(sender));
                }
            }
            None => {}
        }

        let (sender, protocol) = self
            .gateway
            .open(&self.to, &[self.protocol], &self.tasks)
            .await?;
        if protocol != self.protocol {
            return Err(Error::internal("the host changed its protocol"));
        }

        if let Sender::Http2(sender) = &sender {
            *open = Some(Sender::Http2(sender.clone()));
        }
        Ok(sender)
    }
}

// Whether a request names the host that its connection is to, wherever it
// names one.
fn names(request: &Request<Incoming>, to: &Destination) -> bool {
    let mut named = request
        .uri()
        .authority()
        .map(uri::Authority::as_str)
        .into_iter()
        .chain(
            request
                .headers()
                .get_all(header::HOST)
                .iter()
                .map(|host| host.to_str().unwrap_or_default()),
        )
        .peekable();
    named.peek().is_some() && named.all(|name| to.is_named_by(name))
}
