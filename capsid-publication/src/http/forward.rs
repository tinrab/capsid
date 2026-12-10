use std::{
    convert::Infallible,
    future::{self, Future},
    num::NonZeroU16,
    pin::Pin,
    sync::{Arc, atomic::Ordering},
    task::{Context, Poll},
    time::Duration,
};

use capsid_core::sync::lock;
use capsid_error::{Error, Result};
use capsid_host::net::{self, Framed, hop};
use capsid_model::{PublishedPort, publication::Failure};
use http_body_util::{BodyExt, Full, combinators::BoxBody};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode, Version,
    body::{Body, Bytes, Frame, Incoming, SizeHint},
    client::conn::http1,
    header::{self, HeaderValue},
    http::HeaderName,
    upgrade::OnUpgrade,
};
use hyper_util::rt::TokioIo;
use tokio::{
    io,
    time::{self, Instant, Sleep},
};

use crate::{
    http::{Admitted, Clock, Shared},
    routing::Endpoint,
};

const ACTIVATION_POLL_INTERVAL: Duration = Duration::from_millis(25);

// Seconds, for a client that was turned away.
const RETRY_AFTER: &str = "5";

type Driver = Pin<Box<dyn Future<Output = Result<(), hyper::Error>> + Send>>;

type UploadBody = BoxBody<Bytes, Infallible>;

struct Upload {
    bytes: Bytes,
    trailers: Option<HeaderMap>,
}

impl Upload {
    fn into_body(self, headers: &mut HeaderMap) -> Result<UploadBody, StatusCode> {
        headers.remove(header::TRAILER);
        let body = Full::new(self.bytes);
        let Some(trailers) = self.trailers else {
            return Ok(body.boxed());
        };
        let names = trailers
            .keys()
            .map(HeaderName::as_str)
            .collect::<Vec<_>>()
            .join(", ");
        headers.insert(
            header::TRAILER,
            names.parse().map_err(|_| StatusCode::BAD_REQUEST)?,
        );
        headers.remove(header::CONTENT_LENGTH);
        headers.insert(
            header::TRANSFER_ENCODING,
            HeaderValue::from_static("chunked"),
        );
        Ok(body
            .with_trailers(future::ready(Some(Ok(trailers))))
            .boxed())
    }
}

pub(crate) enum ResponseBody {
    Fixed(Full<Bytes>),
    Stream(Box<Streaming>),
}

pub(crate) struct Streaming {
    incoming: Incoming,
    driver: Option<Driver>,
    deadline: Pin<Box<Sleep>>,
    admission: Admitted,
    ended: bool,
}

impl Body for ResponseBody {
    type Data = Bytes;

    type Error = Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>>>> {
        match self.get_mut() {
            Self::Fixed(body) => Pin::new(body)
                .poll_frame(cx)
                .map(|frame| frame.map(|frame| frame.map_err(|never| match never {}))),
            Self::Stream(body) => {
                if body.ended {
                    return Poll::Ready(None);
                }

                if body.deadline.as_mut().poll(cx).is_ready() {
                    body.ended = true;
                    body.admission.shared.failure(Failure::ResponseTimeout);
                    return Poll::Ready(Some(Err(Error::timed_out(
                        "HTTP response deadline expired",
                    ))));
                }

                // Drive the socket and Incoming together, without a detached upstream task.
                if let Some(driver) = body.driver.as_mut()
                    && let Poll::Ready(result) = driver.as_mut().poll(cx)
                {
                    if result.is_err() {
                        body.admission.shared.failure(Failure::UpstreamBody);
                        // Incoming owns HTTP completion and may already contain a complete
                        // body when the transport fails after that message. Drain it first.
                    }

                    body.driver = None;
                }
                match Pin::new(&mut body.incoming).poll_frame(cx) {
                    Poll::Ready(frame) => {
                        if frame.is_none() {
                            body.ended = true;
                        }
                        Poll::Ready(frame.map(|frame| {
                            frame.map_err(|error| {
                                Error::internal("upstream HTTP body failed").with_source(error)
                            })
                        }))
                    }
                    Poll::Pending if body.driver.is_none() => Poll::Ready(Some(Err(
                        Error::internal("upstream ended before HTTP body"),
                    ))),
                    Poll::Pending => Poll::Pending,
                }
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Self::Fixed(body) => body.is_end_stream(),
            Self::Stream(body) => body.incoming.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Fixed(body) => body.size_hint(),
            Self::Stream(body) => body.incoming.size_hint(),
        }
    }
}

fn reject(shared: &Shared, status: StatusCode, failure: Failure) -> Response<ResponseBody> {
    shared.failure(failure);
    let mut response = Response::new(ResponseBody::Fixed(Full::new(Bytes::from_static(
        failure.as_str().as_bytes(),
    ))));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
    if status == StatusCode::SERVICE_UNAVAILABLE {
        headers.insert(header::RETRY_AFTER, HeaderValue::from_static(RETRY_AFTER));
    }
    response
}

type Rejection = (StatusCode, Failure);

pub(crate) async fn request(
    shared: Arc<Shared>,
    binding: PublishedPort,
    clock: Clock,
    request: Request<Incoming>,
) -> Result<Response<ResponseBody>, Infallible> {
    Ok(match handle(&shared, &binding, clock, request).await {
        Ok(response) => response,
        Err((status, failure)) => reject(&shared, status, failure),
    })
}

async fn handle(
    shared: &Arc<Shared>,
    binding: &PublishedPort,
    clock: Clock,
    mut request: Request<Incoming>,
) -> Result<Response<ResponseBody>, Rejection> {
    let body = check_request(shared, &request)?;
    let upgrade = Upgrade::requested(&mut request);
    let mut lease = shared
        .admit(body)
        .map_err(|failure| (StatusCode::SERVICE_UNAVAILABLE, failure))?;
    let limits = &shared.limits;
    *lock(&clock) = Instant::now()
        + Duration::from_millis(
            limits.body_timeout_ms
                + limits.activation_timeout_ms
                + limits.upstream_timeout_ms
                + limits.response_timeout_ms,
        );

    lease.clock = Some(clock);
    let upload = time::timeout(
        limits.body_timeout(),
        collect(
            request.body_mut(),
            lease.shared.sizes.body_bytes,
            lease.shared.sizes.header_bytes,
        ),
    )
    .await
    .map_err(|_| (StatusCode::REQUEST_TIMEOUT, Failure::BodyTimeout))?
    .map_err(|status| (status, Failure::RequestBody))?;
    let (endpoint, port) = select_target(shared, binding, &mut lease).await?;
    let (mut parts, _) = request.into_parts();
    hop::strip(&mut parts.headers)
        .map_err(|_| (StatusCode::BAD_REQUEST, Failure::InvalidHeaders))?;
    parts.headers.remove(header::EXPECT);
    let body = upload
        .into_body(&mut parts.headers)
        .map_err(|status| (status, Failure::RequestTrailers))?;
    if let Some(upgrade) = &upgrade {
        upgrade.announce(&mut parts.headers);
    }

    let request = Request::from_parts(parts, body);
    time::timeout(
        limits.upstream_timeout(),
        forward(endpoint, port, request, lease, upgrade),
    )
    .await
    .map_err(|_| (StatusCode::GATEWAY_TIMEOUT, Failure::UpstreamTimeout))?
    .map_err(|_| (StatusCode::BAD_GATEWAY, Failure::UpstreamFailed))
}

// The most bytes that the request's body can have.
fn check_request(shared: &Shared, request: &Request<Incoming>) -> Result<u32, Rejection> {
    if request.version() != Version::HTTP_11 {
        return Err((StatusCode::HTTP_VERSION_NOT_SUPPORTED, Failure::HttpVersion));
    }

    if request.method() == Method::CONNECT {
        return Err((StatusCode::NOT_IMPLEMENTED, Failure::ConnectMethod));
    }

    if request.uri().scheme().is_some() || request.uri().authority().is_some() {
        return Err((StatusCode::BAD_REQUEST, Failure::OriginFormRequired));
    }

    match request.body().size_hint().exact().map(u32::try_from) {
        // It is chunked, so it can have any length.
        None => Ok(shared.limits.body_bytes),
        Some(Ok(length)) if length <= shared.limits.body_bytes => Ok(length),
        Some(_) => Err((StatusCode::PAYLOAD_TOO_LARGE, Failure::BodyLimit)),
    }
}

async fn select_target(
    shared: &Shared,
    binding: &PublishedPort,
    lease: &mut Admitted,
) -> Result<(Endpoint, NonZeroU16), Rejection> {
    let mut cursor = shared.cursor.fetch_add(1, Ordering::Relaxed);
    capsid_host::poll_until_async(
        shared.limits.activation_timeout(),
        ACTIVATION_POLL_INTERVAL,
        || {
            let selected = lease
                .select(binding, &mut cursor)
                .map_err(|failure| (StatusCode::SERVICE_UNAVAILABLE, failure));
            async move { selected }
        },
    )
    .await?
    .ok_or((StatusCode::GATEWAY_TIMEOUT, Failure::ActivationTimeout))
}

async fn collect(
    body: &mut Incoming,
    maximum: usize,
    header_bytes: usize,
) -> Result<Upload, StatusCode> {
    let mut bytes = Vec::new();
    let mut trailers = None;
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| StatusCode::BAD_REQUEST)?;
        match frame.into_data() {
            Ok(data) => {
                if data.len() > maximum.saturating_sub(bytes.len()) {
                    return Err(StatusCode::PAYLOAD_TOO_LARGE);
                }

                bytes.extend_from_slice(&data);
            }
            Err(frame) => {
                let fields = frame.into_trailers().map_err(|_| StatusCode::BAD_REQUEST)?;
                if fields
                    .iter()
                    .map(|(name, value)| name.as_str().len() + value.len() + 4)
                    .sum::<usize>()
                    > header_bytes
                {
                    return Err(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE);
                }

                if trailers.is_some()
                    || fields.keys().any(|name| {
                        matches!(name.as_str(), "host" | "content-length" | "trailer")
                            || hop::is_hop_by_hop(name.as_str())
                    })
                {
                    return Err(StatusCode::BAD_REQUEST);
                }
                if !fields.is_empty() {
                    trailers = Some(fields);
                }
            }
        }
    }
    Ok(Upload {
        bytes: Bytes::from(bytes),
        trailers,
    })
}

async fn forward(
    endpoint: Endpoint,
    port: NonZeroU16,
    request: Request<UploadBody>,
    mut lease: Admitted,
    upgrade: Option<Upgrade>,
) -> Result<Response<ResponseBody>> {
    let stream = endpoint
        .connect(port)
        .await
        .inspect_err(|error| lease.shared.stage_failure(Failure::GuestHandshake, error))?;
    let (reader, writer) = io::split(stream);
    let (mut client, driver) = http1::Builder::new()
        .max_buf_size(lease.shared.sizes.header_bytes)
        .handshake(TokioIo::new(Framed::new(reader, writer)))
        .await
        .map_err(|error| Error::internal("upstream HTTP handshake failed").with_source(error))
        .inspect_err(|error| lease.shared.stage_failure(Failure::HttpHandshake, error))?;
    let mut driver: Driver = Box::pin(driver.with_upgrades());
    let reply = client.send_request(request);
    tokio::pin!(reply);
    let (response, finished) = tokio::select! {
        response = &mut reply => (response, false),
        result = &mut driver => {
            if result.is_err() { lease.shared.failure(Failure::UpstreamDriver); }
            // Socket EOF can follow a complete response in the same poll. The callback
            // still owns those valid headers/body; driver completion alone is not failure.
            (reply.await, true)
        }
    };
    let mut response = response.map_err(|error| {
        let failure = if error.is_canceled() {
            Failure::UpstreamCanceled
        } else if error.is_incomplete_message() {
            Failure::UpstreamIncomplete
        } else if error.is_parse() {
            Failure::UpstreamParse
        } else if error.is_user() {
            Failure::UpstreamRequest
        } else if error.is_closed() {
            Failure::UpstreamClosed
        } else {
            Failure::UpstreamHeaders
        };
        let error = Error::internal("upstream HTTP response failed").with_source(error);
        lease.shared.stage_failure(failure, &error);
        error
    })?;
    drop(lease.body.take());
    if response.status() == StatusCode::SWITCHING_PROTOCOLS {
        let upgrade = upgrade
            .ok_or_else(|| Error::internal("upstream switched protocols without being asked to"))?;
        return upgrade.accept(response, driver, finished, lease);
    }

    // A server may advertise a protocol in an ordinary response.
    hop::take_upgrade(response.headers_mut());
    hop::strip(response.headers_mut())?;
    let (parts, incoming) = response.into_parts();
    let duration = lease.shared.limits.response_timeout();
    if let Some(clock) = &lease.clock {
        *lock(clock) = Instant::now() + duration;
    }
    Ok(Response::from_parts(
        parts,
        ResponseBody::Stream(Box::new(Streaming {
            incoming,
            driver: if finished { None } else { Some(driver) },
            deadline: Box::pin(time::sleep(duration)),
            admission: lease,
            ended: false,
        })),
    ))
}

// A request to speak another protocol on the connection, such as WebSocket.
struct Upgrade {
    protocol: HeaderValue,
    client: OnUpgrade,
}

impl Upgrade {
    fn requested(request: &mut Request<Incoming>) -> Option<Self> {
        let protocol = hop::take_upgrade(request.headers_mut())?;
        Some(Self {
            protocol,
            client: hyper::upgrade::on(request),
        })
    }

    // The fields belong to one hop, so each hop writes its own.
    fn announce(&self, headers: &mut HeaderMap) {
        headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
        headers.insert(header::UPGRADE, self.protocol.clone());
    }

    // Answers the client, then carries bytes both ways. The connection counts
    // as active until it ends.
    fn accept(
        mut self,
        mut response: Response<Incoming>,
        driver: Driver,
        finished: bool,
        mut lease: Admitted,
    ) -> Result<Response<ResponseBody>> {
        if let Some(protocol) = hop::take_upgrade(response.headers_mut()) {
            self.protocol = protocol;
        }

        let upstream = hyper::upgrade::on(&mut response);
        hop::strip(response.headers_mut())?;
        self.announce(response.headers_mut());
        // The limits on one exchange end with it.
        lease.clock = None;
        let client = self.client;
        tokio::spawn(async move {
            let driving = async {
                if !finished {
                    let _ = driver.await;
                }
            };
            let relaying = async {
                let (client, upstream) = tokio::try_join!(client, upstream)
                    .map_err(|error| Error::internal("HTTP upgrade failed").with_source(error))?;
                net::relay(&mut TokioIo::new(client), &mut TokioIo::new(upstream))
                    .await
                    .map_err(Error::from)
            };
            let (_, relayed) = tokio::join!(driving, relaying);
            if relayed.is_err() {
                lease.shared.failure(Failure::ConnectionClosed);
            }
        });
        let (parts, _) = response.into_parts();
        Ok(Response::from_parts(
            parts,
            ResponseBody::Fixed(Full::new(Bytes::new())),
        ))
    }
}
