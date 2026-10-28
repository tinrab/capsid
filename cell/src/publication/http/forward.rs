//! HTTP framing, bounded body collection, and response-owned upstream drivers.

use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::num::NonZeroU16;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Bytes, Frame, Incoming, SizeHint};
use hyper::{HeaderMap, Method, Request, Response, StatusCode, Version};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::{Instant, Sleep};

use crate::network::{Destination, Endpoint};
use crate::ports::PublishedPort;

use super::{Lease, Shared};

type Driver = Pin<Box<dyn Future<Output = Result<(), hyper::Error>> + Send>>;
type UploadBody = http_body_util::combinators::BoxBody<Bytes, Infallible>;

struct Upload {
    bytes: Bytes,
    trailers: Option<HeaderMap>,
}

impl Upload {
    fn into_body(self, headers: &mut HeaderMap) -> Result<UploadBody, StatusCode> {
        headers.remove(hyper::header::TRAILER);
        let body = Full::new(self.bytes);
        let Some(trailers) = self.trailers else {
            return Ok(body.boxed());
        };
        let names = trailers
            .keys()
            .map(|name| name.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        headers.insert(
            hyper::header::TRAILER,
            names.parse().map_err(|_| StatusCode::BAD_REQUEST)?,
        );
        headers.remove(hyper::header::CONTENT_LENGTH);
        headers.insert(
            hyper::header::TRANSFER_ENCODING,
            hyper::header::HeaderValue::from_static("chunked"),
        );
        Ok(body
            .with_trailers(std::future::ready(Some(Ok(trailers))))
            .boxed())
    }
}

pub(super) enum ResponseBody {
    Fixed(Full<Bytes>),
    Stream(Box<Streaming>),
}

pub(super) struct Streaming {
    incoming: Incoming,
    driver: Option<Driver>,
    deadline: Pin<Box<Sleep>>,
    _lease: Lease,
    ended: bool,
}

impl Body for ResponseBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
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
                    body._lease.shared.failure("response_timeout");
                    return Poll::Ready(Some(Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "HTTP response deadline expired",
                    ))));
                }
                // Drive the socket and Incoming together, without a detached upstream task.
                if let Some(driver) = body.driver.as_mut()
                    && let Poll::Ready(result) = driver.as_mut().poll(cx)
                {
                    if result.is_err() {
                        body._lease.shared.failure("upstream_body");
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
                        Poll::Ready(frame.map(|frame| frame.map_err(io::Error::other)))
                    }
                    Poll::Pending if body.driver.is_none() => {
                        Poll::Ready(Some(Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "upstream ended before HTTP body",
                        ))))
                    }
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

fn reject(shared: &Shared, status: StatusCode, category: &'static str) -> Response<ResponseBody> {
    shared.failure(category);
    let mut response = Response::new(ResponseBody::Fixed(Full::new(Bytes::from_static(
        category.as_bytes(),
    ))));
    *response.status_mut() = status;
    response.headers_mut().insert(
        hyper::header::CONTENT_TYPE,
        hyper::header::HeaderValue::from_static("text/plain"),
    );
    response
}

pub(super) async fn request(
    shared: Arc<Shared>,
    binding: PublishedPort,
    clock: super::Clock,
    mut request: Request<Incoming>,
) -> Result<Response<ResponseBody>, Infallible> {
    if request.version() != Version::HTTP_11 {
        return Ok(reject(
            &shared,
            StatusCode::HTTP_VERSION_NOT_SUPPORTED,
            "http_version",
        ));
    }
    if request.method() == Method::CONNECT || request.headers().contains_key(hyper::header::UPGRADE)
    {
        return Ok(reject(&shared, StatusCode::NOT_IMPLEMENTED, "http_upgrade"));
    }
    if request.uri().scheme().is_some() || request.uri().authority().is_some() {
        return Ok(reject(
            &shared,
            StatusCode::BAD_REQUEST,
            "origin_form_required",
        ));
    }
    if request
        .headers()
        .get(hyper::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .is_some_and(|length| length > u64::from(shared.limits.body_bytes))
    {
        return Ok(reject(&shared, StatusCode::PAYLOAD_TOO_LARGE, "body_limit"));
    }
    let mut lease = match shared.admit() {
        Ok(lease) => lease,
        Err(status) => return Ok(reject(&shared, status, "admission")),
    };
    if let Ok(mut deadline) = clock.lock() {
        *deadline = Instant::now()
            + Duration::from_millis(
                shared.limits.body_timeout_ms
                    + shared.limits.activation_timeout_ms
                    + shared.limits.upstream_timeout_ms
                    + shared.limits.response_timeout_ms,
            );
    }
    lease.clock = Some(clock);
    let body = tokio::time::timeout(
        Duration::from_millis(shared.limits.body_timeout_ms),
        collect(
            request.body_mut(),
            shared.limits.body_bytes,
            shared.limits.header_bytes,
        ),
    )
    .await;
    let upload = match body {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(status)) => return Ok(reject(&shared, status, "request_body")),
        Err(_) => return Ok(reject(&shared, StatusCode::REQUEST_TIMEOUT, "body_timeout")),
    };
    let deadline = Instant::now() + Duration::from_millis(shared.limits.activation_timeout_ms);
    let mut cursor = shared.cursor.fetch_add(1, super::Ordering::Relaxed);
    let (endpoint, port) = loop {
        match lease.select(&binding, &mut cursor) {
            Ok(Some(target)) => break target,
            Err(_) => {
                return Ok(reject(
                    &shared,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "service_unavailable",
                ));
            }
            Ok(None) => {}
        }
        if Instant::now() >= deadline {
            return Ok(reject(
                &shared,
                StatusCode::GATEWAY_TIMEOUT,
                "activation_timeout",
            ));
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    let (mut parts, _) = request.into_parts();
    strip_hop_headers(&mut parts.headers);
    parts.headers.remove(hyper::header::EXPECT);
    let body = match upload.into_body(&mut parts.headers) {
        Ok(body) => body,
        Err(status) => return Ok(reject(&shared, status, "request_trailers")),
    };
    let request = Request::from_parts(parts, body);
    let result = tokio::time::timeout(
        Duration::from_millis(shared.limits.upstream_timeout_ms),
        forward(endpoint, port, request, lease),
    )
    .await;
    Ok(match result {
        Ok(Ok(response)) => response,
        Ok(Err(_)) => reject(&shared, StatusCode::BAD_GATEWAY, "upstream_failed"),
        Err(_) => reject(&shared, StatusCode::GATEWAY_TIMEOUT, "upstream_timeout"),
    })
}

async fn collect(
    body: &mut Incoming,
    maximum: u32,
    header_bytes: u32,
) -> Result<Upload, StatusCode> {
    let mut bytes = Vec::new();
    let mut trailers = None;
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| StatusCode::BAD_REQUEST)?;
        match frame.into_data() {
            Ok(data) => {
                if data.len() > (maximum as usize).saturating_sub(bytes.len()) {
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
                    > header_bytes as usize
                {
                    return Err(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE);
                }
                if trailers.is_some()
                    || fields.keys().any(|name| {
                        matches!(
                            name.as_str(),
                            "host"
                                | "content-length"
                                | "transfer-encoding"
                                | "connection"
                                | "trailer"
                                | "te"
                                | "upgrade"
                                | "keep-alive"
                                | "proxy-connection"
                        )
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

fn strip_hop_headers(headers: &mut HeaderMap) {
    let nominated: Vec<_> = headers
        .get_all(hyper::header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|name| hyper::header::HeaderName::from_bytes(name.trim().as_bytes()).ok())
        .collect();
    for name in nominated {
        headers.remove(name);
    }
    for name in [
        "connection",
        "proxy-connection",
        "keep-alive",
        "te",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

async fn connect(endpoint: &Endpoint, port: NonZeroU16) -> io::Result<tokio::net::UnixStream> {
    use cell_protocol::forwarding;
    let Destination::Local(path) = &endpoint.destination else {
        return Err(io::Error::other("HTTP activation is local only"));
    };
    tokio::time::timeout(forwarding::CONNECT_TIMEOUT, async {
        let mut stream = tokio::net::UnixStream::connect(path).await?;
        stream
            .write_all(format!("CONNECT {}\n", forwarding::PORT).as_bytes())
            .await?;
        let mut acknowledgement = Vec::new();
        loop {
            let byte = stream.read_u8().await?;
            acknowledgement.push(byte);
            if byte == b'\n' {
                break;
            }
            if acknowledgement.len() > 64 {
                return Err(io::Error::other("oversized vsock acknowledgement"));
            }
        }
        if !acknowledgement.starts_with(b"OK ") {
            return Err(io::Error::other("vsock connection rejected"));
        }
        let mut frame = Vec::new();
        cell_protocol::write_frame(
            &mut frame,
            &forwarding::Request {
                version: forwarding::VERSION,
                attempt: endpoint.attempt.to_string(),
                port,
            },
        )?;
        stream.write_all(&frame).await?;
        let length = stream.read_u32().await? as usize;
        if length == 0 || length > cell_protocol::MAX_FRAME_BYTES {
            return Err(io::Error::other("invalid forwarding frame length"));
        }
        let mut bytes = vec![0; length];
        stream.read_exact(&mut bytes).await?;
        let response: forwarding::Response =
            serde_json::from_slice(&bytes).map_err(io::Error::other)?;
        if response.version != forwarding::VERSION
            || response.attempt != endpoint.attempt.to_string()
            || !response.accepted
        {
            return Err(io::Error::other("guest rejected HTTP forwarding"));
        }
        Ok(stream)
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "HTTP guest handshake expired"))?
}

async fn forward(
    endpoint: Endpoint,
    port: NonZeroU16,
    request: Request<UploadBody>,
    lease: Lease,
) -> io::Result<Response<ResponseBody>> {
    let stream = connect(&endpoint, port).await.inspect_err(|error| {
        lease.shared.stage_failure("guest_handshake", error.kind());
    })?;
    let (mut client, driver) = hyper::client::conn::http1::Builder::new()
        .max_buf_size(lease.shared.limits.header_bytes as usize)
        .handshake(hyper_util::rt::TokioIo::new(
            super::transport::Transport::new(stream),
        ))
        .await
        .map_err(io::Error::other)
        .inspect_err(|error| lease.shared.stage_failure("http_handshake", error.kind()))?;
    let mut driver: Driver = Box::pin(driver);
    let reply = client.send_request(request);
    tokio::pin!(reply);
    let (response, finished) = tokio::select! {
        response = &mut reply => (response, false),
        result = &mut driver => {
            if result.is_err() { lease.shared.failure("upstream_driver"); }
            // Socket EOF can follow a complete response in the same poll. The callback
            // still owns those valid headers/body; driver completion alone is not failure.
            (reply.await, true)
        }
    };
    let mut response = response.map_err(|error| {
        let stage = if error.is_canceled() {
            "upstream_canceled"
        } else if error.is_incomplete_message() {
            "upstream_incomplete"
        } else if error.is_parse() {
            "upstream_parse"
        } else if error.is_user() {
            "upstream_request"
        } else if error.is_closed() {
            "upstream_closed"
        } else {
            "upstream_headers"
        };
        lease.shared.stage_failure(stage, io::ErrorKind::Other);
        io::Error::other(error)
    })?;
    if response.status() == StatusCode::SWITCHING_PROTOCOLS {
        return Err(io::Error::other("upstream HTTP upgrade unsupported"));
    }
    strip_hop_headers(response.headers_mut());
    let (parts, incoming) = response.into_parts();
    let duration = Duration::from_millis(lease.shared.limits.response_timeout_ms);
    if let Some(clock) = &lease.clock
        && let Ok(mut deadline) = clock.lock()
    {
        *deadline = Instant::now() + duration;
    }
    Ok(Response::from_parts(
        parts,
        ResponseBody::Stream(Box::new(Streaming {
            incoming,
            driver: if finished { None } else { Some(driver) },
            deadline: Box::pin(tokio::time::sleep(duration)),
            _lease: lease,
            ended: false,
        })),
    ))
}
