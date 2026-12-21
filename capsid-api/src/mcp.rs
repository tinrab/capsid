use std::{
    pin::Pin,
    sync::{Arc, Mutex},
};

use axum::{
    Extension, Router,
    extract::{ConnectInfo, Path, Request},
    http::header,
    response::Response,
    routing::any,
};
use capsid_client::{Attachment, Client, Connect, Handoff};
use capsid_core::sync::lock;
use capsid_error::{Error, Result};
use capsid_model::api::route;
use tokio::io;
use tokio_util::sync::CancellationToken;

use crate::{
    ApiState, PeerSocket,
    access::{Access, Routes},
    tls,
};

// The buffer of each connection that a tool call opens to the API.
const LOOPBACK_BUFFER_BYTES: usize = 64 * 1024;

// What answers MCP over streamable HTTP: the tools of the `capsid` binary,
// which find the `Client` that a request acts through in its extensions.
pub trait Mcp: Send + Sync {
    fn serve(&self, request: Request) -> Pin<Box<dyn Future<Output = Response> + Send>>;
}

// The network router while the API serves, for the connections that tool
// calls open. The API detaches it when it stops, since the router holds the
// API's state.
#[derive(Default)]
pub(crate) struct Loopback(Mutex<Option<(Router, CancellationToken)>>);

impl Loopback {
    pub(crate) fn attach(&self, router: Router, stop: CancellationToken) {
        *lock(&self.0) = Some((router, stop));
    }

    pub(crate) fn detach(&self) {
        lock(&self.0).take();
    }

    fn connector(&self, peer: PeerSocket) -> Result<Connector> {
        let (router, stop) = lock(&self.0)
            .clone()
            .ok_or_else(|| Error::busy("the API is stopping"))?;
        Ok(Connector { router, peer, stop })
    }
}

// Serves each connection a tool call opens with the network router, as if
// the person who called the tool had opened it: with their bearer, their
// address, and the origin they reached the API at.
struct Connector {
    router: Router,
    peer: PeerSocket,
    stop: CancellationToken,
}

impl Connect for Connector {
    fn connect(&self) -> Handoff<'_, Attachment> {
        let (near, far) = io::duplex(LOOPBACK_BUFFER_BYTES);
        tokio::spawn(tls::serve_connection(
            far,
            self.router.clone(),
            self.peer.clone(),
            self.stop.clone(),
        ));
        Box::pin(async move { Ok(Box::new(near) as Attachment) })
    }
}

type Connection = Option<Extension<ConnectInfo<PeerSocket>>>;

async fn in_caller_project(
    state: ApiState,
    connection: Connection,
    request: Request,
) -> Result<Response> {
    serve(&state, connection, None, request).await
}

async fn in_project(
    state: ApiState,
    connection: Connection,
    Path(project): Path<String>,
    request: Request,
) -> Result<Response> {
    serve(&state, connection, Some(project), request).await
}

async fn serve(
    state: &ApiState,
    connection: Connection,
    project: Option<String>,
    mut request: Request,
) -> Result<Response> {
    let Some(Extension(ConnectInfo(peer))) = connection else {
        return Err(Error::internal(
            "an MCP request came without its connection",
        ));
    };
    let headers = request.headers();
    // A page in a browser may send a request here, though it can't hold the
    // bearer; one from another origin is refused all the same.
    if let Some(origin) = headers.get(header::ORIGIN)
        && peer
            .origin()
            .is_none_or(|own| origin.as_bytes() != own.as_bytes())
    {
        return Err(Error::denied(
            "a page of another origin may not call MCP here",
        ));
    }

    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(|token| token.trim().to_owned())
        .ok_or_else(|| {
            Error::unsupported("MCP over HTTP acts with a bearer; run capsid mcp on this host")
        })?;
    let connector = state.loopback.connector(peer.loopback())?;
    let client = Client::connected(Arc::new(connector), token, project);
    request.extensions_mut().insert(client);
    Ok(state.mcp.serve(request).await)
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::MCP, Access::Authenticated, any(in_caller_project))
        .route(route::MCP_PROJECT, Access::Authenticated, any(in_project))
}
