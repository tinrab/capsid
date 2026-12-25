use std::{pin::Pin, sync::Arc};

use axum::{body::Body, extract::Request, response::Response};
use capsid_api::Mcp;
use rmcp::transport::{
    StreamableHttpServerConfig, StreamableHttpService,
    streamable_http_server::session::never::NeverSessionManager,
};

use crate::mcp::Tools;

// The tools over MCP's streamable HTTP, which the daemon serves at /v1/mcp.
// No MCP session is kept, so any controller answers any request.
struct Remote(StreamableHttpService<Tools, NeverSessionManager>);

impl Mcp for Remote {
    fn serve(&self, request: Request) -> Pin<Box<dyn Future<Output = Response> + Send>> {
        let service = self.0.clone();
        Box::pin(async move { service.handle(request).await.map(Body::new) })
    }
}

pub(crate) fn tools() -> Arc<dyn Mcp> {
    // The API checks the bearer and the request's origin before the tools
    // see a request, at whatever host the route to it has.
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .disable_allowed_hosts();
    let tools = Tools::default();
    let service = StreamableHttpService::new(move || Ok(tools.clone()), Arc::default(), config);
    Arc::new(Remote(service))
}
