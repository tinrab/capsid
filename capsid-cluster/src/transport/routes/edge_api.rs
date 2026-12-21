use capsid_cluster_protocol::Route;
use capsid_error::Result;
use capsid_identity::PeerDigest;
use http_body_util::Full;
use hyper::{
    body::{Bytes, Incoming},
    http::{Request, Response},
};

use crate::{
    edge::api::EdgeApiRequest,
    transport::{
        Connection,
        routes::{
            project_api::{api_stream, switch_to_api},
            submit,
        },
    },
};

// An edge's request through the route to the API: the leader checks that the
// worker is an edge and the host the route's, then serves the connection as
// the API's network listener would.
pub(crate) async fn serve(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<Response<Full<Bytes>>> {
    let peer = connection.admit(Route::EdgeApi, peer).await?;
    let (call, upgrade): (EdgeApiRequest, _) =
        api_stream(request, Route::EdgeApi, "invalid request to the API").await?;
    let (client, origin) = (call.client, call.origin.clone());
    submit(connection, peer, call).await?;
    let api = connection.api()?;
    Ok(switch_to_api(upgrade, move |stream| {
        api.serve_edge(stream, client, origin)
    }))
}
