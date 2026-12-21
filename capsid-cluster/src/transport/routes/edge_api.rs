use capsid_cluster_protocol::{API_PROTOCOL, Route};
use capsid_error::{Error, Result};
use capsid_host::net::{self, hop};
use capsid_identity::PeerDigest;
use http_body_util::Full;
use hyper::{
    body::{Bytes, Incoming},
    http::{Request, Response},
    upgrade,
};
use hyper_util::rt::TokioIo;
use tokio::time;

use crate::{
    edge::api::EdgeApiRequest,
    transport::{
        Connection,
        routes::{UPGRADE_TIMEOUT, body, parse, submit},
    },
};

// An edge's request through the route to the API: the leader checks that the
// worker is an edge and the host the route's, then serves the connection as
// the API's network listener would.
pub(crate) async fn serve(
    mut request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<Response<Full<Bytes>>> {
    let peer = connection.admit(Route::EdgeApi, peer).await?;
    let upgrade = upgrade::on(&mut request);
    let upgrading = hop::requests_upgrade(request.headers(), API_PROTOCOL);
    let call: EdgeApiRequest = parse(
        &body(request, Route::EdgeApi).await?,
        "invalid request to the API",
    )?;
    if !upgrading {
        return Err(Error::invalid(
            "a request to the API takes the connection over",
        ));
    }

    let (client, origin) = (call.client, call.origin.clone());
    submit(connection, peer, call).await?;
    let api = connection.api()?;
    tokio::spawn(async move {
        if let Ok(Ok(upgraded)) = time::timeout(UPGRADE_TIMEOUT, upgrade).await {
            api.serve_edge(Box::new(TokioIo::new(upgraded)), client, origin)
                .await;
        }
    });
    Ok(net::switching_protocols(API_PROTOCOL))
}
