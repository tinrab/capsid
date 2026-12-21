use capsid_cluster_protocol::{API_PROTOCOL, Route};
use capsid_error::{Error, Result};
use capsid_guest_gateway::api::ApiStream;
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

use crate::transport::{
    Connection,
    routes::{UPGRADE_TIMEOUT, body, parse, project_api},
};

// A sandbox's request to the project API that upgrades: the guest authority
// checks the sandbox as for its other requests, then the API serves the
// connection with the roles of the script or the sandbox's workload.
pub(crate) async fn serve(
    mut request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<Response<Full<Bytes>>> {
    let peer = connection.admit(Route::GuestApi, peer).await?;
    let upgrade = upgrade::on(&mut request);
    let upgrading = hop::requests_upgrade(request.headers(), API_PROTOCOL);
    let stream: ApiStream = parse(
        &body(request, Route::GuestApi).await?,
        "invalid stream to the project API",
    )?;
    if !upgrading {
        return Err(Error::invalid(
            "a sandbox's stream to the API takes the connection over",
        ));
    }

    let caller = project_api::caller(connection, peer, stream).await?;
    let api = connection.api()?;
    tokio::spawn(async move {
        if let Ok(Ok(upgraded)) = time::timeout(UPGRADE_TIMEOUT, upgrade).await {
            api.serve_guest(Box::new(TokioIo::new(upgraded)), caller)
                .await;
        }
    });
    Ok(net::switching_protocols(API_PROTOCOL))
}
