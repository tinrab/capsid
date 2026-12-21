use capsid_client::Attachment;
use capsid_cluster_protocol::{API_PROTOCOL, Route};
use capsid_error::{Error, Result};
use capsid_guest_gateway::{
    GuestCall, GuestOperation, GuestReply, ScriptOperation,
    api::{ApiReply, ApiRequest, ApiStream},
    calls::GuestCallRequest,
};
use capsid_host::net::{self, hop};
use capsid_identity::PeerDigest;
use http_body_util::Full;
use hyper::{
    body::{Bytes, Incoming},
    http::{Request, Response},
    upgrade::{self, OnUpgrade},
};
use hyper_util::rt::TokioIo;
use serde::de::DeserializeOwned;
use tokio::time;

use crate::{
    project_api::{ApiCaller, Serving},
    transport::{
        Connection,
        routes::{UPGRADE_TIMEOUT, body, parse, submit},
    },
};

// A sandbox's request to the project API: the guest authority checks that
// the instance's current attempt sent it, from a script host of the script's
// project when it names a script, then the API serves it with the roles of
// the script or of the sandbox's workload.
pub(crate) async fn forward(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<ApiReply> {
    let peer = connection.admit(Route::ProjectApi, peer).await?;
    let request: ApiRequest = parse(
        &body(request, Route::ProjectApi).await?,
        "invalid project API request",
    )?;
    let stream = ApiStream {
        session: request.session,
        instance: request.instance,
        attempt: request.attempt,
        script: request.script.clone(),
    };
    let caller = caller(connection, peer, stream).await?;
    connection.api()?.serve(caller, request).await
}

// A sandbox's request to the project API that upgrades, such as an exec
// session: the guest authority checks the sandbox as for its other requests,
// then the API serves the connection as the script or the sandbox's workload.
pub(crate) async fn stream(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<Response<Full<Bytes>>> {
    let peer = connection.admit(Route::GuestApi, peer).await?;
    let (stream, upgrade): (ApiStream, _) = api_stream(
        request,
        Route::GuestApi,
        "invalid stream to the project API",
    )
    .await?;
    let caller = caller(connection, peer, stream).await?;
    let api = connection.api()?;
    Ok(switch_to_api(upgrade, move |stream| {
        api.serve_guest(stream, caller)
    }))
}

// The request of a stream to the API, which takes its connection over, and
// the upgrade that the connection becomes.
pub(crate) async fn api_stream<T: DeserializeOwned>(
    mut request: Request<Incoming>,
    route: Route,
    invalid: &'static str,
) -> Result<(T, OnUpgrade)> {
    let upgrade = upgrade::on(&mut request);
    let upgrading = hop::requests_upgrade(request.headers(), API_PROTOCOL);
    let stream = parse(&body(request, route).await?, invalid)?;
    if !upgrading {
        return Err(Error::invalid(
            "a stream to the API takes the connection over",
        ));
    }
    Ok((stream, upgrade))
}

// Switches the connection to the API's protocol; `serve` serves it once it
// upgrades, if it does in time.
pub(crate) fn switch_to_api(
    upgrade: OnUpgrade,
    serve: impl FnOnce(Attachment) -> Serving + Send + 'static,
) -> Response<Full<Bytes>> {
    tokio::spawn(async move {
        if let Ok(Ok(upgraded)) = time::timeout(UPGRADE_TIMEOUT, upgrade).await {
            serve(Box::new(TokioIo::new(upgraded))).await;
        }
    });
    net::switching_protocols(API_PROTOCOL)
}

// Who a sandbox's request acts as, once the guest authority checked it.
async fn caller(connection: &Connection, peer: PeerDigest, stream: ApiStream) -> Result<ApiCaller> {
    let operation = match stream.script {
        Some(script) => GuestOperation::Script(ScriptOperation::Caller { script }),
        None => GuestOperation::Workload,
    };
    let call = GuestCallRequest {
        session: stream.session,
        call: GuestCall {
            instance: stream.instance,
            attempt: stream.attempt,
            script: None,
            operation,
        },
    };
    match submit(connection, peer, call).await? {
        GuestReply::Script(script) => Ok(ApiCaller::Script(script)),
        GuestReply::Workload(workload) => Ok(ApiCaller::Workload {
            workload,
            instance: stream.instance,
        }),
        _ => Err(Error::internal(
            "guest authority returned an unexpected reply",
        )),
    }
}
