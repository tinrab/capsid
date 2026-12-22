use capsid_client::Attachment;
use capsid_cluster_protocol::API_PROTOCOL;
use capsid_error::{Error, Result};
use capsid_guest_gateway::{
    GuestCall, GuestOperation, GuestReply, ScriptOperation,
    api::{ApiReply, ApiRequest, ApiStream},
    calls::GuestCallRequest,
};
use capsid_host::net;
use capsid_identity::PeerDigest;
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use tokio::time;

use crate::{
    project_api::{ApiCaller, Serving},
    transport::{
        Connection,
        routes::{Received, Reply, UPGRADE_TIMEOUT, submit},
    },
};

// A sandbox's request to the project API: the guest authority checks that
// the instance's current attempt sent it, from a script host of the script's
// project when it names a script, then the API serves it with the roles of
// the script or of the sandbox's workload.
pub(crate) async fn forward(received: Received<'_>) -> Result<ApiReply> {
    let connection = received.connection;
    let (peer, request) = received.admit::<ApiRequest>().await?;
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
pub(crate) async fn stream(received: Received<'_>) -> Result<Reply> {
    let connection = received.connection;
    let (peer, stream, upgrade) = received.admit_upgrade::<ApiStream>(API_PROTOCOL).await?;
    let caller = caller(connection, peer, stream).await?;
    let api = connection.api()?;
    Ok(switch_to_api(upgrade, move |stream| {
        api.serve_guest(stream, caller)
    }))
}

// Switches the connection to the API's protocol; `serve` serves it once it
// upgrades, if it does in time.
pub(crate) fn switch_to_api(
    upgrade: OnUpgrade,
    serve: impl FnOnce(Attachment) -> Serving + Send + 'static,
) -> Reply {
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
        _ => Err(Error::unexpected_reply("the guest authority")),
    }
}
