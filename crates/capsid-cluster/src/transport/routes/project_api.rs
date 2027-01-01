use capsid_client::Attachment;
use capsid_cluster_protocol::API_PROTOCOL;
use capsid_error::{Error, Result};
use capsid_guest_gateway::{
    GuestCall, GuestOperation, GuestReply, ScriptOperation,
    api::{ApiReply, ApiRequest, ApiSender},
    calls::InSession,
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
pub(crate) async fn forward(
    connection: &Connection,
    peer: PeerDigest,
    InSession { session, asked }: InSession<ApiRequest>,
) -> Result<ApiReply> {
    let sender = InSession {
        session,
        asked: asked.sender.clone(),
    };
    let caller = caller(connection, peer, sender).await?;
    connection.api()?.serve(caller, asked).await
}

// A sandbox's request to the project API that upgrades, such as an exec
// session: the guest authority checks the sandbox as for its other requests,
// then the API serves the connection as the script or the sandbox's workload.
pub(crate) async fn stream(received: Received<'_>) -> Result<Reply> {
    let connection = received.connection;
    let (peer, sender, upgrade) = received.admit_upgrade(API_PROTOCOL).await?;
    let caller = caller(connection, peer, sender).await?;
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
pub(crate) async fn caller(
    connection: &Connection,
    peer: PeerDigest,
    InSession { session, asked }: InSession<ApiSender>,
) -> Result<ApiCaller> {
    let ApiSender {
        instance,
        attempt,
        script,
    } = asked;
    let operation = match script {
        Some(script) => GuestOperation::Script(ScriptOperation::Caller { script }),
        None => GuestOperation::Workload,
    };
    let call = InSession {
        session,
        asked: GuestCall {
            instance,
            attempt,
            script: None,
            operation,
        },
    };
    match submit(connection, peer, call).await? {
        GuestReply::Script(script) => Ok(ApiCaller::Script(script)),
        GuestReply::Workload(workload) => Ok(ApiCaller::Workload { workload, instance }),
        _ => Err(Error::unexpected_reply("the guest authority")),
    }
}
