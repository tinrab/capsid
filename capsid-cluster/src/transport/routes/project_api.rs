use capsid_cluster_protocol::Route;
use capsid_error::{Error, Result};
use capsid_guest_gateway::{
    GuestCall, GuestOperation, GuestReply, ScriptOperation,
    api::{ApiReply, ApiRequest, ApiStream},
    calls::GuestCallRequest,
};
use capsid_identity::PeerDigest;
use hyper::{body::Incoming, http::Request};

use crate::{
    project_api::ApiCaller,
    transport::{
        Connection,
        routes::{body, parse, submit},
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

// Who a sandbox's request acts as, once the guest authority checked it.
pub(crate) async fn caller(
    connection: &Connection,
    peer: PeerDigest,
    stream: ApiStream,
) -> Result<ApiCaller> {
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
