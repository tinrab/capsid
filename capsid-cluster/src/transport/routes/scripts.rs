use capsid_cluster_protocol::Route;
use capsid_error::{Error, Result};
use capsid_guest_gateway::{
    GuestCall, GuestOperation, GuestReply, ScriptOperation,
    api::{ApiReply, ApiRequest},
    calls::GuestCallRequest,
};
use capsid_identity::PeerDigest;
use hyper::{body::Incoming, http::Request};

use crate::{
    script_api::ScriptCaller,
    transport::{
        Connection,
        routes::{body, parse, submit},
    },
};

// A script's request to the project API: the guest authority checks that
// a script host of the script's project sent it, then the API serves it
// with the script's own roles.
pub(crate) async fn api(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<ApiReply> {
    let peer = connection.admit(Route::ScriptApi, peer).await?;
    let request: ApiRequest = parse(
        &body(request, Route::ScriptApi).await?,
        "invalid script API request",
    )?;
    let caller = GuestCallRequest {
        session: request.session,
        call: GuestCall {
            instance: request.instance,
            attempt: request.attempt,
            script: None,
            operation: GuestOperation::Script(ScriptOperation::Caller {
                script: request.script.clone(),
            }),
        },
    };
    let GuestReply::Script { script, project } = submit(connection, peer, caller).await? else {
        return Err(Error::internal(
            "guest authority returned an unexpected reply",
        ));
    };

    connection
        .api()?
        .serve(ScriptCaller { script, project }, request)
        .await
}
