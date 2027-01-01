use capsid_cluster_protocol::API_PROTOCOL;
use capsid_error::Result;

use crate::{
    edge::api::EdgeApiRequest,
    transport::routes::{Received, Reply, project_api::switch_to_api, submit},
};

// An edge's request through the route to the API: the leader checks that the
// worker is an edge and the host the route's, then serves the connection as
// the API's network listener would.
pub(crate) async fn serve(received: Received<'_>) -> Result<Reply> {
    let connection = received.connection;
    let (peer, call, upgrade) = received
        .admit_upgrade::<EdgeApiRequest>(API_PROTOCOL)
        .await?;
    let (client, origin) = (call.client, call.origin.clone());
    submit(connection, peer, call).await?;
    let api = connection.api()?;
    Ok(switch_to_api(upgrade, move |stream| {
        api.serve_edge(stream, client, origin)
    }))
}
