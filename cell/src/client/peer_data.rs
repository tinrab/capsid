use std::time::Duration;

use cell_model::{NodeId, api::route};
use http_body_util::Full;
use hyper::{Method, Request, StatusCode, body::Bytes, header::HOST};

use super::{Client, PEER_DATA_UPGRADE, exchange};
use crate::{
    cluster::attachments::direct::delegated::PeerDialer,
    error::Result,
    host,
    net::Attachment,
};

const PEER_DATA_TIMEOUT: Duration = Duration::from_secs(5);

impl PeerDialer for Client {
    async fn peer_data(&self, proxy: NodeId, peer: cell_p2p::PeerId) -> Result<Attachment> {
        let request = exchange::build(
            exchange::upgrade_request(
                Request::builder()
                    .method(Method::GET)
                    .uri(route::peer_data(proxy, peer))
                    .header(HOST, "cell"),
                PEER_DATA_UPGRADE,
            ),
            Full::new(Bytes::new()),
        )?;
        host::with_deadline(PEER_DATA_TIMEOUT, "peer data connection", async {
            let reply = self.exchange(request).await?;
            if reply.status() != StatusCode::SWITCHING_PROTOCOLS {
                return Err(reply.rejection().await);
            }
            reply.upgraded(PEER_DATA_UPGRADE).await
        })
        .await?
    }
}
