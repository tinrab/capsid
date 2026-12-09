use std::{fmt::Display, time::Duration};

use capsid_host::{net, with_deadline};
use capsid_model::{
    NodeId,
    api::{PEER_DATA_PROTOCOL, route},
};
use http_body_util::Full;
use hyper::{Method, Request, StatusCode, body::Bytes, header::HOST};

use crate::{Attachment, Client, Result, exchange};

const PEER_DATA_TIMEOUT: Duration = Duration::from_secs(5);

impl Client {
    // A data stream to a libp2p peer, relayed by the local daemon, which runs
    // the peer networking the CLI lacks.
    pub async fn peer_data(&self, proxy: NodeId, peer: impl Display) -> Result<Attachment> {
        let request = exchange::build(
            net::upgrade_request(
                self.identify(
                    Request::builder()
                        .method(Method::GET)
                        .uri(route::peer_data(proxy, peer))
                        .header(HOST, "capsid"),
                ),
                PEER_DATA_PROTOCOL,
            ),
            Full::new(Bytes::new()),
        )?;
        with_deadline(PEER_DATA_TIMEOUT, "peer data connection", async {
            let reply = self.exchange(request).await?;
            if reply.status() != StatusCode::SWITCHING_PROTOCOLS {
                return Err(reply.rejection().await);
            }
            reply.upgraded(PEER_DATA_PROTOCOL).await
        })
        .await?
    }
}
