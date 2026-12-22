use std::{
    collections::BTreeMap,
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_cluster_protocol::{
    CLUSTER_HOST, Controller, HttpError, MAX_CONTROLLER_BODY_BYTES, Route, Traffic, connect_tls,
};
use capsid_core::{len_u64, sync, units::bytes_usize};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_identity::{Identity, SigningRequest};
use capsid_model::{cluster::Role, time::UnixMillis};
use capsid_raft::{BasicNode, MemberId, Request as RaftRequest, Response as RaftResponse};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    body::Bytes,
    client::conn::http1::{self, SendRequest},
    http::{
        Request, StatusCode,
        header::{CONTENT_TYPE, HOST},
    },
};
use hyper_util::rt::TokioIo;
use serde::Serialize;

use crate::controllers::{controller_address, peer_info};

type Sender = SendRequest<Full<Bytes>>;

// Controller client certificates outlive many Raft messages; reissue one shortly
// before it expires.
const CREDENTIAL_REFRESH_MARGIN: Duration = Duration::from_secs(60);

#[derive(Clone)]
struct Cached {
    expires_at: UnixMillis,

    issued: capsid_identity::Issued,
}

#[derive(Clone)]
pub struct RaftPeers(pub Arc<ControllerConnections>);

impl capsid_raft::Transport for RaftPeers {
    async fn call(
        &self,
        _target: MemberId,
        node: &BasicNode,
        request: RaftRequest,
    ) -> io::Result<RaftResponse> {
        self.0
            .raft(&node.addr, request)
            .await
            .map_err(Error::into_io)
    }
}

pub struct ControllerConnections {
    root: StateRoot,

    credentials: Mutex<Option<Cached>>,

    idle: Mutex<BTreeMap<SocketAddr, Sender>>,
}

impl ControllerConnections {
    pub fn new(root: &StateRoot) -> Self {
        Self {
            root: root.clone(),
            credentials: Mutex::default(),
            idle: Mutex::default(),
        }
    }

    pub(crate) async fn raft(&self, address: &str, request: RaftRequest) -> Result<RaftResponse> {
        let address = controller_address(address)?;
        let identity = Identity::load(&self.root)?;
        let bytes = self
            .request(&identity, address, Route::Raft, &request)
            .await?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    #[cfg(test)]
    pub(crate) fn idle(&self) -> usize {
        sync::lock(&self.idle).len()
    }

    pub(crate) async fn request(
        &self,
        identity: &Identity,
        address: SocketAddr,
        route: Route,
        body: &impl Serialize,
    ) -> Result<Vec<u8>> {
        let body = Bytes::from(serde_json::to_vec(body)?);
        if len_u64(body.len()) > MAX_CONTROLLER_BODY_BYTES {
            return Err(Error::invalid("controller request exceeds its size limit"));
        }

        let idle = sync::lock(&self.idle).remove(&address);
        if let Some(sender) = idle
            && let Ok(result) = exchange(sender, route, body.clone()).await
        {
            return self.finish(address, result);
        }

        let sender = capsid_host::with_deadline(
            capsid_cluster_protocol::REQUEST_TIMEOUT,
            "controller connection",
            self.open(identity, address),
        )
        .await??;
        let result = exchange(sender, route, body).await?;
        self.finish(address, result)
    }

    fn finish(
        &self,
        address: SocketAddr,
        (sender, status, bytes): (Sender, StatusCode, Bytes),
    ) -> Result<Vec<u8>> {
        sync::lock(&self.idle).insert(address, sender);
        if status != StatusCode::OK {
            return Err(Error::response(status, &bytes));
        }
        Ok(bytes.to_vec())
    }

    async fn open(&self, identity: &Identity, address: SocketAddr) -> Result<Sender> {
        let info = peer_info(identity, address)?;
        let issued = self.credentials(identity)?;
        let stream = connect_tls(
            &self.root,
            &info,
            Controller::Remote(info.primary()?),
            Traffic::Control,
            Some(issued.credentials()),
            &[],
        )
        .await?;
        let (sender, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .map_err(HttpError::from)?;
        // Ends when either side closes the connection or drops its sender.
        tokio::spawn(connection);
        Ok(sender)
    }

    fn credentials(&self, identity: &Identity) -> Result<capsid_identity::Issued> {
        let current = UnixMillis::now();
        let mut cached = sync::lock(&self.credentials);
        if let Some(cached) = cached.as_ref()
            && cached.expires_at > current + CREDENTIAL_REFRESH_MARGIN
        {
            return Ok(cached.issued.clone());
        }

        let issued = issue(identity, current)?;
        *cached = Some(issued.clone());
        Ok(issued.issued)
    }
}

fn issue(identity: &Identity, now: UnixMillis) -> Result<Cached> {
    let key = SigningRequest::generate()?;
    let certificate =
        capsid_identity::sign(identity, identity.node, Role::Controller, &key.csr, now)?;
    Ok(Cached {
        expires_at: certificate.member.expires_at,
        issued: capsid_identity::Issued {
            certificate: certificate.certificate,
            key: key.key,
        },
    })
}

// A client certificate for one call as the controller `identity` names.
pub(crate) fn controller_credentials(identity: &Identity) -> Result<capsid_identity::Issued> {
    Ok(issue(identity, UnixMillis::now())?.issued)
}

async fn exchange(
    mut sender: Sender,
    route: Route,
    body: Bytes,
) -> Result<(Sender, StatusCode, Bytes)> {
    capsid_host::with_deadline(
        capsid_cluster_protocol::REQUEST_TIMEOUT,
        "controller request",
        async {
            sender.ready().await.map_err(HttpError::from)?;
            let request = Request::builder()
                .method(route.method())
                .uri(route.path())
                .header(HOST, CLUSTER_HOST)
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(body))
                .map_err(HttpError::from)?;
            let response = sender
                .send_request(request)
                .await
                .map_err(HttpError::from)?;
            let status = response.status();
            let bytes = Limited::new(response.into_body(), bytes_usize(route.max_reply_bytes()))
                .collect()
                .await
                .map_err(HttpError::Body)?
                .to_bytes();
            Ok::<_, Error>((sender, status, bytes))
        },
    )
    .await?
}
