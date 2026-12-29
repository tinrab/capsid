mod attachments;
mod edge_api;
mod polls;
mod project_api;
mod transfers;
mod workspaces;

use std::{num::NonZeroU64, sync::Arc, time::Duration};

use capsid_authority::Fenced;
use capsid_cluster_protocol::{
    Audience, BULK_PROTOCOL, BindRequest, Call, Check, Enrollment, HostEnrollment, IdentityQuery,
    LEADER_HEADER, LateRenewal, Renewal, Route, Traffic,
    relay::RelayPoll,
    sessions::{Connect, Disconnect, Heartbeat},
};
use capsid_cluster_registry::{Moment, Registry};
use capsid_core::{ErrorReport as _, OCTET_STREAM, units::bytes_usize};
use capsid_egress_authority::AuthorityRoute;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_guest_gateway::{self as guest, GuestReply, calls::GuestCallRequest};
use capsid_host::{
    StateRoot,
    net::{self, hop},
    secret::Value,
};
use capsid_identity::PeerDigest;
use capsid_model::{
    AttemptId, NodeId, edge::calls::Reply as EdgeReply, time::UnixMillis, versions,
};
use capsid_p2p::PeerId;
use capsid_proxy::routes::{Close, RoutePoll};
use capsid_raft::Request as RaftRequest;
use http_body_util::{BodyExt as _, Full, LengthLimitError, Limited};
use hyper::{
    body::{Bytes, Incoming},
    http::{
        HeaderValue, Request, Response, StatusCode,
        header::{CACHE_CONTROL, CONTENT_TYPE},
    },
    upgrade::{self, OnUpgrade},
};
use serde::{Serialize, de::DeserializeOwned};
use zeroize::Zeroizing;

use crate::{
    blobs::{BlobsRequest, CheckRequest, LostRequest},
    controllers::{self, artifacts, keyring},
    dispatch::{Caller, DirectCall, ImageRequest, WorkerCall, WorkerReport, WorkerRequest},
    edge::{
        calls::{self, RouteCallRequest},
        certificates,
        passes::EnterRequest,
    },
    egress_authority::{self, EgressCall, Reply as EgressReply, SecretBody},
    keys::LedgerKeyRequest,
    log_export::LogSinksRequest,
    transport::Connection,
};

// How long a client has to take over the connection after an upgrade answer.
const UPGRADE_TIMEOUT: Duration = Duration::from_secs(3);

// How often an upgraded stream checks that its authority still holds.
const CHECK_INTERVAL: Duration = Duration::from_secs(1);

const JSON: &str = "application/json";

// What a registry route knows about its caller.
struct Member {
    peer: PeerDigest,

    epoch: NonZeroU64,

    transport: Option<PeerId>,

    now: Moment,
}

type Reply = Response<Full<Bytes>>;

// A request to one route, before its caller is admitted.
pub(crate) struct Received<'a> {
    request: Request<Incoming>,

    route: Route,

    peer: Option<PeerDigest>,

    connection: &'a Connection,
}

impl Received<'_> {
    // Reads the message of a member, once its certificate admits it.
    async fn admit<T: DeserializeOwned>(self) -> Result<(PeerDigest, T)> {
        let peer = self.connection.admit(self.route, self.peer).await?;
        Ok((peer, read(self.request, self.route).await?))
    }

    // The same for a request that takes its connection over for `protocol`,
    // with the upgrade that the connection becomes.
    async fn admit_upgrade<T: DeserializeOwned>(
        mut self,
        protocol: &str,
    ) -> Result<(PeerDigest, T, OnUpgrade)> {
        let upgrade = upgrade::on(&mut self.request);
        let upgrading = hop::requests_upgrade(self.request.headers(), protocol);
        let route = self.route;
        let (peer, message) = self.admit().await?;
        if !upgrading {
            return Err(Error::invalid(format!(
                "{} takes the connection over with an upgrade to {protocol}",
                route.path()
            )));
        }
        Ok((peer, message, upgrade))
    }
}

pub(crate) async fn handle(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: Connection,
) -> Reply {
    respond(request, peer, &connection)
        .await
        .unwrap_or_else(|error| failure(&error))
}

async fn respond(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<Reply> {
    let route = Route::parse(request.uri().path()).ok_or_else(|| {
        Error::denied("endpoint is not authorized on the cluster worker listener")
    })?;
    if !traffic_allows(connection.transport_protocol, route.traffic()) {
        return Err(Error::denied(
            "request uses the wrong management traffic class",
        ));
    }

    if request.method() != route.method() {
        return Err(Error::denied("endpoint uses another method"));
    }

    if route.audience() == Audience::Leader && !connection.leading {
        // A client still writing a large body, such as an upload step, sees
        // a reset instead of the redirect unless the body is read first.
        let _ = body(request, route).await;
        // Only the leading controller serves nodes; followers replicate.
        return Err(Error::not_leader(connection.leader.clone()));
    }

    let received = Received {
        request,
        route,
        peer,
        connection,
    };
    match route {
        Route::JoinController => json(&join(received).await?),
        Route::Raft => {
            let node = certified_controller(connection)?;
            let request: Fenced<RaftRequest> = read(received.request, route).await?;
            // One of an older era learns that rather than that it was removed.
            if request.era >= connection.authority.era() {
                check_not_removed(connection, node).await?;
            }
            json(&connection.authority.serve_raft(request).await?)
        }
        Route::ControllerArtifact => Ok(binary(controller_artifact(received).await?)),
        Route::ControllerKeyring => {
            controller_member(connection).await?;
            read::<()>(received.request, route).await?;
            Ok(binary(keyring::serve(&connection.keyring)?))
        }
        Route::EnrollHost => {
            let node = controller_member(connection).await?;
            let request: HostEnrollment = read(received.request, route).await?;
            let enrolled = connection
                .registry(move |registry| {
                    registry.enroll_host(node, &request.csr, UnixMillis::now())
                })
                .await?;
            json(&enrolled)
        }
        Route::Enroll => {
            let request: Enrollment = read(received.request, route).await?;
            let enrolled = connection
                .registry(move |registry| registry.enroll(&request, UnixMillis::now()))
                .await?;
            json(&enrolled)
        }
        Route::LateRenewal => {
            let _permit = net::admit(
                &connection.operations.late_renewals,
                "renewal of an ended certificate",
            )?;
            let request: LateRenewal = read(received.request, route).await?;
            let renewed = connection
                .registry(move |registry| registry.renew_late(&request, UnixMillis::now()))
                .await?;
            json(&renewed)
        }
        Route::Guest => json(&guest(received).await?),
        Route::Edge => json(&edge_call(received).await?),
        Route::EdgeCertificate => json(&edge_certificate(received).await?),
        Route::EdgeApi => edge_api::serve(received).await,
        Route::EdgePass => worker_call::<EnterRequest>(received).await,
        Route::LedgerKey => worker_call::<LedgerKeyRequest>(received).await,
        Route::LogSinks => worker_call::<LogSinksRequest>(received).await,
        Route::WorkspaceData => workspaces::open(received).await,
        Route::Attachments => json(&polls::attachments(received).await?),
        Route::Attachment => attachments::serve(received).await,
        Route::Egress | Route::EgressCredential => egress(received).await,
        Route::Execution => json(&polls::execution(received).await?),
        Route::Observations => worker_call::<WorkerReport>(received).await,
        Route::Image => worker_call::<ImageRequest>(received).await,
        Route::Artifact => Ok(binary(transfers::artifact(received).await?)),
        Route::Upload => json(&transfers::upload(received).await?),
        Route::DatasetUpload => json(&transfers::upload_dataset(received).await?),
        Route::Blobs => worker_call::<BlobsRequest>(received).await,
        Route::BlobChecks => worker_call::<CheckRequest>(received).await,
        Route::LostBlobs => worker_call::<LostRequest>(received).await,
        Route::ProjectApi => json(&project_api::forward(received).await?),
        Route::GuestApi => project_api::stream(received).await,
        Route::DirectAttachment => direct(received).await,
        Route::ProxyRoutes | Route::ProxyOutbound => worker_call::<RoutePoll>(received).await,
        Route::ProxyClose => worker_call::<Close>(received).await,
        Route::ProxyRelay => {
            registry(received, |registry, request: RelayPoll, member| {
                registry.poll_relay(&member.peer, member.epoch, request, member.now)
            })
            .await
        }
        Route::PeerAuthority(role) => {
            registry(received, move |registry, request: Check, member| {
                registry.authorize(&member.peer, member.now.wall, role)?;
                if request.version != versions::STATE_RECORD {
                    return Err(Error::invalid("unsupported peer authority request"));
                }
                registry.binding_for_peer(request.peer, member.now.wall)
            })
            .await
        }
        Route::Identity(role) => {
            registry(received, move |registry, _: IdentityQuery, member| {
                registry.authorize(&member.peer, member.now.wall, role)
            })
            .await
        }
        Route::Renew(role) => {
            registry(received, move |registry, request: Renewal, member| {
                registry.renew(&member.peer, &request, member.now.wall, role)
            })
            .await
        }
        Route::PeerBinding(role) => {
            registry(received, move |registry, request: BindRequest, member| {
                if member
                    .transport
                    .is_some_and(|transport| transport != request.peer)
                {
                    return Err(Error::denied("binding proof differs from Noise peer"));
                }
                registry.bind_peer(&member.peer, role, &request, member.now.wall)
            })
            .await
        }
        Route::Connect => {
            registry(received, |registry, request: Connect, member| {
                registry.connect(&member.peer, &request, member.epoch, member.now)
            })
            .await
        }
        Route::Heartbeat => {
            let authority = connection.authority.clone();
            registry(received, move |registry, request: Heartbeat, member| {
                let leases = capsid_store::leased(&authority, request.session.node)?;
                registry.heartbeat(&member.peer, &request, member.epoch, member.now, leases)
            })
            .await
        }
        Route::Disconnect => {
            registry(received, |registry, request: Disconnect, member| {
                registry.disconnect(&member.peer, &request, member.epoch, member.now)
            })
            .await
        }
    }
}

async fn body(request: Request<Incoming>, route: Route) -> Result<Bytes> {
    let limit = route.max_request_bytes();
    let body = Limited::new(request.into_body(), bytes_usize(limit))
        .collect()
        .await
        .map_err(|error| {
            if error.is::<LengthLimitError>() {
                Error::invalid(format!(
                    "a request to {} holds at most {limit} bytes",
                    route.path()
                ))
            } else {
                Error::busy("the client stopped sending its request").with_source(error)
            }
        })?;
    Ok(body.to_bytes())
}

async fn read<T: DeserializeOwned>(request: Request<Incoming>, route: Route) -> Result<T> {
    serde_json::from_slice(&body(request, route).await?).map_err(|error| {
        Error::invalid(format!("invalid request to {}", route.path())).with_source(error)
    })
}

async fn submit<C: WorkerCall>(
    connection: &Connection,
    peer: PeerDigest,
    call: C,
) -> Result<C::Reply> {
    let caller = Caller {
        peer,
        epoch: connection.epoch,
    };
    connection.call(WorkerRequest { caller, call }).await
}

async fn worker<C: WorkerCall + DeserializeOwned>(received: Received<'_>) -> Result<C::Reply> {
    let connection = received.connection;
    let (peer, call) = received.admit::<C>().await?;
    submit(connection, peer, call).await
}

// A worker call that answers with the reply its client's `Call` expects.
async fn worker_call<C>(received: Received<'_>) -> Result<Reply>
where
    C: Call + WorkerCall<Reply = <C as Call>::Reply> + DeserializeOwned,
    <C as Call>::Reply: Serialize,
{
    json(&worker::<C>(received).await?)
}

async fn direct(received: Received<'_>) -> Result<Reply> {
    let connection = received.connection;
    let (peer, request) = received.admit().await?;
    let call = DirectCall {
        request,
        broker: Arc::clone(&connection.attachments),
    };
    json(&submit(connection, peer, call).await?)
}

async fn guest(received: Received<'_>) -> Result<GuestReply> {
    let connection = received.connection;
    let (peer, request) = received.admit::<GuestCallRequest>().await?;
    let owner = connection.owner()?;
    guest::answer(
        &owner.commits,
        &connection.attachments,
        &request.call,
        || submit(connection, peer.clone(), request.clone()),
    )
    .await
}

async fn edge_certificate(received: Received<'_>) -> Result<certificates::Answer> {
    let connection = received.connection;
    let (peer, request) = received.admit().await?;
    let caller = Caller {
        peer,
        epoch: connection.epoch,
    };
    connection
        .call(certificates::Asked { caller, request })
        .await
}

async fn edge_call(received: Received<'_>) -> Result<EdgeReply> {
    let connection = received.connection;
    let (peer, request) = received.admit::<RouteCallRequest>().await?;
    let owner = connection.owner()?;
    calls::answer(
        &owner.commits,
        &connection.attachments,
        &request.call,
        || submit(connection, peer.clone(), request.clone()),
    )
    .await
}

async fn egress(received: Received<'_>) -> Result<Reply> {
    let route = received.route;
    let permit = net::admit(&received.connection.operations.egress, "gateway authority")?;
    let bytes = grant(received).await?;
    let body = Bytes::from_owner(SecretBody::new(Value::new(Zeroizing::new(bytes)), permit));
    if route != Route::EgressCredential {
        return Ok(typed(StatusCode::OK, body, JSON));
    }

    let mut response = typed(StatusCode::OK, body, OCTET_STREAM);
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(response)
}

async fn grant(received: Received<'_>) -> Result<Vec<u8>> {
    let Received {
        request,
        route,
        peer,
        connection,
    } = received;
    let peer = connection.admit(route, peer).await?;
    let body = body(request, route).await?;
    // no-slop-allow: no-discarded-error -- a malformed request reads like every other refusal
    let request = serde_json::from_slice(&body).map_err(|_| egress_authority::denied())?;
    let channel = if route == Route::EgressCredential {
        AuthorityRoute::Credential
    } else {
        AuthorityRoute::Grant
    };
    let call = EgressCall { request, channel };
    let termination = call.termination();
    let reply = submit(connection, peer, call).await?;
    if route == Route::Egress {
        grant_faults(&connection.root, &reply, termination).await?;
    }
    reply.encode()
}

async fn grant_faults(
    root: &StateRoot,
    reply: &EgressReply,
    termination: Option<AttemptId>,
) -> Result<()> {
    match reply {
        EgressReply::Grant(handle) => {
            let attempt = handle.scope.attempt;
            fault::reject_egress_launch(root, attempt).await?;
            fault::delay_reply(root, "egress_launch_delayed", &attempt).await?;
            fault::reply(root, "egress_launch_reply", &attempt).await?;
        }
        // Hold a termination acknowledgement after the durable cleanup transaction.
        EgressReply::Done => {
            if let Some(attempt) = termination {
                fault::reply(root, "egress_termination_reply", &attempt).await?;
            }
        }
        EgressReply::Account(_) | EgressReply::Credential(_) => {}
    }
    Ok(())
}

// Registry metadata, such as relay liveness, must not wait behind image
// preparation or execution work in the controller actor.
async fn registry<T, R>(
    received: Received<'_>,
    operation: impl FnOnce(&mut Registry, T, &Member) -> Result<R> + Send + 'static,
) -> Result<Reply>
where
    T: DeserializeOwned + Send + 'static,
    R: Serialize + Send + 'static,
{
    let connection = received.connection;
    let (peer, request) = received.admit::<T>().await?;
    let member = Member {
        peer,
        epoch: connection.epoch,
        transport: connection
            .transport_peer
            .as_ref()
            .map(|transport| transport.id),
        now: Moment::now()?,
    };
    let answer = connection
        .registry(move |registry| operation(registry, request, &member))
        .await?;
    json(&answer)
}

fn traffic_allows(protocol: Option<&str>, traffic: Traffic) -> bool {
    protocol.is_none_or(|protocol| (protocol == BULK_PROTOCOL) == (traffic == Traffic::Bulk))
}

// Raft and artifact replication come only from current members of the
// controller group, on the controller listener.
async fn controller_member(connection: &Connection) -> Result<NodeId> {
    let node = certified_controller(connection)?;
    check_not_removed(connection, node).await?;
    Ok(node)
}

fn certified_controller(connection: &Connection) -> Result<NodeId> {
    controller_listener(connection)?;
    let certificate = connection
        .certificate
        .clone()
        .ok_or_else(|| Error::denied("controller client certificate is required"))?;
    controllers::authorize(&connection.identity, &certificate)
}

async fn check_not_removed(connection: &Connection, node: NodeId) -> Result<()> {
    let (authority, identity) = (
        connection.authority.clone(),
        Arc::clone(&connection.identity),
    );
    connection
        .operations
        .run(move || controllers::check_removed(&authority, &identity, node))
        .await
}

fn controller_listener(connection: &Connection) -> Result<()> {
    if connection.transport_peer.is_some() {
        return Err(Error::denied(
            "controller requests require the controller listener",
        ));
    }
    Ok(())
}

async fn join(received: Received<'_>) -> Result<controllers::JoinReply> {
    let connection = received.connection;
    controller_listener(connection)?;
    let request = read(received.request, received.route).await?;
    let (authority, identity) = (
        connection.authority.clone(),
        Arc::clone(&connection.identity),
    );
    connection
        .operations
        .run(move || controllers::join(&authority, &identity, &request))
        .await
}

async fn controller_artifact(received: Received<'_>) -> Result<Vec<u8>> {
    let connection = received.connection;
    controller_member(connection).await?;
    let fetch = read(received.request, received.route).await?;
    let root = Arc::clone(&connection.root);
    connection
        .operations
        .run(move || artifacts::serve(&root, fetch))
        .await
}

fn json(value: &impl Serialize) -> Result<Reply> {
    Ok(typed(
        StatusCode::OK,
        Bytes::from(serde_json::to_vec(value)?),
        JSON,
    ))
}

fn binary(bytes: Vec<u8>) -> Reply {
    typed(StatusCode::OK, Bytes::from(bytes), OCTET_STREAM)
}

fn typed(status: StatusCode, body: Bytes, content_type: &'static str) -> Reply {
    let mut response = Response::new(Full::new(body));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
}

// Every refusal is the JSON error body with the status of its category,
// except a follower's, which names the leader when it knows one.
pub(crate) fn failure(error: &Error) -> Reply {
    let body =
        serde_json::to_vec(error).unwrap_or_else(|_| error.report().to_string().into_bytes());
    let Some(leader) = error.leader() else {
        return typed(error.status(), Bytes::from(body), JSON);
    };
    let mut response = typed(StatusCode::MISDIRECTED_REQUEST, Bytes::from(body), JSON);
    if let Some(leader) = leader.and_then(|leader| HeaderValue::from_str(leader).ok()) {
        response.headers_mut().insert(LEADER_HEADER, leader);
    }
    response
}

#[cfg(test)]
mod tests {
    use capsid_cluster_protocol::CONTROL_PROTOCOL;

    use super::*;

    #[test]
    fn test_peer_management_paths_cannot_cross_control_and_bulk_classes() {
        for route in [Route::Egress, Route::EgressCredential] {
            assert_eq!(route.traffic(), Traffic::Bulk);
            assert!(!traffic_allows(Some(CONTROL_PROTOCOL), route.traffic()));
            assert!(traffic_allows(Some(BULK_PROTOCOL), route.traffic()));
        }
        for traffic in [Traffic::Control, Traffic::Bulk] {
            assert!(traffic_allows(None, traffic));
        }
        assert!(traffic_allows(Some(CONTROL_PROTOCOL), Traffic::Control));
        assert!(!traffic_allows(Some(CONTROL_PROTOCOL), Traffic::Bulk));
        assert!(traffic_allows(Some(BULK_PROTOCOL), Traffic::Bulk));
        assert!(!traffic_allows(Some(BULK_PROTOCOL), Traffic::Control));
    }
}
