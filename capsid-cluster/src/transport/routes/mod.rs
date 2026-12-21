mod attachments;
mod edge_api;
mod guest_api;
mod polls;
mod project_api;
mod transfers;
mod workspaces;

use std::{num::NonZeroU64, sync::Arc, time::Duration};

use capsid_authority::Authority;
use capsid_cluster_protocol::{
    Audience, BULK_PROTOCOL, BindRequest, Call, Check, Enrollment, HostEnrollment, LEADER_HEADER,
    Renewal, Route, Traffic,
    sessions::{Connect, Disconnect, Heartbeat},
};
use capsid_cluster_registry::{Moment, Registry};
use capsid_core::ErrorReport;
use capsid_egress_authority::AuthorityRoute;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_guest_gateway::{self as guest, GuestReply, calls::GuestCallRequest};
use capsid_host::{StateRoot, net, secret::Value};
use capsid_identity::PeerDigest;
use capsid_model::{
    AttemptId, NodeId,
    api::{CREDENTIAL_VERSION, CREDENTIAL_VERSION_HEADER},
    cluster::Role,
    edge::calls::Reply as EdgeReply,
    time::UnixMillis,
    versions,
};
use capsid_p2p::PeerId;
use capsid_proxy::routes::{Close, RoutePoll};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    body::{Bytes, Incoming},
    http::{
        HeaderValue, Request, Response, StatusCode,
        header::{CACHE_CONTROL, CONTENT_TYPE},
    },
};
use serde::{Serialize, de::DeserializeOwned};
use zeroize::Zeroizing;

use crate::{
    blobs::BlobsRequest,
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
    transport::{Connection, require_peer},
};

// How long a client has to take over the connection after an upgrade answer.
const UPGRADE_TIMEOUT: Duration = Duration::from_secs(3);

// How often an upgraded stream checks that its authority still holds.
const CHECK_INTERVAL: Duration = Duration::from_secs(1);

const JSON: &str = "application/json";

const BINARY: &str = "application/octet-stream";

// What a registry route knows about its caller.
struct Member {
    peer: PeerDigest,
    epoch: NonZeroU64,
    transport: Option<PeerId>,
    now: UnixMillis,
}

pub(crate) async fn handle(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: Connection,
) -> Response<Full<Bytes>> {
    let Some(route) = Route::parse(request.uri().path()) else {
        return failure(&Error::denied(
            "endpoint is not authorized on the cluster worker listener",
        ));
    };
    if !traffic_allows(connection.transport_protocol, route.traffic()) {
        return failure(&Error::denied(
            "request uses the wrong management traffic class",
        ));
    }

    if request.method() != route.method() {
        return failure(&Error::denied("endpoint uses another method"));
    }

    if route.audience() == Audience::Leader && !connection.leading {
        // A client still writing a large body, such as an upload step, sees
        // a reset instead of the redirect unless the body is read first.
        let _ = body(request, route).await;
        // Only the leading controller serves nodes; followers replicate.
        return failure(&Error::not_leader(connection.leader.clone()));
    }

    let connection = &connection;
    match route {
        Route::JoinController => json_reply(join(request, connection).await),
        Route::Raft => reply(raft(request, connection).await, JSON),
        Route::ControllerArtifact => reply(controller_artifact(request, connection).await, JSON),
        Route::ControllerKeyring => reply(controller_keyring(request, connection).await, JSON),
        Route::EnrollHost => reply(enroll_host(request, connection).await, JSON),
        Route::Enroll => reply(enroll(request, connection).await, JSON),
        Route::Guest => json_reply(guest(request, peer, connection).await),
        Route::Edge => json_reply(edge_call(request, peer, connection).await),
        Route::EdgeCertificate => json_reply(edge_certificate(request, peer, connection).await),
        Route::EdgeApi => edge_api::serve(request, peer, connection)
            .await
            .unwrap_or_else(|error| failure(&error)),
        Route::GuestApi => guest_api::serve(request, peer, connection)
            .await
            .unwrap_or_else(|error| failure(&error)),
        Route::EdgePass => {
            worker_call::<EnterRequest>(request, route, peer, connection, "invalid ticket request")
                .await
        }
        Route::LedgerKey => {
            worker_call::<LedgerKeyRequest>(
                request,
                route,
                peer,
                connection,
                "invalid ledger key request",
            )
            .await
        }
        Route::LogSinks => {
            worker_call::<LogSinksRequest>(
                request,
                route,
                peer,
                connection,
                "invalid log sink request",
            )
            .await
        }
        Route::WorkspaceData => workspaces::open(request, peer, connection.clone())
            .await
            .unwrap_or_else(|error| failure(&error)),
        Route::Attachments => json_reply(polls::attachments(request, peer, connection).await),
        Route::Attachment => attachments::serve(request, peer, connection.clone())
            .await
            .unwrap_or_else(|error| failure(&error)),
        Route::Egress | Route::EgressCredential => egress(request, route, peer, connection).await,
        Route::Execution => json_reply(polls::execution(request, peer, connection).await),
        Route::Observations => {
            worker_call::<WorkerReport>(request, route, peer, connection, "invalid worker report")
                .await
        }
        Route::Image => {
            worker_call::<ImageRequest>(request, route, peer, connection, "invalid image request")
                .await
        }
        Route::Artifact => reply(transfers::artifact(request, peer, connection).await, BINARY),
        Route::Upload => json_reply(transfers::upload(request, peer, connection).await),
        Route::DatasetUpload => {
            json_reply(transfers::upload_dataset(request, peer, connection).await)
        }
        Route::Blobs => {
            worker_call::<BlobsRequest>(request, route, peer, connection, "invalid blobs request")
                .await
        }
        Route::ProjectApi => json_reply(project_api::forward(request, peer, connection).await),
        Route::DirectAttachment => reply(direct(request, route, peer, connection).await, JSON),
        Route::ProxyRoutes | Route::ProxyOutbound => {
            worker_call::<RoutePoll>(request, route, peer, connection, "invalid proxy route poll")
                .await
        }
        Route::ProxyClose => {
            worker_call::<Close>(
                request,
                route,
                peer,
                connection,
                "invalid proxy close request",
            )
            .await
        }
        Route::ProxyRelay => reply(
            registry(request, route, peer, connection, proxy_relay).await,
            JSON,
        ),
        Route::PeerAuthority(role) => reply(
            registry(
                request,
                route,
                peer,
                connection,
                move |registry, body, member| peer_authority(registry, body, member, role),
            )
            .await,
            JSON,
        ),
        Route::Identity(role) => reply(
            registry(
                request,
                route,
                peer,
                connection,
                move |registry, _, member| {
                    json(&registry.authorize(&member.peer, member.now, role)?)
                },
            )
            .await,
            JSON,
        ),
        Route::Renew(role) => reply(
            registry(
                request,
                route,
                peer,
                connection,
                move |registry, body, member| renew(registry, body, member, role),
            )
            .await,
            JSON,
        ),
        Route::PeerBinding(role) => reply(
            registry(
                request,
                route,
                peer,
                connection,
                move |registry, body, member| peer_binding(registry, body, member, role),
            )
            .await,
            JSON,
        ),
        Route::Connect => reply(
            registry(request, route, peer, connection, connect).await,
            JSON,
        ),
        Route::Heartbeat => {
            let authority = connection.authority.clone();
            reply(
                registry(
                    request,
                    route,
                    peer,
                    connection,
                    move |registry, body, member| heartbeat(registry, &authority, body, member),
                )
                .await,
                JSON,
            )
        }
        Route::Disconnect => reply(
            registry(request, route, peer, connection, disconnect).await,
            JSON,
        ),
    }
}

async fn body(request: Request<Incoming>, route: Route) -> Result<Bytes> {
    Ok(Limited::new(request.into_body(), route.request_limit())
        .collect()
        .await
        .map_err(|_| Error::invalid("cluster request exceeds its size limit"))?
        .to_bytes())
}

fn parse<T: DeserializeOwned>(body: &[u8], message: &'static str) -> Result<T> {
    serde_json::from_slice(body).map_err(|error| Error::invalid(message).with_source(error))
}

fn json(value: &impl Serialize) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(value)?)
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

async fn worker<C: WorkerCall + DeserializeOwned>(
    request: Request<Incoming>,
    route: Route,
    peer: Option<PeerDigest>,
    connection: &Connection,
    invalid: &'static str,
) -> Result<C::Reply> {
    let peer = connection.admit(route, peer).await?;
    let call: C = parse(&body(request, route).await?, invalid)?;
    submit(connection, peer, call).await
}

// A worker call that answers with the reply its client's `Call` expects.
async fn worker_call<C>(
    request: Request<Incoming>,
    route: Route,
    peer: Option<PeerDigest>,
    connection: &Connection,
    invalid: &'static str,
) -> Response<Full<Bytes>>
where
    C: Call + WorkerCall<Reply = <C as Call>::Reply> + DeserializeOwned,
    <C as Call>::Reply: Serialize,
{
    json_reply(worker::<C>(request, route, peer, connection, invalid).await)
}

async fn direct(
    request: Request<Incoming>,
    route: Route,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<Vec<u8>> {
    let peer = connection.admit(route, peer).await?;
    let call = DirectCall {
        request: parse(
            &body(request, route).await?,
            "invalid direct attachment request",
        )?,
        broker: Arc::clone(&connection.attachments),
    };
    json(&submit(connection, peer, call).await?)
}

async fn guest(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<GuestReply> {
    let peer = require_peer(peer)?;
    let request: GuestCallRequest =
        parse(&body(request, Route::Guest).await?, "invalid guest request")?;
    let owner = connection.owner()?;
    guest::answer(
        &owner.commits,
        &connection.attachments,
        &request.call,
        || submit(connection, peer.clone(), request.clone()),
    )
    .await
}

async fn edge_certificate(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<certificates::Answer> {
    let peer = connection.admit(Route::EdgeCertificate, peer).await?;
    let request: certificates::CertificateRequest = parse(
        &body(request, Route::EdgeCertificate).await?,
        "invalid certificate request",
    )?;
    let caller = Caller {
        peer,
        epoch: connection.epoch,
    };
    connection
        .call(certificates::Asked { caller, request })
        .await
}

async fn edge_call(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<EdgeReply> {
    let peer = require_peer(peer)?;
    let request: RouteCallRequest = parse(
        &body(request, Route::Edge).await?,
        "invalid call through a route",
    )?;
    let owner = connection.owner()?;
    calls::answer(
        &owner.commits,
        &connection.attachments,
        &request.call,
        || submit(connection, peer.clone(), request.clone()),
    )
    .await
}

async fn egress(
    request: Request<Incoming>,
    route: Route,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Response<Full<Bytes>> {
    let permit = match net::admit(&connection.operations.egress, "gateway authority") {
        Ok(permit) => permit,
        Err(error) => return failure(&error.into()),
    };
    let bytes = match grant(request, route, peer, connection).await {
        Ok(bytes) => bytes,
        Err(error) => return failure(&error),
    };
    let body = Bytes::from_owner(SecretBody::new(Value::new(Zeroizing::new(bytes)), permit));
    if route != Route::EgressCredential {
        return respond(StatusCode::OK, body, JSON);
    }

    let mut response = respond(StatusCode::OK, body, BINARY);
    let headers = response.headers_mut();
    headers.insert(
        CREDENTIAL_VERSION_HEADER,
        HeaderValue::from_static(CREDENTIAL_VERSION),
    );
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn grant(
    request: Request<Incoming>,
    route: Route,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<Vec<u8>> {
    let peer = connection.admit(route, peer).await?;
    let body = body(request, route).await?;
    // A malformed request reads like every other refusal.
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

async fn enroll(request: Request<Incoming>, connection: &Connection) -> Result<Vec<u8>> {
    let body = body(request, Route::Enroll).await?;
    connection
        .registry(move |registry| {
            let request: Enrollment = parse(&body, "invalid enrollment request")?;
            json(&registry.enroll(&request, UnixMillis::now())?)
        })
        .await
}

async fn enroll_host(request: Request<Incoming>, connection: &Connection) -> Result<Vec<u8>> {
    let node = controller_member(connection).await?;
    let body = body(request, Route::EnrollHost).await?;
    connection
        .registry(move |registry| {
            let request: HostEnrollment = parse(&body, "invalid host enrollment")?;
            json(&registry.enroll_host(node, &request.csr, UnixMillis::now())?)
        })
        .await
}

// Registry metadata, such as relay liveness, must not wait behind image
// preparation or execution work in the controller actor.
async fn registry(
    request: Request<Incoming>,
    route: Route,
    peer: Option<PeerDigest>,
    connection: &Connection,
    operation: impl FnOnce(&mut Registry, &[u8], &Member) -> Result<Vec<u8>> + Send + 'static,
) -> Result<Vec<u8>> {
    let peer = connection.admit(route, peer).await?;
    let body = body(request, route).await?;
    let epoch = connection.epoch;
    let transport = connection
        .transport_peer
        .as_ref()
        .map(|transport| transport.id);
    connection
        .registry(move |registry| {
            let member = Member {
                peer,
                epoch,
                transport,
                now: UnixMillis::now(),
            };
            operation(registry, &body, &member)
        })
        .await
}

fn proxy_relay(registry: &mut Registry, body: &[u8], member: &Member) -> Result<Vec<u8>> {
    let request = parse(body, "invalid proxy relay poll")?;
    let now = Moment {
        wall: member.now,
        boot_ms: capsid_host::boot_time()?.ms,
    };
    json(&registry.poll_relay(&member.peer, member.epoch, request, now)?)
}

fn peer_authority(
    registry: &Registry,
    body: &[u8],
    member: &Member,
    role: Role,
) -> Result<Vec<u8>> {
    registry.authorize(&member.peer, member.now, role)?;
    let request: Check = parse(body, "invalid peer authority request")?;
    if request.version != versions::STATE_RECORD {
        return Err(Error::invalid("unsupported peer authority request"));
    }
    json(&registry.binding_for_peer(request.peer, member.now)?)
}

fn renew(registry: &mut Registry, body: &[u8], member: &Member, role: Role) -> Result<Vec<u8>> {
    let request: Renewal = parse(body, "invalid renewal request")?;
    json(&registry.renew(&member.peer, &request, member.now, role)?)
}

fn peer_binding(
    registry: &mut Registry,
    body: &[u8],
    member: &Member,
    role: Role,
) -> Result<Vec<u8>> {
    let request: BindRequest = parse(body, "invalid peer binding request")?;
    if member
        .transport
        .is_some_and(|transport| transport != request.peer)
    {
        return Err(Error::denied("binding proof differs from Noise peer"));
    }
    json(&registry.bind_peer(&member.peer, role, &request, member.now)?)
}

fn connect(registry: &mut Registry, body: &[u8], member: &Member) -> Result<Vec<u8>> {
    let request: Connect = parse(body, "invalid worker connection request")?;
    json(&registry.connect(&member.peer, &request, member.epoch, member.now)?)
}

fn heartbeat(
    registry: &mut Registry,
    authority: &Authority,
    body: &[u8],
    member: &Member,
) -> Result<Vec<u8>> {
    let request: Heartbeat = parse(body, "invalid worker observation")?;
    let leases = capsid_store::leased(authority, request.session.node)?;
    json(&registry.heartbeat(
        &member.peer,
        &request,
        member.epoch,
        member.now,
        capsid_host::boot_time()?.ms,
        leases,
    )?)
}

fn disconnect(registry: &mut Registry, body: &[u8], member: &Member) -> Result<Vec<u8>> {
    let request: Disconnect = parse(body, "invalid worker disconnect")?;
    json(&registry.disconnect(&member.peer, &request, member.epoch, member.now)?)
}

fn traffic_allows(protocol: Option<&str>, traffic: Traffic) -> bool {
    protocol.is_none_or(|protocol| (protocol == BULK_PROTOCOL) == (traffic == Traffic::Bulk))
}

// Raft and artifact replication come only from current members of the
// controller group, on the controller listener.
async fn controller_member(connection: &Connection) -> Result<NodeId> {
    controller_listener(connection)?;
    let certificate = connection
        .certificate
        .clone()
        .ok_or_else(|| Error::denied("controller client certificate is required"))?;
    let node = controllers::authorize(&connection.identity, &certificate)?;
    let (authority, identity) = (
        connection.authority.clone(),
        Arc::clone(&connection.identity),
    );
    connection
        .operations
        .run(move || controllers::check_removed(&authority, &identity, node))
        .await?;
    Ok(node)
}

fn controller_listener(connection: &Connection) -> Result<()> {
    if connection.transport_peer.is_some() {
        return Err(Error::denied(
            "controller requests require the controller listener",
        ));
    }
    Ok(())
}

async fn join(
    request: Request<Incoming>,
    connection: &Connection,
) -> Result<controllers::JoinReply> {
    controller_listener(connection)?;
    let request = parse(
        &body(request, Route::JoinController).await?,
        "invalid join request",
    )?;
    let (authority, identity) = (
        connection.authority.clone(),
        Arc::clone(&connection.identity),
    );
    connection
        .operations
        .run(move || controllers::join(&authority, &identity, &request))
        .await
}

async fn raft(request: Request<Incoming>, connection: &Connection) -> Result<Vec<u8>> {
    controller_member(connection).await?;
    let request = parse(&body(request, Route::Raft).await?, "invalid raft request")?;
    json(&connection.authority.serve_raft(request).await)
}

async fn controller_artifact(
    request: Request<Incoming>,
    connection: &Connection,
) -> Result<Vec<u8>> {
    controller_member(connection).await?;
    let body = body(request, Route::ControllerArtifact).await?;
    let root = Arc::clone(&connection.root);
    connection
        .operations
        .run(move || artifacts::serve(&root, &body))
        .await
}

async fn controller_keyring(
    request: Request<Incoming>,
    connection: &Connection,
) -> Result<Vec<u8>> {
    controller_member(connection).await?;
    body(request, Route::ControllerKeyring).await?;
    keyring::serve(&connection.keyring)
}

fn json_reply(result: Result<impl Serialize>) -> Response<Full<Bytes>> {
    reply(result.and_then(|value| json(&value)), JSON)
}

fn reply(result: Result<Vec<u8>>, content_type: &'static str) -> Response<Full<Bytes>> {
    match result {
        Ok(bytes) => respond(StatusCode::OK, Bytes::from(bytes), content_type),
        Err(error) => failure(&error),
    }
}

fn respond(status: StatusCode, body: Bytes, content_type: &'static str) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(body));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
}

// Every refusal is the JSON error body with the status of its category,
// except a follower's, which names the leader when it knows one.
pub(crate) fn failure(error: &Error) -> Response<Full<Bytes>> {
    let body =
        serde_json::to_vec(error).unwrap_or_else(|_| error.report().to_string().into_bytes());
    let Some(leader) = error.leader() else {
        return respond(error.status(), Bytes::from(body), JSON);
    };
    let mut response = respond(StatusCode::MISDIRECTED_REQUEST, Bytes::from(body), JSON);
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
