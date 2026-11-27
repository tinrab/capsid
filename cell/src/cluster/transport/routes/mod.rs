mod attachments;
mod workspaces;

#[cfg(feature = "fault-injection")]
use cell_protocol::ErrorReport;
use std::{path::Path, sync::Arc};

use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    body::{Bytes, Incoming},
    http::{HeaderValue, Request, Response, StatusCode},
};
use serde::de::DeserializeOwned;
use tokio::sync::OwnedSemaphorePermit;
use zeroize::Zeroizing;
use cell_model::cluster::Role;

use super::{
    CREDENTIAL_VERSION, Context, LEADER_HEADER, Route,
    route::{Audience, Traffic},
};
use crate::{
    cluster::{
        Enrollment, PeerDigest, Renewal, controllers::{self, artifacts},
        dispatch::{self, Call, Caller},
        egress_authority, guest_calls, now, peers,
        proxy::relay,
        registry::Registry,
        sessions::{Connect, Disconnect, Heartbeat},
    },
    error::{self, Error, Result},
    guest::{GuestReply, attach, decide_waiting},
    host, versions,
};
#[cfg(feature = "fault-injection")]
use crate::{egress::grants::Handle, fault};
use cell_model::{AttemptId, Category};

struct SecretBytes {
    bytes: Zeroizing<Vec<u8>>,
    _permit: Option<OwnedSemaphorePermit>,
}

impl AsRef<[u8]> for SecretBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

pub(crate) async fn handle(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    context: Context,
) -> Response<Full<Bytes>> {
    let Some(route) = Route::parse(request.uri().path()) else {
        return text(
            StatusCode::FORBIDDEN,
            "endpoint is not authorized on the cluster worker listener",
        );
    };
    if !traffic_allows(context.transport_protocol, route.traffic()) {
        return text(
            StatusCode::FORBIDDEN,
            "request uses the wrong management traffic class",
        );
    }

    if request.method() != route.method() {
        return text(StatusCode::FORBIDDEN, "endpoint uses another method");
    }

    if route.audience() == Audience::Controllers {
        return reply(route, controller(request, route, &context).await, None);
    }

    if !context.leading {
        return misdirected(&context);
    }

    if route == Route::Guest {
        return reply(route, guest(request, peer, &context).await, None);
    }

    if let Some(transport) = &context.transport_peer
        && !route.binds_peer()
    {
        let (root, identity) = (Arc::clone(&context.root), Arc::clone(&context.identity));
        let (certificate, transport_peer) = (peer.clone(), transport.id);
        let authorized = context
            .operations
            .run(move || {
                let certificate = require_peer(certificate)?;
                Registry::open(&root.join("cluster"), &identity)?.authorize_transport_peer(
                    transport_peer,
                    &certificate,
                    now()?,
                )
            })
            .await;
        match authorized {
            Ok(binding) => transport.arm(binding),
            Err(_) => {
                return text(
                    StatusCode::FORBIDDEN,
                    "management peer binding is not authorized",
                );
            }
        }
    }

    match route {
        Route::WorkspaceData => workspaces::open(request, peer, context)
            .await
            .unwrap_or_else(|error| upgrade_failure(&error)),
        Route::Attachments | Route::Attachment => attachments::serve(request, route, peer, context)
            .await
            .unwrap_or_else(|error| upgrade_failure(&error)),
        _ => call(request, route, peer, context).await,
    }
}

async fn call(
    request: Request<Incoming>,
    route: Route,
    peer: Option<PeerDigest>,
    context: Context,
) -> Response<Full<Bytes>> {
    let permit = if matches!(route, Route::Egress | Route::EgressCredential) {
        match Arc::clone(&context.operations.egress).try_acquire_owned() {
            Ok(permit) => Some(permit),
            Err(_) => {
                return text(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "network authority capacity exhausted",
                );
            }
        }
    } else {
        None
    };
    let result = match Limited::new(request.into_body(), route.request_limit())
        .collect()
        .await
    {
        Ok(body) => execute(route, body.to_bytes(), peer, &context).await,
        Err(_) => Err(Error::invalid("cluster request exceeds its size limit")),
    };
    reply(route, result, permit)
}

async fn execute(
    route: Route,
    body: Bytes,
    peer: Option<PeerDigest>,
    context: &Context,
) -> Result<Vec<u8>> {
    let call = match route {
        Route::Execution => Call::Poll(Box::new(parse(&body, "invalid execution poll")?)),
        Route::Artifact => Call::Asset(parse(&body, "invalid artifact request")?),
        Route::SecretEnvironment => {
            Call::SecretEnvironment(parse(&body, "invalid secret environment request")?)
        }
        Route::Egress | Route::EgressCredential => Call::Egress {
            request: Box::new(
                serde_json::from_slice(&body)
                    .map_err(|_| Error::denied("enrolled network authority denied"))?,
            ),
            channel: if route == Route::EgressCredential {
                egress_authority::Channel::Credential
            } else {
                egress_authority::Channel::Grant
            },
        },
        Route::Private => Call::PrivateServices(
            serde_json::from_slice(&body)
                .map_err(|_| Error::denied("invalid private-service request"))?,
        ),
        Route::DirectAttachment => Call::DirectAttachment {
            request: parse(&body, "invalid direct attachment request")?,
            broker: Arc::clone(&context.attachments),
        },
        Route::ProxyRoutes | Route::ProxyOutbound => {
            Call::ProxyRoutes(parse(&body, "invalid proxy route poll")?)
        }
        Route::ProxyClose => Call::ProxyClose(parse(&body, "invalid proxy close request")?),
        _ => return registry(route, &body, peer, context).await,
    };
    let caller = Caller {
        peer: require_peer(peer)?,
        epoch: context.epoch,
    };
    #[cfg(feature = "fault-injection")]
    let termination = call.termination();
    let result = owner(context, dispatch::ControlRequest::Worker { caller, call }).await;
    #[cfg(feature = "fault-injection")]
    let result = match route {
        Route::Egress => grant_reply(&context.root, result, termination).await,
        _ => result,
    };
    result
}

async fn owner(context: &Context, request: dispatch::ControlRequest) -> Result<Vec<u8>> {
    let owner = context
        .execution
        .get()
        .cloned()
        .ok_or_else(|| Error::busy("controller execution owner is unavailable"))?;
    context.operations.run(move || owner.call(request)).await
}

async fn registry(
    route: Route,
    body: &[u8],
    peer: Option<PeerDigest>,
    context: &Context,
) -> Result<Vec<u8>> {
    let (root, identity) = (Arc::clone(&context.root), Arc::clone(&context.identity));
    let (epoch, transport_peer) = (context.epoch, context.transport_peer.clone());
    let body = body.to_vec();
    context
        .operations
        .run(move || {
            let mut registry = Registry::open(&root.join("cluster"), &identity)?;
            let current = now()?;
            let reply =
                match route {
                    Route::Enroll => {
                        let request: Enrollment = parse(&body, "invalid enrollment request")?;
                        serde_json::to_vec(&registry.enroll(&request, current)?)
                    }
                    Route::ProxyRelay => {
                        // Relay liveness is registry metadata. It must not wait behind
                        // image preparation or execution work in the controller actor.
                        let request = parse(&body, "invalid proxy relay poll")?;
                        return relay::execute(&mut registry, &require_peer(peer)?, epoch, request);
                    }
                    Route::WorkerPeerAuthority | Route::ProxyPeerAuthority => {
                        let certificate = require_peer(peer)?;
                        authenticate(&registry, route, &certificate, current)?;
                        let request: peers::Check = parse(&body, "invalid peer authority request")?;
                        if request.version != versions::STATE_RECORD {
                            return Err(Error::invalid("unsupported peer authority request"));
                        }
                        serde_json::to_vec(&registry.binding_for_peer(request.peer, current)?)
                    }
                    Route::WorkerIdentity | Route::ProxyIdentity => serde_json::to_vec(
                        &authenticate(&registry, route, &require_peer(peer)?, current)?,
                    ),
                    Route::WorkerRenew | Route::ProxyRenew => {
                        let peer = require_peer(peer)?;
                        let request: Renewal = parse(&body, "invalid renewal request")?;
                        let certificate = if route == Route::ProxyRenew {
                            registry.renew_as(&peer, &request, current, Role::Proxy)?
                        } else {
                            registry.renew(&peer, &request, current)?
                        };
                        serde_json::to_vec(&certificate)
                    }
                    Route::WorkerPeerBinding | Route::ProxyPeerBinding => {
                        let peer = require_peer(peer)?;
                        let request: peers::BindRequest =
                            parse(&body, "invalid peer binding request")?;
                        if transport_peer.is_some_and(|transport| transport.id != request.peer) {
                            return Err(Error::denied("binding proof differs from Noise peer"));
                        }

                        let role = if route == Route::ProxyPeerBinding {
                            Role::Proxy
                        } else {
                            Role::Worker
                        };
                        serde_json::to_vec(&registry.bind_peer(&peer, role, &request, current)?)
                    }
                    Route::Connect => {
                        let request: Connect = parse(&body, "invalid worker connection request")?;
                        serde_json::to_vec(&registry.connect(
                            &require_peer(peer)?,
                            &request,
                            epoch,
                            current,
                        )?)
                    }
                    Route::Heartbeat => {
                        let request: Heartbeat = parse(&body, "invalid worker observation")?;
                        serde_json::to_vec(&registry.heartbeat(
                            &require_peer(peer)?,
                            &request,
                            epoch,
                            current,
                            host::boot_time()?.ms,
                        )?)
                    }
                    Route::Disconnect => {
                        let request: Disconnect = parse(&body, "invalid worker disconnect")?;
                        serde_json::to_vec(&registry.disconnect(
                            &require_peer(peer)?,
                            &request,
                            epoch,
                            current,
                        )?)
                    }
                    _ => {
                        return Err(Error::denied(
                            "endpoint is not authorized on the cluster worker listener",
                        ));
                    }
                };
            Ok(reply?)
        })
        .await
}

fn authenticate(
    registry: &Registry<'_>,
    route: Route,
    certificate: &PeerDigest,
    current: i64,
) -> Result<crate::cluster::MemberInfo> {
    match route {
        Route::ProxyIdentity | Route::ProxyPeerAuthority => {
            registry.authenticate_proxy(certificate, current)
        }
        _ => registry.authenticate(certificate, current),
    }
}

fn parse<T: DeserializeOwned>(body: &[u8], message: &'static str) -> Result<T> {
    serde_json::from_slice(body).map_err(|error| Error::invalid(message).with_source(error))
}

#[cfg(feature = "fault-injection")]
async fn grant_reply(
    root: &Path,
    result: Result<Vec<u8>>,
    termination: Option<AttemptId>,
) -> Result<Vec<u8>> {
    let bytes = result?;
    // Only a committed launch returns a Handle. Accounting replies have another
    // shape, and raw credentials never enter this test-only decoder.
    if let Ok(handle) = serde_json::from_slice::<Handle>(&bytes) {
        let attempt = handle.scope.attempt.to_string();
        fault::reject_egress_launch(root, handle.scope.attempt).await?;
        fault::delay_reply(root, "egress_launch_delayed", &attempt).await?;
        fault::reply(root, "egress_launch_reply", &attempt).await?;
    } else if bytes == b"null"
        && let Some(attempt) = termination
    {
        // Termination is the only metadata action returning a null success.
        // Hold its acknowledgement after the durable cleanup transaction.
        fault::reply(root, "egress_termination_reply", &attempt.to_string()).await?;
    }
    Ok(bytes)
}

fn traffic_allows(protocol: Option<&str>, traffic: Traffic) -> bool {
    protocol.is_none_or(|protocol| (protocol == peers::BULK_PROTOCOL) == (traffic == Traffic::Bulk))
}

async fn controller(
    request: Request<Incoming>,
    route: Route,
    context: &Context,
) -> Result<Vec<u8>> {
    if context.transport_peer.is_some() {
        return Err(Error::denied(
            "controller requests require the controller listener",
        ));
    }

    let body = Limited::new(request.into_body(), route.request_limit())
        .collect()
        .await
        .map_err(|_| Error::invalid("controller request exceeds its size limit"))?
        .to_bytes();
    let root = Arc::clone(&context.root);
    let identity = Arc::clone(&context.identity);
    if route == Route::JoinController {
        return context
            .operations
            .run(move || controllers::join(&root, &identity, &body))
            .await;
    }

    let certificate = context
        .certificate
        .clone()
        .ok_or_else(|| Error::denied("controller client certificate is required"))?;
    let node = controllers::authorize(&identity, &certificate)?;
    {
        let (root, identity) = (Arc::clone(&root), Arc::clone(&identity));
        context
            .operations
            .run(move || controllers::check_removed(&root, &identity, node))
            .await?;
    }

    if route == Route::ControllerArtifact {
        return context
            .operations
            .run(move || artifacts::serve(&root, &body))
            .await;
    }
    controllers::serve(&root, &body).await
}

fn require_peer(peer: Option<PeerDigest>) -> Result<PeerDigest> {
    peer.ok_or_else(|| Error::denied("worker client certificate is required"))
}

async fn guest(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    context: &Context,
) -> Result<Vec<u8>> {
    let peer = require_peer(peer)?;
    let body = Limited::new(request.into_body(), Route::Guest.request_limit())
        .collect()
        .await
        .map_err(|_| Error::invalid("cluster request exceeds its size limit"))?
        .to_bytes();
    let request: guest_calls::GuestCallRequest = parse(&body, "invalid guest request")?;
    let owner = context
        .execution
        .get()
        .ok_or_else(|| Error::busy("controller execution owner is unavailable"))?;
    let reply = decide_waiting(&owner.commits, &request.call, || {
        let caller = Caller {
            peer: peer.clone(),
            epoch: context.epoch,
        };
        let call = Call::Guest(request.clone());
        async move {
            let reply = self::owner(context, dispatch::ControlRequest::Worker { caller, call }).await?;
            serde_json::from_slice::<GuestReply>(&reply)
                .map_err(|error| Error::internal("invalid guest reply").with_source(error))
        }
    })
    .await?;
    Ok(serde_json::to_vec(
        &attach(reply, &context.attachments).await?,
    )?)
}

fn reply(
    route: Route,
    result: Result<Vec<u8>>,
    permit: Option<OwnedSemaphorePermit>,
) -> Response<Full<Bytes>> {
    let (status, bytes) = outcome(result);
    let bytes = if matches!(route, Route::Egress | Route::EgressCredential) {
        Bytes::from_owner(SecretBytes {
            bytes: Zeroizing::new(bytes),
            _permit: permit,
        })
    } else {
        Bytes::from(bytes)
    };
    let mut response = Response::new(Full::new(bytes));
    *response.status_mut() = status;
    let binary = matches!(route, Route::Artifact | Route::EgressCredential);
    response.headers_mut().insert(
        "content-type",
        HeaderValue::from_static(if binary && status == StatusCode::OK {
            "application/octet-stream"
        } else {
            "application/json"
        }),
    );
    if route == Route::EgressCredential {
        let headers = response.headers_mut();
        headers.insert(
            "x-cell-credential-version",
            HeaderValue::from_static(CREDENTIAL_VERSION),
        );
        headers.insert("cache-control", HeaderValue::from_static("no-store"));
    }
    response
}

fn outcome(result: Result<Vec<u8>>) -> (StatusCode, Vec<u8>) {
    match result {
        Ok(bytes) => (StatusCode::OK, bytes),
        Err(error) if error::leader(&error).is_some() => (
            StatusCode::MISDIRECTED_REQUEST,
            error.report().to_string().into_bytes(),
        ),
        Err(error) => (
            StatusCode::from_u16(error.category().status())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            serde_json::to_vec(&error).unwrap_or_else(|_| error.report().to_string().into_bytes()),
        ),
    }
}

fn text(status: StatusCode, message: &'static str) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::from_static(message.as_bytes())));
    *response.status_mut() = status;
    response
}

fn misdirected(context: &Context) -> Response<Full<Bytes>> {
    // Only the leading controller serves nodes; followers replicate.
    let mut response = text(StatusCode::MISDIRECTED_REQUEST, crate::store::NOT_LEADER);
    if let Some(leader) = context
        .leader
        .as_deref()
        .and_then(|leader| HeaderValue::from_str(leader).ok())
    {
        response.headers_mut().insert(LEADER_HEADER, leader);
    }
    response
}

fn upgrade_failure(error: &Error) -> Response<Full<Bytes>> {
    let status = if error.category() == Category::PermissionDenied {
        StatusCode::FORBIDDEN
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    Response::builder()
        .status(status)
        .body(Full::new(Bytes::from(error.report().to_string())))
        .unwrap_or_else(|_| Response::new(Full::new(Bytes::new())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_peer_management_paths_cannot_cross_control_and_bulk_classes() {
        for route in [Route::Egress, Route::EgressCredential] {
            assert_eq!(route.traffic(), Traffic::Bulk);
            assert!(!traffic_allows(
                Some(peers::CONTROL_PROTOCOL),
                route.traffic()
            ));
            assert!(traffic_allows(Some(peers::BULK_PROTOCOL), route.traffic()));
        }
        for traffic in [Traffic::Control, Traffic::Bulk] {
            assert!(traffic_allows(None, traffic));
        }
        assert!(traffic_allows(
            Some(peers::CONTROL_PROTOCOL),
            Traffic::Control
        ));
        assert!(!traffic_allows(
            Some(peers::CONTROL_PROTOCOL),
            Traffic::Bulk
        ));
        assert!(traffic_allows(Some(peers::BULK_PROTOCOL), Traffic::Bulk));
        assert!(!traffic_allows(
            Some(peers::BULK_PROTOCOL),
            Traffic::Control
        ));
    }
}
