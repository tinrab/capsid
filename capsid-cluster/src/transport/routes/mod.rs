mod attachments;
mod workspaces;

#[cfg(feature = "fault-injection")]
use std::path::Path;
use std::sync::Arc;

use capsid_cluster_protocol::{
    CREDENTIAL_VERSION, LEADER_HEADER, Route,
    route::{Audience, Traffic},
};
use capsid_cluster_protocol::{
    Enrollment, Renewal,
    sessions::{Connect, Disconnect, Heartbeat},
};
use capsid_cluster_registry::Registry;
use capsid_controller as controller;
use capsid_error::{self as error, Error, Result};
use capsid_identity::PeerDigest;
#[cfg(feature = "fault-injection")]
use capsid_model::AttemptId;
use capsid_model::{Category, api::NOT_LEADER, time::UnixMillis};
use capsid_protocol::ErrorReport;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    body::{Bytes, Incoming},
    http::{HeaderValue, Request, Response, StatusCode},
};
use serde::{Serialize, de::DeserializeOwned};
use tokio::sync::OwnedSemaphorePermit;
use zeroize::Zeroizing;

use super::Context;
#[cfg(feature = "fault-injection")]
use capsid_fault as fault;
use capsid_guest_gateway::{attach, calls, decide_waiting};
use capsid_membership::peers;
use capsid_model::versions;

use crate::{
    controllers::{self, artifacts},
    dispatch::{Call, Caller, Reply, WorkerRequest},
};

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
        // A client still writing a large body, such as an upload step, sees
        // a reset instead of the redirect unless the body is read first.
        let _ = body(request, route).await;
        return misdirected(&context);
    }

    if route == Route::Enroll {
        return reply(route, enroll(request, &context).await, None);
    }

    let Some(peer) = peer else {
        return reply(
            route,
            Err(Error::denied("worker client certificate is required")),
            None,
        );
    };
    if route == Route::Guest {
        return reply(route, guest(request, peer, &context).await, None);
    }

    if let Some(transport) = &context.transport_peer
        && !route.binds_peer()
    {
        let (authority, identity) = (context.authority.clone(), Arc::clone(&context.identity));
        let (certificate, transport_peer) = (peer.clone(), transport.id);
        let authorized = context
            .operations
            .run(move || {
                Registry::open(&authority, identity)?.authorize_transport_peer(
                    transport_peer,
                    &certificate,
                    UnixMillis::now(),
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

async fn body(request: Request<Incoming>, route: Route) -> Result<Bytes> {
    Ok(Limited::new(request.into_body(), route.request_limit())
        .collect()
        .await
        .map_err(|_| Error::invalid("cluster request exceeds its size limit"))?
        .to_bytes())
}

async fn call(
    request: Request<Incoming>,
    route: Route,
    peer: PeerDigest,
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
    let result = match body(request, route).await {
        Ok(body) => execute(route, body, peer, &context).await,
        Err(error) => Err(error),
    };
    reply(route, result, permit)
}

async fn execute(
    route: Route,
    body: Bytes,
    peer: PeerDigest,
    context: &Context,
) -> Result<Vec<u8>> {
    let call = match route {
        Route::Execution => Call::Poll(Box::new(parse(&body, "invalid execution poll")?)),
        Route::Artifact => Call::Asset(parse(&body, "invalid artifact request")?),
        Route::Upload => Call::Upload(Box::new(parse(&body, "invalid upload request")?)),
        Route::SecretEnvironment => {
            Call::SecretEnvironment(parse(&body, "invalid secret environment request")?)
        }
        Route::Egress | Route::EgressCredential => Call::Egress {
            request: Box::new(
                serde_json::from_slice(&body)
                    .map_err(|_| Error::denied("enrolled network authority denied"))?,
            ),
            channel: if route == Route::EgressCredential {
                capsid_egress_authority::Channel::Credential
            } else {
                capsid_egress_authority::Channel::Grant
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
        Route::ProxyRelay
        | Route::PeerAuthority(_)
        | Route::Identity(_)
        | Route::Renew(_)
        | Route::PeerBinding(_)
        | Route::Connect
        | Route::Heartbeat
        | Route::Disconnect => return registry(route, &body, peer, context).await,
        Route::Raft
        | Route::JoinController
        | Route::ControllerArtifact
        | Route::Enroll
        | Route::Guest
        | Route::Attachments
        | Route::Attachment
        | Route::WorkspaceData => {
            return Err(Error::internal("route has its own cluster handler"));
        }
    };
    let caller = Caller {
        peer,
        epoch: context.epoch,
    };
    #[cfg(feature = "fault-injection")]
    let termination = call.termination();
    let reply = owner(context, WorkerRequest { caller, call }).await?;
    #[cfg(feature = "fault-injection")]
    if route == Route::Egress {
        grant_faults(&context.root, &reply, termination).await?;
    }
    reply.encode()
}

async fn owner<R: controller::Request>(context: &Context, request: R) -> Result<R::Reply> {
    let owner = context
        .execution
        .get()
        .cloned()
        .ok_or_else(|| Error::busy("controller execution owner is unavailable"))?;
    context
        .operations
        .run(move || owner.call_blocking(request))
        .await
}

async fn enroll(request: Request<Incoming>, context: &Context) -> Result<Vec<u8>> {
    let body = body(request, Route::Enroll).await?;
    let (authority, identity) = (context.authority.clone(), Arc::clone(&context.identity));
    context
        .operations
        .run(move || {
            let request: Enrollment = parse(&body, "invalid enrollment request")?;
            json(&Registry::open(&authority, identity)?.enroll(&request, UnixMillis::now())?)
        })
        .await
}

fn json(value: &impl Serialize) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(value)?)
}

// Registry metadata, such as relay liveness, must not wait behind image
// preparation or execution work in the controller actor.
async fn registry(
    route: Route,
    body: &[u8],
    peer: PeerDigest,
    context: &Context,
) -> Result<Vec<u8>> {
    let (authority, identity) = (context.authority.clone(), Arc::clone(&context.identity));
    let (epoch, transport_peer) = (context.epoch, context.transport_peer.clone());
    let body = body.to_vec();
    context
        .operations
        .run(move || {
            let mut registry = Registry::open(&authority, identity)?;
            let current = UnixMillis::now();
            match route {
                Route::ProxyRelay => {
                    let request = parse(&body, "invalid proxy relay poll")?;
                    json(&capsid_cluster_registry::relay::execute(
                        &mut registry,
                        &peer,
                        epoch,
                        request,
                        current,
                    )?)
                }
                Route::PeerAuthority(role) => {
                    registry.authenticate(&peer, current, role)?;
                    let request: peers::Check = parse(&body, "invalid peer authority request")?;
                    if request.version != versions::STATE_RECORD {
                        return Err(Error::invalid("unsupported peer authority request"));
                    }
                    json(&registry.binding_for_peer(request.peer, current)?)
                }
                Route::Identity(role) => json(&registry.authenticate(&peer, current, role)?),
                Route::Renew(role) => {
                    let request: Renewal = parse(&body, "invalid renewal request")?;
                    json(&registry.renew(&peer, &request, current, role)?)
                }
                Route::PeerBinding(role) => {
                    let request: peers::BindRequest = parse(&body, "invalid peer binding request")?;
                    if transport_peer.is_some_and(|transport| transport.id != request.peer) {
                        return Err(Error::denied("binding proof differs from Noise peer"));
                    }
                    json(&registry.bind_peer(&peer, role, &request, current)?)
                }
                Route::Connect => {
                    let request: Connect = parse(&body, "invalid worker connection request")?;
                    json(&registry.connect(&peer, &request, epoch, current)?)
                }
                Route::Heartbeat => {
                    let request: Heartbeat = parse(&body, "invalid worker observation")?;
                    json(&registry.heartbeat(
                        &peer,
                        &request,
                        epoch,
                        current,
                        capsid_host::boot_time()?.ms,
                    )?)
                }
                Route::Disconnect => {
                    let request: Disconnect = parse(&body, "invalid worker disconnect")?;
                    json(&registry.disconnect(&peer, &request, epoch, current)?)
                }
                _ => Err(Error::internal("route is not a registry route")),
            }
        })
        .await
}

fn parse<T: DeserializeOwned>(body: &[u8], message: &'static str) -> Result<T> {
    serde_json::from_slice(body).map_err(|error| Error::invalid(message).with_source(error))
}

#[cfg(feature = "fault-injection")]
async fn grant_faults(root: &Path, reply: &Reply, termination: Option<AttemptId>) -> Result<()> {
    match reply {
        Reply::Grant(handle) => {
            let attempt = handle.scope.attempt.to_string();
            fault::reject_egress_launch(root, handle.scope.attempt).await?;
            fault::delay_reply(root, "egress_launch_delayed", &attempt).await?;
            fault::reply(root, "egress_launch_reply", &attempt).await?;
        }
        // Hold a termination acknowledgement after the durable cleanup transaction.
        Reply::Empty => {
            if let Some(attempt) = termination {
                fault::reply(root, "egress_termination_reply", &attempt.to_string()).await?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn traffic_allows(protocol: Option<&str>, traffic: Traffic) -> bool {
    protocol.is_none_or(|protocol| {
        (protocol == capsid_cluster_protocol::BULK_PROTOCOL) == (traffic == Traffic::Bulk)
    })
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

    let body = body(request, route).await?;
    let root = Arc::clone(&context.root);
    let identity = Arc::clone(&context.identity);
    if route == Route::JoinController {
        let request = parse(&body, "invalid join request")?;
        let authority = context.authority.clone();
        return json(
            &context
                .operations
                .run(move || controllers::join(&authority, &identity, &request))
                .await?,
        );
    }

    let certificate = context
        .certificate
        .clone()
        .ok_or_else(|| Error::denied("controller client certificate is required"))?;
    let node = controllers::authorize(&identity, &certificate)?;
    {
        let (authority, identity) = (context.authority.clone(), Arc::clone(&identity));
        context
            .operations
            .run(move || controllers::check_removed(&authority, &identity, node))
            .await?;
    }

    if route == Route::ControllerArtifact {
        return context
            .operations
            .run(move || artifacts::serve(&root, &body))
            .await;
    }
    json(
        &context
            .authority
            .serve_raft(parse(&body, "invalid raft request")?)
            .await,
    )
}

async fn guest(request: Request<Incoming>, peer: PeerDigest, context: &Context) -> Result<Vec<u8>> {
    let body = body(request, Route::Guest).await?;
    let request: calls::GuestCallRequest = parse(&body, "invalid guest request")?;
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
            match self::owner(context, WorkerRequest { caller, call }).await? {
                Reply::Guest(reply) => Ok(reply),
                _ => Err(Error::internal("guest call returned another reply")),
            }
        }
    })
    .await?;
    json(&attach(reply, &context.attachments).await?)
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
            "x-capsid-credential-version",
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
    let mut response = text(StatusCode::MISDIRECTED_REQUEST, NOT_LEADER);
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
                Some(capsid_cluster_protocol::CONTROL_PROTOCOL),
                route.traffic()
            ));
            assert!(traffic_allows(
                Some(capsid_cluster_protocol::BULK_PROTOCOL),
                route.traffic()
            ));
        }
        for traffic in [Traffic::Control, Traffic::Bulk] {
            assert!(traffic_allows(None, traffic));
        }
        assert!(traffic_allows(
            Some(capsid_cluster_protocol::CONTROL_PROTOCOL),
            Traffic::Control
        ));
        assert!(!traffic_allows(
            Some(capsid_cluster_protocol::CONTROL_PROTOCOL),
            Traffic::Bulk
        ));
        assert!(traffic_allows(
            Some(capsid_cluster_protocol::BULK_PROTOCOL),
            Traffic::Bulk
        ));
        assert!(!traffic_allows(
            Some(capsid_cluster_protocol::BULK_PROTOCOL),
            Traffic::Control
        ));
    }
}
