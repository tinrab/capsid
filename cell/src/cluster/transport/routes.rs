//! Cluster HTTP routing with authorization beside each operation.

use super::*;
use crate::guest::{GuestReply, attach, decide_waiting};
use crate::node::Capability;
use crate::versions;

struct SecretBytes {
    bytes: zeroize::Zeroizing<Vec<u8>>,
    _permit: Option<tokio::sync::OwnedSemaphorePermit>,
}
impl AsRef<[u8]> for SecretBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
mod workspaces;

pub(super) async fn handle(
    mut request: Request<Incoming>,
    peer: Option<String>,
    context: Context,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let bulk = bulk_path(&path);
    if !traffic_class_allows(context.transport_protocol, bulk) {
        let mut response = Response::new(Full::new(Bytes::from_static(
            b"request uses the wrong management traffic class",
        )));
        *response.status_mut() = StatusCode::FORBIDDEN;
        return Ok(response);
    }
    if path == controllers::RAFT_PATH || path == controllers::JOIN_PATH || path == artifacts::PATH {
        let result = controller(request, &path, &context).await;
        let (status, bytes) = match result {
            Ok(bytes) => (StatusCode::OK, bytes),
            Err(error) => (
                StatusCode::from_u16(crate::error::Category::from_io(&error).status())
                    .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                format!("{error}").into_bytes(),
            ),
        };
        let mut response = Response::new(Full::new(Bytes::from(bytes)));
        *response.status_mut() = status;
        return Ok(response);
    }
    if !context.leading {
        // Only the leading controller serves nodes; followers replicate.
        let body = match &context.leader {
            Some(leader) => format!(
                "{}{}{leader}",
                crate::store::NOT_LEADER,
                client::LEADER_HINT
            ),
            None => crate::store::NOT_LEADER.to_owned(),
        };
        let mut response = Response::new(Full::new(Bytes::from(body)));
        *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
        return Ok(response);
    }
    if path == super::super::guest::PATH {
        let result = guest(request, peer, &context).await;
        let (status, bytes) = match result {
            Ok(bytes) => (StatusCode::OK, bytes),
            Err(error) => (
                StatusCode::from_u16(crate::error::Category::from_io(&error).status())
                    .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                format!("{error}").into_bytes(),
            ),
        };
        let mut response = Response::new(Full::new(Bytes::from(bytes)));
        *response.status_mut() = status;
        response.headers_mut().insert(
            "content-type",
            axum::http::HeaderValue::from_static("application/json"),
        );
        return Ok(response);
    }
    if let Some(transport) = &context.transport_peer
        && path != "/cluster/v1/enroll"
        && path != "/worker/v1/peer-binding"
        && path != "/proxy/v1/peer-binding"
    {
        let root = Arc::clone(&context.root);
        let identity = Arc::clone(&context.identity);
        let certificate = peer.clone();
        let transport_peer = transport.id;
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
        if let Ok(binding) = authorized {
            transport.arm(binding);
        } else {
            let mut response = Response::new(Full::new(Bytes::from_static(
                b"management peer binding is not authorized",
            )));
            *response.status_mut() = StatusCode::FORBIDDEN;
            return Ok(response);
        }
    }
    if path == "/worker/v1/workspace-data" {
        return Ok(workspaces::open(request, peer, context)
            .await
            .unwrap_or_else(|error| {
                let status = if error.kind() == io::ErrorKind::PermissionDenied {
                    StatusCode::FORBIDDEN
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                };
                Response::builder()
                    .status(status)
                    .body(Full::new(Bytes::from(error.to_string())))
                    .unwrap_or_else(|_| Response::new(Full::new(Bytes::new())))
            }));
    }
    if path == "/worker/v1/attachments" || path == "/worker/v1/attachment" {
        let upgrade = hyper::upgrade::on(&mut request);
        return Ok(attachment(request, upgrade, peer, context)
            .await
            .unwrap_or_else(|error| {
                let mut response = Response::new(Full::new(Bytes::from(error.to_string())));
                *response.status_mut() = if error.kind() == io::ErrorKind::PermissionDenied {
                    StatusCode::FORBIDDEN
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                };
                response
            }));
    }
    let Context {
        root,
        identity,
        operations,
        epoch,
        execution,
        attachments,
        transport_peer,
        transport_protocol: _,
        certificate: _,
        leading: _,
        leader: _,
    } = context;
    let direct_attachment = path == "/worker/v1/direct-attachment";
    let artifact = path == "/worker/v1/artifact";
    let execution_request = path == "/worker/v1/execution";
    let secret_environment = path == "/worker/v1/secret-environment";
    let egress_request =
        path == super::super::egress::PATH || path == super::super::egress::CREDENTIAL_PATH;
    let credential_response = path == super::super::egress::CREDENTIAL_PATH;
    #[cfg(feature = "fault-injection")]
    let grant_reply_root = (egress_request && !credential_response).then(|| Arc::clone(&root));
    #[cfg(feature = "fault-injection")]
    let termination_reply = Arc::new(OnceLock::new());
    #[cfg(feature = "fault-injection")]
    let termination_binding = Arc::clone(&termination_reply);
    let egress_permit = if egress_request {
        match Arc::clone(&operations.egress).try_acquire_owned() {
            Ok(permit) => Some(permit),
            Err(_) => {
                let mut response = Response::new(Full::new(Bytes::from_static(
                    b"network authority capacity exhausted",
                )));
                *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
                return Ok(response);
            }
        }
    } else {
        None
    };
    let private_services = path == "/worker/v1/private";
    let proxy_request = path == "/proxy/v1/routes"
        || path == "/proxy/v1/close"
        || path == "/proxy/v1/relay"
        || path == "/proxy/v1/outbound";
    let limit = if egress_request {
        super::super::egress::BODY_LIMIT
    } else if execution_request || proxy_request || secret_environment {
        crate::cluster::dispatch::EXECUTION_BODY_LIMIT
    } else {
        BODY_LIMIT
    };
    let body = Limited::new(request.into_body(), limit).collect().await;
    let result = match body {
        Ok(body) => {
            operations
                .run(move || {
                    if path == "/worker/v1/execution"
                        || path == "/worker/v1/artifact"
                        || proxy_request
                        || direct_attachment
                        || secret_environment
                        || egress_request
                        || private_services
                    {
                        if method != Method::POST {
                            return Err(io::Error::new(
                                io::ErrorKind::PermissionDenied,
                                "execution requires POST",
                            ));
                        }
                        let peer = require_peer(peer)?;
                        if path == "/proxy/v1/relay" {
                            // Relay liveness is registry metadata. It must not wait behind
                            // image preparation or execution work in the controller actor.
                            let mut registry = Registry::open(&root.join("cluster"), &identity)?;
                            return crate::cluster::proxy::relay::execute(
                                &mut registry,
                                &peer,
                                epoch,
                                &body.to_bytes(),
                            );
                        }
                        let owner = execution.get().ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::NotConnected,
                                "controller execution owner is unavailable",
                            )
                        })?;
                        let body = body.to_bytes().to_vec();
                        #[cfg(feature = "fault-injection")]
                        if egress_request
                            && !credential_response
                            && let Ok(request) =
                                serde_json::from_slice::<super::super::egress::Request>(&body)
                            && let super::super::egress::Action::Terminated { owner, .. } =
                                request.action
                        {
                            let _ = termination_binding.set(owner.attempt);
                        }
                        let request = if private_services {
                            crate::cluster::dispatch::Request::PrivateServices { peer, epoch, body }
                        } else if direct_attachment {
                            crate::cluster::dispatch::Request::DirectAttachment {
                                peer,
                                epoch,
                                body,
                                broker: attachments,
                            }
                        } else if proxy_request {
                            crate::cluster::dispatch::Request::ProxyRoutes {
                                peer,
                                epoch,
                                body,
                                closing: path == "/proxy/v1/close",
                            }
                        } else if egress_request {
                            crate::cluster::dispatch::Request::Egress {
                                peer,
                                epoch,
                                body,
                                credential: credential_response,
                            }
                        } else if secret_environment {
                            crate::cluster::dispatch::Request::SecretEnvironment {
                                peer,
                                epoch,
                                body,
                            }
                        } else if path == "/worker/v1/execution" {
                            crate::cluster::dispatch::Request::Poll { peer, epoch, body }
                        } else {
                            crate::cluster::dispatch::Request::Asset { peer, epoch, body }
                        };
                        return owner.call(request);
                    }
                    let mut registry = Registry::open(&root.join("cluster"), &identity)?;
                    let current = now()?;
                    match (method, path.as_str()) {
                        (
                            Method::POST,
                            "/worker/v1/peer-authority" | "/proxy/v1/peer-authority",
                        ) => {
                            let certificate = require_peer(peer)?;
                            if path == "/proxy/v1/peer-authority" {
                                registry.authenticate_proxy(&certificate, current)?;
                            } else {
                                registry.authenticate(&certificate, current)?;
                            }
                            let request: super::super::peers::Check =
                                serde_json::from_slice(&body.to_bytes())
                                    .map_err(io::Error::other)?;
                            if request.version != versions::STATE {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidInput,
                                    "unsupported peer authority request",
                                ));
                            }
                            serde_json::to_vec(&registry.binding_for_peer(request.peer, current)?)
                                .map_err(io::Error::other)
                        }
                        (Method::POST, "/cluster/v1/enroll") => {
                            let request: Enrollment = serde_json::from_slice(&body.to_bytes())
                                .map_err(|_| io::Error::other("invalid enrollment request"))?;
                            serde_json::to_vec(&registry.enroll(&request, current)?)
                                .map_err(io::Error::other)
                        }
                        (Method::GET, "/worker/v1/identity" | "/proxy/v1/identity") => {
                            let peer = require_peer(peer)?;
                            let member = if path == "/proxy/v1/identity" {
                                registry.authenticate_proxy(&peer, current)?
                            } else {
                                registry.authenticate(&peer, current)?
                            };
                            serde_json::to_vec(&member).map_err(io::Error::other)
                        }
                        (Method::POST, "/worker/v1/renew" | "/proxy/v1/renew") => {
                            let peer = require_peer(peer)?;
                            let request: Renewal = serde_json::from_slice(&body.to_bytes())
                                .map_err(|_| io::Error::other("invalid renewal request"))?;
                            let certificate = if path == "/proxy/v1/renew" {
                                registry.renew_as(&peer, &request, current, Role::Proxy)?
                            } else {
                                registry.renew(&peer, &request, current)?
                            };
                            serde_json::to_vec(&certificate).map_err(io::Error::other)
                        }
                        (Method::POST, "/worker/v1/peer-binding" | "/proxy/v1/peer-binding") => {
                            let peer = require_peer(peer)?;
                            let request: super::super::peers::BindRequest =
                                serde_json::from_slice(&body.to_bytes()).map_err(|_| {
                                    io::Error::other("invalid peer binding request")
                                })?;
                            if transport_peer.is_some_and(|peer| peer.id != request.peer) {
                                return Err(io::Error::new(
                                    io::ErrorKind::PermissionDenied,
                                    "binding proof differs from Noise peer",
                                ));
                            }
                            let role = if path == "/proxy/v1/peer-binding" {
                                Role::Proxy
                            } else {
                                Role::Worker
                            };
                            let binding = registry.bind_peer(&peer, role, &request, current)?;
                            serde_json::to_vec(&binding).map_err(io::Error::other)
                        }
                        (Method::POST, "/worker/v1/connect") => {
                            let peer = require_peer(peer)?;
                            let request: Connect = serde_json::from_slice(&body.to_bytes())
                                .map_err(|_| {
                                    io::Error::new(
                                        io::ErrorKind::InvalidInput,
                                        "invalid worker connection request",
                                    )
                                })?;
                            serde_json::to_vec(&registry.connect(&peer, &request, epoch, current)?)
                                .map_err(io::Error::other)
                        }
                        (Method::POST, "/worker/v1/heartbeat") => {
                            let peer = require_peer(peer)?;
                            let request: Heartbeat = serde_json::from_slice(&body.to_bytes())
                                .map_err(|_| {
                                    io::Error::new(
                                        io::ErrorKind::InvalidInput,
                                        "invalid worker observation",
                                    )
                                })?;
                            serde_json::to_vec(&registry.heartbeat(
                                &peer,
                                &request,
                                epoch,
                                current,
                                crate::host::boot_time()?.millis,
                            )?)
                            .map_err(io::Error::other)
                        }
                        (Method::POST, "/worker/v1/disconnect") => {
                            let peer = require_peer(peer)?;
                            let request: Disconnect = serde_json::from_slice(&body.to_bytes())
                                .map_err(|_| {
                                    io::Error::new(
                                        io::ErrorKind::InvalidInput,
                                        "invalid worker disconnect",
                                    )
                                })?;
                            serde_json::to_vec(
                                &registry.disconnect(&peer, &request, epoch, current)?,
                            )
                            .map_err(io::Error::other)
                        }
                        _ => Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            "endpoint is not authorized on the cluster worker listener",
                        )),
                    }
                })
                .await
        }
        Err(_) => Err(io::Error::other("cluster request exceeds its size limit")),
    };
    #[cfg(feature = "fault-injection")]
    let result = match grant_reply_root {
        Some(root) => grant_reply(&root, result, termination_reply.get().copied()).await,
        None => result,
    };
    let (status, bytes) = match result {
        Ok(bytes) => (StatusCode::OK, bytes),
        Err(error) => (
            StatusCode::from_u16(crate::error::Category::from_io(&error).status())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            format!("{error}").into_bytes(),
        ),
    };
    let bytes = if egress_request {
        Bytes::from_owner(SecretBytes {
            bytes: zeroize::Zeroizing::new(bytes),
            _permit: egress_permit,
        })
    } else {
        Bytes::from(bytes)
    };
    let mut response = Response::new(Full::new(bytes));
    *response.status_mut() = status;
    response.headers_mut().insert(
        "content-type",
        axum::http::HeaderValue::from_static(
            if (artifact || credential_response) && status == StatusCode::OK {
                "application/octet-stream"
            } else {
                "application/json"
            },
        ),
    );
    if credential_response {
        response.headers_mut().insert(
            "x-cell-credential-version",
            axum::http::HeaderValue::from_static("1"),
        );
        response.headers_mut().insert(
            "cache-control",
            axum::http::HeaderValue::from_static("no-store"),
        );
    }
    Ok(response)
}

#[cfg(feature = "fault-injection")]
async fn grant_reply(
    root: &Path,
    result: io::Result<Vec<u8>>,
    termination: Option<crate::domain::AttemptId>,
) -> io::Result<Vec<u8>> {
    let bytes = result?;
    // Only a committed launch returns a Handle. Accounting replies have another
    // shape, and raw credentials never enter this test-only decoder.
    if let Ok(handle) = serde_json::from_slice::<crate::egress::grants::Handle>(&bytes) {
        crate::fault::reject_egress_launch(root, handle.scope.attempt).await?;
        crate::fault::delay_reply(
            root,
            "egress_launch_delayed",
            &handle.scope.attempt.to_string(),
        )
        .await?;
        crate::fault::reply(
            root,
            "egress_launch_reply",
            &handle.scope.attempt.to_string(),
        )
        .await?;
    } else if bytes == b"null"
        && let Some(attempt) = termination
    {
        // Termination is the only metadata action returning a null success.
        // Hold its acknowledgement after the durable cleanup transaction.
        crate::fault::reply(root, "egress_termination_reply", &attempt.to_string()).await?;
    }
    Ok(bytes)
}

fn traffic_class_allows(protocol: Option<&str>, bulk: bool) -> bool {
    protocol.is_none_or(|protocol| (protocol == super::super::peers::BULK_PROTOCOL) == bulk)
}

async fn attachment(
    request: Request<Incoming>,
    upgrade: hyper::upgrade::OnUpgrade,
    peer: Option<String>,
    context: Context,
) -> io::Result<Response<Full<Bytes>>> {
    let Context {
        root,
        identity,
        operations,
        epoch,
        execution,
        attachments: broker,
        ..
    } = context;
    use crate::cluster::attachments::{
        Claim, PREPARE_TTL, PROTOCOL, Poll,
        direct::{Handshake, read},
    };
    if request.method() != Method::POST {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "attachments require POST",
        ));
    }
    let polling = request.uri().path() == "/worker/v1/attachments";
    let upgrading = request
        .headers()
        .get("upgrade")
        .is_some_and(|v| v == PROTOCOL)
        && request
            .headers()
            .get("connection")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| {
                v.split(',')
                    .any(|v| v.trim().eq_ignore_ascii_case("upgrade"))
            });
    let bytes = Limited::new(request.into_body(), BODY_LIMIT)
        .collect()
        .await
        .map_err(io::Error::other)?
        .to_bytes();
    let peer = require_peer(peer)?;
    let (session, claim) = if polling {
        (
            serde_json::from_slice::<Poll>(&bytes)
                .map_err(io::Error::other)?
                .session,
            None,
        )
    } else {
        let claim: Claim = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
        if !upgrading {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "attachment requires the worker upgrade protocol",
            ));
        }
        (claim.session, Some(claim))
    };
    let (directory, authority, certificate, selected) = (
        Arc::clone(&root),
        Arc::clone(&identity),
        peer.clone(),
        Arc::clone(&broker),
    );
    let (bytes, claimed) = operations
        .run(move || {
            Registry::open(&directory.join("cluster"), &authority)?.with_execution(
                &certificate,
                session,
                epoch,
                |report| {
                    if let Some(claim) = claim {
                        Ok((Vec::new(), Some(selected.claim(claim)?)))
                    } else {
                        Ok((
                            selected.poll(
                                session,
                                report.has(Capability::RemoteCopy),
                                report.has(Capability::Management),
                                report.has(Capability::WorkspaceStorage),
                                report.has(Capability::WorkspaceData),
                            )?,
                            None,
                        ))
                    }
                },
            )
        })
        .await?;
    let Some(claimed) = claimed else {
        return Ok(Response::new(Full::new(Bytes::from(bytes))));
    };
    let target = claimed.target.clone();
    let access = claimed.access;
    let cancel = claimed.cancel.clone();
    broker.tasks.spawn(async move {
        let Ok(Ok(upgraded)) = tokio::time::timeout(Duration::from_secs(3), upgrade).await else {
            let _ = claimed.response.send(Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "worker attachment upgrade failed; the operation was not started",
            )));
            return;
        };
        let mut wire = TokioIo::new(upgraded);
        // The worker claims transport before preparing, then reports the preparation result.
        let handshake = tokio::select! {
            _=cancel.cancelled()=>return,
            result=tokio::time::timeout(PREPARE_TTL, read::<Handshake>(&mut wire))=>result,
        };
        let handshake = match handshake.unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into())) {
            Ok(handshake) => handshake,
            Err(error) => {
                eprintln!("remote attachment {} {}: preparation report: {error}", target.node, target.attempt);
                let _ = claimed.response.send(Err(io::Error::new(
                    io::ErrorKind::ConnectionAborted,
                    "worker attachment closed before preparation was reported; command outcome may be uncertain",
                )));
                return;
            }
        };
        if let Some(failure) = handshake.failure {
            let _ = claimed.response.send(Err(failure.error()));
            return;
        }
        let (channel, mut relay) = tokio::io::duplex(8192);
        if claimed.response.send(Ok(channel)).is_err() {
            return;
        }
        let monitor = async {
            loop {
                let (directory, authority, certificate, owner, selected) = (
                    Arc::clone(&root),
                    Arc::clone(&identity),
                    peer.clone(),
                    Arc::clone(&execution),
                    target.clone(),
                );
                let result =
                    operations
                        .run(move || {
                            Registry::open(&directory.join("cluster"), &authority)?
                                .with_execution(&certificate, session, epoch, |_| Ok(()))?;
                            owner
                                .get()
                                .ok_or_else(|| io::Error::other("attachment owner is unavailable"))?
                                .call(crate::cluster::dispatch::Request::AttachmentCheck {
                                    target: selected,
                                    access,
                                })?;
                            Ok(())
                        })
                        .await;
                if let Err(error) = result {
                    break Err::<(), io::Error>(error);
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        };
        let result = tokio::select! {
            _=cancel.cancelled()=>Ok(()),
            result=monitor=>result,
            result=tokio::io::copy_bidirectional_with_sizes(&mut wire, &mut relay, 8192, 8192)=>result.map(|_| ()),
        };
        if let Err(error) = result {
            cancel.cancel();
            eprintln!("remote attachment {} {}: {error}", target.node, target.attempt);
        }
    });
    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header("connection", "upgrade")
        .header("upgrade", PROTOCOL)
        .body(Full::new(Bytes::new()))
        .map_err(io::Error::other)
}

/// Controller traffic. Raft and artifacts require a controller certificate; a
/// join is authorized by its single-use controller credential.
async fn controller(
    request: Request<Incoming>,
    path: &str,
    context: &Context,
) -> io::Result<Vec<u8>> {
    if request.method() != Method::POST || context.transport_peer.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "controller requests require POST over the controller listener",
        ));
    }
    let body = Limited::new(request.into_body(), controllers::BODY_LIMIT)
        .collect()
        .await
        .map_err(|_| io::Error::other("controller request exceeds its size limit"))?
        .to_bytes();
    let root = Arc::clone(&context.root);
    let identity = Arc::clone(&context.identity);
    if path == controllers::JOIN_PATH {
        return context
            .operations
            .run(move || controllers::join(&root, &identity, &body))
            .await;
    }
    let certificate = context.certificate.clone().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "controller client certificate is required",
        )
    })?;
    let node = controllers::authorize(&identity, &certificate)?;
    {
        let (root, identity) = (Arc::clone(&root), Arc::clone(&identity));
        context
            .operations
            .run(move || controllers::check_removed(&root, &identity, node))
            .await?;
    }
    if path == artifacts::PATH {
        return context
            .operations
            .run(move || artifacts::serve(&root, &body))
            .await;
    }
    controllers::serve(&root, &body).await
}

fn require_peer(peer: Option<String>) -> io::Result<String> {
    peer.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "worker client certificate is required",
        )
    })
}

/// Decide a guest call relayed by a worker. An empty ledger read waits here
/// for an append between decisions, without holding a blocking operation.
async fn guest(
    request: Request<Incoming>,
    peer: Option<String>,
    context: &Context,
) -> io::Result<Vec<u8>> {
    if request.method() != Method::POST {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "execution requires POST",
        ));
    }
    let peer = require_peer(peer)?;
    let body = Limited::new(request.into_body(), BODY_LIMIT)
        .collect()
        .await
        .map_err(|_| io::Error::other("cluster request exceeds its size limit"))?
        .to_bytes()
        .to_vec();
    let call: super::super::guest::Request = serde_json::from_slice(&body)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid guest request"))?;
    let owner = context.execution.get().cloned().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotConnected,
            "controller execution owner is unavailable",
        )
    })?;
    let epoch = context.epoch;
    let reply = decide_waiting(call.call.wait_millis, || {
        let (owner, peer, body) = (owner.clone(), peer.clone(), body.clone());
        async move {
            let reply = context
                .operations
                .run(move || {
                    owner.call(crate::cluster::dispatch::Request::Guest { peer, epoch, body })
                })
                .await?;
            serde_json::from_slice::<GuestReply>(&reply).map_err(io::Error::other)
        }
    })
    .await?;
    serde_json::to_vec(&attach(reply, &context.attachments).await?).map_err(io::Error::other)
}

#[cfg(test)]
mod traffic_class_tests {
    use super::*;

    #[test]
    fn peer_management_paths_cannot_cross_control_and_bulk_classes() {
        for path in [
            super::super::super::egress::PATH,
            super::super::super::egress::CREDENTIAL_PATH,
        ] {
            assert!(bulk_path(path));
            assert!(!traffic_class_allows(
                Some(super::super::super::peers::CONTROL_PROTOCOL),
                bulk_path(path)
            ));
            assert!(traffic_class_allows(
                Some(super::super::super::peers::BULK_PROTOCOL),
                bulk_path(path)
            ));
        }
        assert!(traffic_class_allows(None, false));
        assert!(traffic_class_allows(None, true));
        assert!(traffic_class_allows(
            Some(super::super::super::peers::CONTROL_PROTOCOL),
            false
        ));
        assert!(!traffic_class_allows(
            Some(super::super::super::peers::CONTROL_PROTOCOL),
            true
        ));
        assert!(traffic_class_allows(
            Some(super::super::super::peers::BULK_PROTOCOL),
            true
        ));
        assert!(!traffic_class_allows(
            Some(super::super::super::peers::BULK_PROTOCOL),
            false
        ));
    }
}
