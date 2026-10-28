//! Cluster HTTP routing with authorization beside each operation.

use super::*;
mod workspaces;

pub(super) async fn handle(
    mut request: Request<Incoming>,
    peer: Option<String>,
    context: Context,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let bulk = matches!(
        path.as_str(),
        "/worker/v1/artifact" | "/worker/v1/attachment" | "/worker/v1/workspace-data"
    );
    if !traffic_class_allows(context.transport_protocol, bulk) {
        let mut response = Response::new(Full::new(Bytes::from_static(
            b"request uses the wrong management traffic class",
        )));
        *response.status_mut() = StatusCode::FORBIDDEN;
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
    } = context;
    let direct_attachment = path == "/worker/v1/direct-attachment";
    let artifact = path == "/worker/v1/artifact";
    let execution_request = path == "/worker/v1/execution";
    let secret_environment = path == "/worker/v1/secret-environment";
    let private_services = path == "/worker/v1/private";
    let proxy_request = path == "/proxy/v1/routes"
        || path == "/proxy/v1/close"
        || path == "/proxy/v1/relay"
        || path == "/proxy/v1/outbound";
    let limit = if execution_request || proxy_request || secret_environment {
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
                        || private_services
                    {
                        if method != Method::POST {
                            return Err(io::Error::new(
                                io::ErrorKind::PermissionDenied,
                                "execution requires POST",
                            ));
                        }
                        let peer = require_peer(peer)?;
                        if path == "/proxy/v1/relay" || path == "/proxy/v1/outbound" {
                            // Relay liveness is registry metadata. It must not wait behind
                            // image preparation or execution work in the controller actor.
                            let mut registry = Registry::open(&root.join("cluster"), &identity)?;
                            let operation = if path == "/proxy/v1/outbound" {
                                crate::cluster::outbound::authorize
                            } else {
                                crate::cluster::proxy::relay::execute
                            };
                            return operation(&mut registry, &peer, epoch, &body.to_bytes());
                        }
                        let owner = execution.get().ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::NotConnected,
                                "controller execution owner is unavailable",
                            )
                        })?;
                        let body = body.to_bytes().to_vec();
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
                            if request.version != super::super::peers::VERSION {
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
        axum::http::HeaderValue::from_static(if artifact && status == StatusCode::OK {
            "application/octet-stream"
        } else {
            "application/json"
        }),
    );
    Ok(response)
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
    use crate::cluster::attachments::{Claim, PROTOCOL, Poll};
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
        if claim.failure.is_none() && !upgrading {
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
                        Ok((Vec::new(), selected.claim(claim)?))
                    } else {
                        Ok((
                            selected.poll(
                                session,
                                report.remote_copy_version == Some(cell_protocol::copy::VERSION),
                                report.management_version
                                    == Some(crate::remote_management::VERSION),
                                report.workspace_storage_version
                                    == Some(cell_protocol::workspace::VERSION),
                                report.workspace_data_version
                                    == Some(crate::workspace::data::VERSION),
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
            return;
        };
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
        let mut wire = TokioIo::new(upgraded);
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

fn require_peer(peer: Option<String>) -> io::Result<String> {
    peer.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "worker client certificate is required",
        )
    })
}

#[cfg(test)]
mod traffic_class_tests {
    use super::*;

    #[test]
    fn peer_management_paths_cannot_cross_control_and_bulk_classes() {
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
