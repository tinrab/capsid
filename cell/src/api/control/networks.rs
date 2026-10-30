//! Private networks and service connections.

use super::Owners;
use crate::{
    api::{Action, ApiError, encode},
    host,
    private_network::Route,
    supervisor::{self, SupervisorConfig},
};
use axum::http::StatusCode;
use serde_json::Value;

pub(super) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, ApiError> {
    let Owners {
        root,
        worker,
        store,
        ..
    } = owners;
    match action {
        Action::PrivateConnect(request) => {
            let (service, target) = store.private_destination(&request, None)?;
            crate::private_network::verify_source(
                root,
                &store.get(&request.instance.to_string())?,
                &request,
            )?;
            let config: SupervisorConfig = host::read_json(
                &root
                    .join("attempts")
                    .join(target.attempt.to_string())
                    .join("supervisor.json"),
            )?;
            if config.instance != target.id || config.attempt != target.attempt {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    "private backend attempt changed".into(),
                ));
            }
            encode(Route {
                service,
                attempt: target.attempt,
                port: request.port,
                socket: supervisor::vm_root(root, &config).join("vsock.sock"),
            })
        }
        Action::NetworkCreate(request) => {
            let network = store.create_private_network(request.request_id, request.spec)?;
            worker.configure_private_networks(store.private_networks()?);
            encode(network)
        }
        Action::Networks => encode(store.private_networks()?),
        Action::Network(target) => encode(store.private_network(&target)?),
        Action::NetworkStatus(target) => encode(store.inspect_private_network(&target)?),
        Action::NetworkRemove(target, request) => {
            let network = store.remove_private_network(&target, request)?;
            worker.configure_private_networks(store.private_networks()?);
            encode(network)
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
