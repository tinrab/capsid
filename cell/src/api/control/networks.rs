use serde_json::Value;

use super::Owners;
use crate::{
    api::{Action, encode},
    error::{Error, Result},
    host::{self, StateLayout},
    private_network::Route,
    runtime::Channel,
    store::Backend,
    supervisor::SupervisorConfig,
};

pub(crate) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, Error> {
    let Owners {
        root,
        worker,
        store,
        ..
    } = owners;
    match action {
        Action::PrivateConnect(request) => {
            let Backend {
                service,
                instance: target,
            } = store.private_destination(&request, None)?;
            crate::private_network::verify_source(
                root,
                &store.find_instance(request.instance)?,
                &request,
            )?;
            let config: SupervisorConfig =
                host::read_json(&root.attempt(target.attempt).supervisor())?;
            if config.instance != target.id || config.attempt != target.attempt {
                return Err(Error::conflict("private backend attempt changed"));
            }
            encode(Route {
                service,
                attempt: target.attempt,
                port: request.port,
                channel: Channel::of(root, &config),
            })
        }
        Action::NetworkCreate(request) => {
            let network = store.create_private_network(request.request_id, request.spec)?;
            worker.configure_private_networks(store.list_private_networks()?);
            encode(network)
        }
        Action::Networks => encode(store.list_private_networks()?),
        Action::Network(target) => encode(store.find_private_network(&target)?),
        Action::NetworkStatus(target) => encode(store.inspect_private_network(&target)?),
        Action::NetworkRemove(target, request) => {
            let network = store.remove_private_network(&target, request)?;
            worker.configure_private_networks(store.list_private_networks()?);
            encode(network)
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
