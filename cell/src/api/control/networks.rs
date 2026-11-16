use serde_json::Value;

use super::Owners;
use crate::{
    api::{NetworkAction, encode},
    error::{Error, Result},
    host::{self, StateLayout},
    private_network::Route,
    runtime::Channel,
    store::Backend,
    supervisor::SupervisorConfig,
};

pub(crate) fn dispatch(action: NetworkAction, owners: Owners<'_>) -> Result<Value, Error> {
    let Owners {
        root,
        worker,
        store,
        ..
    } = owners;
    match action {
        NetworkAction::Connect { request } => {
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
        NetworkAction::Create { request } => {
            let network = store.create_private_network(request.request_id, request.spec)?;
            worker.update_private_networks(store.list_private_networks()?);
            encode(network)
        }
        NetworkAction::List => encode(store.list_private_networks()?),
        NetworkAction::Get { target } => encode(store.find_private_network(&target)?),
        NetworkAction::Status { target } => encode(store.inspect_private_network(&target)?),
        NetworkAction::Remove {
            target,
            request_id: request,
        } => {
            let network = store.remove_private_network(&target, request)?;
            worker.update_private_networks(store.list_private_networks()?);
            encode(network)
        }
    }
}
