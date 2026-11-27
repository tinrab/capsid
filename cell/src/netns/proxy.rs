use std::{fs, io, path::Path, sync::Arc, time::Duration};

use cell_model::{AttemptId, RequestId};
use cell_protocol::network;
use rustix::process::Resource;
use tokio::net::{TcpListener, UnixListener};
use tokio_util::sync::CancellationToken;

use super::daemons;
use crate::{
    egress::{
        gateway::{self, Authority as _, Listeners, LocalAuthority},
        grants::Action,
        resolver::Resolver,
    },
    error::{Error, Result},
    host::{AttemptDir, IgnoreNotFound, StateLayout},
};

pub(crate) const PROXY_STOP: &str = "proxy-stop.json";

const MAX_DESCRIPTORS: u64 = 512;
const STOP_POLL_INTERVAL: Duration = Duration::from_millis(25);

pub fn run_proxy(root: &Path, attempt: AttemptId) -> Result<()> {
    let lease = daemons::owned_lease(root, attempt)?;
    if !lease.proxied() {
        return Err(Error::conflict("proxy has no restricted context"));
    }

    let authority = lease.uplink.authority().cloned();
    if authority
        .as_ref()
        .is_some_and(|context| context.handle.scope.attempt != attempt)
    {
        return Err(Error::conflict("invalid restricted proxy owner"));
    }

    daemons::limit_resources(&[
        (Resource::As, gateway::MEMORY_MIB * 1024 * 1024),
        (Resource::Nofile, MAX_DESCRIPTORS),
        (Resource::Core, 0),
    ])?;
    let directory = root.attempt(attempt);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let authority = match authority {
                Some(context) => {
                    let authority =
                        Arc::new(LocalAuthority::new(context.api_socket, context.handle));
                    // Disk preparation can outlive initial authority. Renew the same
                    // grant, preserving cumulative charges, before binding the guest listener.
                    authority
                        .request(Action::Renew {
                            request_id: RequestId::new(),
                        })
                        .await?;
                    authority.request(Action::Snapshot).await?;
                    Some(authority)
                }
                None => None,
            };
            let resolver = Resolver::create(&lease.options, &lease.node_addresses)?
                .with_node_protection(root)?;
            let tcp = TcpListener::bind(network::PROXY_ADDRESS).await?;
            let unix = match &lease.proxy_socket {
                Some(path) => {
                    fs::remove_file(path).ignore_not_found()?;
                    Some(UnixListener::bind(path)?)
                }
                None => None,
            };
            let proxy = if unix.is_some() {
                gateway::CONTAINER_PROXY_ADDRESS
            } else {
                network::PROXY_ADDRESS
            };
            let listeners = Listeners {
                tcp,
                unix,
                proxy: proxy.to_owned(),
            };
            let stop = CancellationToken::new();
            let serving = async {
                match authority {
                    Some(authority) => {
                        gateway::serve(listeners, resolver, authority, stop.clone()).await
                    }
                    None => gateway::serve_public(listeners, resolver, stop.clone()).await,
                }
            };
            tokio::pin!(serving);
            tokio::select! {
                result = &mut serving => Ok(result?),
                result = stop_requested(&directory) => {
                    stop.cancel();
                    let cleanup = serving.await;
                    result?;
                    Ok(cleanup?)
                }
            }
        })
}

async fn stop_requested(directory: &AttemptDir) -> io::Result<()> {
    let path = directory.join(PROXY_STOP);
    while tokio::fs::metadata(&path)
        .await
        .ignore_not_found()?
        .is_none()
    {
        tokio::time::sleep(STOP_POLL_INTERVAL).await;
    }
    Ok(())
}
