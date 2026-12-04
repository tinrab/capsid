use std::{
    fs, io,
    net::{Ipv4Addr, SocketAddrV4},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use capsid_attempt::network::NetworkOptions;
use capsid_egress::{
    gateway::{self, Authority as _, Listeners},
    grants::Action,
    resolver::{LiveProtection, Resolver},
};
use capsid_error::{Error, Result};
use capsid_host::{AttemptDir, IgnoreNotFound, StateLayout};
use capsid_model::{AttemptId, RequestId};
use capsid_network::{PROXY_STOP, limit_resources, owned_lease, protection};
use capsid_protocol::network;
use rustix::process::Resource;
use tokio::net::{TcpListener, UnixListener};
use tokio_util::sync::CancellationToken;

use super::LocalAuthority;

const MAX_DESCRIPTORS: u64 = 512;
const STOP_POLL_INTERVAL: Duration = Duration::from_millis(25);
const MAX_NODE_ADDRESSES: usize = 1024;
const DNS_PORT: u16 = 53;

pub(crate) fn run_proxy(root: &Path, attempt: AttemptId) -> Result<()> {
    let lease = owned_lease(root, attempt)?;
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

    limit_resources(&[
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
                Some(context) => Some(renewed_authority(context).await?),
                None => None,
            };
            let resolver = resolver(root, &lease.options, &lease.node_addresses)?;
            let listeners = listeners(lease.proxy_socket.as_deref()).await?;
            serve_until_stopped(listeners, resolver, authority, &directory).await
        })
}

// Disk preparation can outlive initial authority. Renew the same grant,
// preserving cumulative charges, before binding the guest listener.
async fn renewed_authority(context: gateway::Context) -> Result<Arc<LocalAuthority>> {
    let authority = Arc::new(LocalAuthority::new(context.api_socket, context.handle));
    authority
        .request(Action::Renew {
            request_id: RequestId::new(),
        })
        .await?;
    authority.request(Action::Snapshot).await?;
    Ok(authority)
}

async fn listeners(proxy_socket: Option<&Path>) -> Result<Listeners> {
    let tcp = TcpListener::bind(network::PROXY_ADDRESS).await?;
    let unix = match proxy_socket {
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
    Ok(Listeners {
        tcp,
        unix,
        proxy: proxy.to_owned(),
    })
}

async fn serve_until_stopped(
    listeners: Listeners,
    resolver: Resolver,
    authority: Option<Arc<LocalAuthority>>,
    directory: &AttemptDir,
) -> Result<()> {
    let stop = CancellationToken::new();
    let serving = async {
        match authority {
            Some(authority) => gateway::serve(listeners, resolver, authority, stop.clone()).await,
            None => gateway::serve_public(listeners, resolver, stop.clone()).await,
        }
    };
    tokio::pin!(serving);
    tokio::select! {
        result = &mut serving => Ok(result?),
        result = stop_requested(directory) => {
            stop.cancel();
            let cleanup = serving.await;
            result?;
            Ok(cleanup?)
        }
    }
}

// The node's protected addresses are re-read while the proxy runs, since they change.
fn resolver(
    root: &Path,
    options: &NetworkOptions,
    node_addresses: &[Ipv4Addr],
) -> Result<Resolver> {
    options.validate()?;
    if node_addresses.len() > MAX_NODE_ADDRESSES {
        return Err(Error::invalid("too many protected node addresses"));
    }

    let protected = options
        .protected_addresses
        .iter()
        .chain(node_addresses)
        .copied()
        .collect();
    let root: PathBuf = root.to_owned();
    Ok(Resolver::create(
        SocketAddrV4::new(options.dns_upstream, DNS_PORT),
        capsid_attempt::network::blocked_networks()?,
        protected,
    )?
    .with_live_protection(LiveProtection::new(move || Ok(protection::read(&root)?)))?)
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
