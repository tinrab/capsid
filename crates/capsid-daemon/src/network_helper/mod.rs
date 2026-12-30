// The one process beside an attempt with a network: it answers DNS, carries
// private services, and carries what the egress policy allows.

mod authority;
mod names;
mod services;

use std::{
    io::Write as _,
    net::{Ipv4Addr, SocketAddrV4},
    sync::Arc,
};

use capsid_attempt::network::{NetworkOptions, blocked_networks};
use capsid_core::{files, units::mib};
use capsid_egress::{
    dns::Server,
    gateway::{self, Gateway},
    resolver::{LiveProtection, Resolver},
};
use capsid_error::{Error, Result};
use capsid_host::{Shutdown, StateRoot, limit_resources};
use capsid_model::AttemptId;
use capsid_network::{Budget, LeaseRecord, owned_lease, protection};
use capsid_protocol::network;
use rustix::process::Resource;
use tokio::net::{TcpListener, UdpSocket};
use tokio_util::sync::CancellationToken;

use crate::{network_helper::authority::Leader, runtime};

const MAX_NODE_ADDRESSES: usize = 1024;

const DNS_PORT: u16 = 53;

pub(crate) fn run(root: &StateRoot, attempt: AttemptId) -> Result<()> {
    let lease = owned_lease(root, attempt)?;
    limit_resources(&[
        (Resource::As, mib(gateway::MEMORY_MIB)),
        (
            Resource::Nofile,
            u64::from(Budget::load()?.helper_descriptors),
        ),
        (Resource::Core, 0),
    ])?;
    runtime::block_on(serve(root, lease))
}

async fn serve(root: &StateRoot, lease: LeaseRecord) -> Result<()> {
    let mut shutdown = Shutdown::listen()?;
    let stop = CancellationToken::new();
    let egress = match lease.uplink.gateway() {
        Some(context) => {
            let resolver = resolver(root, &lease.options, &lease.node_addresses)?;
            let leader = Leader::new(context.clone());
            let egress = Gateway::create(leader, resolver, context.owner).await?;
            if let Some(certificate) = egress.gateway.certificate() {
                let path = root.attempt(context.owner.attempt).gateway_certificate();
                files::atomic_write(&path, |file| file.write_all(certificate.as_bytes()))?;
            }

            let listener = TcpListener::bind(network::EGRESS_GATEWAY_ADDRESS).await?;
            Some((egress, listener))
        }
        None => None,
    };
    let private = match &lease.private_context {
        Some(_) => Some(TcpListener::bind(network::PRIVATE_GATEWAY_ADDRESS).await?),
        None => None,
    };
    let dns = Server {
        zone: names::zone(lease.private_context.as_ref()),
        gateway: egress
            .as_ref()
            .map(|(egress, _)| Arc::clone(&egress.gateway)),
        upstream: lease
            .uplink
            .public()
            .then(|| SocketAddrV4::new(lease.options.dns_upstream, DNS_PORT)),
    };
    // The supervisor takes the TCP listener as a sign that all of this is ready.
    let queries = UdpSocket::bind(network::DNS_ADDRESS).await?;
    let streams = TcpListener::bind(network::DNS_ADDRESS).await?;

    let answering = dns.serve(queries, streams, stop.clone());
    let governing = async {
        if let Some((egress, listener)) = egress {
            egress.serve(listener, stop.clone()).await;
        }
    };
    let connecting = async {
        if let (Some(context), Some(listener)) = (lease.private_context, private) {
            services::serve(context, listener, stop.clone()).await;
        }
    };
    let stopping = async {
        shutdown.requested().await;
        stop.cancel();
    };
    tokio::join!(answering, governing, connecting, stopping);
    Ok(())
}

// The node's protected addresses are read again while the helper runs, since
// they change.
fn resolver(
    root: &StateRoot,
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
    let root = root.to_owned();
    Ok(Resolver::create(
        SocketAddrV4::new(options.dns_upstream, DNS_PORT),
        blocked_networks()?,
        protected,
    )?
    .with_live_protection(LiveProtection::new(move || Ok(protection::read(&root)?)))?)
}
