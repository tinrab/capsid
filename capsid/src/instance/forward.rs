use std::{
    net::{Ipv4Addr, SocketAddrV4},
    num::NonZeroU16,
    process::ExitCode,
    result,
    str::FromStr,
};

use capsid_client::Client;
use capsid_core::ErrorReport;
use capsid_error::{Error, Result};
use capsid_host::Shutdown;
use capsid_model::{Instance, InstanceId, Selector, api::route};
use clap::Args;
use futures_util::{StreamExt, stream::FuturesUnordered};
use tokio::{
    io,
    net::{TcpListener, TcpStream},
};

const MAX_CONNECTIONS: usize = 16;

#[derive(Args)]
pub(crate) struct ForwardArgs {
    target: Selector,

    ports: Ports,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Ports {
    pub(crate) local: u16,
    pub(crate) guest: NonZeroU16,
}

impl FromStr for Ports {
    type Err = String;

    fn from_str(value: &str) -> result::Result<Self, Self::Err> {
        let (local, guest) = value
            .split_once(':')
            .ok_or("forward expects LOCAL_PORT:GUEST_PORT")?;
        Ok(Self {
            local: local.parse().map_err(|_| "local port must be 0..65535")?,
            guest: guest.parse().map_err(|_| "guest port must be 1..65535")?,
        })
    }
}

pub(crate) async fn run(args: ForwardArgs, client: &Client) -> Result<ExitCode> {
    let instance = resolve(client, &args.target, args.ports.guest).await?;
    listen(client, instance, args.ports).await?;
    Ok(ExitCode::SUCCESS)
}

// Forwards one port of a running instance until Ctrl-C.
pub(crate) async fn forward(client: &Client, target: &Selector, ports: Ports) -> Result<()> {
    let instance = resolve(client, target, ports.guest).await?;
    listen(client, instance, ports).await
}

async fn resolve(client: &Client, target: &Selector, guest: NonZeroU16) -> Result<Instance> {
    let instance: Instance = client.post_empty(&route::instance_wake(target)).await?;
    if !instance.serves_traffic() {
        return Err(Error::conflict(
            "forward requires a running, ready instance",
        ));
    }

    if !instance.spec.declares_port(guest) {
        return Err(Error::invalid(
            "guest port is not declared for this instance; publish or expose it when creating it",
        ));
    }
    Ok(instance)
}

async fn listen(client: &Client, instance: Instance, ports: Ports) -> Result<()> {
    let listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, ports.local)).await?;
    let mut shutdown = Shutdown::listen()?;
    eprintln!(
        "forwarding {} -> instance {} guest port {}",
        listener.local_addr()?,
        instance.id,
        ports.guest
    );
    let mut connections = FuturesUnordered::new();
    loop {
        tokio::select! {
            () = shutdown.requested() => return Ok(()),
            Some(()) = connections.next(), if !connections.is_empty() => {}
            accepted = listener.accept(), if connections.len() < MAX_CONNECTIONS => {
                let (socket, _) = accepted?;
                connections.push(relay(client, instance.id, ports.guest, socket));
            }
        }
    }
}

async fn relay(client: &Client, instance: InstanceId, port: NonZeroU16, mut socket: TcpStream) {
    let result = async {
        let mut remote = client.attach_tcp(instance, port).await?;
        io::copy_bidirectional(&mut socket, &mut remote).await?;
        Ok::<_, Error>(())
    }
    .await;
    if let Err(error) = result {
        eprintln!(
            "instance {instance} forwarding connection: {}",
            error.report()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_forwarding_has_no_arbitrary_host_destination_or_public_bind_address() {
        assert!("0:80".parse::<Ports>().is_ok());
        for value in [
            "host:80",
            "8080:0",
            "0.0.0.0:8080:80",
            "8080:80/udp",
            "8080:65536",
        ] {
            assert!(value.parse::<Ports>().is_err(), "{value}");
        }
    }
}
