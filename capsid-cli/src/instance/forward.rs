use std::{
    net::{Ipv4Addr, SocketAddrV4},
    num::NonZeroU16,
    str::FromStr,
};

use capsid::error::{Error, Result};
use capsid_client::Client;
use capsid_model::{DesiredState, Instance, InstanceId, ObservedState};
use capsid_protocol::ErrorReport;
use clap::Args;
use futures_util::{StreamExt, stream::FuturesUnordered};
use tokio::{
    net::{TcpListener, TcpStream},
    signal::unix::{SignalKind, signal},
};

use super::path;

const MAX_CONNECTIONS: usize = 16;

#[derive(Args)]
pub(crate) struct ForwardArgs {
    target: String,

    ports: Ports,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Ports {
    local: u16,
    guest: NonZeroU16,
}

impl FromStr for Ports {
    type Err = String;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        let (local, guest) = value
            .split_once(':')
            .ok_or("forward expects LOCAL_PORT:GUEST_PORT")?;
        Ok(Self {
            local: local.parse().map_err(|_| "local port must be 0..65535")?,
            guest: guest.parse().map_err(|_| "guest port must be 1..65535")?,
        })
    }
}

pub(crate) async fn run(args: ForwardArgs, client: &Client) -> Result<()> {
    let instance = resolve(client, &args.target, args.ports.guest).await?;
    listen(client, instance, args.ports).await
}

async fn resolve(client: &Client, target: &str, guest: NonZeroU16) -> Result<Instance> {
    let instance: Instance = client.get(&path(target)?).await?;
    if !matches!(
        instance.observed,
        ObservedState::Running { application_ready, .. }
            if application_ready || instance.spec.process.readiness.is_none()
    ) || instance.desired != DesiredState::Running
    {
        return Err(Error::conflict(
            "forward requires a running, ready instance",
        ));
    }

    if !instance
        .spec
        .published_ports
        .iter()
        .any(|declared| declared.guest_port == guest)
    {
        return Err(Error::invalid(
            "guest port is not declared for this instance; declare a TCP publication when creating it",
        ));
    }
    Ok(instance)
}

async fn listen(client: &Client, instance: Instance, ports: Ports) -> Result<()> {
    let listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, ports.local)).await?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    eprintln!(
        "Forwarding {} -> instance {} guest port {}",
        listener.local_addr()?,
        instance.id,
        ports.guest
    );
    let mut connections = FuturesUnordered::new();
    loop {
        tokio::select! {
            _ = interrupt.recv() => return Ok(()),
            _ = terminate.recv() => return Ok(()),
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
        tokio::io::copy_bidirectional(&mut socket, &mut remote).await?;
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
