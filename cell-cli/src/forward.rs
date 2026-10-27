//! Loopback listener with one authorized API attachment for each TCP connection.

use cell::{
    client::{Client, TCP_ATTACHMENT_VERSION},
    domain::{DesiredState, Instance, ObservedState},
};
use std::{
    io,
    net::{Ipv4Addr, SocketAddrV4},
    num::NonZeroU16,
    str::FromStr,
    sync::Arc,
};
use tokio::{net::TcpListener, sync::Semaphore, task::JoinSet};

#[derive(Debug, Clone, Copy)]
pub struct Ports {
    local: u16,
    guest: NonZeroU16,
}
impl FromStr for Ports {
    type Err = String;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (local, guest) = value
            .split_once(':')
            .ok_or("forward expects LOCAL_PORT:GUEST_PORT")?;
        Ok(Self {
            local: local.parse().map_err(|_| "local port must be 0..65535")?,
            guest: guest.parse().map_err(|_| "guest port must be 1..65535")?,
        })
    }
}

pub async fn run(client: Client, target: &str, ports: Ports) -> io::Result<()> {
    let instance = resolve(&client, target, ports.guest).await?;
    listen(client, instance, ports).await
}

pub async fn resolve(client: &Client, target: &str, guest: NonZeroU16) -> io::Result<Instance> {
    if target.is_empty()
        || target.len() > 63
        || !target
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
    {
        return Err(io::Error::other(
            "forward requires an instance name or UUID",
        ));
    }
    let health: serde_json::Value = client.get("/v1/health").await?;
    if health
        .get("tcp_attachment_version")
        .and_then(serde_json::Value::as_u64)
        != Some(u64::from(TCP_ATTACHMENT_VERSION))
    {
        return Err(io::Error::other(
            "selected daemon does not support TCP attachments; upgrade the daemon",
        ));
    }
    let instance: Instance = client.get(&format!("/v1/instances/{target}")).await?;
    if !matches!(
        instance.observed,
        ObservedState::Running { application_ready, .. }
            if application_ready || instance.spec.process.readiness.is_none()
    ) || instance.desired != DesiredState::Running
    {
        return Err(io::Error::other(
            "forward requires a running, ready instance",
        ));
    }
    if !instance
        .spec
        .published_ports
        .iter()
        .any(|declared| declared.guest_port == guest)
    {
        return Err(io::Error::other(
            "guest port is not declared for this instance; declare a TCP publication when creating it",
        ));
    }
    Ok(instance)
}

async fn listen(client: Client, instance: Instance, ports: Ports) -> io::Result<()> {
    let listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, ports.local)).await?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    eprintln!(
        "Forwarding {} -> instance {} guest port {}",
        listener.local_addr()?,
        instance.id,
        ports.guest
    );
    let client = Arc::new(client);
    let capacity = Arc::new(Semaphore::new(16));
    let mut streams = JoinSet::new();
    loop {
        tokio::select! {
            _ = interrupt.recv() => break,
            _ = terminate.recv() => break,
            Some(result) = streams.join_next(), if !streams.is_empty() => {
                if let Err(error) = result { eprintln!("forwarding worker: {error}"); }
            },
            connection = async {
                let permit = Arc::clone(&capacity).acquire_owned().await.map_err(io::Error::other)?;
                Ok::<_, io::Error>((listener.accept().await?, permit))
            } => {
                let ((mut socket, _), permit) = connection?;
                let client = Arc::clone(&client);
                let id = instance.id;
                streams.spawn(async move {
                    let _permit = permit;
                    let result = async {
                        let mut remote = client.attach_tcp(id, ports.guest).await?;
                        tokio::io::copy_bidirectional(&mut socket, &mut remote).await?;
                        Ok::<_, io::Error>(())
                    }.await;
                    if let Err(error) = result { eprintln!("instance {id} forwarding connection: {error}"); }
                });
            }
        }
    }
    streams.shutdown().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn forwarding_has_no_arbitrary_host_destination_or_public_bind_address() {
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
