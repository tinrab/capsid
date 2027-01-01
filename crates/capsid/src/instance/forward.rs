use std::{
    net::{Ipv4Addr, SocketAddrV4},
    num::{NonZeroU16, ParseIntError},
    process::ExitCode,
    str::FromStr,
};

use capsid_client::{Attachment, Client};
use capsid_core::ErrorReport;
use capsid_error::{Error, Result};
use capsid_host::{Shutdown, net::Acceptor};
use capsid_model::{Instance, Selector, api::route};
use capsid_protocol::forwarding::MAX_CONNECTIONS;
use clap::Args;
use futures_util::{StreamExt, stream::FuturesUnordered};
use tokio::{
    io,
    net::{TcpListener, TcpStream},
};

use crate::output::Output;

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
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let invalid =
            |message| move |error: ParseIntError| Error::invalid(message).with_source(error);
        let (local, guest) = value
            .split_once(':')
            .ok_or_else(|| Error::invalid("forward expects LOCAL_PORT:GUEST_PORT"))?;
        Ok(Self {
            local: local
                .parse()
                .map_err(invalid("local port must be 0..65535"))?,
            guest: guest
                .parse()
                .map_err(invalid("guest port must be 1..65535"))?,
        })
    }
}

pub(crate) async fn run(args: ForwardArgs, client: &Client, output: Output) -> Result<ExitCode> {
    forward(client, &args.target, args.ports, output).await?;
    Ok(ExitCode::SUCCESS)
}

// Forwards one port of a running instance until Ctrl-C.
pub(crate) async fn forward(
    client: &Client,
    target: &Selector,
    ports: Ports,
    output: Output,
) -> Result<()> {
    let instance = wake(client, target).await?;
    serve(
        ports.local,
        &format!("instance {} guest port {}", instance.id, ports.guest),
        async || Ok(client.attach_tcp(instance.id, ports.guest).await?),
        output,
    )
    .await
}

// The instance once it takes connections, awake if it slept.
pub(crate) async fn wake(client: &Client, target: &Selector) -> Result<Instance> {
    reachable(client.post_empty(&route::instance_wake(target)).await?)
}

pub(crate) fn reachable(instance: Instance) -> Result<Instance> {
    if !instance.serves_traffic() {
        return Err(Error::conflict(format!(
            "instance {} takes no connections; it has to run and be ready",
            instance.spec.name
        )));
    }
    Ok(instance)
}

// Relays each connection to a port of this host to what `connect` opens for
// it, until Ctrl-C.
pub(crate) async fn serve(
    local_port: u16,
    destination: &str,
    connect: impl AsyncFn() -> Result<Attachment>,
    output: Output,
) -> Result<()> {
    let listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, local_port)).await?;
    output.progress(format_args!(
        "forwarding {} -> {destination}",
        listener.local_addr()?
    ));
    relay(listener, destination, connect).await
}

// Relays each connection that `listener` takes to what `connect` opens for
// it, until Ctrl-C.
pub(crate) async fn relay(
    listener: TcpListener,
    destination: &str,
    connect: impl AsyncFn() -> Result<Attachment>,
) -> Result<()> {
    listen(listener, destination, async |mut stream| {
        let mut remote = connect().await?;
        io::copy_bidirectional(&mut stream, &mut remote).await?;
        Ok(())
    })
    .await
}

// Hands each connection to `carry`, several at once, until Ctrl-C.
pub(crate) async fn listen(
    listener: TcpListener,
    destination: &str,
    carry: impl AsyncFn(TcpStream) -> Result<()>,
) -> Result<()> {
    let mut shutdown = Shutdown::listen()?;
    let mut acceptor = Acceptor::new(listener, "forwarded port");
    let mut connections = FuturesUnordered::new();
    loop {
        tokio::select! {
            () = shutdown.requested() => return Ok(()),
            Some(()) = connections.next(), if !connections.is_empty() => {}
            stream = acceptor.next(), if connections.len() < MAX_CONNECTIONS => {
                let carry = &carry;
                connections.push(async move {
                    if let Err(error) = carry(stream).await {
                        eprintln!("a connection to {destination}: {}", error.report());
                    }
                });
            }
        }
    }
}
