// The network of a simulated sandbox. The program has a namespace to itself, so
// that it can listen at any port, and the other end of its link is in another
// one, which has the addresses of its network's services.

use std::{
    collections::BTreeSet,
    fs::File,
    io, iter,
    net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener, UdpSocket as StdUdpSocket},
    os::{fd::AsFd as _, unix::net::UnixListener as StdUnixListener},
    path::PathBuf,
    sync::{Arc, mpsc},
    thread,
};

use capsid_attempt::private_network::Context;
use capsid_core::{ErrorReport as _, diagnostic};
use capsid_daemon::{network_helper, runtime};
use capsid_egress::dns::Server;
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::AttemptId;
use capsid_protocol::{
    forwarding,
    guest::LOOPBACK,
    network::{DNS_ADDRESS, GUEST_ADDRESS, HOST_ADDRESS},
};
use nix::sched::{CloneFlags, unshare};
use rustix::thread::{LinkNameSpaceType, move_into_link_name_space};
use tokio::net::{TcpListener, TcpStream, UdpSocket, UnixListener, UnixStream};
use tokio_util::sync::CancellationToken;

use crate::program::{Launch, netlink::Links};

const NAMESPACE: &str = "/proc/thread-self/ns/net";

const INSIDE: &str = "eth0";

const OUTSIDE: &str = "sandbox";

const LINK_PREFIX: u8 = 30;

// Of one address.
const FULL_PREFIX: u8 = 32;

// How many connections one listener carries at a time.
const MAX_CONNECTIONS: usize = 4096;

// Leaves this thread in the program's namespace, with threads that carry its
// connections. Everything listens once it returns.
pub(crate) fn serve(launch: &Launch) -> Result<()> {
    unshare(CloneFlags::CLONE_NEWNET).map_err(io::Error::from)?;
    let outside = File::open(NAMESPACE)?;
    unshare(CloneFlags::CLONE_NEWNET).map_err(io::Error::from)?;
    let links = Links::open()?;
    links.set_up("lo")?;
    let guest_api = StdTcpListener::bind(LOOPBACK)?;
    let ports = StdUnixListener::bind(&launch.ports)?;
    if let Some(context) = &launch.network {
        let gateway = address(HOST_ADDRESS)?;
        links.connect(INSIDE, OUTSIDE, outside.as_fd())?;
        links.add_address(INSIDE, address(GUEST_ADDRESS)?, LINK_PREFIX)?;
        links.set_up(INSIDE)?;
        let (listening, listens) = mpsc::channel();
        let context = context.clone();
        spawn("the network", move || {
            move_into_link_name_space(outside.as_fd(), Some(LinkNameSpaceType::Network))?;
            serve_names(context, gateway, &listening)
        });
        listens
            .recv()
            .map_err(|error| Error::internal("the network didn't start").with_source(error))?;
        links.add_default_route(gateway)?;
    }

    let (attempt, api) = (launch.attempt, launch.guest_api.clone());
    spawn("the guest API", move || {
        runtime::block_on(serve_program(attempt, guest_api, api, ports))
    });
    Ok(())
}

fn spawn(what: &'static str, work: impl FnOnce() -> Result<()> + Send + 'static) {
    thread::spawn(move || {
        if let Err(error) = work() {
            diagnostic::error!("{what} of a simulated sandbox ended: {}", error.report());
        }
    });
}

fn address(text: &str) -> Result<Ipv4Addr> {
    text.parse()
        .map_err(|error| Error::internal("an address of a sandbox is wrong").with_source(error))
}

// Carries the program's calls to the guest API, and what others send to its
// ports.
async fn serve_program(
    attempt: AttemptId,
    guest_api: StdTcpListener,
    socket: PathBuf,
    ports: StdUnixListener,
) -> Result<()> {
    let stop = CancellationToken::new();
    guest_api.set_nonblocking(true)?;
    ports.set_nonblocking(true)?;
    let calls = net::serve_connections(
        TcpListener::from_std(guest_api)?,
        MAX_CONNECTIONS,
        stop.clone(),
        "a call to the guest API failed",
        move |stream| call(stream, socket.clone()),
    );
    let connections = net::serve_connections(
        UnixListener::from_std(ports)?,
        MAX_CONNECTIONS,
        stop,
        "a connection to a simulated sandbox failed",
        move |stream| connect(attempt, stream),
    );
    tokio::join!(calls, connections);
    Ok(())
}

async fn call(mut program: TcpStream, socket: PathBuf) -> Result<()> {
    let mut api = UnixStream::connect(socket).await?;
    Ok(net::relay(&mut program, &mut api).await?)
}

// Opens one of the program's ports, as the guest agent does.
async fn connect(attempt: AttemptId, mut stream: UnixStream) -> Result<()> {
    let request: forwarding::Request = net::read_frame(&mut stream).await?;
    let opened = TcpStream::connect((Ipv4Addr::LOCALHOST, request.port.get())).await;
    let accepted = request.is_for(attempt) && opened.is_ok();
    net::write_frame(&mut stream, &forwarding::Response::new(attempt, accepted)).await?;
    if accepted && let Ok(mut program) = opened {
        // Either side may leave at any time, as what waits for the program to
        // listen does.
        let _ = net::relay_framed(&mut program, &mut stream).await;
    }
    Ok(())
}

// Answers DNS and takes the connections to the services of the network.
fn serve_names(context: Context, gateway: Ipv4Addr, listening: &mpsc::Sender<()>) -> Result<()> {
    let links = Links::open()?;
    links.set_up("lo")?;
    links.add_address(OUTSIDE, gateway, LINK_PREFIX)?;
    for service in &context.network.services {
        let addresses = iter::once(service.address)
            .chain(service.ordinals.iter().copied())
            .chain(service.holder.map(|holder| holder.address));
        for address in addresses {
            links.add_address(OUTSIDE, address, FULL_PREFIX)?;
        }
    }

    links.set_up(OUTSIDE)?;
    let ports: BTreeSet<_> = context
        .attachment
        .allow
        .iter()
        .map(|permission| permission.port.get())
        .collect();
    let listeners = ports
        .into_iter()
        .map(|port| StdTcpListener::bind((Ipv4Addr::UNSPECIFIED, port)))
        .collect::<Result<Vec<_>, _>>()?;
    let queries = StdUdpSocket::bind(DNS_ADDRESS)?;
    let streams = StdTcpListener::bind(DNS_ADDRESS)?;
    // Whoever started this waits for it.
    let _ = listening.send(());
    runtime::block_on(async move {
        let stop = CancellationToken::new();
        let dns = Server::private(network_helper::zone(Some(&context)));
        queries.set_nonblocking(true)?;
        streams.set_nonblocking(true)?;
        let answering = dns.serve(
            UdpSocket::from_std(queries)?,
            TcpListener::from_std(streams)?,
            stop.clone(),
        );
        let context = Arc::new(context);
        for listener in listeners {
            listener.set_nonblocking(true)?;
            let context = Arc::clone(&context);
            tokio::spawn(net::serve_connections(
                TcpListener::from_std(listener)?,
                MAX_CONNECTIONS,
                stop.clone(),
                "a connection to a private service failed",
                move |stream: TcpStream| {
                    let context = Arc::clone(&context);
                    async move {
                        let SocketAddr::V4(service) = stream.local_addr()? else {
                            return Err(Error::internal("a private service has an IPv4 address"));
                        };
                        // The worker says what it refused.
                        let _ = network_helper::connect(&context, stream, service).await;
                        Ok(())
                    }
                },
            ));
        }

        answering.await;
        Ok(())
    })
}
