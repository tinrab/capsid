//! One source attachment's TCP gateway. Guest packets never select caller identity.
use super::{ConnectRequest, Context, Route};
use crate::{client::Client, host};
use cell_protocol::{forwarding, read_frame, write_frame};
use std::{
    io,
    net::{Ipv4Addr, TcpListener, TcpStream},
    num::NonZeroU16,
    os::{fd::AsFd, unix::net::UnixStream},
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

pub(crate) fn run(context: Context) -> io::Result<()> {
    let listener = TcpListener::bind((Ipv4Addr::new(172, 30, 0, 1), 1054))?;
    let mut connections = forwarding::Connections::default();
    for stream in listener.incoming() {
        let stream = stream?;
        let context = context.clone();
        let accepted = connections.spawn(move |stop| {
            if let Err(error) = forward(context, stream, stop) {
                eprintln!("private connection denied or failed: {error}");
            }
            Ok(())
        })?;
        if !accepted {
            eprintln!("private gateway connection limit reached");
        }
    }
    Ok(())
}

fn forward(context: Context, stream: TcpStream, stop: Arc<AtomicBool>) -> io::Result<()> {
    let original =
        nix::sys::socket::getsockopt(&stream.as_fd(), nix::sys::socket::sockopt::OriginalDst)
            .map_err(io::Error::from)?;
    let address = Ipv4Addr::from(original.sin_addr.s_addr.to_ne_bytes());
    let port = NonZeroU16::new(u16::from_be(original.sin_port))
        .ok_or_else(|| io::Error::other("invalid private TCP destination"))?;
    if address.octets()[..2] != [198, 19] {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "private service destination is not a service address",
        ));
    }
    let request = ConnectRequest {
        instance: context.instance,
        attempt: context.attempt,
        address,
        port,
    };
    if context.gateway_kind == super::GatewayKind::WorkerRelay {
        let mut worker = UnixStream::connect(context.api_socket)?;
        worker.set_read_timeout(Some(forwarding::CONNECT_TIMEOUT))?;
        worker.set_write_timeout(Some(forwarding::CONNECT_TIMEOUT))?;
        write_frame(&mut worker, &request)?;
        let response: forwarding::Response = read_frame(&mut worker)?;
        if response.version != forwarding::VERSION
            || response.attempt != request.attempt.to_string()
            || !response.accepted
        {
            return Err(io::Error::other("worker denied private service connection"));
        }
        worker.set_read_timeout(None)?;
        worker.set_write_timeout(None)?;
        return forwarding::relay(stream.into(), worker.into(), stop);
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let route: Route = runtime.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(2),
            Client::new(context.api_socket).post("/v1/private/connect", &request),
        )
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "private service authorization timed out",
            )
        })?
    })?;
    if route.port != port {
        return Err(io::Error::other(
            "private service returned a different destination port",
        ));
    }
    let mut guest =
        host::connect_vsock(&route.socket, forwarding::PORT, forwarding::CONNECT_TIMEOUT)?;
    write_frame(
        &mut guest,
        &forwarding::Request {
            version: forwarding::VERSION,
            attempt: route.attempt.to_string(),
            port,
        },
    )?;
    let reply: forwarding::Response = read_frame(&mut guest)?;
    if reply.version != forwarding::VERSION
        || reply.attempt != route.attempt.to_string()
        || !reply.accepted
    {
        return Err(io::Error::other("private service backend is unavailable"));
    }
    forwarding::relay(stream.into(), guest.into_socket(), stop)
}
