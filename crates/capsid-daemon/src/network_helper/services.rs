use std::{io, net::Ipv4Addr, num::NonZeroU16, sync::Arc, time::Duration};

use capsid_attempt::private_network::Context;
use capsid_error::{Error, Result};
use capsid_host::{net, with_deadline};
use capsid_model::private_network::{ConnectRequest, HOLD_TIMEOUT};
use capsid_protocol::{forwarding, network::PRIVATE_SERVICES_PREFIX};
use nix::sys::socket::{getsockopt, sockopt::OriginalDst};
use tokio::{
    net::{TcpListener, TcpStream, UnixStream},
    time,
};
use tokio_util::sync::CancellationToken;

const CLOSED_INTERVAL: Duration = Duration::from_millis(250);

// Takes the guest's connections to private service addresses, which the
// instance's rules redirect to the listener.
pub(crate) async fn serve(context: Context, listener: TcpListener, stop: CancellationToken) {
    let context = Arc::new(context);
    net::serve_connections(
        listener,
        forwarding::MAX_CONNECTIONS,
        stop,
        "private connection denied or failed",
        move |stream| {
            let context = Arc::clone(&context);
            async move { forward(&context, stream).await }
        },
    )
    .await;
}

async fn forward(context: &Context, mut stream: TcpStream) -> Result<()> {
    let original = getsockopt(&stream, OriginalDst).map_err(io::Error::from)?;
    let address = Ipv4Addr::from(original.sin_addr.s_addr.to_ne_bytes());
    let port = NonZeroU16::new(u16::from_be(original.sin_port))
        .ok_or_else(|| Error::invalid("invalid private TCP destination"))?;
    if address.octets()[..2] != PRIVATE_SERVICES_PREFIX {
        return Err(Error::denied(
            "private service destination is not a service address",
        ));
    }

    let request = ConnectRequest {
        instance: context.instance,
        attempt: context.attempt,
        address,
        port,
    };
    let attempt = request.attempt;
    let mut worker = UnixStream::connect(&context.socket).await?;
    // The worker may hold the call until the service has a replica.
    let answer = with_deadline(
        forwarding::CONNECT_TIMEOUT + HOLD_TIMEOUT,
        "private service connection",
        async {
            net::write_frame(&mut worker, &request).await?;
            let response: forwarding::Response = net::read_frame(&mut worker).await?;
            Ok::<_, Error>(response.verify(attempt)?)
        },
    );
    tokio::select! {
        answered = answer => answered??,
        () = closed(&stream) => return Ok(()),
    }
    Ok(net::relay_framed(&mut stream, &mut worker).await?)
}

// Ends when the guest has closed a connection that it sent nothing on.
async fn closed(stream: &TcpStream) {
    while matches!(stream.peek(&mut [0]).await, Ok(1..)) {
        // What it sent stays in the socket until there is a replica.
        time::sleep(CLOSED_INTERVAL).await;
    }
}
