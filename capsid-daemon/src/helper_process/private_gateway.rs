use std::{io, net::Ipv4Addr, num::NonZeroU16, sync::Arc};

use capsid_attempt::private_network::Context;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, net, with_deadline};
use capsid_model::{AttemptId, private_network::ConnectRequest};
use capsid_network::owned_lease;
use capsid_protocol::{forwarding, network};
use nix::sys::socket::{getsockopt, sockopt::OriginalDst};
use tokio::net::{TcpListener, TcpStream, UnixStream};
use tokio_util::sync::CancellationToken;

use crate::runtime;

const SERVICE_NETWORK: [u8; 2] = [198, 19];

// Serves 172.30.0.1:1054, where the instance policy redirects guest
// connections to private service addresses.
pub(crate) fn run_gateway(root: &StateRoot, attempt: AttemptId) -> Result<()> {
    let lease = owned_lease(root, attempt)?;
    let context = lease
        .private_context
        .ok_or_else(|| Error::conflict("private gateway has no attachment"))?;
    runtime::block_on(serve(context))
}

async fn serve(context: Context) -> Result<()> {
    let listener = TcpListener::bind(network::PRIVATE_GATEWAY_ADDRESS).await?;
    let context = Arc::new(context);
    Ok(net::serve_connections(
        listener,
        forwarding::MAX_CONNECTIONS,
        CancellationToken::new(),
        "private connection denied or failed",
        move |stream| {
            let context = Arc::clone(&context);
            async move { forward(&context, stream).await }
        },
    )
    .await?)
}

async fn forward(context: &Context, mut stream: TcpStream) -> Result<()> {
    let original = getsockopt(&stream, OriginalDst).map_err(io::Error::from)?;
    let address = Ipv4Addr::from(original.sin_addr.s_addr.to_ne_bytes());
    let port = NonZeroU16::new(u16::from_be(original.sin_port))
        .ok_or_else(|| Error::invalid("invalid private TCP destination"))?;
    if address.octets()[..2] != SERVICE_NETWORK {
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
    with_deadline(
        forwarding::CONNECT_TIMEOUT,
        "private service connection",
        async {
            net::write_frame(&mut worker, &request).await?;
            let response: forwarding::Response = net::read_frame(&mut worker).await?;
            Ok::<_, Error>(response.verify(attempt)?)
        },
    )
    .await??;
    Ok(net::relay_framed(&mut stream, &mut worker).await?)
}
