use std::{io, net::Ipv4Addr, num::NonZeroU16, path::Path, sync::Arc, time::Duration};

use capsid_attempt::private_network::{Context, GatewayKind, Route};
use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_host::{
    net::{self, Policy},
    with_deadline,
};
use capsid_model::{AttemptId, api::route, private_network::ConnectRequest};
use capsid_network::owned_lease;
use capsid_protocol::{forwarding, network};
use nix::sys::socket::{getsockopt, sockopt::OriginalDst};
use tokio::net::{TcpListener, TcpStream, UnixStream};
use tokio_util::sync::CancellationToken;

const AUTHORIZATION_TIMEOUT: Duration = Duration::from_secs(2);

const SERVICE_NETWORK: [u8; 2] = [198, 19];

// Serves 172.30.0.1:1054, where the instance policy redirects guest
// connections to private service addresses.
pub(crate) fn run_gateway(root: &Path, attempt: AttemptId) -> Result<()> {
    let lease = owned_lease(root, attempt)?;
    let context = lease
        .private_context
        .ok_or_else(|| Error::conflict("private gateway has no attachment"))?;
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(serve(context))
}

async fn serve(context: Context) -> Result<()> {
    let listener = TcpListener::bind(network::PRIVATE_GATEWAY_ADDRESS).await?;
    let client = Arc::new(Client::new(context.api_socket.clone()));
    let context = Arc::new(context);
    Ok(net::serve_connections(
        listener,
        forwarding::MAX_CONNECTIONS,
        CancellationToken::new(),
        "private connection denied or failed",
        move |stream| {
            let context = Arc::clone(&context);
            let client = Arc::clone(&client);
            async move { forward(&context, &client, stream).await }
        },
    )
    .await?)
}

async fn forward(context: &Context, client: &Client, mut stream: TcpStream) -> Result<()> {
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
    match context.gateway_kind {
        GatewayKind::WorkerRelay => {
            let mut worker = UnixStream::connect(&context.api_socket).await?;
            let attempt = request.attempt;
            with_deadline(forwarding::CONNECT_TIMEOUT, "private worker relay", async {
                net::write_frame(&mut worker, &request).await?;
                let response: forwarding::Response = net::read_frame(&mut worker).await?;
                Ok::<_, Error>(response.verify(attempt)?)
            })
            .await??;
            Ok(net::relay_framed(&mut stream, &mut worker).await?)
        }
        GatewayKind::ControllerApi => {
            let route: Route = with_deadline(
                AUTHORIZATION_TIMEOUT,
                "private service authorization",
                client.post(route::PRIVATE_CONNECT, &request),
            )
            .await??;
            if route.port != port {
                return Err(Error::conflict(
                    "private service returned a different destination port",
                ));
            }

            let mut guest = route
                .channel
                .connect_forwarding(route.attempt, port)
                .await?;
            if route.http.is_empty() {
                return Ok(net::relay_framed(&mut stream, &mut guest).await?);
            }

            let policy = Policy {
                rules: route.http,
                caller: route.caller,
            };
            Ok(net::serve_rules_to_guest(stream, guest, policy).await?)
        }
    }
}
