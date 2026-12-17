use std::{num::NonZeroU16, sync::Arc};

use capsid_attachment::{Channel as GuestChannel, Operation};
use capsid_error::Result;
use capsid_host::net;
use russh::{
    Channel, ChannelOpenFailure,
    server::{ChannelOpenHandle, Msg},
};

use crate::{
    control::instances::TcpAttach,
    sessions::Permit,
    ssh::{Authorized, Gateway, connection::SignedIn},
};

// The names of the sandbox's own loopback, the only host `ssh -L` reaches:
// where else the sandbox connects is its network's to decide.
const LOOPBACK: [&str; 3] = ["localhost", "127.0.0.1", "::1"];

// The sandbox's port a `direct-tcpip` channel asks for, if it may have it.
pub(crate) fn port(host: &str, port: u32) -> Option<NonZeroU16> {
    if !LOOPBACK.contains(&host) {
        return None;
    }

    u16::try_from(port).ok().and_then(NonZeroU16::new)
}

// Connects the channel to the sandbox's port and relays it until either side
// closes; a channel the gateway can't connect is refused.
pub(crate) async fn run(
    channel: Channel<Msg>,
    reply: ChannelOpenHandle,
    gateway: Arc<Gateway>,
    signed_in: SignedIn,
    port: NonZeroU16,
) {
    match connect(&gateway, &signed_in, port).await {
        Ok((mut guest, _permit)) => {
            reply.accept().await;
            let mut stream = channel.into_stream();
            let _ = net::relay(&mut stream, &mut guest).await;
        }
        Err(_) => reply.reject(ChannelOpenFailure::ConnectFailed).await,
    }
}

async fn connect(
    gateway: &Gateway,
    signed_in: &SignedIn,
    port: NonZeroU16,
) -> Result<(GuestChannel, Permit)> {
    let Authorized { state, instance } = gateway
        .authorize(&signed_in.presented, &signed_in.login)
        .await?;
    let permit = state.session(&state.sessions, "SSH forward")?;
    let instance = state.awake(&instance).await?;
    let target = state
        .call(TcpAttach {
            target: instance.id.to_string(),
            port,
        })
        .await?;
    let guest = state
        .cluster
        .attachments
        .open(target, Operation::Tcp { port })
        .await?;
    Ok((guest, permit))
}

#[cfg(test)]
mod tests;
