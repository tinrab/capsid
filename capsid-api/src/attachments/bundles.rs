use capsid_attachment::{Channel, Operation, Target, selection::Selection};
use capsid_bundle as bundle;
use capsid_error::{Error, Result};
use capsid_host::net::write_frame;
use capsid_model::{RequestId, bundle::Mount};
use capsid_protocol::copy;
use tokio::{
    fs::File,
    io::{self, AsyncWriteExt},
};

use crate::{ApiState, control::bundles::Check};

// A retried exec delivers its bundles again; the same identity publishes the
// same files, so the command still sees exactly what it named.
pub(crate) async fn deliver_bundles(
    state: &ApiState,
    selection: &Selection,
    mounts: Vec<Mount>,
) -> Result<()> {
    let Selection::Worker { target } = selection else {
        return Err(Error::conflict("exec requires a running instance"));
    };
    state
        .call(Check {
            mounts: mounts.clone(),
        })
        .await?;
    bundle::check(&state.root, &mounts)?;
    for mount in &mounts {
        capsid_host::with_deadline(
            copy::TRANSFER_TIMEOUT,
            "bundle delivery",
            deliver(state, target.clone(), mount),
        )
        .await??;
    }
    Ok(())
}

async fn deliver(state: &ApiState, target: Target, mount: &Mount) -> Result<()> {
    let mut file = File::open(state.root.bundle(&mount.bundle)).await?;
    let request_id = RequestId::new();
    let operation = Operation::Copy {
        request_id,
        action: copy::Action::Upload {
            path: mount.target.clone().into_bytes(),
            identity: mount.bundle.clone(),
            // The sandbox's writable disk ends with the sandbox.
            durable: false,
        },
    };
    let mut channel = state.cluster.attachments.open(target, operation).await?;
    match channel.read_frame::<copy::Response>().await? {
        copy::Response::Ready => {}
        response => return Err(refused(mount, response)),
    }

    // The guest may refuse the files before it has read them all, and its
    // answer says more than the broken stream.
    let sent = io::copy(&mut file, &mut channel).await;
    let receipt = match receipt(&mut channel).await {
        Ok(copy::Response::Complete { receipt }) => receipt,
        Ok(response) => return Err(refused(mount, response)),
        Err(error) => {
            sent?;
            return Err(error);
        }
    };
    if receipt.request_id != request_id || receipt.identity != mount.bundle {
        return Err(Error::internal(
            "guest receipt differs from the delivered bundle",
        ));
    }

    write_frame(&mut channel, &copy::Ack { request_id }).await?;
    Ok(channel.shutdown().await?)
}

async fn receipt(channel: &mut Channel) -> Result<copy::Response> {
    channel.flush().await?;
    channel.read_frame().await
}

fn refused(mount: &Mount, response: copy::Response) -> Error {
    let reason = match response {
        copy::Response::Rejected { message } | copy::Response::Uncertain { message } => message,
        copy::Response::Ready | copy::Response::Complete { .. } => {
            "the guest answered out of order".into()
        }
    };
    Error::conflict(format!(
        "bundle {} could not be delivered to {}: {reason}",
        mount.bundle, mount.target
    ))
}
