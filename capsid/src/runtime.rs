use std::collections::BTreeSet;

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{Runtime, api::route};

// The runtime of a sandbox for which nobody named one: gVisor for a GPU, and
// where the project can't have microVMs. Both isolate code that isn't trusted,
// so it is never another one.
pub(crate) async fn usual(client: &Client, gpu: bool) -> Result<Runtime> {
    Ok(if gpu || only_gvisor(client).await? {
        Runtime::Gvisor
    } else {
        Runtime::Firecracker
    })
}

// Refuses at once what would wait for a worker with KVM that isn't there.
pub(crate) async fn require_firecracker(client: &Client, what: &str) -> Result<()> {
    if only_gvisor(client).await? {
        return Err(Error::conflict(format!(
            "{what} needs the firecracker runtime, and the project has only gvisor: no online \
             worker has KVM, or the project's profile doesn't allow firecracker"
        )));
    }
    Ok(())
}

async fn only_gvisor(client: &Client) -> Result<bool> {
    let runtimes: BTreeSet<Runtime> = client.get(route::RUNTIMES).await?;
    Ok(runtimes.contains(&Runtime::Gvisor) && !runtimes.contains(&Runtime::Firecracker))
}
