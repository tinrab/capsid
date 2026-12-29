use std::collections::BTreeSet;

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{Runtime, api::route};

// The runtime that someone named, or else the usual one: gVisor for a GPU, and
// where the project can't have microVMs. Both isolate code that isn't trusted,
// so it is never another one.
pub(crate) async fn choose(client: &Client, named: Option<Runtime>, gpu: bool) -> Result<Runtime> {
    if let Some(runtime) = named {
        return Ok(runtime);
    }

    if gpu {
        return Ok(Runtime::Gvisor);
    }

    let runtimes: BTreeSet<Runtime> = client.get(route::RUNTIMES).await?;
    let only_gvisor =
        runtimes.contains(&Runtime::Gvisor) && !runtimes.contains(&Runtime::Firecracker);
    Ok(if only_gvisor {
        Runtime::Gvisor
    } else {
        Runtime::Firecracker
    })
}
