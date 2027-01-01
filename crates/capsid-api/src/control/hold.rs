use capsid_cluster_protocol::sessions::Availability;
use capsid_cluster_registry::placement::worker_inventory;
use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    NodeId, RequestId,
    snapshot::{Accept, Accepted},
};
use capsid_relocation as relocation;

// Lets controllers and workers delete what a restored state doesn't name.
pub(crate) struct AcceptRestore {
    pub request: Accept,
}

impl Request for AcceptRestore {
    type Reply = Accepted;

    fn run(self, mut context: Context<'_>) -> Result<Accepted> {
        if context.store.held_since()?.is_none() {
            return Err(Error::conflict("nothing was restored that isn't accepted"));
        }

        let mut accepted = Accepted::default();
        if self.request.new_hosts {
            accepted.forgotten = forget_awaited(&mut context)?;
            accepted.volumes = relocation::refill(&mut context)?;
        }

        context.store.accept_restore()?;
        Ok(accepted)
    }
}

// Gives up every worker that hasn't come back since the restore.
fn forget_awaited(context: &mut Context<'_>) -> Result<Vec<NodeId>> {
    let nodes =
        worker_inventory(context.root, context.store)?.map_or_else(Vec::new, |(_, nodes)| nodes);
    if !nodes
        .iter()
        .any(|node| node.availability == Availability::Online)
    {
        return Err(Error::precondition_failed(
            "no worker is online that could take the place of the old ones; join one first",
        ));
    }

    let mut forgotten = Vec::new();
    for node in nodes.iter().filter(|node| node.awaited) {
        if !context.store.worker_lost(node.id)? {
            context
                .store
                .forget_worker(node.id, RequestId::new(), context.wall)?;
            forgotten.push(node.id);
        }
    }
    Ok(forgotten)
}
