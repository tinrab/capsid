use std::collections::BTreeSet;

use capsid_database::{Result, records};
use capsid_model::{NodeId, checkpoint::Checkpoint, image::RuntimeImage, relocation::State};

use crate::controller::{ControllerStore, instances};

const LIST_COPIES: &str = "
    SELECT record FROM checkpoints
    WHERE json_extract(record, '$.copy.node') = ?1 AND state IN ('ready', 'restoring')
    ORDER BY rowid";

impl ControllerStore {
    // The images that a worker gets ready before an instance there needs them:
    // those of the sandboxes that move to it, and of those that may wake from a
    // copy that it has.
    pub fn awaited_images(&self, worker: NodeId) -> Result<BTreeSet<RuntimeImage>> {
        let copies: Vec<Checkpoint> = records::list(&self.connection, LIST_COPIES, [worker])?;
        let mut awaited: BTreeSet<_> = copies
            .iter()
            .filter_map(|copy| copy.manifest.as_ref())
            .map(|manifest| RuntimeImage::of(&manifest.spec))
            .collect();
        for record in self.list_active_relocations()? {
            let target = match record.state {
                State::Preparing { node } => Some(node),
                _ => record.node,
            };
            if target == Some(worker) {
                let instance = instances::find(&self.connection, record.instance)?;
                awaited.insert(RuntimeImage::of(&instance.spec));
            }
        }
        Ok(awaited)
    }
}
