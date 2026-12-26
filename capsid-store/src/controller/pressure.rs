use capsid_database::{Result, records};
use capsid_model::{Instance, NodeId, load::Shortage, time::UnixMillis};

use crate::controller::{ControllerStore, instances::update_instance};

const LIST_STALLS: &str = "
    SELECT record FROM instances
    WHERE node = ?1 AND state <> 'removed' AND (
        json_extract(record, '$.stalled_since') IS NOT NULL
        OR attempt IN (SELECT value FROM json_each(?2))
    )";

impl ControllerStore {
    // Keeps since when sandboxes on `node` stand still for want of memory.
    pub fn report_shortage(
        &mut self,
        node: NodeId,
        shortage: &Shortage,
        now: UnixMillis,
    ) -> Result<()> {
        let attempts: Vec<_> = shortage.stalled.keys().collect();
        let stalls: Vec<Instance> = records::list(
            &self.connection,
            LIST_STALLS,
            (node, records::encode(&attempts)?),
        )?;
        let changed: Vec<Instance> = stalls
            .into_iter()
            .filter_map(|instance| {
                let stalled_since = shortage.stalled.get(&instance.attempt).copied();
                (instance.stalled_since != stalled_since).then_some(Instance {
                    stalled_since,
                    ..instance
                })
            })
            .collect();
        if changed.is_empty() {
            return Ok(());
        }

        let tx = self.connection.write()?;
        for instance in &changed {
            update_instance(&tx, instance, now)?;
        }
        tx.commit()
    }
}
