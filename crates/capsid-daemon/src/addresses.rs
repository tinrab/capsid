use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use capsid_cluster::Reported;
use capsid_controller::Context;
use capsid_core::diagnostic;
use capsid_error::Result;
use capsid_model::SharedAddressId;

// Longer than another edge takes to get a floating address and to report it.
const TAKEOVER_GRACE: Duration = Duration::from_secs(15);

// When this leader last saw an edge have each shared address.
#[derive(Default)]
pub(crate) struct Addresses {
    announced: BTreeMap<SharedAddressId, Instant>,
}

impl Addresses {
    // Warns once when an address that some edge had is gone from all of them.
    pub(crate) fn observe(&mut self, context: &Context<'_>) -> Result<()> {
        let inspections = Reported::load(context.root, context.store)?
            .addresses(context.store)?
            .inspections();
        self.announced
            .retain(|id, _| inspections.iter().any(|known| known.address.id == *id));
        for inspection in inspections {
            let address = &inspection.address;
            if inspection.announced() > 0 {
                self.announced.insert(address.id, context.now);
            } else if self
                .announced
                .get(&address.id)
                .is_some_and(|seen| context.now.saturating_duration_since(*seen) > TAKEOVER_GRACE)
            {
                self.announced.remove(&address.id);
                diagnostic::warning!(
                    "no edge has the shared address {} ({}) any more",
                    address.name,
                    address.spec.address
                );
            }
        }
        Ok(())
    }

    // A leader that steps down forgets what it saw.
    pub(crate) fn clear(&mut self) {
        self.announced.clear();
    }
}
