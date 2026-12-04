use capsid_cluster_registry::placement::placement_candidates;
use capsid_error::Result;
use capsid_model::{NodeId, api::Creation, cluster::Labels};
use capsid_placement::{Candidate, reservation::Footprint};
use capsid_store::NewInstance;

use crate::Context;

// Where a new instance runs.
#[derive(Debug, Clone, Copy)]
pub enum Destination<'a> {
    // This host, admitted against its own capacity.
    Local,

    // The named worker.
    Worker(NodeId),

    // A worker the scheduler picks among those carrying the labels.
    Scheduled(&'a Labels),
}

impl Context<'_> {
    // Creates the instance on this host and reserves its first attempt, or schedules it on a
    // worker. A full host or a cluster without an eligible worker fails with `Busy`.
    pub fn create_instance(
        &mut self,
        instance: NewInstance<'_>,
        destination: Destination<'_>,
    ) -> Result<Creation> {
        match destination {
            Destination::Local => {
                self.worker.validate(&instance.spec)?;
                self.worker.admit_replacement(
                    Footprint::from(&instance.spec),
                    &self.store.list_instances()?,
                )?;
                let creation = self.store.create_instance(instance)?;
                self.worker.reserve_attempt(&creation.instance)?;
                Ok(creation)
            }
            Destination::Worker(node) => {
                let candidates = self.candidates(&instance, &Labels::default())?;
                Ok(self
                    .store
                    .create_instance(instance.targeted(node, &candidates))?)
            }
            Destination::Scheduled(labels) => {
                let candidates = self.candidates(&instance, labels)?;
                Ok(self
                    .store
                    .create_instance(instance.scheduled(&candidates))?)
            }
        }
    }

    // A worker fetches the image itself, so only the image is checked here.
    fn candidates(&self, instance: &NewInstance<'_>, labels: &Labels) -> Result<Vec<Candidate>> {
        self.worker.validate_image(&instance.spec)?;
        placement_candidates(self.store, self.root, labels)
    }
}
