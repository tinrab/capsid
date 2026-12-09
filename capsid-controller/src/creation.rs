use capsid_cluster_registry::placement::placement_candidates;
use capsid_core::{ErrorReport, diagnostic};
use capsid_error::Result;
use capsid_model::{Instance, NodeId, api::Creation};
use capsid_placement::{Candidate, Demand, reservation::Footprint};
use capsid_store::NewInstance;

use crate::Context;

// Where a new instance runs.
#[derive(Debug, Clone, Copy)]
pub enum Destination {
    // This host, admitted against its own capacity.
    Local,

    // The named worker.
    Worker(NodeId),

    // A worker the scheduler picks under the spec's placement rules.
    Scheduled,
}

impl Context<'_> {
    // Creates the instance on this host and reserves its first attempt, or schedules it on a
    // worker. A full host or a cluster without an eligible worker fails with `Busy`.
    pub fn create_instance(
        &mut self,
        instance: NewInstance<'_>,
        destination: Destination,
    ) -> Result<Creation> {
        match destination {
            Destination::Local => {
                self.worker.validate(&instance.spec)?;
                self.worker.admit_replacement(
                    Footprint::from(&Demand::from(&instance.spec)),
                    &self.store.all_instances()?,
                )?;
                let creation = self.store.create_instance(instance)?;
                self.reserve_committed(&creation.instance);
                Ok(creation)
            }
            Destination::Worker(node) => {
                let candidates = self.candidates(&instance)?;
                Ok(self
                    .store
                    .create_instance(instance.targeted(node, &candidates))?)
            }
            Destination::Scheduled => {
                let candidates = self.candidates(&instance)?;
                Ok(self
                    .store
                    .create_instance(instance.scheduled(&candidates))?)
            }
        }
    }

    // Reserves the local attempt of an instance the store already committed. The
    // commit is the request's outcome, and the worker's reconcile admits and
    // reserves any attempt without a journal record, as it does for every
    // instance `capsid run` creates, so a failure here only delays the launch.
    pub fn reserve_committed(&mut self, instance: &Instance) {
        if let Err(error) = self.worker.reserve_attempt(instance) {
            diagnostic::warning!(
                "attempt {}: reservation left to the worker reconcile: {}",
                instance.attempt,
                error.report()
            );
        }
    }

    // A worker fetches the image itself, so only the image is checked here.
    fn candidates(&self, instance: &NewInstance<'_>) -> Result<Vec<Candidate>> {
        self.worker.validate_image(&instance.spec)?;
        placement_candidates(self.root, self.store)
    }
}
