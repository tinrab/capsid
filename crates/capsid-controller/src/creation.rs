use capsid_cluster_registry::placement::placement_candidates;
use capsid_error::Result;
use capsid_model::{NodeId, api::Creation};
use capsid_placement::Candidate;
use capsid_store::NewInstance;
use capsid_worker::validate_launch;

use crate::Context;

impl Context<'_> {
    // Creates the instance on a worker the scheduler picks under the spec's
    // placement rules. A cluster without an eligible worker fails with `Busy`.
    pub fn create_instance(&mut self, instance: NewInstance<'_>) -> Result<Creation> {
        let candidates = self.candidates(&instance)?;
        Ok(self
            .store
            .create_instance(instance.scheduled(&candidates))?)
    }

    // Creates the instance on one of `candidates`, such as the workers that can
    // restore its checkpoint.
    pub fn create_instance_among(
        &mut self,
        instance: NewInstance<'_>,
        candidates: &[Candidate],
    ) -> Result<Creation> {
        validate_launch(self.root, &instance.spec)?;
        Ok(self.store.create_instance(instance.scheduled(candidates))?)
    }

    // Creates the instance on `node`, which the rules must allow.
    pub fn create_instance_on(
        &mut self,
        instance: NewInstance<'_>,
        node: NodeId,
    ) -> Result<Creation> {
        let candidates = self.candidates(&instance)?;
        Ok(self
            .store
            .create_instance(instance.targeted(node, &candidates))?)
    }

    fn candidates(&self, instance: &NewInstance<'_>) -> Result<Vec<Candidate>> {
        validate_launch(self.root, &instance.spec)?;
        placement_candidates(self.root, self.store)
    }
}
