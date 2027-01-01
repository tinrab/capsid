use std::sync::{Arc, Mutex};

use capsid_core::sync::lock;
use capsid_model::cluster::Labels;

// The worker's own labels that programs may see, from its routes.
#[derive(Clone, Default)]
pub struct NodeLabels(Arc<Mutex<Labels>>);

impl NodeLabels {
    pub fn replace(&self, labels: Labels) {
        *lock(&self.0) = labels;
    }

    pub(crate) fn get(&self) -> Labels {
        lock(&self.0).clone()
    }
}
