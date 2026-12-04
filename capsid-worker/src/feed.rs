use capsid_model::{DesiredState, Instance, NodeId};
use tokio::sync::watch;

// Publishes the running instances this node owns to a host gateway, which
// serves only those instances' guests.
#[derive(Clone)]
pub struct InstanceFeed(watch::Sender<Vec<Instance>>);

impl InstanceFeed {
    pub fn new(sender: watch::Sender<Vec<Instance>>) -> Self {
        Self(sender)
    }

    pub fn update(&self, instances: &[Instance], node: NodeId) {
        let selected = instances
            .iter()
            .filter(|instance| {
                instance.desired == DesiredState::Running
                    && instance.worker.is_none_or(|owner| owner == node)
            })
            .cloned()
            .collect();
        self.0.send_replace(selected);
    }
}
