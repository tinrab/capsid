use capsid_model::{DesiredState, Instance, NodeId, ObservedState};
use tokio::sync::watch;

// Publishes the running instances this node owns to a host gateway, which
// serves only those instances' guests.
#[derive(Clone)]
pub struct InstanceFeed {
    sender: watch::Sender<Vec<Instance>>,

    // Includes instances that still run and were told to stop.
    stopping: bool,
}

impl InstanceFeed {
    pub fn new(sender: watch::Sender<Vec<Instance>>, stopping: bool) -> Self {
        Self { sender, stopping }
    }

    pub fn update(&self, instances: &[Instance], node: NodeId) {
        let selected = instances
            .iter()
            .filter(|instance| {
                let running = instance.desired == DesiredState::Running
                    || self.stopping && matches!(instance.observed, ObservedState::Running { .. });
                running && instance.worker == node
            })
            .cloned()
            .collect();
        self.sender.send_replace(selected);
    }
}
