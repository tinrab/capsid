use std::{collections::BTreeMap, time::Instant};

use capsid_cluster_protocol::sessions::{Availability, Node};
use capsid_core::millis;
use capsid_model::{NodeId, cluster::Role};
use capsid_store::WorkerContact;

// How long each worker has been out of contact with this leader. A worker
// whose last heartbeat this leader saw has an age from the registry; one it
// never heard from, as after a change of leader, counts from when this leader
// first found it away, which is never longer than the truth.
#[derive(Default)]
pub(crate) struct Contacts {
    away: BTreeMap<NodeId, Instant>,
}

impl Contacts {
    pub(crate) fn observe(&mut self, nodes: &[Node], now: Instant) -> Vec<WorkerContact> {
        let mut contacts = Vec::new();
        for node in nodes.iter().filter(|node| node.role == Role::Worker) {
            let online = node.availability == Availability::Online;
            // An online worker's silence is the age of its last heartbeat;
            // a killed worker stays online until that reaches `LIVE_MS`.
            let silent_ms = if online {
                self.away.remove(&node.id);
                node.observation_age_ms.unwrap_or_default()
            } else {
                let since = *self.away.entry(node.id).or_insert(now);
                let seen = millis(now.saturating_duration_since(since));
                node.observation_age_ms.unwrap_or_default().max(seen)
            };
            contacts.push(WorkerContact {
                node: node.id,
                online,
                silent_ms,
                labels: node
                    .report
                    .as_ref()
                    .and_then(|report| report.scheduling.as_ref())
                    .map_or_default(|scheduling| scheduling.labels.clone()),
                ingress: node
                    .report
                    .as_ref()
                    .is_some_and(|report| report.ingress.is_some()),
            });
        }

        self.away
            .retain(|node, _| nodes.iter().any(|listed| listed.id == *node));
        contacts
    }

    // A leader that steps down forgets what it saw.
    pub(crate) fn clear(&mut self) {
        self.away.clear();
    }
}
