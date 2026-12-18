use std::collections::{BTreeMap, BTreeSet};

use capsid_attempt::local_channel;
use capsid_core::{ErrorReport, diagnostic::Repeated};
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId,
    publication::{Admission, Tcp},
    worker::CleanupState,
};
use capsid_publication::{
    TcpPorts,
    routing::{Backends, Endpoint, Routing, Upstream},
};
use capsid_worker_journal::WorkerJournal;
use tokio::sync::watch;

// The sandboxes that the leader says sleep here, and the connections to their
// published ports that the worker holds until they wake. The worker's thread
// shares it with the loops that talk to the leader.
#[derive(Clone, Default)]
pub struct Sleepers {
    asleep: watch::Sender<BTreeSet<InstanceId>>,
    waiting: watch::Sender<BTreeMap<InstanceId, u32>>,
}

impl Sleepers {
    pub fn replace(&self, asleep: BTreeSet<InstanceId>) {
        self.asleep.send_replace(asleep);
    }

    pub fn waiting(&self) -> BTreeMap<InstanceId, u32> {
        self.waiting.borrow().clone()
    }

    pub fn watch(&self) -> watch::Receiver<BTreeMap<InstanceId, u32>> {
        self.waiting.subscribe()
    }
}

// Listens on the published ports of sandboxes that sleep, in place of their
// supervisors.
#[derive(Default)]
pub(crate) struct SleepingPorts {
    sleepers: Sleepers,
    held: BTreeMap<InstanceId, Held>,
    failure: Repeated,
}

struct Held {
    ports: TcpPorts,
    routing: Routing,

    // The attempt that its connections go to.
    routed: Option<AttemptId>,
}

impl SleepingPorts {
    pub(crate) fn sleepers(&self) -> &Sleepers {
        &self.sleepers
    }

    // Runs before the instances are reconciled, so that the ports of one that
    // wakes are free when its supervisor binds them.
    pub(crate) fn poll(
        &mut self,
        root: &StateRoot,
        journal: &WorkerJournal,
        instances: &[Instance],
    ) {
        let asleep = self.sleepers.asleep.borrow().clone();
        self.held
            .retain(|id, _| instances.iter().any(|instance| instance.id == *id));
        let mut failure = None;
        for instance in instances {
            let polled = match instance.desired {
                DesiredState::Running => self.hand_over(root, instance),
                DesiredState::Stopped if asleep.contains(&instance.id) => {
                    self.listen(journal, instance)
                }
                DesiredState::Stopped | DesiredState::Absent => {
                    self.held.remove(&instance.id);
                    Ok(())
                }
            };
            if let Err(error) = polled {
                let name = &instance.spec.name;
                failure.get_or_insert_with(|| format!("{name}: {}", error.report()));
            }
        }

        self.failure
            .update("published ports of a sleeping sandbox", failure);
        self.report();
    }

    fn listen(&mut self, journal: &WorkerJournal, instance: &Instance) -> Result<()> {
        if let Some(held) = self.held.get_mut(&instance.id)
            && held.ports.listening()
        {
            return held.ports.check();
        }

        self.held.remove(&instance.id);
        // A capture that fails gives the ports back to the supervisor.
        let ended = journal
            .get(instance.attempt)?
            .is_some_and(|record| record.cleanup != CleanupState::Pending);
        if !ended || instance.publisher.is_some() || instance.spec.published_ports.is_empty() {
            return Ok(());
        }

        let routing = Routing::default();
        let ports = TcpPorts::serve(
            &instance.spec.published_ports,
            &Tcp::default(),
            routing.clone(),
        )?;
        ports.admit(&Admission {
            hold: true,
            ..Admission::default()
        });
        self.held.insert(
            instance.id,
            Held {
                ports,
                routing,
                routed: None,
            },
        );
        Ok(())
    }

    // Frees the ports, and sends what was held to the new attempt once that
    // takes connections.
    fn hand_over(&mut self, root: &StateRoot, instance: &Instance) -> Result<()> {
        let Some(held) = self.held.get_mut(&instance.id) else {
            return Ok(());
        };
        if held.ports.listening() {
            held.ports.stop_listening();
            return Ok(());
        }

        if held.ports.idle() {
            self.held.remove(&instance.id);
            return Ok(());
        }

        if held.routed != Some(instance.attempt) && instance.serves_traffic() {
            let endpoint = Endpoint {
                upstream: Upstream::Guest(local_channel(root, instance)?),
                attempt: instance.attempt,
                revision: None,
                ports: instance.spec.published_ports.clone(),
            };
            held.routing
                .replace(Backends::create(vec![endpoint], None)?);
            held.routed = Some(instance.attempt);
        }
        Ok(())
    }

    fn report(&self) {
        let waiting = self
            .held
            .iter()
            .map(|(id, held)| (*id, held.ports.load().0))
            .filter(|(_, waiting)| *waiting > 0)
            .collect();
        self.sleepers.waiting.send_if_modified(|reported| {
            let changed = *reported != waiting;
            *reported = waiting;
            changed
        });
    }
}
