use std::time::Duration;

use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_ledger_storage::FollowedLedgers;
use capsid_model::{
    InstanceId,
    cluster::WorkerSession,
    execution::{Delivery, HeldShard},
    private_network::{LedgerRoute, Network, Routes},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_worker_journal::WorkerJournal;
use tokio::time;

use crate::{
    delivery::{Handles, Loop, RETRY_INTERVAL, Status},
    dispatch::{Polled, WorkerPoll, networks_digest},
    edge::Share,
    ledgers::ShardsRequest,
    polling::SessionWork,
    private_services::RouteTable,
};

// The leader answers at once for as long as it has the same thing to say,
// such as instances that the worker still has to stop.
const REPEAT_INTERVAL: Duration = Duration::from_millis(200);

// Asks the leader for work, which it answers as soon as there is some.
pub(crate) struct Commands {
    handles: Handles,

    status: Status,

    // What a restored leader asked to know, until it answers with something else.
    unadopted: Option<Vec<InstanceId>>,
}

impl Commands {
    pub(crate) fn new(handles: Handles, status: Status) -> Self {
        Self {
            handles,
            status,
            unadopted: None,
        }
    }

    async fn receive(&self, session: WorkerSession) -> Result<Polled> {
        let root = &self.handles.root;
        let mut journal = WorkerJournal::open(&root.worker_db())?;
        let table = RouteTable::load(root)?;
        let mut inventory = self
            .unadopted
            .as_deref()
            .map(|created| journal.inventory(created))
            .transpose()?;
        if let (Some(inventory), Some(table)) = (&mut inventory, &table) {
            inventory.ledger_shards = held_shards(self.handles.ledgers.followed(), &table.routes);
        }

        let request = WorkerPoll {
            session,
            receipt: journal.get_execution_receipt()?,
            inventory,
            volumes: journal.volume_report()?.digest,
            private_networks: networks_held(root)?,
            withdrawn_gpus: capsid_host::read_json_optional(&root.withdrawn_gpus())?
                .unwrap_or_default(),
            private_routes: table.map(|table| table.digest()).transpose()?,
            edge: Share::load(root)?.map(|share| share.digest()).transpose()?,
            ledgers: self.handles.ledgers.followed().versions(),
        };
        let polled = self.handles.link.call(&request).await?;
        if polled.session != session {
            return Err(Error::invalid(
                "execution reply belongs to another worker session",
            ));
        }

        self.accept(&mut journal, &polled)?;
        if let Some(newest) = &polled.ledgers {
            let link = &self.handles.link;
            let followed = self.handles.ledgers.followed();
            let fetch = |ledger, after| async move {
                let request = ShardsRequest {
                    session,
                    ledger,
                    after,
                };
                link.call(&request).await
            };
            followed.follow(newest, fetch).await?;
        }
        Ok(polled)
    }

    fn accept(&self, journal: &mut WorkerJournal, polled: &Polled) -> Result<()> {
        let Handles {
            root,
            calls,
            labels,
            shares,
            shards,
            ledgers,
            sleepers,
            images,
            ..
        } = &self.handles;
        if let Some(snapshot) = &polled.volumes {
            journal.accept_volumes(polled.session, snapshot)?;
        }

        for stray in &polled.strays {
            journal.stop_unknown_execution(*stray)?;
        }

        if let Some(networks) = &polled.private_networks {
            capsid_host::atomic_json(&root.private_networks(), networks)?;
        }

        if let Some(withdrawn) = &polled.withdrawn_gpus {
            capsid_host::atomic_json(&root.withdrawn_gpus(), withdrawn)?;
        }

        if let Some(routes) = &polled.private_routes {
            routes.store(root)?;
            images.expect(routes.images.clone());
            calls.faults().replace(routes.routes.faults.clone());
            labels.replace(routes.routes.labels.clone());
            calls.routes_changed();
            shards.route(polled.session.node, &routes.routes, &routes.seats)?;
            ledgers.route(polled.session.node, &routes.routes)?;
        }

        if let Some(share) = &polled.edge {
            shares.replace(share.clone())?;
        }

        let accepted = accept_commands(journal, polled);
        // After the commands, so that a sandbox that woke is told to start
        // before it leaves the list, and keeps the connections held for it.
        if let Some(routes) = &polled.private_routes {
            sleepers.replace(routes.routes.sleepers.iter().cloned());
        }
        accepted
    }
}

pub(crate) fn accept_commands(journal: &mut WorkerJournal, polled: &Polled) -> Result<()> {
    // An answer that was lost and sent again starts with commands the worker
    // already has.
    let accepted = journal
        .get_execution_receipt()?
        .map(|receipt| receipt.sequence);
    for command in &polled.commands {
        if Some(command.sequence) > accepted {
            let delivery = Delivery {
                session: polled.session,
                command: command.clone(),
            };
            journal.accept_execution(&delivery, &capsid_host::boot_time()?, UnixMillis::now())?;
        }
    }
    Ok(())
}

// The shards of ledgers that the worker keeps, with what the lists of their
// ledgers say of them.
fn held_shards(followed: &FollowedLedgers, routes: &Routes) -> Vec<HeldShard> {
    let mut held = Vec::new();
    for LedgerRoute { terms, shards } in &routes.ledgers {
        let known = followed.get(terms.ledger);
        held.extend(shards.iter().map(|route| {
            let listed = known
                .as_ref()
                .and_then(|known| known.shards.get(&route.number))
                .map(|shard| &shard.listed);
            HeldShard::of(terms.ledger, route, listed)
        }));
    }
    held
}

fn networks_held(root: &StateRoot) -> Result<Option<ContentDigest>> {
    let held: Option<Vec<Network>> = capsid_host::read_json_optional(&root.private_networks())?;
    held.map(|networks| networks_digest(&networks)).transpose()
}

impl SessionWork<WorkerSession> for Commands {
    async fn poll(&mut self, session: WorkerSession) {
        let received = self.receive(session).await;
        // Commands before the one that failed are accepted.
        self.handles.signals.accepted();
        match received {
            Ok(polled) => {
                if polled.unadopted.is_some() {
                    self.unadopted = polled.unadopted;
                    return;
                }

                self.unadopted = None;
                let kept = (!polled.errors.is_empty()).then(|| polled.errors.join("; "));
                self.status.set(Loop::Commands, kept);
                if !polled.is_empty() && polled.commands.is_empty() {
                    time::sleep(REPEAT_INTERVAL).await;
                }
            }
            Err(error) => {
                self.status.update(Loop::Commands, Some(&error));
                time::sleep(RETRY_INTERVAL).await;
            }
        }
    }

    async fn reset(&mut self) {}
}
