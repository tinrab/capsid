use std::time::Duration;

use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_membership::MemberLink;
use capsid_model::{cluster::WorkerSession, execution::Delivery, private_network::Network};
use capsid_protocol::ContentDigest;
use capsid_worker_journal::WorkerJournal;
use tokio::time;

use crate::{
    delivery::{Loop, RETRY_INTERVAL, Routed, Status},
    dispatch::{Polled, WorkerPoll, networks_digest},
    edge::{Share, Shares},
    enrolled::Signals,
    polling::SessionWork,
    private_calls::CallCounter,
    private_services::RouteTable,
};

// The leader answers at once for as long as it has the same thing to say,
// such as instances that the worker still has to stop.
const REPEAT_INTERVAL: Duration = Duration::from_millis(200);

// Asks the leader for work, which it answers as soon as there is some.
pub(crate) struct Commands {
    root: StateRoot,
    link: MemberLink,
    signals: Signals,
    calls: CallCounter,
    shares: Shares,
    routed: Routed,
    status: Status,
}

impl Commands {
    pub(crate) fn new(
        root: StateRoot,
        link: MemberLink,
        signals: Signals,
        calls: CallCounter,
        shares: Shares,
        routed: Routed,
        status: Status,
    ) -> Self {
        Self {
            root,
            link,
            signals,
            calls,
            shares,
            routed,
            status,
        }
    }

    async fn receive(&self, session: WorkerSession) -> Result<Polled> {
        let mut journal = WorkerJournal::open(&self.root.worker_db())?;
        let request = WorkerPoll {
            session,
            receipt: journal.get_execution_receipt()?,
            volumes: journal.volume_report()?.digest,
            private_networks: self.networks()?,
            withdrawn_gpus: capsid_host::read_json_optional(&self.root.withdrawn_gpus())?
                .unwrap_or_default(),
            private_routes: RouteTable::load(&self.root)?
                .map(|routes| routes.digest())
                .transpose()?,
            edge: Share::load(&self.root)?
                .map(|share| share.digest())
                .transpose()?,
        };
        let polled = self.link.call(&request).await?;
        if polled.session != session {
            return Err(Error::invalid(
                "execution reply belongs to another worker session",
            ));
        }

        self.accept(&mut journal, &polled)?;
        Ok(polled)
    }

    fn networks(&self) -> Result<Option<ContentDigest>> {
        let held: Option<Vec<Network>> =
            capsid_host::read_json_optional(&self.root.private_networks())?;
        held.map(|networks| networks_digest(&networks)).transpose()
    }

    fn accept(&self, journal: &mut WorkerJournal, polled: &Polled) -> Result<()> {
        if let Some(snapshot) = &polled.volumes {
            journal.accept_volumes(polled.session, snapshot)?;
        }

        for stray in &polled.strays {
            journal.stop_unknown_execution(*stray)?;
        }

        if polled.resend {
            journal.resend_observations()?;
        }

        if let Some(networks) = &polled.private_networks {
            capsid_host::atomic_json(&self.root.private_networks(), networks)?;
        }

        if let Some(withdrawn) = &polled.withdrawn_gpus {
            capsid_host::atomic_json(&self.root.withdrawn_gpus(), withdrawn)?;
        }

        if let Some(routes) = &polled.private_routes {
            routes.store(&self.root)?;
            self.calls.routes_changed();
            let Routed {
                shards, ledgers, ..
            } = &self.routed;
            shards.route(polled.session.node, &routes.routes)?;
            ledgers.route(polled.session.node, &routes.routes)?;
        }

        if let Some(share) = &polled.edge {
            self.shares.replace(share.clone())?;
        }

        let accepted = Self::accept_commands(journal, polled);
        // After the commands, so that a sandbox that woke is told to start
        // before it leaves the list, and keeps the connections held for it.
        if let Some(routes) = &polled.private_routes {
            self.routed
                .sleepers
                .replace(routes.routes.sleepers.iter().copied().collect());
        }
        accepted
    }

    fn accept_commands(journal: &mut WorkerJournal, polled: &Polled) -> Result<()> {
        // An answer that was lost and sent again starts with commands the
        // worker already has.
        let accepted = journal
            .get_execution_receipt()?
            .map(|receipt| receipt.sequence);
        for command in &polled.commands {
            if Some(command.sequence) > accepted {
                journal.accept_execution(&Delivery {
                    session: polled.session,
                    command: command.clone(),
                })?;
            }
        }
        Ok(())
    }
}

impl SessionWork<WorkerSession> for Commands {
    async fn poll(&mut self, session: WorkerSession) {
        let received = self.receive(session).await;
        // Commands before the one that failed are accepted.
        self.signals.accepted();
        match received {
            Ok(polled) => {
                self.status
                    .set(Loop::Commands, polled.private_routes_error.clone());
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
