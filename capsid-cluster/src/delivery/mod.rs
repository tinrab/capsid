mod commands;
mod reports;
mod transfers;
mod usage;

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_artifact::ArtifactCache;
use capsid_core::{ErrorReport, diagnostic::Repeated, sync};
use capsid_durable_storage::Shards;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_ledger_storage::Ledgers;
use capsid_membership::MemberLink;
use capsid_model::cluster::WorkerSession;
use capsid_protocol::reason;
use capsid_worker::Sleepers;

use crate::{
    delivery::{commands::Commands, reports::Reports, transfers::Transfers},
    edge::Shares,
    enrolled::Signals,
    polling::SessionPoller,
    private_calls::CallCounter,
};

#[derive(Debug, Clone, Copy)]
pub(crate) struct TransferOptions {
    // The controller on this host keeps bundles that no instance here uses,
    // and sweeps them itself.
    pub beside_controller: bool,
    // A restore here may start while its checkpoint still arrives from the
    // worker that holds it.
    pub restores_lazily: bool,
}

// How long a loop waits after an error.
const RETRY_INTERVAL: Duration = Duration::from_millis(500);

// What each loop last failed with; the first one shows in the worker's status.
#[derive(Clone, Copy)]
enum Loop {
    Commands,
    Reports,
    Transfers,
}

#[derive(Default)]
struct Failures {
    loops: [Option<String>; 3],
    shown: Repeated,
}

#[derive(Clone, Default)]
struct Status(Arc<Mutex<Failures>>);

impl Status {
    fn update(&self, source: Loop, error: Option<&Error>) {
        self.set(source, error.map(|error| error.report().to_string()));
    }

    fn set(&self, source: Loop, error: Option<String>) {
        let mut failures = sync::lock(&self.0);
        failures.loops[source as usize] = error.map(|error| reason::truncate(&error));
        let first = failures.loops.iter().flatten().next().cloned();
        failures.shown.update("worker execution", first);
    }

    fn error(&self) -> Option<String> {
        sync::lock(&self.0).shown.last().map(str::to_owned)
    }
}

// What this worker's routes lead to and its reports tell of.
#[derive(Clone)]
pub(crate) struct Routed {
    pub(crate) shards: Shards,

    pub(crate) ledgers: Ledgers,

    pub(crate) sleepers: Sleepers,
}

// What passes between the leader and the worker's journal. Commands, reports,
// and transfers have loops of their own, so none waits for another.
pub(crate) struct Delivery {
    commands: SessionPoller<WorkerSession>,
    reports: SessionPoller<WorkerSession>,
    transfers: SessionPoller<WorkerSession>,
    status: Status,
}

impl Delivery {
    pub(crate) fn start(
        root: &StateRoot,
        link: &MemberLink,
        signals: &Signals,
        calls: &CallCounter,
        shares: &Shares,
        routed: &Routed,
        options: TransferOptions,
    ) -> Result<Self> {
        ArtifactCache::create(root, None)?;
        let status = Status::default();
        Ok(Self {
            commands: SessionPoller::start(
                "worker commands",
                Commands::new(
                    root.clone(),
                    link.clone(),
                    signals.clone(),
                    calls.clone(),
                    shares.clone(),
                    routed.clone(),
                    status.clone(),
                ),
            ),
            reports: SessionPoller::start(
                "worker reports",
                Reports::new(
                    root.clone(),
                    link.clone(),
                    signals.clone(),
                    calls.clone(),
                    shares.clone(),
                    routed.clone(),
                    status.clone(),
                ),
            ),
            transfers: SessionPoller::start(
                "worker transfers",
                Transfers::new(
                    root.clone(),
                    link.clone(),
                    signals.clone(),
                    status.clone(),
                    options,
                ),
            ),
            status,
        })
    }

    pub(crate) fn update(&self, session: Option<WorkerSession>) {
        for poller in [&self.commands, &self.reports, &self.transfers] {
            poller.update(session);
        }
    }

    pub(crate) fn error(&self) -> Option<String> {
        self.status.error()
    }

    pub(crate) async fn shutdown(self) -> Result<()> {
        let commands = self.commands.shutdown().await;
        let transfers = self.transfers.shutdown().await;
        commands.and(transfers).and(self.reports.shutdown().await)
    }
}
