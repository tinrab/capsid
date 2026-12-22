use std::{num::NonZeroU64, path::Path, process};

use capsid_cluster_protocol::Call;
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_identity::private_read;
use capsid_membership::{MemberLink, Renewer, load_membership};
use capsid_model::{
    AgentTag, NodeId, ProcessIdentity,
    cluster::{Endpoint, Role},
    time::BootId,
};
use capsid_worker_journal::WorkerJournal;
use serde::de::DeserializeOwned;

// One run of a service proxy or relay process, which owns the node's journal
// and credentials until it exits. It polls the leader with `P`, and sends a
// poll again until one is answered.
pub(crate) struct Agent<P> {
    pub(crate) link: MemberLink,

    pub(crate) renewer: Renewer,

    pub(crate) tag: AgentTag,

    pub(crate) epoch: u64,

    pub(crate) host_boot_id: BootId,

    pub(crate) process: ProcessIdentity,

    journal: WorkerJournal,

    sequence: NonZeroU64,

    pending: Option<P>,
}

// What every poll says of its place among the polls of its node.
#[derive(Clone, Copy)]
pub(crate) struct Position {
    pub(crate) agent: AgentTag,

    pub(crate) sequence: NonZeroU64,

    pub(crate) last_controller_epoch: u64,
}

impl<P: Call> Agent<P> {
    pub(crate) fn begin(root: &StateRoot) -> Result<Self> {
        let renewer = Renewer::load(root, Role::Proxy)?;
        let mut journal = WorkerJournal::open(&root.worker_db())?;
        let started = journal.begin_proxy()?;
        Ok(Self {
            link: MemberLink::new(root.to_owned(), Role::Proxy),
            renewer,
            tag: started.tag,
            epoch: started.controller_epoch,
            host_boot_id: capsid_host::boot_id()?,
            process: capsid_host::process_identity(process::id())?,
            journal,
            sequence: NonZeroU64::MIN,
            pending: None,
        })
    }

    pub(crate) async fn poll(&mut self, create: impl FnOnce(Position) -> P) -> Result<P::Reply> {
        let position = Position {
            agent: self.tag,
            sequence: self.sequence,
            last_controller_epoch: self.epoch,
        };
        let request = self.pending.get_or_insert_with(|| create(position));
        self.link.call_as(self.renewer.membership(), request).await
    }

    // The pending poll was answered, by a leader at `epoch`.
    pub(crate) fn accepted(&mut self, epoch: NonZeroU64, controllers: &[Endpoint]) -> Result<()> {
        self.journal.accept_controller_epoch(epoch)?;
        self.renewer.save_controllers(controllers)?;
        self.epoch = epoch.get();
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| Error::internal("poll sequence exhausted"))?;
        self.pending = None;
        Ok(())
    }
}

// A controller answers with a conflict when another process polls as this node
// or its state has another role, which no retry changes either.
pub(crate) fn fatal(error: &Error) -> bool {
    capsid_membership::fatal(error) || error.category() == Category::Conflict
}

// What the node's last process left in its status file, and whether that
// process still runs.
pub(crate) fn read_status<S: DeserializeOwned>(
    root: &StateRoot,
    path: &Path,
    writer: impl FnOnce(&S) -> (NodeId, &BootId, &ProcessIdentity),
) -> Result<(S, bool)> {
    let member = load_membership(root, Role::Proxy)?;
    let status = private_read(path)?;
    let (node, host_boot_id, process) = writer(&status);
    if node != member.certificate.member.node {
        return Err(Error::corrupt("status file belongs to another node"));
    }

    let running =
        *host_boot_id == capsid_host::boot_id()? && capsid_host::process_is_live(process)?;
    Ok((status, running))
}
