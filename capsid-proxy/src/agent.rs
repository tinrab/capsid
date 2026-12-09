use std::path::Path;

use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_membership::Renewer;
use capsid_model::{AgentTag, ProcessIdentity, cluster::Role, time::BootId};
use capsid_worker_journal::WorkerJournal;

// One run of a service proxy or relay process, which owns the node's journal
// and credentials until it exits.
pub(crate) struct Agent {
    pub(crate) renewer: Renewer,

    pub(crate) journal: WorkerJournal,

    pub(crate) tag: AgentTag,

    pub(crate) controller_epoch: u64,

    pub(crate) host_boot_id: BootId,

    pub(crate) process: ProcessIdentity,
}

impl Agent {
    pub(crate) fn begin(root: &Path) -> Result<Self> {
        let renewer = Renewer::load(root, Role::Proxy)?;
        let mut journal = WorkerJournal::open(&root.worker_db())?;
        let started = journal.begin_proxy()?;
        Ok(Self {
            renewer,
            journal,
            tag: started.tag,
            controller_epoch: started.controller_epoch,
            host_boot_id: capsid_host::boot_id()?,
            process: capsid_host::process_identity(std::process::id())?,
        })
    }
}

// A controller repeats these rejections on every retry, so the process stops.
pub(crate) fn fatal(error: &Error) -> bool {
    matches!(
        error.category(),
        Category::PermissionDenied | Category::InvalidInput | Category::Conflict
    )
}

// Whether the process that wrote a status file still runs on this host boot.
pub(crate) fn running(host_boot_id: &BootId, process: &ProcessIdentity) -> Result<bool> {
    Ok(*host_boot_id == capsid_host::boot_id()? && capsid_host::process_is_live(process)?)
}
