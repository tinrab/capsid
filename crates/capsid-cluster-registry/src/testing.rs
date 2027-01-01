use std::num::NonZeroU64;

use capsid_core::files;
use capsid_database::records;
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_identity::Identity;
use capsid_model::{AgentId, AgentTag, NodeId, time::UnixMillis};
use capsid_placement::node::{Capability, Report};
use capsid_protocol::ContentDigest;
use capsid_store::{ControllerStore, testing::reporting};

use crate::{
    Registry, controller_epoch,
    hosts::ADD_WORKER_ROLE,
    sessions::{Phase, Receipt, Stored, save},
};

// What `node` says of itself when it can run instances.
pub fn report(node: NodeId) -> Report {
    Report {
        id: node,
        ..reporting(&[Capability::Execution])
    }
}

// Records the worker `report` names as online, in the cluster of `root`, which
// it creates when there is none.
pub fn online_worker(root: &StateRoot, store: &ControllerStore, report: Report) -> Result<()> {
    silent_worker(root, store, report, 0)
}

// The same for a worker that was last heard of `silent_ms` ago, which is offline
// after `LIVE_MS`.
pub fn silent_worker(
    root: &StateRoot,
    store: &ControllerStore,
    report: Report,
    silent_ms: u64,
) -> Result<()> {
    if Identity::load_if_present(root)?.is_none() {
        let (identity, ca) = capsid_identity::bootstrap(NodeId::new(), None, UnixMillis::now())?;
        files::private_directory(&root.cluster())?;
        Registry::initialize(&store.authority(), &identity, &ca)?;
        capsid_host::atomic_json(&root.cluster().identity(), &identity)?;
    }

    let mut registry = Registry::load(root, store)?;
    let epoch = match NonZeroU64::new(controller_epoch(&registry.connection)?) {
        Some(epoch) => epoch,
        None => registry.next_controller_epoch()?,
    };
    let node = report.id;
    let boot_id = report.boot_id;
    let last = Some(Receipt {
        sequence: NonZeroU64::MIN,
        sha: ContentDigest::of(b"report"),
        seen_ms: capsid_host::boot_time()?.ms.saturating_sub(silent_ms),
        report,
    });
    let tx = registry.connection.write()?;
    records::execute(&tx, ADD_WORKER_ROLE, [node])?;
    save(
        &tx,
        node,
        &Stored {
            previous: None,
            agent: AgentTag {
                id: AgentId::new(),
                generation: NonZeroU64::MIN,
            },
            boot_id,
            controller_epoch: epoch,
            phase: Phase::Connected { last },
        },
    )?;
    tx.commit()?;
    Ok(())
}
