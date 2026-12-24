use std::{fs::File, io::BufReader, path::PathBuf};

use capsid_authority::{
    Succession, Successor, Survivor, inspect_survivor, rebuild as rebuild_state, restore_snapshot,
};
use capsid_cluster_registry::stored_ca;
use capsid_error::{Error, Result};
use capsid_host::{FileLock, StateRoot, lock_state, present, secret::SealingKey};
use capsid_identity::{ControllerCredentials, Identity, Info};
use capsid_model::{
    ClusterId, NodeId,
    cluster::{Endpoint, Role},
    snapshot::SnapshotHeader,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_worker_journal::WorkerJournal;
use serde::Serialize;

use crate::controllers::replacement;

// How the host of a state directory becomes the only controller of its cluster.
#[derive(Debug, Clone, Default)]
pub struct Options {
    // Where other hosts reach it, if not where they reached the controller before.
    pub endpoint: Option<Endpoint>,

    // Hosts that joined after the state was saved and must not come back.
    pub revoke: Vec<NodeId>,

    // Moves the files of a controller that is there aside.
    pub replace: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct Succeeded {
    // The controller's node, which its worker shares.
    pub node: NodeId,

    pub cluster: ClusterId,

    pub member: u64,

    // The last entry of the log that its state has.
    pub index: u64,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<Endpoint>,

    pub revoked: Vec<NodeId>,

    // The workers that the state knows, which come back by themselves.
    pub expected: Vec<NodeId>,

    // The hosts of the cluster's other controllers, which have to join again.
    pub lost: Vec<NodeId>,

    // Where the files of the controller that was here are.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replaced: Option<PathBuf>,

    pub at: UnixMillis,
}

pub(crate) fn lock(root: &StateRoot) -> Result<FileLock> {
    lock_state(root)?.ok_or_else(|| {
        Error::busy(
            "a daemon runs from this state directory; stop it before you change its controller",
        )
    })
}

pub(crate) fn other_cluster(here: ClusterId, wanted: ClusterId) -> Error {
    Error::conflict(format!(
        "the state directory belongs to cluster {here}, not to {wanted}"
    ))
}

// Refuses a host that belongs to another cluster, or that runs a proxy.
pub(crate) fn check_host(journal: &WorkerJournal, info: &Info) -> Result<()> {
    let Some((cluster, ca)) = journal.cluster()? else {
        return Ok(());
    };
    if cluster != info.id || ca != ContentDigest::of(info.ca_certificate.as_bytes()) {
        return Err(other_cluster(cluster, info.id));
    }

    if journal.role()? != Role::Worker {
        return Err(Error::conflict(
            "the state directory is of a proxy; use another one for the controller",
        ));
    }
    Ok(())
}

pub(crate) fn check_controller(root: &StateRoot, replace: bool) -> Result<()> {
    if !replace && (present(&root.controller_db())? || present(&root.cluster().identity())?) {
        return Err(Error::conflict(
            "the state directory already holds a controller; `--replace` moves its files aside and keeps what its worker has",
        ));
    }
    Ok(())
}

// Members know the controller by the libp2p identity in the cluster's info.
fn check_peer(root: &StateRoot, info: &Info) -> Result<()> {
    let Some(expected) = info.libp2p else {
        return Ok(());
    };
    let held = if present(&root.peer().identity())? {
        Some(capsid_p2p::Identity::load(&root.peer())?.peer_id())
    } else {
        None
    };
    if held != Some(expected) {
        return Err(Error::conflict(format!(
            "members of this cluster know its controller as the libp2p peer {expected}; put the old controller's `peer/` directory into the state directory first"
        )));
    }
    Ok(())
}

// The way from the state of a cluster to one that `root` serves alone.
struct Takeover<'a> {
    root: &'a StateRoot,

    staging: StateRoot,

    successor: Successor,
}

impl<'a> Takeover<'a> {
    fn begin(root: &'a StateRoot, node: NodeId, options: Options) -> Result<Self> {
        Ok(Self {
            root,
            staging: replacement::stage(root)?,
            successor: Successor {
                node,
                endpoint: options.endpoint,
                revoke: options.revoke,
                now: UnixMillis::now(),
            },
        })
    }

    // `credentials` are those of the controller, for its node and endpoint.
    fn finish(
        self,
        mut identity: Identity,
        succession: Succession,
        credentials: impl FnOnce(&Info) -> Result<ControllerCredentials>,
    ) -> Result<Succeeded> {
        check_peer(self.root, &identity.info)?;
        identity.node = self.successor.node;
        identity.endpoint = succession.endpoint;
        identity.info.controllers = succession.endpoint.into_iter().collect();
        identity.info.validate()?;
        capsid_host::atomic_json(&self.staging.cluster().identity(), &identity)?;
        credentials(&identity.info)?.save(&self.staging)?;
        Ok(Succeeded {
            node: identity.node,
            cluster: identity.info.id,
            member: succession.member,
            index: succession.index,
            endpoint: succession.endpoint,
            revoked: self.successor.revoke,
            expected: succession.expected,
            lost: succession.lost,
            replaced: replacement::commit(self.root, &self.staging)?,
            at: self.successor.now,
        })
    }
}

// Makes the host of `root` the only controller of the cluster in a snapshot, which
// the keyring's root key opens.
pub fn restore(
    root: &StateRoot,
    file: File,
    key: &SealingKey,
    options: Options,
) -> Result<(SnapshotHeader, Succeeded)> {
    let _lock = lock(root)?;
    replacement::finish(root)?;
    check_controller(root, options.replace)?;
    let journal = WorkerJournal::open(&root.worker_db())?;
    let takeover = Takeover::begin(root, journal.node_id()?, options)?;
    let restored = restore_snapshot(
        &mut BufReader::new(file),
        &takeover.staging.controller_db(),
        key,
        &takeover.successor,
    )?;
    let identity: Identity = serde_json::from_slice(&restored.identity)?;
    check_host(&journal, &identity.info)?;
    let controller = takeover.staging.controller_db();
    let (node, now) = (takeover.successor.node, takeover.successor.now);
    let endpoint = restored.succession.endpoint;
    let epoch = restored.header.authority;
    let succeeded = takeover.finish(identity, restored.succession, |info| {
        let ca = stored_ca(&controller, info, epoch, key)?;
        Ok(ControllerCredentials::issue(&ca, node, endpoint, now)?)
    })?;
    Ok((restored.header, succeeded))
}

// How far the state of the stopped controller in `root` goes.
pub fn survivor(root: &StateRoot) -> Result<Survivor> {
    let _lock = lock(root)?;
    replacement::finish(root)?;
    Ok(inspect_survivor(&root.controller_db())?)
}

// Makes the stopped controller in `root` the only one of its cluster, with
// everything its log has.
pub fn rebuild(root: &StateRoot, options: Options) -> Result<Succeeded> {
    let _lock = lock(root)?;
    replacement::finish(root)?;
    let identity = Identity::load_if_present(root)?
        .ok_or_else(|| Error::not_found("this state directory holds no controller"))?;
    let takeover = Takeover::begin(root, identity.node, options)?;
    let succession = rebuild_state(
        &root.controller_db(),
        &takeover.staging,
        &takeover.successor,
    )?;
    // The registry's CA key may be sealed, so the controller renews these once
    // its keyring is open.
    let credentials = ControllerCredentials::load(root)?;
    takeover.finish(identity, succession, |_| Ok(credentials))
}

#[cfg(test)]
mod tests;
