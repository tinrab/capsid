use std::{
    fs::File,
    io::{BufReader, Seek as _},
    path::PathBuf,
};

use capsid_authority::{
    OffsiteSource, Succession, Successor, Survivor, inspect_survivor, read_header,
    rebuild as rebuild_state, restore_snapshot,
};
use capsid_cluster_registry::stored_ca;
use capsid_error::{Error, Result};
use capsid_host::{FileLock, StateRoot, lock_state, present, secret::SealingKey};
use capsid_identity::{ControlTransport, ControllerCredentials, Identity, Info};
use capsid_model::{
    ClusterId, NodeId,
    cluster::{Endpoint, Role},
    offsite::{BackupName, Credentials, Location},
    snapshot::SnapshotHeader,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_store::{seal_source, stored_offsite_key};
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

    // The bucket that the snapshot comes from, which has the files that it names.
    pub source: Option<Source>,

    // Whether no other host of the cluster is left, so that this one needn't be
    // the peer that they know.
    pub new_hosts: bool,
}

// A backup in a bucket.
#[derive(Debug, Clone)]
pub struct Source {
    pub location: Location,

    pub credentials: Credentials,

    pub backup: BackupName,
}

pub struct Restored {
    pub header: SnapshotHeader,

    pub succession: Succeeded,

    // What the pieces of the cluster's backups in a bucket are sealed under.
    pub offsite_key: Option<SealingKey>,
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

    new_hosts: bool,
}

impl<'a> Takeover<'a> {
    fn begin(
        root: &'a StateRoot,
        node: NodeId,
        options: Options,
        source: Option<OffsiteSource>,
    ) -> Result<Self> {
        Ok(Self {
            root,
            staging: replacement::stage(root)?,
            successor: Successor {
                node,
                endpoint: options.endpoint,
                revoke: options.revoke,
                source,
                now: UnixMillis::now(),
            },
            new_hosts: options.new_hosts,
        })
    }

    // `credentials` are those of the controller, for its node and endpoint.
    fn finish(
        self,
        mut identity: Identity,
        succession: Succession,
        credentials: impl FnOnce(&Info) -> Result<ControllerCredentials>,
    ) -> Result<Succeeded> {
        if self.new_hosts {
            identity.info.libp2p = None;
            identity.info.control_transport = ControlTransport::Tcp;
        }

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
// the keyring's root key opens. `replace` moves the files of a controller that is
// there aside.
pub fn restore(
    root: &StateRoot,
    mut file: File,
    key: &SealingKey,
    replace: bool,
    mut options: Options,
) -> Result<Restored> {
    let _lock = lock(root)?;
    replacement::finish(root)?;
    check_controller(root, replace)?;
    let journal = WorkerJournal::open(&root.worker_db())?;
    let epoch = read_header(&mut file)?.authority;
    file.rewind()?;
    let source = options
        .source
        .take()
        .map(|source| {
            seal_source(
                key,
                epoch,
                source.location,
                &source.credentials,
                source.backup,
            )
        })
        .transpose()?;
    let takeover = Takeover::begin(root, journal.node_id()?, options, source)?;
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
    let offsite_key = stored_offsite_key(&controller, epoch, key)?;
    let succession = takeover.finish(identity, restored.succession, |info| {
        let ca = stored_ca(&controller, info, epoch, key)?;
        Ok(ControllerCredentials::issue(&ca, node, endpoint, now)?)
    })?;
    Ok(Restored {
        header: restored.header,
        succession,
        offsite_key,
    })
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
    let takeover = Takeover::begin(root, identity.node, options, None)?;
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
