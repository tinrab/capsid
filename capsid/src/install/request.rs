use std::{
    fs,
    io::{Read, Write as _},
    net::SocketAddr,
    path::{Path, PathBuf},
};

use capsid_cluster_protocol::Grant;
use capsid_core::{IgnoreNotFound as _, files::atomic_write, units::MIB};
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, secret::SealingKey};
use capsid_model::{NodeId, cluster::Role, cluster_file::HostRole};
use capsid_protocol::read_bounded;
use serde::{Deserialize, Serialize};
use zeroize::{Zeroize as _, Zeroizing};

use crate::install::{
    layout::{CONTROLLER_STATE, SEAL_FILE, WORKER_STATE},
    unit::Setup,
};

const MAX_REQUEST_BYTES: u64 = MIB;

// What `capsid cluster up` sends `capsid install --request` on standard
// input: what the host runs, and what only the operator can hand over.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub(crate) setup: Setup,

    // The key every controller of a cluster has in its seal file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) seal: Option<Seal>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) join: Option<Join>,

    // Whether this release may replace another one on the host.
    pub(crate) upgrade: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct Seal(#[serde(with = "capsid_core::encoding")] Vec<u8>);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Join {
    pub(crate) grant: Grant,

    // Where the other members reach a joining controller.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint: Option<SocketAddr>,

    // Whether what the host has of an earlier join goes: a worker's that was cut
    // off, which otherwise resumes with its own grant, or a controller that the
    // cluster lost, whose files move aside.
    pub(crate) replaces: bool,
}

impl Join {
    pub(crate) fn replaces_controller(&self, role: HostRole) -> bool {
        self.replaces && role == HostRole::Controller
    }
}

impl Request {
    pub(crate) fn new(setup: Setup) -> Self {
        Self {
            setup,
            seal: None,
            join: None,
            upgrade: false,
        }
    }

    pub(crate) fn upgrade(setup: Setup) -> Self {
        Self {
            upgrade: true,
            ..Self::new(setup)
        }
    }

    pub(crate) fn read(source: impl Read) -> Result<Self> {
        let bytes = Zeroizing::new(read_bounded(source, MAX_REQUEST_BYTES)?);
        serde_json::from_slice(&bytes)
            .map_err(|error| Error::invalid("invalid install request").with_source(error))
    }
}

impl Seal {
    pub(crate) fn create(key: Vec<u8>) -> Result<Self> {
        SealingKey::from_bytes(&key)?;
        Ok(Self(key))
    }

    // Writes the seal file, or checks that it holds this key.
    fn keep(&self) -> Result<()> {
        let path = Path::new(SEAL_FILE);
        let key = SealingKey::from_bytes(&self.0)?;
        if !path.try_exists()? {
            return Ok(atomic_write(path, |file| file.write_all(key.expose()))?);
        }

        if SealingKey::load(path)?.expose() != key.expose() {
            return Err(Error::conflict(format!(
                "{SEAL_FILE} holds another key than the cluster's"
            )));
        }
        Ok(())
    }
}

impl Drop for Seal {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

// Whether this host's state belongs to a cluster.
pub(crate) fn joined(role: HostRole) -> Result<bool> {
    Ok(membership(role).try_exists()?)
}

// The file that a host has once it joined a cluster, or made one.
pub(crate) fn membership(role: HostRole) -> PathBuf {
    match role {
        HostRole::Controller => StateRoot::new(CONTROLLER_STATE).cluster().identity(),
        HostRole::Worker => StateRoot::new(WORKER_STATE).membership(),
    }
}

// The seal file of a controller that has one: the cluster's key, or a new one for a
// controller that joins nothing.
pub(crate) fn seal(request: &Request) -> Result<()> {
    if request.setup.role == HostRole::Worker || !request.setup.seal_file {
        return Ok(());
    }

    match &request.seal {
        Some(seal) => seal.keep(),
        None if Path::new(SEAL_FILE).try_exists()? => Ok(()),
        None if request.join.is_some() || joined(HostRole::Controller)? => {
            Err(Error::precondition_failed(format!(
                "{SEAL_FILE} is missing, and this controller needs the cluster's key"
            )))
        }
        None => Ok(SealingKey::generate(Path::new(SEAL_FILE))?),
    }
}

// Joins the cluster, unless this host already belongs to one.
pub(crate) async fn join(role: HostRole, api: Option<SocketAddr>, join: Join) -> Result<()> {
    if joined(role)? && !join.replaces_controller(role) {
        return Ok(());
    }

    match role {
        HostRole::Controller => {
            let endpoint = join
                .endpoint
                .ok_or_else(|| Error::invalid("a joining controller needs its address"))?;
            capsid_cluster::join_controller(
                &StateRoot::new(CONTROLLER_STATE),
                &join.grant,
                endpoint,
                api,
                join.replaces,
            )
            .await?;
        }
        HostRole::Worker => {
            // A worker that never joined has run nothing.
            if join.replaces {
                fs::remove_dir_all(WORKER_STATE).ignore_not_found()?;
            }

            capsid_membership::join(
                &StateRoot::new(WORKER_STATE),
                join.grant,
                None,
                Role::Worker,
            )
            .await?;
        }
    }
    Ok(())
}

// The node this worker is in its cluster.
pub(crate) fn worker_node() -> Result<NodeId> {
    Ok(
        capsid_membership::load_membership(&StateRoot::new(WORKER_STATE), Role::Worker)?
            .certificate
            .member
            .node,
    )
}
