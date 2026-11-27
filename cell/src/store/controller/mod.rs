mod autoscale;
mod autoscale_queue;
mod checkpoints;
mod children;
mod dispatch;
pub(crate) mod drain;
mod egress;
pub(crate) mod failure;
mod instances;
pub(crate) mod job_groups;
mod jobs;
mod ledgers;
mod management;
mod pools;
mod private_network;
mod publications;
mod registry_logins;
mod remote_logs;
mod restarts;
mod retention;
mod runs;
mod secrets;
mod templates;
pub(crate) mod volumes;
mod workload_sources;
pub(crate) mod workloads;
mod workspaces;

use std::{path::Path, sync::Arc};

use cell_model::{Instance, InstanceId, VolumeId};
pub(crate) use dispatch::{recovery_ownership, referenced_images};
pub use instances::Creation;
pub(crate) use instances::find_volume;
use instances::{
    CreationLookup, INSTANCE_BY_CREATION, OPERATION_BY_REQUEST, bind_copy_in, find_creation,
    find_instance, find_intent, insert_instance, insert_operation, put_instance, put_operation,
    request_in_transaction, resolve_mounts, save_intent, validate_placed_mounts,
};
pub use management::ManagementLease;
pub(crate) use management::reservations as management_reservations;
pub(crate) use pools::PoolAccess;
pub(crate) use private_network::{Backend, Backends};
pub use registry_logins::RegistryLogin;
pub use runs::NewInstance;
pub(crate) use runs::{Placement, has_local_instances};
pub(crate) use workspaces::GrantReport;

use super::{
    AuthorityEpoch, Leadership, Resource, Selector, StoreError, authority, receipts, records,
};
use crate::{cluster::controllers::ControllerStatus, ledger::Commits, volume::Volume};

pub struct ControllerStore {
    pub(crate) connection: authority::ReplicatedConnection,
}

impl records::Named for Instance {
    type Id = InstanceId;

    const RESOURCE: Resource = Resource::Instance;

    const BY_ID: &'static str = "SELECT record FROM instances WHERE id = ?1";

    const BY_NAME: &'static str = "SELECT record FROM instances WHERE name = ?1";
}

impl records::Named for Volume {
    type Id = VolumeId;

    const RESOURCE: Resource = Resource::Volume;

    const BY_ID: &'static str = "SELECT record FROM volumes WHERE id = ?1";

    const BY_NAME: &'static str = "SELECT record FROM volumes WHERE name = ?1";
}

impl ControllerStore {
    pub(crate) fn authority_epoch(&self) -> Result<AuthorityEpoch, StoreError> {
        self.connection.epoch()
    }

    pub fn is_leader(&self) -> bool {
        self.connection.leader()
    }

    pub(crate) fn leadership(&self) -> Leadership {
        self.connection.leadership()
    }

    pub fn leader_address(&self) -> Option<String> {
        self.connection.leader_address()
    }

    pub(crate) fn promote_controllers(&self) -> Result<Vec<u64>, StoreError> {
        self.connection.promote_caught_up()
    }

    pub fn remove_controller(&self, member: u64) -> Result<(), StoreError> {
        self.connection.remove_member(member)
    }

    pub fn controllers(&self) -> ControllerStatus {
        self.connection.status()
    }

    pub fn open(path: &Path) -> Result<Self, StoreError> {
        let connection = authority::ReplicatedConnection::open(path)?;
        Ok(Self { connection })
    }

    pub(crate) fn ledger_commits(&self) -> Arc<Commits> {
        self.connection.ledger_commits()
    }
}

#[cfg(test)]
mod tests;
