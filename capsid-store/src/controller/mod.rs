pub mod activity;
mod autoscale;
mod autoscale_queue;
mod bundles;
mod checkpoints;
mod children;
mod dispatch;
pub mod drain;
mod egress;
pub mod failure;
mod instances;
pub mod job_groups;
mod jobs;
mod ledgers;
mod management;
pub mod placement;
mod pools;
mod prepared_images;
mod private_network;
mod projects;
mod publications;
mod registry_logins;
mod relocations;
mod remote_logs;
mod restarts;
mod retention;
mod runs;
mod secrets;
mod templates;
mod tokens;
pub mod volumes;
mod workload_sources;
pub mod workloads;
mod workspaces;

use std::sync::Arc;

use capsid_model::{Instance, InstanceId, ProjectId, VolumeId, access::Principal, volume::Volume};
pub use children::ChildDefinition;
pub use dispatch::{recovery_ownership, referenced_images};
pub use instances::find_volume;
use instances::{
    CreationLookup, INSTANCE_BY_CREATION, OPERATION_BY_REQUEST, bind_copy_in, find_creation,
    find_instance, find_intent, insert_instance, insert_operation, put_instance, put_operation,
    request_in_transaction, resolve_mounts, save_intent, validate_placed_mounts,
};
pub use management::{ManagementLease, reservations as management_reservations};
pub use pools::PoolAccess;
pub use private_network::{Backend, Backends};
pub use runs::{NewInstance, Placement, has_local_instances};
pub use workspaces::GrantReport;

use capsid_authority::{self as authority, Authority, ControllerStatus};
use crate::named;
use crate::receipts;
use capsid_database::{AuthorityEpoch, Resource, StoreError, target::Target, records};
use capsid_authority::commits::Commits;

pub struct ControllerStore {
    pub(crate) connection: authority::ReplicatedConnection,

    // The project a request acts in; `None` for the controller's own loops,
    // which see every project.
    pub(crate) scope: Option<ProjectId>,

    // Who sent the request being served; new records name it as their creator.
    pub(crate) actor: Option<Principal>,
}

impl named::Named for Instance {
    type Id = InstanceId;

    const RESOURCE: Resource = Resource::Instance;

    const BY_ID: &'static str =
        "SELECT record FROM instances WHERE id = ?1 AND (?2 IS NULL OR project = ?2)";

    const BY_NAME: &'static str =
        "SELECT record FROM instances WHERE name = ?1 AND (?2 IS NULL OR project = ?2)";
}

impl named::Named for Volume {
    type Id = VolumeId;

    const RESOURCE: Resource = Resource::Volume;

    const BY_ID: &'static str =
        "SELECT record FROM volumes WHERE id = ?1 AND (?2 IS NULL OR project = ?2)";

    const BY_NAME: &'static str =
        "SELECT record FROM volumes WHERE name = ?1 AND (?2 IS NULL OR project = ?2)";
}

impl ControllerStore {
    pub fn authority_epoch(&self) -> Result<AuthorityEpoch, StoreError> {
        self.connection.epoch()
    }

    pub fn is_leader(&self) -> bool {
        self.connection.leader()
    }

    pub fn promote_controllers(&self) -> Result<Vec<u64>, StoreError> {
        self.connection.promote_caught_up()
    }

    pub fn remove_controller(&self, member: u64) -> Result<(), StoreError> {
        self.connection.remove_member(member)
    }

    pub fn controllers(&self) -> ControllerStatus {
        self.connection.status()
    }

    pub fn open(authority: &Authority) -> Result<Self, StoreError> {
        let connection = authority::ReplicatedConnection::open(authority)?;
        Ok(Self {
            connection,
            scope: None,
            actor: None,
        })
    }

    pub fn set_scope(&mut self, scope: Option<ProjectId>) {
        self.scope = scope;
    }

    pub fn scope(&self) -> Option<ProjectId> {
        self.scope
    }

    pub fn set_actor(&mut self, actor: Option<Principal>) {
        self.actor = actor;
    }

    // The project that new records of a request go to. The controller's own
    // work names the project of the record it derives from instead.
    pub fn project(&self) -> ProjectId {
        self.scope.unwrap_or(ProjectId::DEFAULT)
    }

    // Whether a record of `project` is visible to the current request; the
    // controller's own work runs without a scope and sees every project.
    pub(crate) fn sees(&self, project: ProjectId) -> bool {
        self.scope.is_none_or(|scope| scope == project)
    }

    pub fn authority(&self) -> Authority {
        self.connection.authority()
    }

    pub fn ledger_commits(&self) -> Arc<Commits> {
        self.connection.ledger_commits()
    }
}

#[cfg(test)]
mod tests;
