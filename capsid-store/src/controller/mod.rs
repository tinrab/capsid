mod access;
mod activity;
mod autoscale;
mod autoscale_queue;
mod bundles;
mod checkpoints;
mod children;
mod dispatch;
mod drain;
mod durables;
mod egress;
mod failure;
mod instances;
mod job_groups;
mod jobs;
mod ledgers;
mod management;
mod metering;
mod placement;
mod pools;
mod prepared_images;
mod private_network;
mod profiles;
mod projects;
mod publications;
mod reaper;
mod registry_logins;
mod relocations;
mod remote_logs;
mod restarts;
mod retention;
mod runs;
mod scripts;
mod secrets;
mod templates;
mod tokens;
mod volumes;
mod workload_sources;
mod workloads;
mod workspaces;

use std::sync::Arc;

use capsid_authority::{Authority, Commits, ControllerStatus, ReplicatedConnection};
use capsid_database::{AuthorityEpoch, Result};
use capsid_model::{ProjectId, access::Principal};

pub use access::{Reach, Resolved};
pub use activity::Filter;
pub use children::{Child, ChildDefinition};
pub use dispatch::RecoveryOwnership;
pub use durables::ClassSource;
pub use failure::WorkerPresence;
pub use job_groups::{Membership, Observation};
pub use management::ManagementLease;
pub use pools::PoolAccess;
pub use private_network::{Backend, Backends};
pub use runs::{NewInstance, Placement};
pub use volumes::VolumeReferences;
pub use workspaces::GrantReport;

pub struct ControllerStore {
    pub(crate) connection: ReplicatedConnection,

    // The project a request acts in; `None` for the controller's own loops,
    // which see every project.
    pub(crate) scope: Option<ProjectId>,

    // Who sent the request being served; new records name it as their creator.
    pub(crate) actor: Option<Principal>,
}

impl ControllerStore {
    pub fn authority_epoch(&self) -> Result<AuthorityEpoch> {
        Ok(self.connection.epoch().clone())
    }

    pub fn is_leader(&self) -> bool {
        self.connection.leader()
    }

    pub fn promote_controllers(&self) -> Result<Vec<u64>> {
        self.connection.promote_caught_up()
    }

    pub fn remove_controller(&self, member: u64) -> Result<()> {
        self.connection.remove_member(member)
    }

    pub fn controllers(&self) -> ControllerStatus {
        self.connection.status()
    }

    pub fn open(authority: &Authority) -> Result<Self> {
        let connection = ReplicatedConnection::open_controller(authority)?;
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

    pub fn peer_addresses(&self) -> Vec<String> {
        self.connection.peer_addresses()
    }
}

#[cfg(test)]
mod tests;
