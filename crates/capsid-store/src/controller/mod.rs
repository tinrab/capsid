mod access;
mod activity;
mod admission;
mod authorities;
mod autoscale;
mod autoscale_queue;
mod bindings;
mod buckets;
mod bundles;
mod certificates;
mod checkpoints;
mod children;
mod datasets;
mod dispatch;
mod drain;
mod durables;
mod edge;
mod egress;
mod events;
mod failure;
mod faults;
mod forks;
mod functions;
mod gateway_ca;
mod gpus;
mod hold;
mod identity;
mod image_builds;
mod images;
mod instances;
mod issuers;
mod job_groups;
mod jobs;
mod kept_logs;
mod keyring;
mod kinds;
mod kms;
mod leaving;
mod ledgers;
mod log_sinks;
mod management;
mod measures;
mod metering;
mod oauth;
mod offsite;
mod oidc;
mod placement;
mod pools;
mod pressure;
mod private_network;
mod profiles;
mod projects;
mod publications;
mod reach;
mod reaper;
mod registry_logins;
mod relocations;
mod remote_logs;
mod restarts;
mod retention;
mod runs;
mod saves;
mod scripts;
mod secrets;
mod sessions;
mod sleep;
mod ssh_gateway;
mod tokens;
mod top;
mod volumes;
mod waiting;
mod workload_sources;
mod workloads;
mod workspaces;

use std::{mem, sync::Arc};

use capsid_authority::{Authority, Commits, ControllerStatus, ReplicatedConnection};
use capsid_database::Result;
use capsid_model::{AuthorityEpoch, Launch, ProjectId, access::Principal};

pub use access::{Holder, Reach, Resolved};
pub use activity::Filter;
pub use admission::PathHook;
pub use autoscale::Scaled;
pub use buckets::holders::NamedBlob;
pub use bundles::RemovedBundle;
pub use certificates::{AcmePlan, Due, Ordered, Renewal};
pub use children::{Child, ChildDefinition, Parent};
pub use dispatch::RecoveryOwnership;
pub use edge::{LinkedFile, MadeLink, OPEN_ROUTE, Opener};
pub use events::EventFilter;
pub use failure::WorkerPresence;
pub use functions::{Followed, Interruption, Readable};
pub use image_builds::BuildOutput;
pub use images::VersionRequest;
pub use issuers::{CredentialStep, CredentialWork};
pub use job_groups::{Membership, Observation};
pub use keyring::NewSeal;
pub use kinds::Finalizers;
pub use leaving::{LeavingWorker, ending};
pub use log_sinks::{LogSource, OpenSink};
pub use management::ManagementLease;
pub use measures::{
    DurableMeasures, FunctionMeasures, LedgerMeasures, Measures, ProjectMeasures, RouteMeasures,
    ShardMeasures, VolumeMeasures,
};
pub use oauth::{PendingSignIn, Refreshed, Rotation, SignInKey, SignInStep};
pub use offsite::{OffsiteAccess, OffsitePlan, OffsiteStatus, seal_source, stored_offsite_key};
pub use pools::PoolAccess;
pub use pressure::Yielding;
pub use projects::{Enforced, Spent};
pub use reach::WorkerContact;
pub use runs::{NewInstance, Placement};
pub use saves::leased;
pub use scripts::{HostChange, ScriptSource};
pub use sleep::{Displaced, Wake};
pub use ssh_gateway::GatewayKey;
pub use volumes::{ClaimedVolume, VolumeInput, VolumeReferences};
pub use waiting::GpuWait;
pub use workloads::{ActionRun, claims::ClaimVolumes};
pub use workspaces::GrantReport;

use crate::scope::{Requester, Scope};

pub struct ControllerStore {
    pub(crate) connection: ReplicatedConnection,

    // The projects a request sees; the controller's own loops see all.
    pub(crate) scope: Scope,

    // The project the caller's token belongs to; it sees paths from there
    // down and nothing above. `None` for root and tokens on the cluster.
    pub(crate) home: Option<ProjectId>,

    // Who sent the request being served; new records name it as their creator.
    pub(crate) actor: Option<Principal>,

    pub(crate) waiting: waiting::Queue,
}

impl ControllerStore {
    pub(crate) fn authority_epoch(&self) -> AuthorityEpoch {
        self.connection.epoch()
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

    pub fn controllers(&self) -> Result<ControllerStatus> {
        self.connection.status()
    }

    pub fn open(authority: &Authority) -> Result<Self> {
        let mut connection = ReplicatedConnection::open_controller(authority)?;
        // The first leader writes `default`, which every cluster has.
        if connection.leader() && projects::get(&connection, ProjectId::DEFAULT)?.is_none() {
            let tx = connection.write()?;
            projects::insert_default(&tx)?;
            tx.commit()?;
        }

        Ok(Self {
            connection,
            scope: Scope::All,
            home: None,
            actor: None,
            waiting: waiting::Queue::default(),
        })
    }

    pub fn act_for(&mut self, requester: Requester) {
        self.scope = requester.scope;
        self.home = requester.home;
        self.actor = requester.actor;
    }

    pub fn set_scope(&mut self, scope: Scope) {
        self.scope = scope;
    }

    // Does `work` in `scope`, and goes back to the request's own scope however
    // it ends.
    pub fn in_scope<T>(&mut self, scope: Scope, work: impl FnOnce(&mut Self) -> T) -> T {
        let own = mem::replace(&mut self.scope, scope);
        let done = work(self);
        self.scope = own;
        done
    }

    pub fn scope(&self) -> Scope {
        self.scope
    }

    pub fn requester(&self) -> Requester {
        Requester {
            scope: self.scope,
            home: self.home,
            actor: self.actor.clone(),
        }
    }

    pub fn home(&self) -> Option<ProjectId> {
        self.home
    }

    pub fn set_home(&mut self, home: Option<ProjectId>) {
        self.home = home;
    }

    pub fn actor(&self) -> Option<&Principal> {
        self.actor.as_ref()
    }

    pub fn set_actor(&mut self, actor: Option<Principal>) {
        self.actor = actor;
    }

    // Requests from the socket owner and the controller's own work are
    // trusted; a token must show its project holds what it names.
    pub fn requires_references(&self) -> bool {
        self.actor
            .as_ref()
            .is_some_and(|actor| *actor != Principal::Root)
    }

    // The project that new records of a request go to. The controller's own
    // work names the project of the record it derives from instead.
    pub fn project(&self) -> ProjectId {
        self.scope.project().unwrap_or(ProjectId::DEFAULT)
    }

    // Puts what the leader keeps in place of what a launch describes: the IDs
    // of the network and the egress policy it names, and a policy for the hosts
    // and secrets it allows itself.
    pub fn resolve_launch(&mut self, launch: &mut Launch) -> Result<()> {
        self.resolve_private_network(launch)?;
        self.resolve_egress(&mut launch.egress, Some(&mut launch.environment))
    }

    // Whether a record of `project` is visible to the current request; the
    // controller's own work sees every project.
    pub fn sees(&self, project: ProjectId) -> Result<bool> {
        projects::visible(&self.connection, self.scope, project)
    }

    pub fn authority(&self) -> Authority {
        self.connection.authority()
    }

    pub fn commits(&self) -> Arc<Commits> {
        self.connection.commits()
    }

    pub fn peer_addresses(&self) -> Vec<String> {
        self.connection.peer_addresses()
    }

    pub fn own_address(&self) -> Option<String> {
        self.connection.own_address()
    }
}

#[cfg(test)]
mod tests;
