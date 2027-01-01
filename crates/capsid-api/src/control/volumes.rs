use capsid_artifact::unheld;
use capsid_cluster_registry::placement;
use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::{
    IdempotentRequest, NodeId, RequestId, Runtime, Valid,
    kind::Owned,
    relocation::MoveRequest,
    volume::{
        CreateRequest, GrowRequest, Inspection, Listed, Source, Spec, State, Volume,
        backup::{self, Backup, PolicyRequest, RestoreRequest},
    },
};
use capsid_placement::{Candidate, node::Capability};
use capsid_relocation as relocation;
use capsid_store::VolumeInput;

use crate::control::kinds::Owner;

pub(crate) struct Create {
    pub request: CreateRequest,

    pub owner: Option<Owner>,
}

impl Request for Create {
    type Reply = Volume;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, mut context: Context<'_>) -> Result<Volume> {
        Owner::check(self.owner, context.store)?;
        let volume = create(&mut context, self.request)?;
        Owner::own(self.owner, context.store, Owned::Volume(volume.id))?;
        Ok(volume)
    }
}

fn create(context: &mut Context<'_>, request: CreateRequest) -> Result<Volume> {
    let mut spec = request.spec;
    let backup = match &request.backup {
        Some(target) => {
            let backup = context.store.find_backup(target.as_str())?;
            spec = Spec {
                name: spec.name,
                size_mib: spec.size_mib.max(backup.spec.size_mib),
                ..backup.spec
            };
            Some(backup.id)
        }
        None => None,
    };
    let input = VolumeInput {
        spec: Valid::create(spec)?,
        backup,
        backups: request.backups.map(Valid::create).transpose()?,
        owner: None,
    };
    if let Some(volume) =
        context
            .store
            .replay_create_volume(request.request_id, &input, request.worker)?
    {
        return Ok(volume);
    }

    let worker = if let Some(node) = request.worker {
        admit_on(context, node, input.spec.size_mib)?
    } else {
        let candidates = placement::placement_candidates(context.root, context.store)?;
        let project = context.store.project();
        context
            .store
            .place_volume(project, &input.spec, &candidates, None)?
    };
    Ok(context
        .store
        .create_volume(request.request_id, input, worker, context.wall)?)
}

pub(crate) struct List;

impl Request for List {
    type Reply = Vec<Listed>;

    fn run(self, context: Context<'_>) -> Result<Vec<Listed>> {
        Ok(context
            .store
            .list_volumes()?
            .into_iter()
            .map(|volume| Listed {
                usage: context.store.volume_usage(&volume),
                volume,
            })
            .collect())
    }
}

pub(crate) struct Get {
    pub target: String,
}

impl Request for Get {
    type Reply = Inspection;

    fn run(self, context: Context<'_>) -> Result<Inspection> {
        let volume = context.store.find_volume(&self.target)?;
        let references = context.store.volume_references(volume.id)?;
        let restored_from = match volume.source {
            // The backup may be removed once the volume exists.
            Some(Source::Backup { id, .. }) => match context.store.find_backup(id) {
                Ok(backup) => Some(backup),
                Err(error) if error.is_not_found() => None,
                Err(error) => return Err(error.into()),
            },
            _ => None,
        };
        Ok(Inspection {
            usage: context.store.volume_usage(&volume),
            owner: context.store.get_owner(Owned::Volume(volume.id))?,
            backups: context.store.list_backups(Some(volume.id))?,
            restored_from,
            workspaces: references.workspaces,
            workloads: references.workloads,
            volume,
            instances: references.instances,
            runs: references.runs,
        })
    }
}

pub(crate) struct Remove {
    pub target: String,

    pub request: IdempotentRequest,
}

impl Request for Remove {
    type Reply = Volume;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Volume> {
        Ok(context
            .store
            .remove_volume(&self.target, self.request.request_id, context.wall)?)
    }
}

pub(crate) struct Grow {
    pub target: String,

    pub request: GrowRequest,
}

impl Request for Grow {
    type Reply = Volume;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Volume> {
        let request = Valid::create(self.request)?;
        if let Some(volume) = context.store.replay_grow_volume(&self.target, &request)? {
            return Ok(volume);
        }

        let volume = context.store.find_volume(&self.target)?;
        if volume.spec.runtime != Runtime::Docker {
            let candidate = candidate(&context, volume.worker)?;
            context
                .store
                .admit_growth(&volume, &candidate.report, request.size_mib)?;
        }
        Ok(context
            .store
            .grow_volume(&self.target, request, context.wall)?)
    }
}

pub(crate) struct Move {
    pub target: String,

    pub request: MoveRequest,
}

impl Request for Move {
    type Reply = Volume;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Volume> {
        if let Some(volume) = context
            .store
            .replay_move_volume(&self.target, &self.request)?
        {
            return Ok(volume);
        }

        let volume = context.store.find_volume(&self.target)?;
        let node = match self.request.node {
            Some(node) => admit_on(&context, node, volume.spec.size_mib)?,
            None => relocation::volume_target(context.root, context.store, &volume)?
                .ok_or_else(|| Error::busy("no other online worker has room for the volume"))?,
        };
        Ok(context
            .store
            .move_volume(&self.target, &self.request, node, context.wall)?)
    }
}

pub(crate) struct CreateBackup {
    pub target: String,

    pub request: backup::CreateRequest,
}

impl Request for CreateBackup {
    type Reply = Backup;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Backup> {
        Ok(context
            .store
            .create_backup(&self.target, &self.request, context.wall)?)
    }
}

pub(crate) struct ListBackups {
    pub volume: Option<String>,
}

impl Request for ListBackups {
    type Reply = Vec<Backup>;

    fn run(self, context: Context<'_>) -> Result<Vec<Backup>> {
        // A removed volume's backups stay listed under its ID.
        let volume = match self.volume {
            Some(target) => Some(context.store.find_volume(target.as_str())?.id),
            None => None,
        };
        Ok(context.store.list_backups(volume)?)
    }
}

pub(crate) struct GetBackup {
    pub target: String,
}

impl Request for GetBackup {
    type Reply = Backup;

    fn run(self, context: Context<'_>) -> Result<Backup> {
        Ok(context.store.find_backup(self.target.as_str())?)
    }
}

pub(crate) struct RemoveBackup {
    pub target: String,

    pub request: IdempotentRequest,
}

impl Request for RemoveBackup {
    type Reply = Backup;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Backup> {
        Ok(context
            .store
            .remove_backup(&self.target, self.request.request_id, context.wall)?)
    }
}

pub(crate) struct SetPolicy {
    pub target: String,

    pub request: PolicyRequest,
}

impl Request for SetPolicy {
    type Reply = Volume;

    fn run(self, context: Context<'_>) -> Result<Volume> {
        let policy = self.request.policy.map(Valid::create).transpose()?;
        Ok(context
            .store
            .set_backup_policy(&self.target, policy, context.wall)?)
    }
}

pub(crate) struct Restore {
    pub target: String,

    pub request: RestoreRequest,
}

impl Request for Restore {
    type Reply = Volume;

    const ADMITS_RESOURCES: bool = true;

    fn request_id(&self) -> Option<RequestId> {
        Some(self.request.request_id)
    }

    fn run(self, context: Context<'_>) -> Result<Volume> {
        if let Some(volume) = context
            .store
            .replay_restore_volume(&self.target, &self.request)?
        {
            return Ok(volume);
        }

        let backup = context.store.find_backup(&self.request.backup)?;
        if let Some(content) = &backup.content
            && unheld::contains(context.root, &content.manifest)?
        {
            return Err(Error::conflict(format!(
                "no controller has the files of backup {}; restore another one",
                backup.id
            )));
        }

        let mut old = context.store.find_volume(&self.target)?;
        old.spec.size_mib = self.request.restored_mib(&old.spec, &backup.spec);
        let node = match self.request.node {
            None if old.state == State::Lost => {
                relocation::volume_target(context.root, context.store, &old)?
                    .ok_or_else(|| Error::busy("no online worker has room for the volume"))?
            }
            node => admit_on(&context, node.unwrap_or(old.worker), old.spec.size_mib)?,
        };
        Ok(context
            .store
            .restore_volume(&self.target, &self.request, node, None, context.wall)?)
    }
}

fn candidate(context: &Context<'_>, node: NodeId) -> Result<Candidate> {
    placement::placement_candidates(context.root, context.store)?
        .into_iter()
        .find(|candidate| candidate.node == node && candidate.report.has(Capability::Volumes))
        .ok_or_else(|| Error::busy("the worker is not online with volume support"))
}

fn admit_on(context: &Context<'_>, node: NodeId, size_mib: u64) -> Result<NodeId> {
    let candidate = candidate(context, node)?;
    context
        .store
        .admit_volume(node, &candidate.report, size_mib)?;
    Ok(node)
}
