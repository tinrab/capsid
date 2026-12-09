use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, Instant},
};

use capsid_attachment::Broker;
use capsid_controller::Context;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, ObservedState, WorkspaceAttachmentId,
    workspace::{Attachment, DetachMode, Grant, Intent, MountState, client_ready},
};
use capsid_protocol::{
    reason,
    workspace::{GrantSpec, StorageAction, StorageGrantState, StorageResult},
};
use capsid_store::{ControllerStore, GrantReport};
use tokio::runtime::Handle;

use crate::controller::{CAPACITY, RETRY_DELAY, Route, Side, exchange, select_route, tasks::Tasks};

const OBSERVE_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Clone, Copy)]
enum Action {
    Grant,
    Inspect,
    Revoke,
}

#[derive(Clone)]
struct Work {
    attachment: Attachment,
    storage: InstanceId,
    current_storage_attempt: AttemptId,
    issued_storage_attempt: AttemptId,
    route: Route,
    action: Action,
}

pub(crate) struct Controller {
    broker: Arc<Broker>,
    tasks: Tasks<WorkspaceAttachmentId, Work, StorageResult>,
    next: BTreeMap<WorkspaceAttachmentId, Instant>,
}

fn running(instance: &Instance) -> bool {
    instance.desired == DesiredState::Running && client_ready(instance)
}

fn issued(grant: Grant) -> Option<AttemptId> {
    match grant {
        Grant::Granting { storage_attempt }
        | Grant::Active { storage_attempt }
        | Grant::Revoking { storage_attempt } => Some(storage_attempt),
        Grant::Reserved | Grant::Revoked => None,
    }
}

pub(crate) fn spec(value: &Attachment, storage_attempt: AttemptId) -> GrantSpec {
    GrantSpec {
        workspace: value.workspace,
        attachment: value.id,
        id: value.execution.id,
        generation: value.execution.generation,
        instance: value.instance,
        attempt: value.execution.attempt,
        storage_attempt,
        access: value.access,
    }
}

impl Controller {
    pub(crate) fn new(handle: Handle, broker: Arc<Broker>) -> Self {
        Self {
            broker,
            tasks: Tasks::new(handle),
            next: BTreeMap::new(),
        }
    }

    pub(crate) fn poll(&mut self, context: &mut Context<'_>) -> Result<()> {
        self.collect(context)?;
        observe_terminations(context)?;
        let values = context.store.list_reconciling_workspace_attachments()?;
        let retained: BTreeSet<_> = values.iter().map(|value| value.id).collect();
        self.next.retain(|id, _| retained.contains(id));
        if values.is_empty() {
            return Ok(());
        }

        let start = self.tasks.first(values.len());
        // Revoke and new grant work precedes periodic status reads.
        for priority in 0..3 {
            for index in 0..values.len() {
                if self.tasks.len() >= CAPACITY {
                    return Ok(());
                }

                let position = (start + index) % values.len();
                let (value, storage) = self.settle(context, values[position].id)?;
                if self.due(context, &value, &storage, priority) {
                    self.tasks.advance(position);
                    self.start(context, value, &storage)?;
                }
            }
        }
        Ok(())
    }

    fn collect(&mut self, context: &mut Context<'_>) -> Result<()> {
        for (id, work, result) in self.tasks.finished() {
            let result = result.and_then(|result| apply(context.store, &work, result));
            if let Err(error) = &result {
                context.store.block_workspace_attachment(
                    id,
                    work.attachment.execution.id,
                    work.attachment.execution.grant,
                    reason::of(error),
                )?;
            }

            let delay = if result.is_ok() && matches!(work.action, Action::Inspect) {
                OBSERVE_INTERVAL
            } else {
                RETRY_DELAY
            };
            self.next.insert(id, context.now + delay);
        }
        Ok(())
    }

    // Moves an attachment toward revocation or a renewed grant before any
    // storage call, and returns it with its storage instance.
    fn settle(
        &mut self,
        context: &mut Context<'_>,
        id: WorkspaceAttachmentId,
    ) -> Result<(Attachment, Instance)> {
        let store = &mut *context.store;
        let mut value = store.find_workspace_attachment(id)?;
        let workspace = store.find_workspace(value.workspace)?;
        let client = store.find_instance(value.instance)?;
        let storage = store.find_instance(workspace.storage)?;
        if revoke_required(&value, &client, &storage)
            && !matches!(
                value.execution.grant,
                Grant::Revoked | Grant::Revoking { .. }
            )
        {
            store.begin_workspace_revocation(value.id, value.execution.id)?;
            self.next.remove(&value.id);
            value = store.find_workspace_attachment(value.id)?;
        }

        if value.execution.grant == Grant::Revoked
            && value.execution.mount == MountState::Detached
            && value.intent == Intent::Attached
            && running(&client)
        {
            if store.renew_workspace_execution(value.id, value.execution.id, client.attempt)? {
                self.next.remove(&value.id);
                value = store.find_workspace_attachment(value.id)?;
            } else {
                store.block_workspace_attachment(
                    value.id,
                    value.execution.id,
                    Grant::Revoked,
                    "waiting for workspace writer admission".into(),
                )?;
            }
        }
        Ok((value, storage))
    }

    fn due(
        &self,
        context: &Context<'_>,
        value: &Attachment,
        storage: &Instance,
        priority: u8,
    ) -> bool {
        grant_priority(value.execution.grant) == Some(priority)
            && !self.tasks.contains(&value.id)
            && self
                .next
                .get(&value.id)
                .is_none_or(|until| context.now >= *until)
            && !self.tasks.works().any(|work| work.storage == storage.id)
    }

    fn start(
        &mut self,
        context: &mut Context<'_>,
        mut value: Attachment,
        storage: &Instance,
    ) -> Result<()> {
        let route = match select_route(
            context.root,
            context.store,
            storage,
            Side::Storage,
            context.wall,
        ) {
            Ok(route) => route,
            Err(error) => {
                context.store.block_workspace_attachment(
                    value.id,
                    value.execution.id,
                    value.execution.grant,
                    reason::of(&error),
                )?;
                self.next.insert(value.id, context.now + RETRY_DELAY);
                return Ok(());
            }
        };
        if value.execution.grant == Grant::Reserved {
            if !context.store.begin_workspace_grant(
                value.id,
                value.execution.id,
                storage.attempt,
            )? {
                return Ok(());
            }

            value = context.store.find_workspace_attachment(value.id)?;
        }

        let Some(issued_storage_attempt) = issued(value.execution.grant) else {
            return Ok(());
        };
        let action = match value.execution.grant {
            Grant::Granting { .. } => Action::Grant,
            Grant::Active { .. } => Action::Inspect,
            Grant::Revoking { .. } => Action::Revoke,
            Grant::Reserved | Grant::Revoked => return Ok(()),
        };
        let work = Work {
            attachment: value,
            storage: storage.id,
            current_storage_attempt: storage.attempt,
            issued_storage_attempt,
            route,
            action,
        };
        let id = work.attachment.id;
        let selected = work.clone();
        let broker = Arc::clone(&self.broker);
        let root = context.root.to_owned();
        self.tasks
            .spawn(id, work, "workspace grant response", async move {
                run(&selected, broker, &root).await
            });
        Ok(())
    }
}

fn grant_priority(grant: Grant) -> Option<u8> {
    match grant {
        Grant::Revoking { .. } => Some(0),
        Grant::Reserved | Grant::Granting { .. } => Some(1),
        Grant::Active { .. } => Some(2),
        Grant::Revoked => None,
    }
}

fn revoke_required(value: &Attachment, client: &Instance, storage: &Instance) -> bool {
    let changed = client.attempt != value.execution.attempt
        || client.desired != DesiredState::Running
        || matches!(
            client.observed,
            ObservedState::Stopped { .. }
                | ObservedState::Failed { .. }
                | ObservedState::Deleting
                | ObservedState::Removed
        )
        || issued(value.execution.grant).is_some_and(|attempt| attempt != storage.attempt);
    changed
        || matches!(
            value.intent,
            Intent::Detached {
                mode: DetachMode::Revoke,
                ..
            }
        )
        || (matches!(value.intent, Intent::Detached { .. })
            && value.execution.mount == MountState::Detached)
        || value.execution.mount == MountState::Failed
        || (value.execution.mount == MountState::Detached
            && matches!(
                value.execution.grant,
                Grant::Granting { .. } | Grant::Active { .. }
            ))
}

// Old attempts remain pinned until these facts are captured. Guest exit
// status and lost worker contact never substitute for this proof.
fn observe_terminations(context: &mut Context<'_>) -> Result<()> {
    let mut checked = BTreeSet::new();
    for value in context.store.list_reconciling_workspace_attachments()? {
        let workspace = context.store.find_workspace(value.workspace)?;
        let mut endpoints = Vec::new();
        if value.execution.mount != MountState::Detached {
            endpoints.push((value.instance, value.execution.attempt));
        }

        if let Some(attempt) = issued(value.execution.grant) {
            endpoints.push((workspace.storage, attempt));
        }
        for (id, attempt) in endpoints {
            if !checked.insert((id, attempt)) {
                continue;
            }

            let mut instance = context.store.find_instance(id)?;
            // A remote worker proves termination only for its current attempt.
            if instance.worker.is_some() && instance.attempt != attempt {
                continue;
            }

            instance.attempt = attempt;
            if context.instance_terminated(&instance)? {
                context.store.observe_workspace_termination(id, attempt)?;
            }
        }
    }
    Ok(())
}

async fn run(work: &Work, broker: Arc<Broker>, root: &StateRoot) -> Result<StorageResult> {
    let result = perform(work, broker).await?;
    let name = match work.action {
        Action::Grant => Some("workspace_grant_reply"),
        Action::Revoke => Some("workspace_revoke_reply"),
        Action::Inspect => None,
    };
    if let Some(name) = name
        && !matches!(result, StorageResult::Error { .. })
    {
        fault::reply(root, name, &work.attachment.execution.id).await?;
    }
    Ok(result)
}

async fn perform(work: &Work, broker: Arc<Broker>) -> Result<StorageResult> {
    let grant = spec(&work.attachment, work.issued_storage_attempt);
    let action = match work.action {
        Action::Grant => StorageAction::Grant { grant },
        Action::Inspect => StorageAction::GrantStatus { grant: grant.id },
        Action::Revoke => StorageAction::Revoke { grant },
    };
    exchange(&work.route, work.current_storage_attempt, action, broker)
        .await
        .map(|response| response.result)
}

fn apply(store: &mut ControllerStore, work: &Work, result: StorageResult) -> Result<()> {
    let grant = match result {
        StorageResult::Grant { grant }
            if grant.spec == spec(&work.attachment, work.issued_storage_attempt) =>
        {
            grant
        }
        StorageResult::Error { category, message } => {
            return Err(Error::failure(category, message));
        }
        _ => {
            return Err(Error::denied(
                "storage grant receipt changed immutable authority",
            ));
        }
    };
    match grant.state {
        StorageGrantState::Revoked => {
            store.observe_workspace_grant(
                work.attachment.id,
                work.attachment.execution.id,
                work.issued_storage_attempt,
                GrantReport::Revoked,
            )?;
        }
        StorageGrantState::Revoking => {
            store.begin_workspace_revocation(work.attachment.id, work.attachment.execution.id)?;
        }
        StorageGrantState::Active if matches!(work.action, Action::Grant) => {
            store.observe_workspace_grant(
                work.attachment.id,
                work.attachment.execution.id,
                work.issued_storage_attempt,
                GrantReport::Active,
            )?;
        }
        StorageGrantState::Active if matches!(work.action, Action::Inspect) => {}
        StorageGrantState::Active => {
            return Err(Error::internal(
                "storage has not confirmed grant revocation",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
