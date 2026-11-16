use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use cell_protocol::workspace::{GrantSpec, StorageAction, StorageGrantState, StorageResult};
use tokio::{runtime::Handle, sync::oneshot, task::JoinHandle};

use super::{Broker, CAPACITY, RESPONSE_TIMEOUT, RETRY_DELAY, Route, exchange, select_route};
use crate::{
    controller::Context,
    domain::{AttemptId, DesiredState, Instance, InstanceId, ObservedState, WorkspaceAttachmentId},
    error::Result,
    fault,
    store::{ControllerStore, GrantReport},
    workspace::{Attachment, DetachMode, Grant, Intent, MountState},
};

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

struct Pending {
    work: Work,
    result: oneshot::Receiver<io::Result<StorageResult>>,
    task: JoinHandle<()>,
}

pub(crate) struct Controller {
    handle: Handle,
    broker: Arc<Broker>,
    pending: BTreeMap<WorkspaceAttachmentId, Pending>,
    next: BTreeMap<WorkspaceAttachmentId, Instant>,
    cursor: usize,
}

fn running(instance: &Instance) -> bool {
    instance.desired == DesiredState::Running && crate::workspace::client_ready(instance)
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
        workspace: value.workspace.to_string(),
        attachment: value.id.to_string(),
        id: value.execution.id.to_string(),
        generation: value.execution.generation,
        instance: value.instance.to_string(),
        attempt: value.execution.attempt.to_string(),
        storage_attempt: storage_attempt.to_string(),
        access: value.access,
    }
}

impl Controller {
    pub(crate) fn new(handle: Handle, broker: Arc<Broker>) -> Self {
        Self {
            handle,
            broker,
            pending: BTreeMap::new(),
            next: BTreeMap::new(),
            cursor: 0,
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

        let start = self.cursor % values.len();
        // Revoke and new grant work precedes periodic status reads.
        for priority in 0..3 {
            for index in 0..values.len() {
                if self.pending.len() >= CAPACITY {
                    return Ok(());
                }

                let position = (start + index) % values.len();
                let (value, storage) = self.settle(context, values[position].id)?;
                if self.due(context, &value, &storage, priority) {
                    self.cursor = position + 1;
                    self.start(context, value, &storage)?;
                }
            }
        }
        Ok(())
    }

    fn collect(&mut self, context: &mut Context<'_>) -> Result<()> {
        let completed: Vec<_> = self
            .pending
            .iter()
            .filter_map(|(id, job)| job.task.is_finished().then_some(*id))
            .collect();
        for id in completed {
            let Some(mut job) = self.pending.remove(&id) else {
                continue;
            };
            let result = job
                .result
                .try_recv()
                .map_err(io::Error::other)
                .and_then(|result| result);
            job.task.abort();
            let result = result.and_then(|result| apply(context.store, &job.work, result));
            if let Err(error) = &result {
                context.store.block_workspace_attachment(
                    id,
                    job.work.attachment.execution.id,
                    job.work.attachment.execution.grant,
                    error.to_string(),
                )?;
            }

            let delay = if result.is_ok() && matches!(job.work.action, Action::Inspect) {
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
        let workspace = store.find_workspace(&value.workspace.to_string())?;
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
            && !self.pending.contains_key(&value.id)
            && self
                .next
                .get(&value.id)
                .is_none_or(|until| context.now >= *until)
            && !self
                .pending
                .values()
                .any(|job| job.work.storage == storage.id)
    }

    fn start(
        &mut self,
        context: &mut Context<'_>,
        mut value: Attachment,
        storage: &Instance,
    ) -> Result<()> {
        let route = match select_route(context.root, context.store, storage) {
            Ok(route) => route,
            Err(error) => {
                context.store.block_workspace_attachment(
                    value.id,
                    value.execution.id,
                    value.execution.grant,
                    error.to_string(),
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
        let (reply, result) = oneshot::channel();
        let selected = work.clone();
        let broker = Arc::clone(&self.broker);
        let directory = context.root.to_owned();
        let task = self.handle.spawn(async move {
            let result = tokio::time::timeout(RESPONSE_TIMEOUT, run(&selected, broker, &directory))
                .await
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::TimedOut,
                        "workspace grant response timed out; authority remains reserved",
                    )
                })
                .and_then(|result| result);
            let _ = reply.send(result);
        });
        self.pending
            .insert(work.attachment.id, Pending { work, result, task });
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
        let workspace = context.store.find_workspace(&value.workspace.to_string())?;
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
            let terminated = if instance.worker.is_none() {
                instance.attempt = attempt;
                context.worker.instance_terminated(&instance)?
            } else {
                instance.attempt == attempt && context.store.remote_restart_ready(&instance)?
            };
            if terminated {
                context.store.observe_workspace_termination(id, attempt)?;
            }
        }
    }
    Ok(())
}

async fn run(work: &Work, broker: Arc<Broker>, root: &Path) -> io::Result<StorageResult> {
    let result = perform(work, broker).await?;
    let name = match work.action {
        Action::Grant => Some("workspace_grant_reply"),
        Action::Revoke => Some("workspace_revoke_reply"),
        Action::Inspect => None,
    };
    if let Some(name) = name
        && !matches!(result, StorageResult::Error { .. })
    {
        fault::reply(root, name, &work.attachment.execution.id.to_string()).await?;
    }
    Ok(result)
}

impl Drop for Controller {
    fn drop(&mut self) {
        for job in self.pending.values() {
            job.task.abort();
        }
    }
}

async fn perform(work: &Work, broker: Arc<Broker>) -> io::Result<StorageResult> {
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

fn apply(store: &mut ControllerStore, work: &Work, result: StorageResult) -> io::Result<()> {
    let grant = match result {
        StorageResult::Grant { grant }
            if grant.spec == spec(&work.attachment, work.issued_storage_attempt) =>
        {
            grant
        }
        StorageResult::Error { message } => return Err(io::Error::other(message)),
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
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
        _ => {
            return Err(io::Error::other(
                "storage has not confirmed grant revocation",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
