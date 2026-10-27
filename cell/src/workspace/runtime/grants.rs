//! Reconcile storage authority independently of guest mount observations.

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use cell_protocol::workspace::{GrantSpec, StorageAction, StorageGrantState, StorageResult};
use tokio::{runtime::Handle, sync::oneshot, task::JoinHandle};

use super::{Broker, CAPACITY, RETRY_DELAY, Route, exchange, select_route};
use crate::{
    domain::{AttemptId, DesiredState, Instance, InstanceId, ObservedState, WorkspaceAttachmentId},
    store::ControllerStore,
    worker::Worker,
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

pub(super) struct Jobs {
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

impl Jobs {
    pub(super) fn new(handle: Handle, broker: Arc<Broker>) -> Self {
        Self {
            handle,
            broker,
            pending: BTreeMap::new(),
            next: BTreeMap::new(),
            cursor: 0,
        }
    }

    pub(super) fn poll(
        &mut self,
        root: &Path,
        store: &mut ControllerStore,
        worker: &Worker,
    ) -> io::Result<()> {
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
            let result = result.and_then(|result| apply(store, &job.work, result));
            if let Err(error) = &result {
                store
                    .block_workspace_attachment(
                        id,
                        job.work.attachment.execution.id,
                        job.work.attachment.execution.grant,
                        error.to_string(),
                    )
                    .map_err(io::Error::other)?;
            }
            self.next.insert(
                id,
                Instant::now()
                    + if result.is_ok() && matches!(job.work.action, Action::Inspect) {
                        OBSERVE_INTERVAL
                    } else {
                        RETRY_DELAY
                    },
            );
        }
        let values = store
            .reconciling_workspace_attachments()
            .map_err(io::Error::other)?;
        // Old attempts remain pinned until these facts are captured. Guest exit
        // status and lost worker contact never substitute for this proof.
        let mut checked = BTreeSet::new();
        for value in &values {
            let workspace = store
                .workspace(&value.workspace.to_string())
                .map_err(io::Error::other)?;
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
                let mut instance = store.get(&id.to_string()).map_err(io::Error::other)?;
                if instance.worker.is_none() {
                    instance.attempt = attempt;
                    if worker.instance_terminated(&instance)? {
                        store
                            .observe_workspace_termination(id, attempt)
                            .map_err(io::Error::other)?;
                    }
                } else if instance.attempt == attempt
                    && store
                        .remote_restart_ready(&instance)
                        .map_err(io::Error::other)?
                {
                    store
                        .observe_workspace_termination(id, attempt)
                        .map_err(io::Error::other)?;
                }
            }
        }
        let values = store
            .reconciling_workspace_attachments()
            .map_err(io::Error::other)?;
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
                let mut value = store
                    .workspace_attachment(values[position].id)
                    .map_err(io::Error::other)?;
                let workspace = store
                    .workspace(&value.workspace.to_string())
                    .map_err(io::Error::other)?;
                let client = store
                    .get(&value.instance.to_string())
                    .map_err(io::Error::other)?;
                let storage = store
                    .get(&workspace.storage.to_string())
                    .map_err(io::Error::other)?;
                let changed = client.attempt != value.execution.attempt
                    || client.desired != DesiredState::Running
                    || matches!(
                        client.observed,
                        ObservedState::Stopped { .. }
                            | ObservedState::Failed { .. }
                            | ObservedState::Deleting
                            | ObservedState::Removed
                    )
                    || issued(value.execution.grant)
                        .is_some_and(|attempt| attempt != storage.attempt);
                let revoke = changed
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
                        ));
                if revoke
                    && !matches!(
                        value.execution.grant,
                        Grant::Revoked | Grant::Revoking { .. }
                    )
                {
                    store
                        .begin_workspace_revocation(value.id, value.execution.id)
                        .map_err(io::Error::other)?;
                    self.next.remove(&value.id);
                    value = store
                        .workspace_attachment(value.id)
                        .map_err(io::Error::other)?;
                }
                if value.execution.grant == Grant::Revoked
                    && value.execution.mount == MountState::Detached
                    && value.intent == Intent::Attached
                    && running(&client)
                {
                    if store
                        .renew_workspace_execution(value.id, value.execution.id, client.attempt)
                        .map_err(io::Error::other)?
                    {
                        self.next.remove(&value.id);
                        value = store
                            .workspace_attachment(value.id)
                            .map_err(io::Error::other)?;
                    } else {
                        store
                            .block_workspace_attachment(
                                value.id,
                                value.execution.id,
                                Grant::Revoked,
                                "waiting for workspace writer admission".into(),
                            )
                            .map_err(io::Error::other)?;
                    }
                }
                let selected_priority = match value.execution.grant {
                    Grant::Revoking { .. } => 0,
                    Grant::Reserved | Grant::Granting { .. } => 1,
                    Grant::Active { .. } => 2,
                    Grant::Revoked => continue,
                };
                if selected_priority != priority
                    || self.pending.contains_key(&value.id)
                    || self
                        .next
                        .get(&value.id)
                        .is_some_and(|until| Instant::now() < *until)
                    || self
                        .pending
                        .values()
                        .any(|job| job.work.storage == storage.id)
                {
                    continue;
                }
                self.cursor = position + 1;
                let route = match select_route(root, store, &storage) {
                    Ok(route) => route,
                    Err(error) => {
                        store
                            .block_workspace_attachment(
                                value.id,
                                value.execution.id,
                                value.execution.grant,
                                error.to_string(),
                            )
                            .map_err(io::Error::other)?;
                        self.next.insert(value.id, Instant::now() + RETRY_DELAY);
                        continue;
                    }
                };
                if value.execution.grant == Grant::Reserved {
                    if !store
                        .begin_workspace_grant(value.id, value.execution.id, storage.attempt)
                        .map_err(io::Error::other)?
                    {
                        continue;
                    }
                    value = store
                        .workspace_attachment(value.id)
                        .map_err(io::Error::other)?;
                }
                let Some(issued_storage_attempt) = issued(value.execution.grant) else {
                    continue;
                };
                let action = match value.execution.grant {
                    Grant::Granting { .. } => Action::Grant,
                    Grant::Active { .. } => Action::Inspect,
                    Grant::Revoking { .. } => Action::Revoke,
                    _ => continue,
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
                let directory = root.to_owned();
                let task = self.handle.spawn(async move {
                    let result = tokio::time::timeout(Duration::from_secs(9), async {
                        let result = perform(&selected, broker).await?;
                        if !matches!(result, StorageResult::Error { .. }) {
                            let name = match selected.action {
                                Action::Grant => Some("workspace_grant_reply"),
                                Action::Revoke => Some("workspace_revoke_reply"),
                                Action::Inspect => None,
                            };
                            if let Some(name) = name {
                                crate::fault::workspace_reply(
                                    &directory,
                                    name,
                                    &selected.attachment.execution.id.to_string(),
                                )
                                .await?;
                            }
                        }
                        Ok(result)
                    })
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
            }
        }
        Ok(())
    }
}

impl Drop for Jobs {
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
            store
                .observe_workspace_grant(
                    work.attachment.id,
                    work.attachment.execution.id,
                    work.issued_storage_attempt,
                    true,
                )
                .map_err(io::Error::other)?;
        }
        StorageGrantState::Revoking => {
            store
                .begin_workspace_revocation(work.attachment.id, work.attachment.execution.id)
                .map_err(io::Error::other)?;
        }
        StorageGrantState::Active if matches!(work.action, Action::Grant) => {
            store
                .observe_workspace_grant(
                    work.attachment.id,
                    work.attachment.execution.id,
                    work.issued_storage_attempt,
                    false,
                )
                .map_err(io::Error::other)?;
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
