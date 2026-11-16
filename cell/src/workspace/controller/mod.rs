use std::{
    collections::BTreeMap,
    io,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use cell_protocol::{
    VERSION,
    workspace::{StorageAction, StorageRequest, StorageResponse, StorageResult, StorageState},
};
use tokio::{runtime::Handle, sync::oneshot, task::JoinHandle};

use super::{State, Workspace};
use crate::{
    cluster::attachments::{self, Access, Broker, Operation, Target},
    controller::Context,
    domain::{AttemptId, Instance, NodeId, WorkspaceId},
    error::Result,
    fault,
    node::Capability,
    runtime::Channel,
    store::ControllerStore,
};

const CAPACITY: usize = 2;
const RETRY_DELAY: Duration = Duration::from_millis(500);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(9);

mod grants;
mod mounts;

pub(crate) use grants::spec as grant_spec;

#[derive(Clone)]
enum Route {
    Local(Channel),
    Remote(Target),
}

#[derive(Clone)]
struct Work {
    workspace: Workspace,
    attempt: AttemptId,
    route: Route,
}

struct Pending {
    work: Work,
    result: oneshot::Receiver<io::Result<StorageResult>>,
    task: JoinHandle<()>,
}

pub(crate) struct Controller {
    handle: Handle,
    broker: Arc<Broker>,
    pending: BTreeMap<WorkspaceId, Pending>,
    retry: BTreeMap<WorkspaceId, Instant>,
    cursor: usize,
    grants: grants::Controller,
    mounts: mounts::Controller,
}

impl Controller {
    pub(crate) fn new(handle: Handle, broker: Arc<Broker>) -> Self {
        Self {
            grants: grants::Controller::new(handle.clone(), Arc::clone(&broker)),
            mounts: mounts::Controller::new(handle.clone(), Arc::clone(&broker)),
            handle,
            broker,
            pending: BTreeMap::new(),
            retry: BTreeMap::new(),
            cursor: 0,
        }
    }

    pub(crate) fn poll(&mut self, context: &mut Context<'_>) -> Result<()> {
        self.grants.poll(context)?;
        self.mounts.poll(context)?;
        self.collect(context)?;
        let values = context.store.list_workspaces()?;
        if values.is_empty() {
            return Ok(());
        }

        let start = self.cursor % values.len();
        for index in 0..values.len() {
            if self.pending.len() >= CAPACITY {
                break;
            }

            let position = (start + index) % values.len();
            let workspace = &values[position];
            if self.ready(context, workspace) {
                self.cursor = position + 1;
                self.start(context, workspace)?;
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
                .and_then(|value| value);
            // The task has already ended; cancelling its handle cannot detach I/O.
            job.task.abort();
            if let Err(error) = result.and_then(|result| apply(context.store, &job.work, result)) {
                context.store.block_workspace(
                    id,
                    &job.work.workspace.state,
                    job.work.attempt,
                    error.to_string(),
                )?;
                self.retry.insert(id, context.now + RETRY_DELAY);
            }
        }
        Ok(())
    }

    fn ready(&self, context: &Context<'_>, workspace: &Workspace) -> bool {
        matches!(workspace.state, State::Creating | State::Deleting { .. })
            && !self.pending.contains_key(&workspace.id)
            && self
                .retry
                .get(&workspace.id)
                .is_none_or(|until| context.now >= *until)
            && !self
                .pending
                .values()
                .any(|job| job.work.workspace.storage == workspace.storage)
    }

    fn start(&mut self, context: &mut Context<'_>, workspace: &Workspace) -> Result<()> {
        let instance = context.store.find_instance(workspace.storage)?;
        let route = match select_route(context.root, context.store, &instance) {
            Ok(route) => route,
            Err(error) => {
                context.store.block_workspace(
                    workspace.id,
                    &workspace.state,
                    instance.attempt,
                    error.to_string(),
                )?;
                self.retry.insert(workspace.id, context.now + RETRY_DELAY);
                return Ok(());
            }
        };
        let work = Work {
            workspace: workspace.clone(),
            attempt: instance.attempt,
            route,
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
                        "workspace storage response timed out; original identity remains pending",
                    )
                })
                .and_then(|value| value);
            let _ = reply.send(result);
        });
        self.pending
            .insert(workspace.id, Pending { work, result, task });
        Ok(())
    }
}

async fn run(work: &Work, broker: Arc<Broker>, root: &Path) -> io::Result<StorageResult> {
    let result = perform(work, broker).await?;
    if !matches!(result, StorageResult::Error { .. }) {
        let name = if work.workspace.state == State::Creating {
            "workspace_create_reply"
        } else {
            "workspace_delete_reply"
        };
        fault::reply(root, name, &work.workspace.id.to_string()).await?;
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

fn require_worker(root: &Path, node: NodeId) -> io::Result<()> {
    attachments::require_capability(root, node)?;
    if crate::cluster::placement_candidates(root, &Default::default())?
        .iter()
        .any(|candidate| {
            candidate.node == node && candidate.report.has(Capability::WorkspaceStorage)
        })
    {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::NotConnected,
        "worker does not advertise the current workspace storage capability",
    ))
}

fn select_route(root: &Path, store: &ControllerStore, instance: &Instance) -> io::Result<Route> {
    super::storage::check_instance(instance)?;
    if let Some(node) = instance.worker {
        let target = Target {
            node,
            instance: instance.id,
            attempt: instance.attempt,
        };
        attachments::check(store, &target, Access::WorkspaceStorage)?;
        require_worker(root, node)?;
        Ok(Route::Remote(target))
    } else {
        Ok(Route::Local(super::storage::endpoint(root, instance)?))
    }
}

async fn perform(work: &Work, broker: Arc<Broker>) -> io::Result<StorageResult> {
    let action = match work.workspace.state {
        State::Creating => StorageAction::Create {
            workspace: work.workspace.id.to_string(),
            uid: work.workspace.uid,
            quota: work.workspace.quota,
        },
        State::Deleting { .. } => StorageAction::Delete {
            workspace: work.workspace.id.to_string(),
            uid: work.workspace.uid,
            quota: work.workspace.quota,
        },
        _ => {
            return Err(io::Error::other(
                "workspace no longer requires storage reconciliation",
            ));
        }
    };
    exchange(&work.route, work.attempt, action, broker)
        .await
        .map(|response| response.result)
}

async fn exchange(
    route: &Route,
    attempt: AttemptId,
    action: StorageAction,
    broker: Arc<Broker>,
) -> io::Result<StorageResponse> {
    let request = StorageRequest {
        version: VERSION,
        storage_attempt: attempt.to_string(),
        action,
    };
    let response: StorageResponse = match route {
        Route::Local(socket) => {
            let socket = socket.clone();
            let selected = request.clone();
            // DeadlineStream bounds the blocking exchange even if this future is
            // cancelled. Durable intent and immutable identities make late effects safe.
            tokio::task::spawn_blocking(move || super::storage::exchange(&socket, &selected))
                .await
                .map_err(io::Error::other)??
        }
        Route::Remote(target) => {
            let mut channel = broker
                .open(
                    target.clone(),
                    Operation::WorkspaceStorage {
                        request: request.clone(),
                    },
                )
                .await?;
            attachments::read(&mut channel).await?
        }
    };
    super::storage::validate_response(&request, &response)?;
    Ok(response)
}

fn apply(store: &mut ControllerStore, work: &Work, result: StorageResult) -> io::Result<()> {
    let state = match result {
        StorageResult::Workspace {
            workspace,
            uid,
            quota,
            state,
            ..
        } if workspace == work.workspace.id.to_string()
            && uid == work.workspace.uid
            && quota == work.workspace.quota =>
        {
            state
        }
        StorageResult::Error { message } => return Err(io::Error::other(message)),
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "workspace receipt differs from the accepted allocation",
            ));
        }
    };
    match (&work.workspace.state, state) {
        (State::Creating, StorageState::Ready) => {
            store.observe_workspace_ready(work.workspace.id, work.attempt)?;
        }
        (State::Deleting { request }, StorageState::Removed) => {
            store.observe_workspace_removed(work.workspace.id, *request, work.attempt)?;
        }
        _ => {
            return Err(io::Error::other(
                "storage did not confirm the requested workspace transition",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
