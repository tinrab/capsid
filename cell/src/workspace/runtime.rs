//! Bounded storage reconciliation outside the controller actor's I/O path.

use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use cell_protocol::workspace::{
    StorageAction, StorageRequest, StorageResponse, StorageResult, StorageState, VERSION,
};
use tokio::{runtime::Handle, sync::oneshot, task::JoinHandle};

use super::{State, Workspace};
use crate::{
    cluster::attachments::{self, Access, Broker, Operation, Target},
    domain::{AttemptId, WorkspaceId},
    store::ControllerStore,
};

const CAPACITY: usize = 2;
const RETRY_DELAY: Duration = Duration::from_millis(500);

mod grants;
mod mounts;
pub(super) use grants::spec as grant_spec;

#[derive(Clone)]
enum Route {
    Local(PathBuf),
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

pub(crate) struct Jobs {
    handle: Handle,
    broker: Arc<Broker>,
    pending: BTreeMap<WorkspaceId, Pending>,
    retry: BTreeMap<WorkspaceId, Instant>,
    cursor: usize,
    grants: grants::Jobs,
    mounts: mounts::Jobs,
}

impl Jobs {
    pub(crate) fn new(handle: Handle, broker: Arc<Broker>) -> Self {
        Self {
            grants: grants::Jobs::new(handle.clone(), Arc::clone(&broker)),
            mounts: mounts::Jobs::new(handle.clone(), Arc::clone(&broker)),
            handle,
            broker,
            pending: BTreeMap::new(),
            retry: BTreeMap::new(),
            cursor: 0,
        }
    }

    pub(crate) fn poll(
        &mut self,
        root: &Path,
        store: &mut ControllerStore,
        worker: &crate::worker::Worker,
    ) -> io::Result<()> {
        self.grants.poll(root, store, worker)?;
        self.mounts.poll(root, store)?;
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
            match result.and_then(|result| apply(store, &job.work, result)) {
                Ok(()) => {}
                Err(error) => {
                    store
                        .block_workspace(
                            id,
                            &job.work.workspace.state,
                            job.work.attempt,
                            error.to_string(),
                        )
                        .map_err(io::Error::other)?;
                    self.retry.insert(id, Instant::now() + RETRY_DELAY);
                }
            }
        }
        let values = store.workspaces().map_err(io::Error::other)?;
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
            if !matches!(workspace.state, State::Creating | State::Deleting { .. })
                || self.pending.contains_key(&workspace.id)
                || self
                    .retry
                    .get(&workspace.id)
                    .is_some_and(|until| Instant::now() < *until)
                || self
                    .pending
                    .values()
                    .any(|job| job.work.workspace.storage == workspace.storage)
            {
                continue;
            }
            self.cursor = position + 1;
            let instance = store
                .get(&workspace.storage.to_string())
                .map_err(io::Error::other)?;
            let selected = select_route(root, store, &instance);
            let route = match selected {
                Ok(route) => route,
                Err(error) => {
                    store
                        .block_workspace(
                            workspace.id,
                            &workspace.state,
                            instance.attempt,
                            error.to_string(),
                        )
                        .map_err(io::Error::other)?;
                    self.retry
                        .insert(workspace.id, Instant::now() + RETRY_DELAY);
                    continue;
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
            let directory = root.to_owned();
            let task = self.handle.spawn(async move {
                let result = tokio::time::timeout(Duration::from_secs(9), async {
                    let result = perform(&selected, broker).await?;
                    if !matches!(result, StorageResult::Error { .. }) {
                        let name = if selected.workspace.state == State::Creating {
                            "workspace_create_reply"
                        } else {
                            "workspace_delete_reply"
                        };
                        crate::fault::workspace_reply(
                            &directory,
                            name,
                            &selected.workspace.id.to_string(),
                        )
                        .await?;
                    }
                    Ok(result)
                })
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

fn require_worker(root: &Path, node: crate::domain::NodeId) -> io::Result<()> {
    attachments::require_capability(root, node)?;
    if crate::cluster::placement_candidates(root, &Default::default())?
        .iter()
        .any(|candidate| {
            candidate.node == node && candidate.report.workspace_storage_version == Some(VERSION)
        })
    {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::NotConnected,
        "worker does not advertise the current workspace storage capability",
    ))
}

fn select_route(
    root: &Path,
    store: &ControllerStore,
    instance: &crate::domain::Instance,
) -> io::Result<Route> {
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
            store
                .observe_workspace_ready(work.workspace.id, work.attempt)
                .map_err(io::Error::other)?;
        }
        (State::Deleting { request }, StorageState::Removed) => {
            store
                .observe_workspace_removed(work.workspace.id, *request, work.attempt)
                .map_err(io::Error::other)?;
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
