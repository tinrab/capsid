pub(crate) mod grants;
mod mounts;
mod tasks;

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

use capsid_attachment::{
    self as attachment, Access, Broker, Operation, Target, workspace::check_instance,
};
use capsid_cluster_registry::placement::require_online_worker;
use capsid_controller::Context;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, Instance, WorkspaceId,
    time::UnixMillis,
    workspace::{State, Workspace},
};
use capsid_placement::node::Capability;
use capsid_protocol::{
    VERSION, reason,
    workspace::{StorageAction, StorageRequest, StorageResponse, StorageResult, StorageState},
};
use capsid_runtime::Channel;
use capsid_store::ControllerStore;
use tokio::{runtime::Handle, task};

use crate::{controller::tasks::Tasks, storage};

const CAPACITY: usize = 2;

const RETRY_DELAY: Duration = Duration::from_millis(500);

const RESPONSE_TIMEOUT: Duration = Duration::from_secs(9);

// Where a workspace call goes: the VM on this host, or an attachment to the
// worker that runs it.
#[derive(Clone)]
enum Route {
    Local(Channel),
    Remote(Target),
}

// Which end of a workspace the call addresses: the storage instance that holds
// it, or a client instance that mounts it.
#[derive(Clone, Copy)]
enum Side {
    Storage,
    Client,
}

#[derive(Clone)]
struct Work {
    workspace: Workspace,
    attempt: AttemptId,
    route: Route,
}

pub struct Controller {
    broker: Arc<Broker>,
    tasks: Tasks<WorkspaceId, Work, StorageResult>,
    retry: BTreeMap<WorkspaceId, Instant>,
    grants: grants::Controller,
    mounts: mounts::Controller,
}

impl Controller {
    pub fn new(handle: Handle, broker: Arc<Broker>) -> Self {
        Self {
            grants: grants::Controller::new(handle.clone(), Arc::clone(&broker)),
            mounts: mounts::Controller::new(handle.clone(), Arc::clone(&broker)),
            tasks: Tasks::new(handle),
            broker,
            retry: BTreeMap::new(),
        }
    }

    pub fn poll(&mut self, context: &mut Context<'_>) -> Result<()> {
        self.grants.poll(context)?;
        self.mounts.poll(context)?;
        self.collect(context)?;
        let values = context.store.list_workspaces()?;
        if values.is_empty() {
            return Ok(());
        }

        let start = self.tasks.first(values.len());
        for index in 0..values.len() {
            if self.tasks.len() >= CAPACITY {
                break;
            }

            let position = (start + index) % values.len();
            let workspace = &values[position];
            if self.ready(context, workspace) {
                self.tasks.advance(position);
                self.start(context, workspace)?;
            }
        }
        Ok(())
    }

    fn collect(&mut self, context: &mut Context<'_>) -> Result<()> {
        for (id, work, result) in self.tasks.finished() {
            if let Err(error) = result.and_then(|result| apply(context.store, &work, result)) {
                context.store.block_workspace(
                    id,
                    &work.workspace.state,
                    work.attempt,
                    reason::of(&error),
                )?;
                self.retry.insert(id, context.now + RETRY_DELAY);
            }
        }
        Ok(())
    }

    fn ready(&self, context: &Context<'_>, workspace: &Workspace) -> bool {
        matches!(workspace.state, State::Creating | State::Deleting { .. })
            && !self.tasks.contains(&workspace.id)
            && self
                .retry
                .get(&workspace.id)
                .is_none_or(|until| context.now >= *until)
            && !self
                .tasks
                .works()
                .any(|work| work.workspace.storage == workspace.storage)
    }

    fn start(&mut self, context: &mut Context<'_>, workspace: &Workspace) -> Result<()> {
        let instance = context.store.find_instance(workspace.storage)?;
        let route = match select_route(
            context.root,
            context.store,
            &instance,
            Side::Storage,
            context.wall,
        ) {
            Ok(route) => route,
            Err(error) => {
                context.store.block_workspace(
                    workspace.id,
                    &workspace.state,
                    instance.attempt,
                    reason::of(&error),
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
        let selected = work.clone();
        let broker = Arc::clone(&self.broker);
        let root = context.root.to_owned();
        self.tasks.spawn(
            workspace.id,
            work,
            "workspace storage response",
            async move { run(&selected, broker, &root).await },
        );
        Ok(())
    }
}

async fn run(work: &Work, broker: Arc<Broker>, root: &StateRoot) -> Result<StorageResult> {
    let result = perform(work, broker).await?;
    if !matches!(result, StorageResult::Error { .. }) {
        let name = if work.workspace.state == State::Creating {
            "workspace_create_reply"
        } else {
            "workspace_delete_reply"
        };
        fault::reply(root, name, &work.workspace.id).await?;
    }
    Ok(result)
}

fn select_route(
    root: &StateRoot,
    store: &ControllerStore,
    instance: &Instance,
    side: Side,
    now: UnixMillis,
) -> Result<Route> {
    let (access, capability) = match side {
        Side::Storage => {
            check_instance(instance)?;
            (Access::WorkspaceStorage, Capability::WorkspaceStorage)
        }
        Side::Client => (Access::WorkspaceClient, Capability::WorkspaceData),
    };
    let Some(node) = instance.worker else {
        let (channel, _) = storage::execution_endpoint(root, instance)?;
        return Ok(Route::Local(channel));
    };
    let target = Target {
        node,
        instance: instance.id,
        attempt: instance.attempt,
    };
    attachment::check(store, &target, access, now)?;
    require_online_worker(root, store, node, &[Capability::Attachments, capability])?;
    Ok(Route::Remote(target))
}

async fn perform(work: &Work, broker: Arc<Broker>) -> Result<StorageResult> {
    let action = match work.workspace.state {
        State::Creating => StorageAction::Create {
            workspace: work.workspace.id,
            uid: work.workspace.uid,
            quota: work.workspace.quota,
        },
        State::Deleting { .. } => StorageAction::Delete {
            workspace: work.workspace.id,
            uid: work.workspace.uid,
            quota: work.workspace.quota,
        },
        _ => {
            return Err(Error::internal(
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
) -> Result<StorageResponse> {
    let request = StorageRequest {
        version: VERSION,
        storage_attempt: attempt,
        action,
    };
    let response: StorageResponse = match route {
        Route::Local(socket) => {
            let socket = socket.clone();
            let selected = request.clone();
            // DeadlineStream bounds the blocking exchange even if this future is
            // cancelled. Durable intent and immutable identities make late effects safe.
            task::spawn_blocking(move || storage::exchange(&socket, &selected)).await??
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
            channel.read_frame().await?
        }
    };
    storage::validate_response(&request, &response)?;
    Ok(response)
}

fn apply(store: &mut ControllerStore, work: &Work, result: StorageResult) -> Result<()> {
    let state = match result {
        StorageResult::Workspace {
            workspace,
            uid,
            quota,
            state,
            ..
        } if workspace == work.workspace.id
            && uid == work.workspace.uid
            && quota == work.workspace.quota =>
        {
            state
        }
        StorageResult::Error { category, message } => {
            return Err(Error::failure(category, message));
        }
        _ => {
            return Err(Error::invalid(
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
            return Err(Error::internal(
                "storage did not confirm the requested workspace transition",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
