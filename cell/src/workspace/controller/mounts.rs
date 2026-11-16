use std::{
    collections::BTreeMap,
    io,
    sync::Arc,
    time::{Duration, Instant},
};

use cell_protocol::{
    GuestAction, GuestResult,
    workspace::{self, MountStatus},
};
use tokio::sync::oneshot;

use super::RETRY_DELAY;
use crate::{
    cluster::attachments::{self, Broker, Operation, Target},
    controller::Context,
    domain::{DesiredState, WorkspaceAttachmentId},
    error::Result,
    runtime::Channel,
    store::ControllerStore,
    workspace::{Attachment, DetachMode, Grant, Intent, MountState, data, storage},
};

const MAX_PENDING: usize = 4;

#[derive(Clone)]
enum Route {
    Local(Channel),
    Remote(Target),
}

#[derive(Clone, Copy)]
enum Action {
    Probe,
    Mount,
    Inspect,
    Unmount { force: bool },
}

#[derive(Clone)]
struct Work {
    attachment: Attachment,
    binding: workspace::Mount,
    route: Route,
    action: Action,
}

struct Pending {
    work: Work,
    result: oneshot::Receiver<io::Result<Observation>>,
    task: tokio::task::JoinHandle<()>,
}

pub(crate) struct Controller {
    handle: tokio::runtime::Handle,
    broker: Arc<Broker>,
    pending: BTreeMap<WorkspaceAttachmentId, Pending>,
    next: BTreeMap<WorkspaceAttachmentId, Instant>,
    cursor: usize,
}

impl Controller {
    pub(crate) fn new(handle: tokio::runtime::Handle, broker: Arc<Broker>) -> Self {
        Self {
            handle,
            broker,
            pending: BTreeMap::new(),
            next: BTreeMap::new(),
            cursor: 0,
        }
    }

    pub(crate) fn poll(&mut self, context: &mut Context<'_>) -> Result<()> {
        let (root, now) = (context.root, context.now);
        let store = &mut *context.store;
        let finished: Vec<_> = self
            .pending
            .iter()
            .filter_map(|(id, value)| value.task.is_finished().then_some(*id))
            .collect();
        for id in finished {
            let Some(mut job) = self.pending.remove(&id) else {
                continue;
            };
            let result = job
                .result
                .try_recv()
                .map_err(io::Error::other)
                .and_then(|value| value)
                .and_then(|status| apply(store, &job.work, status));
            job.task.abort();
            if let Err(error) = result {
                store.block_workspace_attachment(
                    id,
                    job.work.attachment.execution.id,
                    job.work.attachment.execution.grant,
                    error.to_string(),
                )?;
            }

            self.next.insert(id, now + RETRY_DELAY);
        }

        let values = store.list_reconciling_workspace_attachments()?;
        self.next
            .retain(|id, _| values.iter().any(|value| value.id == *id));
        if values.is_empty() {
            return Ok(());
        }

        let start = self.cursor % values.len();
        for index in 0..values.len() {
            if self.pending.len() >= MAX_PENDING {
                break;
            }

            let position = (start + index) % values.len();
            let value = store.find_workspace_attachment(values[position].id)?;
            if self.pending.contains_key(&value.id)
                || self.next.get(&value.id).is_some_and(|next| *next > now)
                || self
                    .pending
                    .values()
                    .any(|job| job.work.attachment.instance == value.instance)
                || value.execution.mount == MountState::Detached
            {
                continue;
            }

            let instance = store.find_instance(value.instance)?;
            if instance.attempt != value.execution.attempt
                || instance.desired != DesiredState::Running
                || !crate::workspace::client_ready(&instance)
            {
                continue;
            }

            let action = if value.execution.grant == Grant::Revoked {
                if value.execution.mount == MountState::Pending {
                    store.observe_workspace_mount(
                        value.id,
                        value.execution.id,
                        value.execution.attempt,
                        MountState::Detached,
                        None,
                    )?;
                    continue;
                }
                Action::Unmount { force: true }
            } else if matches!(
                value.intent,
                Intent::Detached {
                    mode: DetachMode::Graceful,
                    ..
                }
            ) {
                if value.execution.mount == MountState::Pending {
                    store.observe_workspace_mount(
                        value.id,
                        value.execution.id,
                        value.execution.attempt,
                        MountState::Detached,
                        None,
                    )?;
                    continue;
                }
                Action::Unmount { force: false }
            } else if value.intent == Intent::Attached
                && matches!(value.execution.grant, Grant::Active { .. })
            {
                match value.execution.mount {
                    MountState::Pending => Action::Probe,
                    MountState::Mounting => Action::Mount,
                    _ => Action::Inspect,
                }
            } else {
                continue;
            };
            let route = if let Some(node) = instance.worker {
                let target = Target {
                    node,
                    instance: instance.id,
                    attempt: instance.attempt,
                };
                if let Err(error) =
                    attachments::check(store, &target, attachments::Access::WorkspaceClient)
                        .and_then(|()| Ok(data::require_worker(root, node)?))
                {
                    store.block_workspace_attachment(
                        value.id,
                        value.execution.id,
                        value.execution.grant,
                        error.to_string(),
                    )?;
                    continue;
                }
                Route::Remote(target)
            } else {
                match storage::execution_endpoint(root, &instance) {
                    Ok((socket, _)) => Route::Local(socket),
                    Err(error) => {
                        store.block_workspace_attachment(
                            value.id,
                            value.execution.id,
                            value.execution.grant,
                            error.to_string(),
                        )?;
                        continue;
                    }
                }
            };
            let binding = workspace::Mount {
                attachment: value.id.to_string(),
                grant: value.execution.id.to_string(),
                generation: value.execution.generation,
                target: value.target.clone(),
                access: value.access,
                user: instance.spec.process.user.clone(),
            };
            let work = Work {
                attachment: value,
                binding,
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
                    let name = match selected.action {
                        Action::Mount => Some("workspace_mount_reply"),
                        Action::Unmount { .. } => Some("workspace_unmount_reply"),
                        Action::Probe | Action::Inspect => None,
                    };
                    if let Some(name) = name {
                        crate::fault::reply(
                            &directory,
                            name,
                            &selected.attachment.execution.id.to_string(),
                        )
                        .await?;
                    }
                    Ok(result)
                })
                .await
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::TimedOut,
                        "workspace guest operation timed out; mount ownership remains retained",
                    )
                })
                .and_then(|value| value);
                let _ = reply.send(result);
            });
            self.cursor = position + 1;
            self.pending
                .insert(work.attachment.id, Pending { work, result, task });
        }
        Ok(())
    }
}

impl Drop for Controller {
    fn drop(&mut self) {
        for job in self.pending.values() {
            job.task.abort();
        }
    }
}

async fn control(work: &Work, broker: Arc<Broker>, action: GuestAction) -> io::Result<GuestResult> {
    let request_id = format!("workspace-{}", work.attachment.execution.id);
    match &work.route {
        Route::Local(socket) => {
            let socket = socket.clone();
            let attempt = work.attachment.execution.attempt;
            Ok(
                tokio::task::spawn_blocking(move || socket.request(attempt, &request_id, action))
                    .await
                    .map_err(io::Error::other)??,
            )
        }
        Route::Remote(target) => {
            let mut channel = broker
                .open(
                    target.clone(),
                    Operation::WorkspaceClient { request_id, action },
                )
                .await?;
            Ok(attachments::result(&mut channel).await?)
        }
    }
}

enum Observation {
    Capable,
    Mount(MountStatus),
}

async fn perform(work: &Work, broker: Arc<Broker>) -> io::Result<Observation> {
    if matches!(work.action, Action::Probe) {
        if matches!(
            control(work, broker, GuestAction::Capabilities).await?,
            GuestResult::Capabilities {
                workspace_mounts: true
            }
        ) {
            return Ok(Observation::Capable);
        }
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "guest runtime does not support dynamic workspace mounts",
        ));
    }

    if let Action::Unmount { force } = work.action {
        let current = control(
            work,
            Arc::clone(&broker),
            GuestAction::WorkspaceMountStatus {
                grant: work.binding.grant.clone(),
            },
        )
        .await?;
        if let GuestResult::WorkspaceMount {
            version: cell_protocol::VERSION,
            status,
        } = current
        {
            if status.binding != work.binding {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "guest cleanup status changed the accepted mount",
                ));
            }

            if status.state == workspace::MountState::Detached
                || (status.state == workspace::MountState::Detaching && !force)
            {
                return Ok(Observation::Mount(status));
            }
            if status.state == workspace::MountState::Busy {
                // Retry cleanup without discarding the busy observation. The
                // unmount request itself returns Detaching before its child
                // can report EBUSY to init.
                let _ = control(
                    work,
                    broker,
                    GuestAction::WorkspaceUnmount {
                        grant: work.binding.grant.clone(),
                        force,
                    },
                )
                .await?;
                return Ok(Observation::Mount(status));
            }
        }
    }

    let action = match work.action {
        Action::Probe => {
            return Err(io::Error::other(
                "workspace capability probe has no mount action",
            ));
        }
        Action::Mount => GuestAction::WorkspaceMount {
            binding: work.binding.clone(),
        },
        Action::Inspect => GuestAction::WorkspaceMountStatus {
            grant: work.binding.grant.clone(),
        },
        Action::Unmount { force } => GuestAction::WorkspaceUnmount {
            grant: work.binding.grant.clone(),
            force,
        },
    };
    match control(work, broker, action).await? {
        GuestResult::WorkspaceMount {
            version: cell_protocol::VERSION,
            status,
        } => Ok(Observation::Mount(status)),
        GuestResult::Error { message } => Err(io::Error::other(message)),
        _ => Err(io::Error::other(
            "guest returned a different workspace mount protocol",
        )),
    }
}

fn apply(store: &mut ControllerStore, work: &Work, observation: Observation) -> io::Result<()> {
    let status = match observation {
        Observation::Capable => {
            store.begin_workspace_mount(work.attachment.id, work.attachment.execution.id)?;
            return Ok(());
        }
        Observation::Mount(status) => status,
    };
    if status.binding != work.binding {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "guest mount receipt changed accepted identity or target",
        ));
    }

    let state = match status.state {
        workspace::MountState::Mounting | workspace::MountState::Detaching => return Ok(()),
        workspace::MountState::Mounted => MountState::Mounted,
        workspace::MountState::Busy => MountState::Busy,
        workspace::MountState::Failed => MountState::Failed,
        workspace::MountState::Detached => MountState::Detached,
    };
    store.observe_workspace_mount(
        work.attachment.id,
        work.attachment.execution.id,
        work.attachment.execution.attempt,
        state,
        status.message,
    )?;
    Ok(())
}
