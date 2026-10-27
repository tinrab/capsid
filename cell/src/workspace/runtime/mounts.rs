//! Reconcile immutable guest mount intent independently of server-side fencing.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cell_protocol::workspace::{self, MountStatus};
use cell_protocol::{GuestAction, GuestResult};
use tokio::sync::oneshot;

use crate::cluster::attachments::{self, Broker, Operation, Target};
use crate::domain::{DesiredState, WorkspaceAttachmentId};
use crate::store::ControllerStore;
use crate::workspace::{Attachment, DetachMode, Grant, Intent, MountState};

#[derive(Clone)]
enum Route {
    Local(PathBuf),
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

pub(super) struct Jobs {
    handle: tokio::runtime::Handle,
    broker: Arc<Broker>,
    pending: BTreeMap<WorkspaceAttachmentId, Pending>,
    next: BTreeMap<WorkspaceAttachmentId, Instant>,
    cursor: usize,
}

impl Jobs {
    pub(super) fn new(handle: tokio::runtime::Handle, broker: Arc<Broker>) -> Self {
        Self {
            handle,
            broker,
            pending: BTreeMap::new(),
            next: BTreeMap::new(),
            cursor: 0,
        }
    }
    pub(super) fn poll(&mut self, root: &Path, store: &mut ControllerStore) -> io::Result<()> {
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
                store
                    .block_workspace_attachment(
                        id,
                        job.work.attachment.execution.id,
                        job.work.attachment.execution.grant,
                        error.to_string(),
                    )
                    .map_err(io::Error::other)?;
            }
            self.next
                .insert(id, Instant::now() + Duration::from_millis(500));
        }
        let values = store
            .reconciling_workspace_attachments()
            .map_err(io::Error::other)?;
        self.next
            .retain(|id, _| values.iter().any(|value| value.id == *id));
        if values.is_empty() {
            return Ok(());
        }
        let start = self.cursor % values.len();
        for index in 0..values.len() {
            if self.pending.len() >= 4 {
                break;
            }
            let position = (start + index) % values.len();
            let value = store
                .workspace_attachment(values[position].id)
                .map_err(io::Error::other)?;
            if self.pending.contains_key(&value.id)
                || self
                    .next
                    .get(&value.id)
                    .is_some_and(|next| *next > Instant::now())
                || self
                    .pending
                    .values()
                    .any(|job| job.work.attachment.instance == value.instance)
                || value.execution.mount == MountState::Detached
            {
                continue;
            }
            let instance = store
                .get(&value.instance.to_string())
                .map_err(io::Error::other)?;
            if instance.attempt != value.execution.attempt
                || instance.desired != DesiredState::Running
                || !crate::workspace::client_ready(&instance)
            {
                continue;
            }
            let action = if value.execution.grant == Grant::Revoked {
                if value.execution.mount == MountState::Pending {
                    store
                        .observe_workspace_mount(
                            value.id,
                            value.execution.id,
                            value.execution.attempt,
                            MountState::Detached,
                            None,
                        )
                        .map_err(io::Error::other)?;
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
                    store
                        .observe_workspace_mount(
                            value.id,
                            value.execution.id,
                            value.execution.attempt,
                            MountState::Detached,
                            None,
                        )
                        .map_err(io::Error::other)?;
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
                        .and_then(|()| crate::workspace::data::require_worker(root, node))
                {
                    store
                        .block_workspace_attachment(
                            value.id,
                            value.execution.id,
                            value.execution.grant,
                            error.to_string(),
                        )
                        .map_err(io::Error::other)?;
                    continue;
                }
                Route::Remote(target)
            } else {
                match crate::workspace::storage::execution_endpoint(root, &instance) {
                    Ok((socket, _)) => Route::Local(socket),
                    Err(error) => {
                        store
                            .block_workspace_attachment(
                                value.id,
                                value.execution.id,
                                value.execution.grant,
                                error.to_string(),
                            )
                            .map_err(io::Error::other)?;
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
                        crate::fault::workspace_reply(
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
impl Drop for Jobs {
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
            tokio::task::spawn_blocking(move || {
                crate::host::guest_request(&socket, attempt, &request_id, action)
            })
            .await
            .map_err(io::Error::other)?
        }
        Route::Remote(target) => {
            let mut channel = broker
                .open(
                    target.clone(),
                    Operation::WorkspaceClient { request_id, action },
                )
                .await?;
            attachments::result(&mut channel).await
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
                workspace_mount_version: Some(workspace::MOUNT_VERSION),
                ..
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
            version: workspace::MOUNT_VERSION,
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
            version: workspace::MOUNT_VERSION,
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
            store
                .begin_workspace_mount(work.attachment.id, work.attachment.execution.id)
                .map_err(io::Error::other)?;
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
    store
        .observe_workspace_mount(
            work.attachment.id,
            work.attachment.execution.id,
            work.attachment.execution.attempt,
            state,
            status.message,
        )
        .map_err(io::Error::other)?;
    Ok(())
}
