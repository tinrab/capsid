use std::{collections::BTreeMap, path::Path, sync::Arc, time::Instant};

use capsid_attachment::{self as attachment, Broker, Operation};
use capsid_controller::Context;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_model::{
    DesiredState, Instance, WorkspaceAttachmentId,
    workspace::{Attachment, DetachMode, Grant, Intent, MountState, client_ready},
};
use capsid_protocol::{
    GuestAction, GuestResult, VERSION, reason,
    workspace::{self, MountStatus},
};
use capsid_store::ControllerStore;
use tokio::{runtime::Handle, task};

use crate::controller::{RETRY_DELAY, Route, Side, select_route, tasks::Tasks};

const MAX_PENDING: usize = 4;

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

pub(crate) struct Controller {
    broker: Arc<Broker>,
    tasks: Tasks<WorkspaceAttachmentId, Work, Observation>,
    next: BTreeMap<WorkspaceAttachmentId, Instant>,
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
        let values = context.store.list_reconciling_workspace_attachments()?;
        self.next
            .retain(|id, _| values.iter().any(|value| value.id == *id));
        if values.is_empty() {
            return Ok(());
        }

        let start = self.tasks.first(values.len());
        for index in 0..values.len() {
            if self.tasks.len() >= MAX_PENDING {
                break;
            }

            let position = (start + index) % values.len();
            let value = context
                .store
                .find_workspace_attachment(values[position].id)?;
            if !self.due(context, &value) {
                continue;
            }

            let instance = context.store.find_instance(value.instance)?;
            if instance.attempt != value.execution.attempt
                || instance.desired != DesiredState::Running
                || !client_ready(&instance)
            {
                continue;
            }

            let Some(action) = action(context, &value)? else {
                continue;
            };
            let route = match select_route(context.store, context.root, &instance, Side::Client) {
                Ok(route) => route,
                Err(error) => {
                    context.store.block_workspace_attachment(
                        value.id,
                        value.execution.id,
                        value.execution.grant,
                        reason::of(&error),
                    )?;
                    continue;
                }
            };
            self.start(context, value, &instance, route, action);
            self.tasks.advance(position);
        }
        Ok(())
    }

    fn collect(&mut self, context: &mut Context<'_>) -> Result<()> {
        for (id, work, result) in self.tasks.finished() {
            if let Err(error) = result.and_then(|status| apply(context.store, &work, status)) {
                context.store.block_workspace_attachment(
                    id,
                    work.attachment.execution.id,
                    work.attachment.execution.grant,
                    reason::of(&error),
                )?;
            }

            self.next.insert(id, context.now + RETRY_DELAY);
        }
        Ok(())
    }

    fn due(&self, context: &Context<'_>, value: &Attachment) -> bool {
        !self.tasks.contains(&value.id)
            && self
                .next
                .get(&value.id)
                .is_none_or(|next| *next <= context.now)
            && !self
                .tasks
                .works()
                .any(|work| work.attachment.instance == value.instance)
            && value.execution.mount != MountState::Detached
    }

    fn start(
        &mut self,
        context: &Context<'_>,
        value: Attachment,
        instance: &Instance,
        route: Route,
        action: Action,
    ) {
        let binding = workspace::Mount {
            attachment: value.id,
            grant: value.execution.id,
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
        let id = work.attachment.id;
        let selected = work.clone();
        let broker = Arc::clone(&self.broker);
        let root = context.root.to_owned();
        self.tasks
            .spawn(id, work, "workspace guest operation", async move {
                run(&selected, broker, &root).await
            });
    }
}

// Chooses the guest operation for an attachment. A pending mount that must
// detach settles without a guest call.
fn action(context: &mut Context<'_>, value: &Attachment) -> Result<Option<Action>> {
    let detaching = value.execution.grant == Grant::Revoked
        || matches!(
            value.intent,
            Intent::Detached {
                mode: DetachMode::Graceful,
                ..
            }
        );
    if detaching {
        if value.execution.mount == MountState::Pending {
            context.store.observe_workspace_mount(
                value.id,
                value.execution.id,
                value.execution.attempt,
                MountState::Detached,
                None,
            )?;
            return Ok(None);
        }

        let force = value.execution.grant == Grant::Revoked;
        return Ok(Some(Action::Unmount { force }));
    }

    if value.intent == Intent::Attached && matches!(value.execution.grant, Grant::Active { .. }) {
        return Ok(Some(match value.execution.mount {
            MountState::Pending => Action::Probe,
            MountState::Mounting => Action::Mount,
            _ => Action::Inspect,
        }));
    }
    Ok(None)
}

async fn run(work: &Work, broker: Arc<Broker>, root: &Path) -> Result<Observation> {
    let result = perform(work, broker).await?;
    let name = match work.action {
        Action::Mount => Some("workspace_mount_reply"),
        Action::Unmount { .. } => Some("workspace_unmount_reply"),
        Action::Probe | Action::Inspect => None,
    };
    if let Some(name) = name {
        fault::reply(root, name, &work.attachment.execution.id).await?;
    }
    Ok(result)
}

async fn control(work: &Work, broker: Arc<Broker>, action: GuestAction) -> Result<GuestResult> {
    let request_id = format!("workspace-{}", work.attachment.execution.id);
    match &work.route {
        Route::Local(socket) => {
            let socket = socket.clone();
            let attempt = work.attachment.execution.attempt;
            Ok(
                task::spawn_blocking(move || socket.request(attempt, &request_id, action))
                    .await??,
            )
        }
        Route::Remote(target) => {
            let mut channel = broker
                .open(
                    target.clone(),
                    Operation::WorkspaceClient { request_id, action },
                )
                .await?;
            Ok(attachment::result(&mut channel).await?)
        }
    }
}

enum Observation {
    Capable,
    Mount(MountStatus),
}

async fn perform(work: &Work, broker: Arc<Broker>) -> Result<Observation> {
    if matches!(work.action, Action::Probe) {
        if matches!(
            control(work, broker, GuestAction::Capabilities).await?,
            GuestResult::Capabilities {
                workspace_mounts: true
            }
        ) {
            return Ok(Observation::Capable);
        }
        return Err(Error::unsupported(
            "guest runtime does not support dynamic workspace mounts",
        ));
    }

    if let Action::Unmount { force } = work.action {
        let current = control(
            work,
            Arc::clone(&broker),
            GuestAction::WorkspaceMountStatus {
                grant: work.binding.grant,
            },
        )
        .await?;
        if let GuestResult::WorkspaceMount {
            version: VERSION,
            status,
        } = current
        {
            if status.binding != work.binding {
                return Err(Error::denied(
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
                        grant: work.binding.grant,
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
            return Err(Error::internal(
                "workspace capability probe has no mount action",
            ));
        }
        Action::Mount => GuestAction::WorkspaceMount {
            binding: work.binding.clone(),
        },
        Action::Inspect => GuestAction::WorkspaceMountStatus {
            grant: work.binding.grant,
        },
        Action::Unmount { force } => GuestAction::WorkspaceUnmount {
            grant: work.binding.grant,
            force,
        },
    };
    match control(work, broker, action).await? {
        GuestResult::WorkspaceMount {
            version: VERSION,
            status,
        } => Ok(Observation::Mount(status)),
        GuestResult::Error { message } => Err(Error::internal(message)),
        _ => Err(Error::internal(
            "guest returned a different workspace mount protocol",
        )),
    }
}

fn apply(store: &mut ControllerStore, work: &Work, observation: Observation) -> Result<()> {
    let status = match observation {
        Observation::Capable => {
            store.begin_workspace_mount(work.attachment.id, work.attachment.execution.id)?;
            return Ok(());
        }
        Observation::Mount(status) => status,
    };
    if status.binding != work.binding {
        return Err(Error::denied(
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
