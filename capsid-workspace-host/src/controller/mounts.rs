use std::{collections::BTreeSet, sync::Arc};

use capsid_attachment::{Broker, Operation, Target};
use capsid_controller::Context;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::StateRoot;
use capsid_model::{
    DesiredState, Instance, WorkspaceAttachmentId,
    workspace::{Attachment, DetachMode, Grant, Intent, MountState, client_ready},
};
use capsid_protocol::{
    GuestAction, GuestResult, VERSION, reason,
    workspace::{self, MountStatus},
};
use capsid_store::ControllerStore;
use tokio::runtime::Handle;

use crate::controller::{RETRY_DELAY, Side, select_target, tasks::Tasks};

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

    target: Target,

    action: Action,
}

pub(crate) struct Controller {
    broker: Arc<Broker>,

    tasks: Tasks<WorkspaceAttachmentId, Work, Observation>,
}

impl Controller {
    pub(crate) fn new(handle: Handle, broker: Arc<Broker>) -> Self {
        Self {
            broker,
            tasks: Tasks::new(handle),
        }
    }

    pub(crate) fn poll(&mut self, context: &mut Context<'_>) -> Result<()> {
        self.collect(context)?;
        let values = context.store.list_reconciling_workspace_attachments()?;
        let retained: BTreeSet<_> = values.iter().map(|value| value.id).collect();
        self.tasks.retain(|id| retained.contains(id));
        for position in self.tasks.round(values.len()) {
            if self.tasks.len() >= MAX_PENDING {
                break;
            }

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
            let target = match select_target(
                context.root,
                context.store,
                &instance,
                Side::Client,
                context.wall,
            ) {
                Ok(target) => target,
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
            self.start(context, value, &instance, target, action);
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

            self.tasks.delay(id, context.now + RETRY_DELAY);
        }
        Ok(())
    }

    fn due(&self, context: &Context<'_>, value: &Attachment) -> bool {
        self.tasks.ready(&value.id, context.now)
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
        target: Target,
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
            target,
            action,
        };
        let id = work.attachment.id;
        let selected = work.clone();
        let broker = Arc::clone(&self.broker);
        let root = context.root.to_owned();
        self.tasks
            .spawn(id, work, "workspace guest operation", async move {
                run(&selected, &broker, &root).await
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

async fn run(work: &Work, broker: &Arc<Broker>, root: &StateRoot) -> Result<Observation> {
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

async fn control(work: &Work, broker: &Arc<Broker>, action: GuestAction) -> Result<GuestResult> {
    let request_id = format!("workspace-{}", work.attachment.execution.id);
    let operation = Operation::WorkspaceClient { request_id, action };
    let mut channel = broker.open(work.target.clone(), operation).await?;
    channel.result().await
}

enum Observation {
    Capable,
    Mount(MountStatus),
}

async fn perform(work: &Work, broker: &Arc<Broker>) -> Result<Observation> {
    let action = match work.action {
        Action::Probe => return probe(work, broker).await,
        Action::Unmount { force } => {
            return unmount(work, broker, force).await.map(Observation::Mount);
        }
        Action::Mount => GuestAction::WorkspaceMount {
            binding: work.binding.clone(),
        },
        Action::Inspect => GuestAction::WorkspaceMountStatus {
            grant: work.binding.grant,
        },
    };
    request(work, broker, action).await.map(Observation::Mount)
}

async fn probe(work: &Work, broker: &Arc<Broker>) -> Result<Observation> {
    match control(work, broker, GuestAction::Capabilities).await? {
        GuestResult::Capabilities {
            workspace_mounts: true,
        } => Ok(Observation::Capable),
        _ => Err(Error::unsupported(
            "guest runtime does not support dynamic workspace mounts",
        )),
    }
}

// Asks for the unmount unless the guest is done with it or already at it.
async fn unmount(work: &Work, broker: &Arc<Broker>, force: bool) -> Result<MountStatus> {
    let grant = work.binding.grant;
    let current = request(work, broker, GuestAction::WorkspaceMountStatus { grant }).await?;
    if current.binding != work.binding {
        return Err(Error::denied(
            "guest cleanup status changed the accepted mount",
        ));
    }

    let detaching = current.state == workspace::MountState::Detaching;
    if current.state == workspace::MountState::Detached || detaching && !force {
        return Ok(current);
    }

    let asked = request(work, broker, GuestAction::WorkspaceUnmount { grant, force }).await?;
    // The unmount answers Detaching before its child can report EBUSY to
    // init, so a retry keeps the busy observation.
    if current.state == workspace::MountState::Busy {
        return Ok(current);
    }
    Ok(asked)
}

async fn request(work: &Work, broker: &Arc<Broker>, action: GuestAction) -> Result<MountStatus> {
    match control(work, broker, action).await? {
        GuestResult::WorkspaceMount {
            version: VERSION,
            status,
        } => Ok(status),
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
