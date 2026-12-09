use std::{fs, sync::Arc};

use capsid_attachment::{
    Broker, Operation, Target, request_local,
    selection::{Purpose, Selection, select},
};
use capsid_attempt::logs::local;
use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, Instance, RequestId,
    job::State,
    logs::LogStream,
    time::{BootTime, UnixMillis},
    workload::{Inspection, Workload},
};
use capsid_protocol::{ExecOverrides, ExecState, ExitOutcome, GuestAction, GuestResult};
use capsid_store::{ChildDefinition, ControllerStore};
use capsid_workload::inspect;
use serde::{Deserialize, Serialize};

use crate::{ChildOperation, GuestReply};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Attachment {
    Logs {
        target: Target,
        offset: u64,
        stream: LogStream,
    },

    Exec {
        selection: Box<Selection>,
        request_id: String,
        action: Box<GuestAction>,
    },

    Result {
        target: Target,
        offset: u64,
    },
}

pub fn execute(
    root: &StateRoot,
    store: &mut ControllerStore,
    parent: &Instance,
    operation: &ChildOperation,
    now: UnixMillis,
    boot: &BootTime,
) -> Result<GuestReply> {
    match operation {
        ChildOperation::Spawn { request, spec } => {
            let child = ChildDefinition::create(parent, (**spec).clone())?;
            let child = store.spawn_child(parent, *request, child, now)?;
            describe(root, store, &child.name, child.workload)
        }
        ChildOperation::List => Ok(GuestReply::Children(
            store
                .list_children(parent.id)?
                .into_iter()
                .map(|child| describe_child(root, store, &child.name, child.workload))
                .collect::<Result<Vec<_>, _>>()?,
        )),
        ChildOperation::Inspect { name } => {
            let workload = store.find_child(parent.id, name)?;
            describe(root, store, name, workload)
        }
        ChildOperation::Logs {
            name,
            replica,
            attempt,
            stream,
            offset,
        } => {
            let instance = replica_instance(store, parent, name, *replica)?;
            child_logs(root, store, &instance, *attempt, *offset, *stream, boot)
        }
        ChildOperation::Exec {
            name,
            replica,
            attempt,
            request,
            argv,
        } => {
            let instance = replica_instance(store, parent, name, *replica)?;
            child_exec(
                root,
                store,
                &instance,
                *attempt,
                *request,
                argv.as_deref(),
                boot,
            )
        }
        ChildOperation::Result {
            name,
            replica,
            attempt,
            offset,
        } => {
            let instance = replica_instance(store, parent, name, *replica)?;
            child_result(root, store, &instance, *attempt, *offset, boot)
        }
        ChildOperation::Remove { request, name } => {
            let workload = store.find_child(parent.id, name)?;
            let workload = store.remove_workload(workload.id, *request, false, now, boot)?;
            describe(root, store, name, workload)
        }
    }
}

fn child_logs(
    root: &StateRoot,
    store: &ControllerStore,
    instance: &Instance,
    attempt: Option<AttemptId>,
    offset: u64,
    stream: LogStream,
    boot: &BootTime,
) -> Result<GuestReply> {
    let purpose = Purpose::Logs { offset, stream };
    match select(root, store, instance.id, attempt, purpose, boot)? {
        Selection::Complete { result } => logs(result, attempt.unwrap_or(instance.attempt)),
        Selection::Remote { target } => Ok(GuestReply::Attach(Box::new(Attachment::Logs {
            target,
            offset,
            stream,
        }))),
        Selection::Local { attempt, .. } => logs(local(root, attempt, offset, stream)?, attempt),
    }
}

fn child_result(
    root: &StateRoot,
    store: &ControllerStore,
    instance: &Instance,
    attempt: Option<AttemptId>,
    offset: u64,
    boot: &BootTime,
) -> Result<GuestReply> {
    match select(root, store, instance.id, attempt, Purpose::Result, boot)? {
        Selection::Local { attempt, .. } => {
            let chunk = match fs::read(root.attempt(attempt).result()).ignore_not_found()? {
                Some(result) => GuestResult::result_chunk(&result, offset),
                None => GuestResult::NoResult,
            };
            Ok(GuestReply::Result(chunk))
        }
        Selection::Remote { target } => Ok(GuestReply::Attach(Box::new(Attachment::Result {
            target,
            offset,
        }))),
        Selection::Complete { .. } => Err(Error::internal("a result selection is never complete")),
    }
}

fn child_exec(
    root: &StateRoot,
    store: &ControllerStore,
    instance: &Instance,
    attempt: Option<AttemptId>,
    request: RequestId,
    argv: Option<&[String]>,
    boot: &BootTime,
) -> Result<GuestReply> {
    let expected = attempt.unwrap_or(instance.attempt);
    let selection = select(
        root,
        store,
        instance.id,
        Some(expected),
        Purpose::Command,
        boot,
    )?;
    if !matches!(
        selection,
        Selection::Remote { .. }
            | Selection::Local {
                channel: Some(_),
                running: true,
                ..
            }
    ) {
        return Err(Error::conflict("child replica is not running"));
    }

    let request_id = request.to_string();
    let action = match argv {
        Some(argv) => GuestAction::Exec {
            argv: argv.to_vec(),
            overrides: ExecOverrides::default(),
        },
        None => GuestAction::ExecStatus {
            exec_id: request_id.clone(),
        },
    };
    Ok(GuestReply::Attach(Box::new(Attachment::Exec {
        selection: Box::new(selection),
        request_id,
        action: Box::new(action),
    })))
}

pub async fn attach(attachment: Attachment, broker: &Arc<Broker>) -> Result<GuestReply> {
    match attachment {
        Attachment::Logs {
            target,
            offset,
            stream,
        } => {
            let attempt = target.attempt;
            let reply = broker
                .request(target, Operation::Logs { offset, stream })
                .await?;
            logs(reply, attempt)
        }
        Attachment::Exec {
            selection,
            request_id,
            action,
        } => match *selection {
            Selection::Remote { target } => {
                let attempt = target.attempt;
                let operation = Operation::Control {
                    request_id,
                    action: *action,
                };
                exec(broker.request(target, operation).await?, attempt)
            }
            Selection::Local {
                channel: Some(channel),
                attempt,
                ..
            } => exec(
                request_local(channel, attempt, request_id, *action).await?,
                attempt,
            ),
            _ => Err(Error::internal("child command has no running VM")),
        },
        Attachment::Result { target, offset } => Ok(GuestReply::Result(
            broker.request(target, Operation::Result { offset }).await?,
        )),
    }
}

#[derive(Serialize, Deserialize)]
pub struct Child {
    pub name: String,

    #[serde(flatten)]
    pub inspection: Inspection,
}

impl Child {
    pub fn finished(&self) -> bool {
        self.inspection
            .job
            .as_ref()
            .is_some_and(|run| matches!(run.state, State::Finished { .. }))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChildLogs {
    pub attempt: AttemptId,
    pub offset: u64,
    pub next_offset: u64,
    pub truncated: bool,
    pub text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum ChildCommand {
    Running {
        attempt: AttemptId,
    },
    Exited {
        attempt: AttemptId,
        outcome: ExitOutcome,
        stdout: String,
        stderr: String,
        truncated: bool,
    },
}

impl ChildCommand {
    pub fn attempt(&self) -> AttemptId {
        match self {
            Self::Running { attempt } | Self::Exited { attempt, .. } => *attempt,
        }
    }
}

fn logs(reply: GuestResult, attempt: AttemptId) -> Result<GuestReply> {
    let logs = match reply {
        GuestResult::Logs {
            offset,
            next_offset,
            truncated,
            bytes,
        } => ChildLogs {
            attempt,
            offset,
            next_offset,
            truncated,
            text: String::from_utf8_lossy(&bytes).into_owned(),
        },
        GuestResult::Error { category, message } => return Err(Error::failure(category, message)),
        _ => return Err(Error::internal("unexpected child log reply")),
    };
    Ok(GuestReply::Logs(logs))
}

fn exec(reply: GuestResult, attempt: AttemptId) -> Result<GuestReply> {
    let command = match reply {
        GuestResult::Exec {
            state: ExecState::Running,
        } => ChildCommand::Running { attempt },
        GuestResult::Exec {
            state:
                ExecState::Exited {
                    outcome,
                    stdout,
                    stderr,
                    truncated,
                },
        } => ChildCommand::Exited {
            attempt,
            outcome,
            stdout: String::from_utf8_lossy(&stdout).into_owned(),
            stderr: String::from_utf8_lossy(&stderr).into_owned(),
            truncated,
        },
        GuestResult::Exec {
            state: ExecState::Unknown,
        } => {
            return Err(Error::not_found("the child has no record of this command"));
        }
        GuestResult::Error { category, message } => {
            return Err(Error::failure(category, message));
        }
        _ => return Err(Error::internal("unexpected child command reply")),
    };
    Ok(GuestReply::Command(command))
}

fn replica_instance(
    store: &ControllerStore,
    parent: &Instance,
    name: &str,
    replica: u16,
) -> Result<Instance> {
    let workload = store.find_child(parent.id, name)?;
    let run = workload
        .replicas
        .iter()
        .find(|candidate| candidate.ordinal == replica)
        .map(|candidate| candidate.run_request)
        .ok_or_else(|| Error::not_found("no such child replica"))?;
    Ok(store
        .get_creation(run)?
        .ok_or_else(|| Error::not_found("child replica has not started"))?
        .instance)
}

fn describe(
    root: &StateRoot,
    store: &ControllerStore,
    name: &str,
    workload: Workload,
) -> Result<GuestReply> {
    describe_child(root, store, name, workload).map(|child| GuestReply::Child(Box::new(child)))
}

fn describe_child(
    root: &StateRoot,
    store: &ControllerStore,
    name: &str,
    workload: Workload,
) -> Result<Child> {
    Ok(Child {
        name: name.to_owned(),
        inspection: inspect(root, store, workload)?,
    })
}

pub fn reap(store: &mut ControllerStore, wall: UnixMillis, boot: &BootTime) -> Result<()> {
    for workload in store.list_orphaned_children()? {
        store.remove_workload(workload, RequestId::new(), false, wall, boot)?;
    }
    Ok(())
}
