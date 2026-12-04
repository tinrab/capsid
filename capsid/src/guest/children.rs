use std::{fs, path::Path, sync::Arc, time::Duration};

use capsid_host::{IgnoreNotFound, StateLayout};

use capsid_model::{
    AttemptId, Instance, RequestId,
    job::State,
    logs::LogStream,
    workload::{Inspection, Workload},
};
use capsid_protocol::{ExecOverrides, ExecState, ExitOutcome, GuestAction, GuestResult};
use capsid_store::{ChildDefinition, ControllerStore};
use serde::{Deserialize, Serialize};

use super::{ChildOperation, GuestReply};
use crate::{api::{Purpose, Selection, select}, logs::local};
use capsid_workload::{controller::inspect, sources::template_source};
use capsid_attachment::{Broker, Operation, Target, result};
use capsid_error::{Error, Result};

const REPLY_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Attachment {
    Logs {
        target: Target,
        offset: u64,
        stream: LogStream,
    },

    Exec {
        selection: Box<Selection>,
        request_id: String,
        action: GuestAction,
    },

    Result {
        target: Target,
        offset: u64,
    },
}

pub(crate) fn execute(
    root: &Path,
    store: &mut ControllerStore,
    parent: &Instance,
    operation: &ChildOperation,
) -> Result<GuestReply, Error> {
    match operation {
        ChildOperation::Spawn { request, spec } => {
            let child = ChildDefinition::create(parent, (**spec).clone())?;
            let source = template_source(root, store, child.spec())?;
            let child = store.spawn_child(parent, *request, child, source.as_ref())?;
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
            child_logs(root, store, &instance, *attempt, *offset, *stream)
        }
        ChildOperation::Exec {
            name,
            replica,
            attempt,
            request,
            argv,
        } => {
            let instance = replica_instance(store, parent, name, *replica)?;
            child_exec(root, store, &instance, *attempt, *request, argv.as_deref())
        }
        ChildOperation::Result {
            name,
            replica,
            attempt,
            offset,
        } => {
            let instance = replica_instance(store, parent, name, *replica)?;
            child_result(root, store, &instance, *attempt, *offset)
        }
        ChildOperation::Remove { request, name } => {
            let workload = store.find_child(parent.id, name)?;
            let workload = store.remove_workload(&workload.id.to_string(), *request)?;
            describe(root, store, name, workload)
        }
    }
}

fn child_logs(
    root: &Path,
    store: &ControllerStore,
    instance: &Instance,
    attempt: Option<AttemptId>,
    offset: u64,
    stream: LogStream,
) -> Result<GuestReply, Error> {
    let target = instance.id.to_string();
    let purpose = Purpose::Logs { offset, stream };
    match select(store, root, &target, attempt, purpose)? {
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
    root: &Path,
    store: &ControllerStore,
    instance: &Instance,
    attempt: Option<AttemptId>,
    offset: u64,
) -> Result<GuestReply, Error> {
    let target = instance.id.to_string();
    match select(store, root, &target, attempt, Purpose::Result)? {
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
    root: &Path,
    store: &ControllerStore,
    instance: &Instance,
    attempt: Option<AttemptId>,
    request: RequestId,
    argv: Option<&[String]>,
) -> Result<GuestReply, Error> {
    let expected = attempt.unwrap_or(instance.attempt);
    let target = instance.id.to_string();
    let selection = select(store, root, &target, Some(expected), Purpose::Command)?;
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
        action,
    })))
}

pub(crate) async fn attach(attachment: Attachment, broker: &Arc<Broker>) -> Result<GuestReply> {
    match attachment {
        Attachment::Logs {
            target,
            offset,
            stream,
        } => {
            let attempt = target.attempt;
            let reply = remote(broker, target, Operation::Logs { offset, stream }).await?;
            logs(reply, attempt)
        }
        Attachment::Exec {
            selection,
            request_id,
            action,
        } => match *selection {
            Selection::Remote { target } => {
                let attempt = target.attempt;
                let operation = Operation::Control { request_id, action };
                exec(remote(broker, target, operation).await?, attempt)
            }
            Selection::Local {
                channel: Some(channel),
                attempt,
                ..
            } => {
                let reply = tokio::task::spawn_blocking(move || {
                    channel.request(attempt, &request_id, action)
                })
                .await??;
                exec(reply, attempt)
            }
            _ => Err(Error::internal("child command has no running VM")),
        },
        Attachment::Result { target, offset } => Ok(GuestReply::Result(
            remote(broker, target, Operation::Result { offset }).await?,
        )),
    }
}

async fn remote(broker: &Arc<Broker>, target: Target, operation: Operation) -> Result<GuestResult> {
    let mut channel = broker.open(target, operation).await?;
    tokio::time::timeout(REPLY_TIMEOUT, result(&mut channel))
        .await
        .map_err(|_| {
            Error::timed_out("child worker reply timed out; a command's outcome may be uncertain")
        })?
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Child {
    pub name: String,

    #[serde(flatten)]
    pub inspection: Inspection,
}

impl Child {
    pub(crate) fn finished(&self) -> bool {
        self.inspection
            .job
            .as_ref()
            .is_some_and(|run| matches!(run.state, State::Finished { .. }))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ChildLogs {
    pub attempt: AttemptId,
    pub offset: u64,
    pub next_offset: u64,
    pub truncated: bool,
    pub text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum ChildCommand {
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
    pub(crate) fn attempt(&self) -> AttemptId {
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
        GuestResult::Error { message } => return Err(Error::internal(message)),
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
        GuestResult::Error { message } => {
            return Err(Error::invalid(message));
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
) -> Result<Instance, Error> {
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
    root: &Path,
    store: &ControllerStore,
    name: &str,
    workload: Workload,
) -> Result<GuestReply, Error> {
    describe_child(root, store, name, workload).map(|child| GuestReply::Child(Box::new(child)))
}

fn describe_child(
    root: &Path,
    store: &ControllerStore,
    name: &str,
    workload: Workload,
) -> Result<Child, Error> {
    Ok(Child {
        name: name.to_owned(),
        inspection: inspect(root, store, workload)?,
    })
}

pub(crate) fn reap(store: &mut ControllerStore) -> Result<(), Error> {
    for workload in store.list_orphaned_children()? {
        store.remove_workload(&workload.to_string(), RequestId::new())?;
    }
    Ok(())
}
