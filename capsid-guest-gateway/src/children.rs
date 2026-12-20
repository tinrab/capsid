use std::sync::Arc;

use capsid_attachment::{
    Broker, Operation, Target,
    selection::{Purpose, Selection, select},
};
use capsid_core::len_u64;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, Instance, RequestId,
    function::{Place, StreamPage, StreamRequest},
    job::State,
    kind::Owned,
    logs::LogStream,
    time::UnixMillis,
    workload::{Inspection, Workload},
};
use capsid_protocol::{ExecOverrides, ExecState, ExitOutcome, GuestAction, GuestResult};
use capsid_store::{ChildDefinition, ControllerStore, Parent, Scope};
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
        target: Target,
        request_id: String,
        action: Box<GuestAction>,
    },

    Result {
        target: Target,
        offset: u64,
    },

    Stream {
        target: Target,
        request: StreamRequest,
    },
}

pub fn execute(
    root: &StateRoot,
    store: &mut ControllerStore,
    parent: Parent<'_>,
    operation: &ChildOperation,
    now: UnixMillis,
) -> Result<GuestReply> {
    match operation {
        ChildOperation::Spawn {
            request,
            spec,
            owner,
        } => {
            let owner = match (owner, parent) {
                (None, _) => None,
                (Some(object), Parent::Script { script, .. }) => {
                    store.check_owner(script, *object)?;
                    Some((script, *object))
                }
                (Some(_), Parent::Instance(_)) => {
                    return Err(Error::denied("only the script of a kind names an owner"));
                }
            };
            let child = ChildDefinition::create(parent, (**spec).clone())?;
            let child = store.spawn_child(parent, *request, child, now)?;
            if let Some((script, object)) = owner {
                store.own(script, object, Owned::Workload(child.workload.id))?;
            }
            describe(root, store, &child.name, child.workload)
        }
        ChildOperation::List => Ok(GuestReply::Children(
            store
                .list_children(parent)?
                .into_iter()
                .map(|child| describe_child(root, store, &child.name, child.workload))
                .collect::<Result<Vec<_>, _>>()?,
        )),
        ChildOperation::Inspect { name } => {
            let workload = store.find_child(parent, name)?;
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
            child_logs(root, store, &instance, *attempt, *offset, *stream, now)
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
                now,
            )
        }
        ChildOperation::Result {
            name,
            replica,
            attempt,
            offset,
        } => {
            let instance = replica_instance(store, parent, name, *replica)?;
            child_result(root, store, &instance, *attempt, *offset, now)
        }
        ChildOperation::Remove { request, name } => {
            let workload = store.find_child(parent, name)?;
            let workload = store.remove_workload(workload.id, *request, false, now)?;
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
    now: UnixMillis,
) -> Result<GuestReply> {
    let purpose = Purpose::Logs { offset, stream };
    match select(root, store, instance.id, attempt, purpose, now)? {
        Selection::Complete { result } => logs(result, attempt.unwrap_or(instance.attempt)),
        Selection::Worker { target } => Ok(GuestReply::Attach(Box::new(Attachment::Logs {
            target,
            offset,
            stream,
        }))),
    }
}

pub(crate) fn call_stream(
    root: &StateRoot,
    store: &mut ControllerStore,
    place: Place,
    request: &StreamRequest,
    now: UnixMillis,
) -> Result<GuestReply> {
    Ok(GuestReply::Attach(Box::new(Attachment::Stream {
        target: stream_target(root, store, place, now)?,
        request: request.clone(),
    })))
}

// The function may belong to a project above the caller's, so this looks in
// every project.
pub fn stream_target(
    root: &StateRoot,
    store: &mut ControllerStore,
    place: Place,
    now: UnixMillis,
) -> Result<Target> {
    let scope = store.scope();
    store.set_scope(Scope::All);
    let attempt = Some(place.attempt);
    let selected = select(root, store, place.instance, attempt, Purpose::Result, now);
    store.set_scope(scope);
    match selected? {
        Selection::Worker { target } => Ok(target),
        Selection::Complete { .. } => Err(Error::internal("a stream selection is never complete")),
    }
}

// Reads what the worker has of a stream.
pub async fn read_stream(
    broker: &Arc<Broker>,
    target: Target,
    request: &StreamRequest,
) -> Result<StreamPage> {
    let attempt = target.attempt;
    let StreamRequest {
        call,
        offset,
        wait_ms,
        ..
    } = *request;
    let data = broker.stream(target, call, offset, wait_ms).await?;
    Ok(StreamPage {
        attempt: Some(attempt),
        offset: offset + len_u64(data.len()),
        data,
        ended: None,
    })
}

fn child_result(
    root: &StateRoot,
    store: &ControllerStore,
    instance: &Instance,
    attempt: Option<AttemptId>,
    offset: u64,
    now: UnixMillis,
) -> Result<GuestReply> {
    match select(root, store, instance.id, attempt, Purpose::Result, now)? {
        Selection::Worker { target } => Ok(GuestReply::Attach(Box::new(Attachment::Result {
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
    now: UnixMillis,
) -> Result<GuestReply> {
    let expected = attempt.unwrap_or(instance.attempt);
    let selection = select(
        root,
        store,
        instance.id,
        Some(expected),
        Purpose::Command,
        now,
    )?;
    let Selection::Worker { target } = selection else {
        return Err(Error::conflict("child replica is not running"));
    };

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
        target,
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
                .request(
                    target,
                    Operation::Logs {
                        offset,
                        stream,
                        wait_ms: 0,
                    },
                )
                .await?;
            logs(reply, attempt)
        }
        Attachment::Exec {
            target,
            request_id,
            action,
        } => {
            let attempt = target.attempt;
            let operation = Operation::Control {
                request_id,
                action: *action,
            };
            exec(broker.request(target, operation).await?, attempt)
        }
        Attachment::Stream { target, request } => Ok(GuestReply::Stream(
            read_stream(broker, target, &request).await?,
        )),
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
    parent: Parent<'_>,
    name: &str,
    replica: u16,
) -> Result<Instance> {
    let workload = store.find_child(parent, name)?;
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

pub fn reap(store: &mut ControllerStore, wall: UnixMillis) -> Result<()> {
    for workload in store.list_orphaned_children()? {
        store.remove_workload(workload, RequestId::new(), false, wall)?;
    }
    Ok(())
}
