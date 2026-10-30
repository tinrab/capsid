//! A sandbox's child workloads, inspected as the operator sees them.

use std::{io, path::Path, sync::Arc, time::Duration};

use cell_protocol::{ExecOverrides, ExecState, ExitOutcome, GuestAction, GuestResult};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{ChildOperation, GuestReply};
use crate::{
    api::{Purpose, Selection, select},
    cluster::attachments::{Broker, Operation, Target, result},
    domain::{AttemptId, Instance, RequestId},
    host,
    logs::local,
    runs::RunError,
    store::{ControllerStore, StoreError},
    workload::{Workload, runtime::inspect},
};

/// Bound on one remote guest reply, as for the operator's logs and exec.
const REPLY_TIMEOUT: Duration = Duration::from_secs(3);

/// Guest I/O selected in the state actor and performed outside it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Attachment {
    /// Read output of an attempt through the worker running it.
    Logs {
        target: Target,
        offset: u64,
        serial: bool,
    },
    /// Send one command request to a running VM.
    Exec {
        selection: Box<Selection>,
        request_id: String,
        action: GuestAction,
    },
}

pub(super) fn execute(
    root: &Path,
    store: &mut ControllerStore,
    parent: &Instance,
    operation: &ChildOperation,
) -> Result<GuestReply, RunError> {
    let value = match operation {
        ChildOperation::Spawn { request, spec } => {
            let (name, workload) = store.spawn_child(parent, *request, (**spec).clone())?;
            describe(root, store, &name, workload)?
        }
        ChildOperation::List => store
            .children(parent.id)?
            .into_iter()
            .map(|(name, workload)| describe(root, store, &name, workload))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array)?,
        ChildOperation::Inspect { name } => {
            let workload = store.child(parent.id, name)?;
            describe(root, store, name, workload)?
        }
        ChildOperation::Logs {
            name,
            replica,
            attempt,
            serial,
            offset,
        } => {
            let instance = replica_instance(store, parent, name, *replica)?;
            let target = instance.id.to_string();
            let purpose = Purpose::Logs {
                offset: *offset,
                serial: *serial,
            };
            match select(store, root, &target, *attempt, purpose)? {
                Selection::Complete { result } => {
                    logs(result, attempt.unwrap_or(instance.attempt))?
                }
                Selection::Remote { target } => {
                    return Ok(GuestReply::Attach(Box::new(Attachment::Logs {
                        target,
                        offset: *offset,
                        serial: *serial,
                    })));
                }
                Selection::Local { attempt, .. } => {
                    logs(local(root, attempt, *offset, *serial)?, attempt)?
                }
            }
        }
        ChildOperation::Exec {
            name,
            replica,
            attempt,
            request,
            argv,
        } => {
            let instance = replica_instance(store, parent, name, *replica)?;
            let expected = attempt.unwrap_or(instance.attempt);
            let target = instance.id.to_string();
            let selection = select(store, root, &target, Some(expected), Purpose::Command)?;
            if !matches!(
                selection,
                Selection::Remote { .. }
                    | Selection::Local {
                        socket: Some(_),
                        running: true,
                        ..
                    }
            ) {
                return Err(StoreError::Conflict("child replica is not running".into()).into());
            }
            let request_id = request.to_string();
            let action = match argv {
                Some(argv) => GuestAction::Exec {
                    argv: argv.clone(),
                    overrides: ExecOverrides::default(),
                },
                None => GuestAction::ExecStatus {
                    exec_id: request_id.clone(),
                },
            };
            return Ok(GuestReply::Attach(Box::new(Attachment::Exec {
                selection: Box::new(selection),
                request_id,
                action,
            })));
        }
        ChildOperation::Remove { request, name } => {
            let workload = store.child(parent.id, name)?;
            let workload = store.remove_workload(&workload.id.to_string(), *request)?;
            describe(root, store, name, workload)?
        }
    };
    Ok(GuestReply::Value(value))
}

/// Perform guest I/O the state actor selected, outside it.
pub(crate) async fn attach(attachment: Attachment, broker: &Arc<Broker>) -> io::Result<Value> {
    match attachment {
        Attachment::Logs {
            target,
            offset,
            serial,
        } => {
            let attempt = target.attempt;
            let reply = remote(broker, target, Operation::Logs { offset, serial }).await?;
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
                socket: Some(socket),
                attempt,
                ..
            } => {
                let reply = tokio::task::spawn_blocking(move || {
                    host::guest_request(&socket, attempt, &request_id, action)
                })
                .await
                .map_err(io::Error::other)??;
                exec(reply, attempt)
            }
            _ => Err(io::Error::other("child command has no running VM")),
        },
    }
}

async fn remote(
    broker: &Arc<Broker>,
    target: Target,
    operation: Operation,
) -> io::Result<GuestResult> {
    let mut channel = broker.open(target, operation).await?;
    tokio::time::timeout(REPLY_TIMEOUT, result(&mut channel))
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "child worker reply timed out; a command's outcome may be uncertain",
            )
        })?
}

/// Output of a child replica's attempt, as the guest socket returns it.
#[derive(Serialize)]
struct ChildLogs {
    attempt: AttemptId,
    offset: u64,
    next_offset: u64,
    truncated: bool,
    text: String,
}

/// A child command's state, as the guest socket returns it.
#[derive(Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum ChildCommand {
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

fn logs(reply: GuestResult, attempt: AttemptId) -> io::Result<Value> {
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
        GuestResult::Error { message } => return Err(io::Error::other(message)),
        _ => return Err(io::Error::other("unexpected child log reply")),
    };
    serde_json::to_value(logs).map_err(io::Error::other)
}

fn exec(reply: GuestResult, attempt: AttemptId) -> io::Result<Value> {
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
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "the child has no record of this command",
            ));
        }
        GuestResult::Error { message } => {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, message));
        }
        _ => return Err(io::Error::other("unexpected child command reply")),
    };
    serde_json::to_value(command).map_err(io::Error::other)
}

/// The current instance of one replica of `parent`'s child `name`.
fn replica_instance(
    store: &ControllerStore,
    parent: &Instance,
    name: &str,
    replica: u16,
) -> Result<Instance, RunError> {
    let workload = store.child(parent.id, name)?;
    let run = workload
        .replicas
        .iter()
        .find(|candidate| candidate.ordinal == replica)
        .map(|candidate| candidate.run_request)
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no such child replica"))?;
    Ok(store
        .creation(run)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "child replica has not started"))?
        .instance)
}

fn describe(
    root: &Path,
    store: &ControllerStore,
    name: &str,
    workload: Workload,
) -> Result<Value, RunError> {
    let mut value = json!(inspect(root, store, workload)?);
    value["name"] = json!(name);
    Ok(value)
}

/// Remove the children of parents that ended. Called by the leading controller.
pub(crate) fn reap(store: &mut ControllerStore) -> Result<(), RunError> {
    for workload in store.orphaned_children()? {
        store.remove_workload(&workload.to_string(), RequestId::new())?;
    }
    Ok(())
}
