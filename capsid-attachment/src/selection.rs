use capsid_cluster_registry::placement::require_online_worker;
use capsid_database::target::Target as InstanceTarget;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, ObservedState, logs::LogStream, time::UnixMillis,
};
use capsid_placement::node::Capability;
use capsid_protocol::{ExecState, GuestResult};
use capsid_store::{ControllerStore, PoolAccess};
use serde::{Deserialize, Serialize};

use crate::{Access, Target, check_execution};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Selection {
    Worker { target: Target },
    Complete { result: GuestResult },
}

pub fn check_expected(instance: &Instance, expected: Option<AttemptId>) -> Result<()> {
    if expected.is_some_and(|attempt| attempt != instance.attempt) {
        return Err(Error::conflict(
            "selected VM attempt changed; command was not rerun",
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
pub enum Purpose {
    Logs { offset: u64, stream: LogStream },

    Command,

    // An operation on the files of a running instance, through the guest's
    // copy service.
    Files,

    // Where a command stands; one whose attempt no longer runs is unknown.
    Status,

    Result,
}

pub fn select(
    root: &StateRoot,
    store: &ControllerStore,
    target: impl Into<InstanceTarget<InstanceId>>,
    attempt: Option<AttemptId>,
    purpose: Purpose,
    now: UnixMillis,
) -> Result<Selection> {
    let instance = store.find_instance(target)?;
    store.pool_access(instance.id, PoolAccess::Lease(now))?;
    match purpose {
        Purpose::Logs { offset, stream } => {
            select_logs(root, store, &instance, attempt, offset, stream)
        }
        Purpose::Command => select_command(root, store, &instance, attempt),
        Purpose::Files => select_files(root, store, &instance, attempt),
        Purpose::Status => select_status(root, store, &instance, attempt),
        Purpose::Result => {
            let attempt = attempt.unwrap_or(instance.attempt);
            store.find_attempt(instance.id, attempt)?;
            on_worker(root, store, &instance, attempt)
        }
    }
}

fn select_logs(
    root: &StateRoot,
    store: &ControllerStore,
    instance: &Instance,
    attempt: Option<AttemptId>,
    offset: u64,
    stream: LogStream,
) -> Result<Selection> {
    let attempt = attempt.unwrap_or(instance.attempt);
    if let Some(log) = store.get_remote_completion_log(instance.id, attempt, stream)? {
        return Ok(Selection::Complete {
            result: log.chunk(offset),
        });
    }

    store.find_attempt(instance.id, attempt)?;
    if instance
        .completion
        .as_ref()
        .is_some_and(|c| c.attempt.id == attempt)
        && let Some(log) = store.get_completion_log(instance.id, stream)?
    {
        return Ok(Selection::Complete {
            result: log.chunk(offset),
        });
    }

    on_worker(root, store, instance, attempt)
}

// An attempt's files are read through its worker.
fn on_worker(
    root: &StateRoot,
    store: &ControllerStore,
    instance: &Instance,
    attempt: AttemptId,
) -> Result<Selection> {
    let node = instance.worker;
    require_online_worker(root, store, node, &[Capability::Attachments])?;
    Ok(Selection::Worker {
        target: Target {
            attempt,
            ..Target::of(instance)
        },
    })
}

fn running(instance: &Instance) -> bool {
    instance.desired == DesiredState::Running
        && matches!(instance.observed, ObservedState::Running { .. })
}

fn select_command(
    root: &StateRoot,
    store: &ControllerStore,
    instance: &Instance,
    expected: Option<AttemptId>,
) -> Result<Selection> {
    check_expected(instance, expected)?;
    if !running(instance) {
        return Err(Error::conflict(format!(
            "instance {} is not running",
            instance.spec.name
        )));
    }

    let target = Target::of(instance);
    check_execution(store, &target, Access::Application)?;
    require_online_worker(root, store, target.node, &[Capability::Attachments])?;
    Ok(Selection::Worker { target })
}

fn select_files(
    root: &StateRoot,
    store: &ControllerStore,
    instance: &Instance,
    expected: Option<AttemptId>,
) -> Result<Selection> {
    check_expected(instance, expected)?;
    if !running(instance) {
        return Err(Error::conflict(format!(
            "sandbox {} is not running; start it with `capsid start`, or copy its files with `capsid cp`",
            instance.spec.name
        )));
    }

    let target = Target::of(instance);
    check_execution(store, &target, Access::Application)?;
    require_online_worker(
        root,
        store,
        target.node,
        &[Capability::Attachments, Capability::RemoteCopy],
    )?;
    Ok(Selection::Worker { target })
}

fn select_status(
    root: &StateRoot,
    store: &ControllerStore,
    instance: &Instance,
    expected: Option<AttemptId>,
) -> Result<Selection> {
    check_expected(instance, expected)?;
    if !running(instance) {
        return Ok(Selection::Complete {
            result: GuestResult::Exec {
                state: ExecState::Unknown,
            },
        });
    }
    select_command(root, store, instance, expected)
}
