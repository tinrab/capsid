use std::path::Path;

use capsid_attempt::SupervisorConfig;
use capsid_cluster_registry::placement::require_online_worker;
use capsid_database::target::Target as InstanceTarget;
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::{
    AttemptId, Instance, InstanceId, ObservedState, logs::LogStream, time::BootTime,
};
use capsid_placement::node::Capability;
use capsid_protocol::GuestResult;
use capsid_runtime::Channel;
use capsid_store::{ControllerStore, PoolAccess};
use serde::{Deserialize, Serialize};

use crate::{Access, Target, check_execution};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Selection {
    Local {
        channel: Option<Channel>,
        attempt: AttemptId,
        running: bool,
    },
    Remote {
        target: Target,
    },
    Complete {
        result: GuestResult,
    },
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

    Result,
}

pub fn select(
    store: &ControllerStore,
    root: &Path,
    target: impl Into<InstanceTarget<InstanceId>>,
    attempt: Option<AttemptId>,
    purpose: Purpose,
    boot: &BootTime,
) -> Result<Selection> {
    let instance = store.find_instance(target)?;
    store.pool_access(instance.id, PoolAccess::Lease(boot))?;
    match purpose {
        Purpose::Logs { offset, stream } => {
            select_logs(store, root, &instance, attempt, offset, stream)
        }
        Purpose::Command => select_command(store, root, &instance, attempt),
        Purpose::Result => {
            let attempt = attempt.unwrap_or(instance.attempt);
            store.find_attempt(instance.id, attempt)?;
            remote_or_local(store, root, &instance, attempt)
        }
    }
}

fn select_logs(
    store: &ControllerStore,
    root: &Path,
    instance: &Instance,
    attempt: Option<AttemptId>,
    offset: u64,
    stream: LogStream,
) -> Result<Selection> {
    let attempt = attempt.unwrap_or(instance.attempt);
    if instance.worker.is_some()
        && let Some(log) = store.get_remote_completion_log(instance.id, attempt, stream)?
    {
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

    remote_or_local(store, root, instance, attempt)
}

// A remote attempt is read through its worker; a local one from this host's files.
fn remote_or_local(
    store: &ControllerStore,
    root: &Path,
    instance: &Instance,
    attempt: AttemptId,
) -> Result<Selection> {
    if let Some(node) = instance.worker {
        require_online_worker(store, root, node, &[Capability::Attachments])?;
        return Ok(Selection::Remote {
            target: Target {
                node,
                instance: instance.id,
                attempt,
            },
        });
    }

    Ok(Selection::Local {
        channel: None,
        attempt,
        running: false,
    })
}

fn select_command(
    store: &ControllerStore,
    root: &Path,
    instance: &Instance,
    expected: Option<AttemptId>,
) -> Result<Selection> {
    check_expected(instance, expected)?;
    if let Some(node) = instance.worker {
        if expected.is_none() {
            return Err(Error::conflict(
                "remote exec requires expected_attempt, so a retry never runs in a new VM",
            ));
        }

        let target = Target {
            node,
            instance: instance.id,
            attempt: instance.attempt,
        };
        check_execution(store, &target, Access::Application)?;
        require_online_worker(store, root, node, &[Capability::Attachments])?;
        return Ok(Selection::Remote { target });
    }

    if store.checkpoint_busy(instance.id)? || store.template_busy(instance.id)? {
        return Err(Error::conflict(
            "instance is owned by an active checkpoint or template capture",
        ));
    }

    let channel = capsid_host::read_json_optional::<SupervisorConfig>(
        &root.attempt(instance.attempt).supervisor(),
    )?
    .map(|config| Channel::of(root, &config.launch()));
    Ok(Selection::Local {
        channel,
        attempt: instance.attempt,
        running: matches!(instance.observed, ObservedState::Running { .. }),
    })
}
