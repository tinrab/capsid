use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, LedgerId, NodeId, ObservedState, ProjectId,
    ledger::State, management::Desired, time::UnixMillis, workspace::client_ready,
};
use capsid_store::ControllerStore;

use crate::{Access, Destination, Target, workspace};

pub fn ready(
    store: &ControllerStore,
    destination: &Destination,
    access: Access,
    now: UnixMillis,
) -> Result<bool> {
    match (destination, access) {
        (Destination::Worker { project, node }, Access::Ledger(ledger)) => {
            check_ledger(store, *project, *node, ledger)?;
            Ok(true)
        }
        (Destination::Worker { .. }, _) | (Destination::Attempt(_), Access::Ledger(_)) => Err(
            Error::denied("the attachment's operation does not fit its destination"),
        ),
        (Destination::Attempt(target), _) => ready_attempt(store, target, access, now),
    }
}

fn ready_attempt(
    store: &ControllerStore,
    target: &Target,
    access: Access,
    now: UnixMillis,
) -> Result<bool> {
    if access == Access::Management {
        check_management_open(store, target, now)?;
        return Ok(store.management_accepted(target.attempt)?);
    }

    check_execution(store, target, access)?;
    Ok(true)
}

pub fn check(
    store: &ControllerStore,
    target: &Target,
    access: Access,
    now: UnixMillis,
) -> Result<()> {
    accepted(ready_attempt(store, target, access, now)?)
}

pub fn check_destination(
    store: &ControllerStore,
    destination: &Destination,
    access: Access,
    now: UnixMillis,
) -> Result<()> {
    accepted(ready(store, destination, access, now)?)
}

// Only a management attachment can be open but not yet accepted.
fn accepted(ready: bool) -> Result<()> {
    if !ready {
        return Err(Error::denied(
            "management attachment no longer belongs to an accepted grant",
        ));
    }
    Ok(())
}

// An operator's ledger calls go to the worker that sequences the ledger now.
fn check_ledger(
    store: &ControllerStore,
    project: ProjectId,
    node: NodeId,
    ledger: LedgerId,
) -> Result<()> {
    let ledger = store.find_ledger(ledger)?;
    if ledger.project != project || ledger.state != State::Active {
        return Err(Error::denied("the ledger was removed"));
    }

    if ledger.sequencer != Some(node) {
        return Err(Error::busy("the ledger moved to another worker"));
    }
    Ok(())
}

fn check_management_open(store: &ControllerStore, target: &Target, now: UnixMillis) -> Result<()> {
    let lease = store.find_management_lease(target.attempt)?;
    if lease.node != target.node
        || lease.intent.instance != target.instance
        || lease.intent.desired != Desired::Open
        || now >= lease.intent.expires_at
        || lease.state.released()
    {
        return Err(Error::denied(
            "management attachment no longer belongs to an open grant",
        ));
    }
    Ok(())
}

pub(crate) fn check_execution(
    store: &ControllerStore,
    target: &Target,
    access: Access,
) -> Result<()> {
    let instance = store.find_instance(target.instance)?;
    if let Access::WorkspaceData { attachment, grant } = access {
        workspace::check_destination(store, target, attachment, grant)?;
    }

    if matches!(
        access,
        Access::WorkspaceStorage | Access::WorkspaceData { .. }
    ) {
        workspace::check_instance(&instance)?;
    }

    if let Access::Tcp(port) = access
        && (!instance.spec.declares_port(port) || !instance.observed_ready())
    {
        return Err(Error::denied(
            "TCP attachment requires a declared port and ready application",
        ));
    }

    // Logs stay readable after the attempt stops or is replaced.
    if instance.worker != target.node
        || (access != Access::Logs && !runs_attempt(&instance, target.attempt, access))
        || !ran_attempt(store, instance.id, target.attempt)?
    {
        return Err(Error::denied(
            "attachment no longer belongs to the authorized instance and attempt",
        ));
    }
    Ok(())
}

// Whether the instance should be running this attempt now; a workspace client
// may attach while its guest still mounts workspaces.
fn runs_attempt(instance: &Instance, attempt: AttemptId, access: Access) -> bool {
    instance.attempt == attempt
        && instance.desired == DesiredState::Running
        && (matches!(instance.observed, ObservedState::Running { .. })
            || (access == Access::WorkspaceClient && client_ready(instance)))
}

fn ran_attempt(store: &ControllerStore, instance: InstanceId, attempt: AttemptId) -> Result<bool> {
    Ok(store
        .list_execution_attempts(instance)?
        .iter()
        .any(|ran| ran.id == attempt))
}
