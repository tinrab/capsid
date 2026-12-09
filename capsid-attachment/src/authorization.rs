use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, ObservedState, management::Desired,
    time::UnixMillis, workspace::client_ready,
};
use capsid_store::ControllerStore;

use crate::{Access, Target, workspace};

pub fn ready(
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
    // Only a management attachment can be open but not yet accepted.
    if !ready(store, target, access, now)? {
        return Err(Error::denied(
            "management attachment no longer belongs to an accepted grant",
        ));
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
    if instance.worker != Some(target.node)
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
