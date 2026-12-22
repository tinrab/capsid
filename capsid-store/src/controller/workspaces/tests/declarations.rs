use std::num::NonZeroU16;

use capsid_core::testing::Result;
use capsid_model::{
    Resources, Valid,
    job::group::Spec,
    run,
    time::UnixMillis,
    workload::{self, State},
    workspace::{Access, CreateRequest, Grant},
};

use crate::{
    controller::workspaces::tests::RequestId,
    testing::{new_instance, spec, valid_name, workspace::Fixture},
};

fn requested(access: Access) -> capsid_model::WorkspaceMountRequest {
    capsid_model::WorkspaceMountRequest {
        workspace: "shared".into(),
        target: "/workspaces/initial".into(),
        access,
    }
}

#[test]
fn test_initial_writer_and_required_binding_commit_once_with_creation() -> Result {
    let mut f = Fixture::create()?;
    let mut selected = spec("initial-writer");
    selected.workspaces = f
        .store
        .resolve_workspaces(&[requested(Access::ReadWrite)])?;
    let request = RequestId::new();
    let first = f
        .store
        .create_instance(new_instance(request, selected.clone()))?;
    let replay = f
        .store
        .create_instance(new_instance(request, selected.clone()))?;
    assert_eq!(first.instance.id, replay.instance.id);
    assert_eq!(
        first.instance.startup_workspaces,
        replay.instance.startup_workspaces
    );
    let inspection = f.store.inspect_workspace("shared")?;
    assert_eq!(inspection.attachments.len(), 1);
    assert_eq!(
        first.instance.startup_workspaces[0].attachment,
        inspection.attachments[0].id
    );
    assert_eq!(inspection.attachments[0].execution.grant, Grant::Reserved);
    selected.name = valid_name("conflicting-writer");
    selected.workspaces.insert(
        0,
        capsid_model::WorkspaceMount {
            workspace: f.workspace.id,
            target: "/workspaces/reader".into(),
            access: Access::ReadOnly,
        },
    );
    let rejected = RequestId::new();
    assert!(matches!(
        f.store
            .create_instance(new_instance(rejected, selected)),
        Err(ref error) if error.is_busy()
    ));
    assert!(f.store.get_creation(rejected)?.is_none());
    assert!(matches!(
        f.store.find_instance("conflicting-writer"),
        Err(ref error) if error.is_not_found()
    ));
    assert_eq!(f.store.inspect_workspace("shared")?.attachments.len(), 1);
    Ok(())
}

#[test]
fn test_pending_run_pins_identity_and_cancelled_replay_cannot_retarget_name_reuse() -> Result {
    use capsid_model::{PreparationId, RunSpec, run::RunSource};

    let mut f = Fixture::create()?;
    let run: RunSpec = serde_json::from_value(serde_json::json!({
        "name":"queued-reader", "image":"fixture:latest", "resources":Resources::default(),
        "workspaces":[requested(Access::ReadOnly)], "egress":"none"
    }))?;
    let id = RequestId::new();
    let source = RunSource::Preparation {
        preparation: PreparationId::new(),
    };
    let accepted = f
        .store
        .begin_run(id, run.clone(), source.clone(), UnixMillis::now())?;
    assert_eq!(accepted.workspaces[0].workspace, f.workspace.id);
    assert_eq!(f.store.inspect_workspace("shared")?.runs, vec![id]);
    assert!(matches!(
        f.store.remove_workspace("shared", RequestId::new(), UnixMillis::now()),
        Err(ref error) if error.is_busy()
    ));
    f.store.cancel_run(id, UnixMillis::now())?;
    assert_eq!(f.store.inspect_workspace("shared")?.runs, []);
    let remove = RequestId::new();
    f.store
        .remove_workspace("shared", remove, UnixMillis::now())?;
    assert!(f.store.observe_workspace_removed(
        f.workspace.id,
        remove,
        f.storage.attempt,
        UnixMillis::now()
    )?);
    let next = f.store.create_workspace(
        Valid::create(CreateRequest {
            request_id: RequestId::new(),
            name: valid_name("shared"),
            storage: f.storage.id.to_string(),
            quota: f.workspace.quota,
        })?,
        UnixMillis::now(),
    )?;
    assert_ne!(next.id, f.workspace.id);
    let replay = f.store.begin_run(id, run, source, UnixMillis::now())?;
    assert_eq!(replay.state, run::State::Cancelled);
    assert_eq!(replay.workspaces, accepted.workspaces);
    Ok(())
}

#[test]
fn test_queued_group_job_pins_workspace_until_declaration_removal() -> Result {
    let mut f = Fixture::create()?;
    let group = f.store.create_job_group(
        RequestId::new(),
        Valid::create(Spec {
            name: valid_name("queue"),
            concurrency: NonZeroU16::MIN,
        })?,
        UnixMillis::now(),
    )?;
    let definition: workload::Spec = serde_json::from_value(serde_json::json!({
        "name":"waiting-job", "kind":"job", "image":"fixture:latest", "egress":"none",
        "workspaces":[requested(Access::ReadWrite)]
    }))?;
    let workload = f.store.submit_group_job(
        group.id.to_string(),
        RequestId::new(),
        Valid::create(definition)?,
        UnixMillis::now(),
    )?;
    let revision = f.store.find_workload_revision(workload.revision)?;
    assert_eq!(revision.workspaces[0].workspace, f.workspace.id);
    assert_eq!(
        f.store.inspect_workspace("shared")?.workloads,
        vec![workload.id]
    );
    assert_eq!(f.store.inspect_workspace("shared")?.attachments, []);
    assert!(matches!(
        f.store.remove_workspace("shared", RequestId::new(), UnixMillis::now()),
        Err(ref error) if error.is_busy()
    ));
    let removed = f.store.remove_workload(
        workload.id.to_string(),
        RequestId::new(),
        false,
        UnixMillis::now(),
    )?;
    for replica in removed.replicas {
        f.store.observe_replica(
            workload.id,
            replica.id,
            &replica.state,
            State::Removed,
            UnixMillis::now(),
        )?;
    }
    f.store
        .finish_workload_removal(workload.id, UnixMillis::now())?;
    assert_eq!(f.store.inspect_workspace("shared")?.workloads, []);
    f.store
        .remove_workspace("shared", RequestId::new(), UnixMillis::now())?;
    Ok(())
}
