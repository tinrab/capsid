use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    Instance, InstanceSpec, RequestId, Valid, VolumeMount,
    testing::instance_spec,
    time::UnixMillis,
    volume::{self, Filesystem},
    workspace::{CreateRequest, Quota, STORAGE_TARGET},
};
use capsid_store::testing::{new_instance, node, valid_name};

use super::*;

pub(crate) fn fixture() -> Result<(tempfile::TempDir, ControllerStore, Work, Instance)> {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let volume = store.create_volume(
        RequestId::new(),
        Valid::create(volume::Spec {
            runtime: Default::default(),
            name: valid_name("data"),
            size_mib: 128,
            uid: 0,
            gid: 0,
            filesystem: Filesystem::Ext4Quota,
        })?,
        node(),
        UnixMillis::now(),
    )?;
    store.observe_volume(volume.id, volume::State::Ready, UnixMillis::now())?;
    let instance = store
        .create_instance(new_instance(
            RequestId::new(),
            InstanceSpec {
                name: valid_name("storage"),
                argv: vec!["/bin/capsid-workspace".into()],
                mounts: vec![VolumeMount {
                    volume: volume.id,
                    target: STORAGE_TARGET.into(),
                    read_only: false,
                }],
                ..instance_spec()
            },
        ))?
        .instance;
    let workspace = store.create_workspace(
        Valid::create(CreateRequest {
            request_id: RequestId::new(),
            name: valid_name("shared"),
            storage: instance.id.to_string(),
            quota: Quota {
                bytes: 65536,
                inodes: 16,
            },
        })?,
        UnixMillis::now(),
    )?;
    let work = Work {
        workspace,
        attempt: instance.attempt,
        target: Target {
            project: capsid_model::ProjectId::DEFAULT,
            node: instance.worker,
            instance: instance.id,
            attempt: instance.attempt,
        },
    };
    Ok((root, store, work, instance))
}

fn receipt(work: &Work, state: StorageState) -> StorageResult {
    StorageResult::Workspace {
        workspace: work.workspace.id,
        uid: work.workspace.uid,
        quota: work.workspace.quota,
        state,
        bytes: 4096,
        inodes: 1,
    }
}

#[test]
fn test_receipt_must_match_allocation_before_readiness() -> Result {
    let (_root, mut store, work, _instance) = fixture()?;
    let mut incorrect = receipt(&work, StorageState::Ready);
    if let StorageResult::Workspace { uid, .. } = &mut incorrect {
        *uid += 1;
    }
    assert!(apply(&mut store, &work, incorrect, UnixMillis::now()).is_err());
    assert_eq!(store.find_workspace("shared")?.state, State::Creating);
    apply(
        &mut store,
        &work,
        receipt(&work, StorageState::Ready),
        UnixMillis::now(),
    )?;
    assert_eq!(store.find_workspace("shared")?.state, State::Ready);
    Ok(())
}

#[test]
fn test_delayed_creation_receipt_cannot_reverse_removal() -> Result {
    let (_root, mut store, work, _instance) = fixture()?;
    let request = RequestId::new();
    store.remove_workspace("shared", request, UnixMillis::now())?;
    apply(
        &mut store,
        &work,
        receipt(&work, StorageState::Ready),
        UnixMillis::now(),
    )?;
    assert_eq!(
        store.find_workspace("shared")?.state,
        State::Deleting {
            request_id: request
        }
    );
    let deleting = Work {
        workspace: store.find_workspace("shared")?,
        ..work
    };
    apply(
        &mut store,
        &deleting,
        receipt(&deleting, StorageState::Removed),
        UnixMillis::now(),
    )?;
    assert_eq!(
        store
            .find_workspace(deleting.workspace.id.to_string())?
            .state,
        State::Removed {
            request_id: request
        }
    );
    Ok(())
}

#[test]
fn test_stale_storage_boot_cannot_publish_success_or_diagnostic() -> Result {
    let (_root, mut store, mut work, _instance) = fixture()?;
    work.attempt = AttemptId::new();
    apply(
        &mut store,
        &work,
        receipt(&work, StorageState::Ready),
        UnixMillis::now(),
    )?;
    store.block_workspace(
        work.workspace.id,
        &State::Creating,
        work.attempt,
        "stale error".into(),
        UnixMillis::now(),
    )?;
    assert_eq!(store.find_workspace("shared")?, work.workspace);
    Ok(())
}
