use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    Instance, InstanceSpec, RequestId, Runtime, Standby, Valid, VolumeMount,
    volume::{self, Filesystem},
    workspace::{CreateRequest, Quota, STORAGE_TARGET},
};
use capsid_store::testing::{self, new_instance, node, valid_name};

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
    )?;
    store.observe_volume(volume.id, volume::State::Ready)?;
    let instance = store
        .create_instance(new_instance(
            RequestId::new(),
            InstanceSpec {
                datasets: Vec::new(),
                tags: Default::default(),
                image_mib: 0,
                lifetime_ms: None,
                sleep_after_ms: None,
                standby: Standby::None,
                standby_every_ms: None,
                bundles: Vec::new(),
                runtime: Runtime::Firecracker,
                workspaces: Vec::new(),
                name: valid_name("storage"),
                image: testing::image_id('0'),
                argv: vec!["/bin/capsid-workspace".into()],
                environment: Default::default(),
                process: Default::default(),
                resources: Default::default(),
                private_network: None,
                secrets: Default::default(),
                ledgers: Default::default(),
                buckets: Default::default(),
                kms: Default::default(),
                ca: Default::default(),
                children: None,
                restart: Default::default(),
                auto_remove: false,
                mounts: vec![VolumeMount {
                    volume: volume.id,
                    target: STORAGE_TARGET.into(),
                    read_only: false,
                }],
                egress: Default::default(),
                published_ports: Vec::new(),
                exposed_ports: Vec::new(),
                events: Default::default(),
                functions: Default::default(),
                durables: Default::default(),
                identity: Default::default(),
                placement: Default::default(),
                priority: Default::default(),
                preemptible: false,
            },
        ))?
        .instance;
    let workspace = store.create_workspace(CreateRequest {
        request_id: RequestId::new(),
        name: valid_name("shared"),
        storage: instance.id.to_string(),
        quota: Quota {
            bytes: 65536,
            inodes: 16,
        },
    })?;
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
    assert!(apply(&mut store, &work, incorrect).is_err());
    assert_eq!(store.find_workspace("shared")?.state, State::Creating);
    apply(&mut store, &work, receipt(&work, StorageState::Ready))?;
    assert_eq!(store.find_workspace("shared")?.state, State::Ready);
    Ok(())
}

#[test]
fn test_delayed_creation_receipt_cannot_reverse_removal() -> Result {
    let (_root, mut store, work, _instance) = fixture()?;
    let request = RequestId::new();
    store.remove_workspace("shared", request)?;
    apply(&mut store, &work, receipt(&work, StorageState::Ready))?;
    assert_eq!(
        store.find_workspace("shared")?.state,
        State::Deleting { request }
    );
    let deleting = Work {
        workspace: store.find_workspace("shared")?,
        ..work
    };
    apply(
        &mut store,
        &deleting,
        receipt(&deleting, StorageState::Removed),
    )?;
    assert_eq!(
        store
            .find_workspace(deleting.workspace.id.to_string())?
            .state,
        State::Removed { request }
    );
    Ok(())
}

#[test]
fn test_stale_storage_boot_cannot_publish_success_or_diagnostic() -> Result {
    let (_root, mut store, mut work, _instance) = fixture()?;
    work.attempt = AttemptId::new();
    apply(&mut store, &work, receipt(&work, StorageState::Ready))?;
    store.block_workspace(
        work.workspace.id,
        &State::Creating,
        work.attempt,
        "stale error".into(),
    )?;
    assert_eq!(store.find_workspace("shared")?, work.workspace);
    Ok(())
}
