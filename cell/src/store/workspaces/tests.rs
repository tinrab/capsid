use super::*;

use crate::domain::{InstanceSpec, ResourceLimits};
use crate::volume::{Mount, VolumeSpec};

mod declarations;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

#[test]
fn test_restart_freezes_attached_workspaces_before_dispatch() -> Result {
    use crate::domain::{ObservedState, OperationKind};

    let mut f = Fixture::new()?;
    let value = f
        .store
        .attach_workspace("shared", f.input(Access::ReadOnly)?)?;
    assert!(f.client.startup_workspaces.is_empty());
    f.store
        .request(f.client.id, RequestId::new(), OperationKind::Stop)?;
    f.store.observe(
        f.client.id,
        f.client.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    f.store
        .request(f.client.id, RequestId::new(), OperationKind::Start)?;
    let current = f.store.get(&f.client.id.to_string())?;
    assert_ne!(current.attempt, f.client.attempt);
    assert_eq!(
        current.startup_workspaces,
        vec![cell_protocol::workspace::RequiredMount {
            attachment: value.id.to_string(),
            target: value.target,
            access: Access::ReadOnly,
        }]
    );
    f.store.detach_workspace(
        value.id,
        workspace::DetachRequest {
            request_id: RequestId::new(),
            mode: workspace::DetachMode::Revoke,
        },
    )?;
    assert_eq!(
        f.store.get(&f.client.id.to_string())?.startup_workspaces,
        current.startup_workspaces
    );
    Ok(())
}

fn spec(name: &str) -> InstanceSpec {
    InstanceSpec {
        workspaces: Vec::new(),
        name: name.into(),
        image: "image".into(),
        argv: vec!["/app/hello".into()],
        env: Default::default(),
        process: Default::default(),
        resources: ResourceLimits::default(),
        private_network: None,
        secret_environment: Default::default(),
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
    }
}

struct Fixture {
    root: tempfile::TempDir,
    store: ControllerStore,
    storage: Instance,
    client: Instance,
    workspace: Workspace,
}

impl Fixture {
    fn new() -> Result<Self> {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let volume = store.create_volume(
            RequestId::new(),
            VolumeSpec {
                name: "shared".into(),
                size_mib: 128,
                uid: 0,
                gid: 0,
                filesystem: Filesystem::Ext4Quota,
            },
        )?;
        store.observe_volume(volume.id, VolumeState::Ready)?;
        let mut storage = spec("storage");
        storage.mounts.push(Mount {
            volume: volume.id,
            target: workspace::STORAGE_TARGET.into(),
            read_only: false,
        });
        let storage = store.create(RequestId::new(), storage)?.instance;
        let client = store.create(RequestId::new(), spec("parent"))?.instance;
        let workspace = store.create_workspace(workspace::CreateRequest {
            request_id: RequestId::new(),
            name: "shared".into(),
            storage: storage.id.to_string(),
            quota: workspace::Quota {
                bytes: 64 * 1024,
                inodes: 32,
            },
        })?;
        store.observe_workspace_ready(workspace.id, storage.attempt)?;
        Ok(Self {
            root,
            store,
            storage,
            client,
            workspace,
        })
    }

    fn input(&self, access: Access) -> Result<workspace::AttachRequest> {
        Ok(workspace::AttachRequest {
            request_id: RequestId::new(),
            instance: self.client.id.to_string(),
            expected_attempt: self.client.attempt,
            target: "/workspaces/result".into(),
            access,
        })
    }

    fn mount(&mut self) -> Result<Attachment> {
        let value = self
            .store
            .attach_workspace("shared", self.input(Access::ReadWrite)?)?;
        let storage = self.storage.attempt;
        assert!(
            self.store
                .begin_workspace_grant(value.id, value.execution.id, storage)?
        );
        assert!(self.store.observe_workspace_grant(
            value.id,
            value.execution.id,
            storage,
            false
        )?);
        assert!(
            self.store
                .begin_workspace_mount(value.id, value.execution.id)?
        );
        assert!(self.store.observe_workspace_mount(
            value.id,
            value.execution.id,
            value.execution.attempt,
            MountState::Mounted,
            None
        )?);
        Ok(self.store.workspace_attachment(value.id)?)
    }
}

#[test]
fn test_guest_unmount_cannot_release_writer_admission() -> Result {
    let mut f = Fixture::new()?;
    let value = f.mount()?;
    f.store.detach_workspace(
        value.id,
        workspace::DetachRequest {
            request_id: RequestId::new(),
            mode: workspace::DetachMode::Graceful,
        },
    )?;
    f.store.observe_workspace_mount(
        value.id,
        value.execution.id,
        value.execution.attempt,
        MountState::Detached,
        None,
    )?;
    let mut next = f.input(Access::ReadWrite)?;
    next.target = "/workspaces/replacement".into();
    assert!(matches!(
        f.store.attach_workspace("shared", next.clone()),
        Err(StoreError::Busy(_))
    ));
    assert!(f.store.observe_workspace_grant(
        value.id,
        value.execution.id,
        f.storage.attempt,
        true
    )?);
    f.store.attach_workspace("shared", next)?;
    assert!(!f.store.observe_workspace_grant(
        value.id,
        value.execution.id,
        f.storage.attempt,
        false
    )?);
    Ok(())
}

#[test]
fn test_revocation_allows_replacement_while_busy_mount_still_protects_deletion() -> Result {
    let mut f = Fixture::new()?;
    let value = f.mount()?;
    let graceful = workspace::DetachRequest {
        request_id: RequestId::new(),
        mode: workspace::DetachMode::Graceful,
    };
    f.store.detach_workspace(value.id, graceful.clone())?;
    f.store.observe_workspace_mount(
        value.id,
        value.execution.id,
        value.execution.attempt,
        MountState::Busy,
        Some("open handle".into()),
    )?;
    let revoke = workspace::DetachRequest {
        request_id: RequestId::new(),
        mode: workspace::DetachMode::Revoke,
    };
    f.store.detach_workspace(value.id, revoke.clone())?;
    f.store
        .observe_workspace_grant(value.id, value.execution.id, f.storage.attempt, true)?;
    assert!(matches!(
        f.store.remove_workspace("shared", RequestId::new()),
        Err(StoreError::Busy(_))
    ));
    let mut next = f.input(Access::ReadWrite)?;
    next.target = "/workspaces/replacement".into();
    f.store.attach_workspace("shared", next)?;
    assert_eq!(
        f.store.detach_workspace(value.id, graceful)?.intent,
        f.store.detach_workspace(value.id, revoke)?.intent
    );
    Ok(())
}

#[test]
fn test_execution_recovery_replaces_grant_and_rejects_old_observations() -> Result {
    let mut f = Fixture::new()?;
    let input = f.input(Access::ReadWrite)?;
    let value = f.store.attach_workspace("shared", input.clone())?;
    let previous = value.execution.id;
    let storage = f.storage.attempt;
    f.store.begin_workspace_grant(value.id, previous, storage)?;
    f.store
        .observe_workspace_grant(value.id, previous, storage, false)?;
    f.store.begin_workspace_mount(value.id, previous)?;
    f.store.observe_workspace_mount(
        value.id,
        previous,
        value.execution.attempt,
        MountState::Mounted,
        None,
    )?;
    let attempt = AttemptId::new();
    assert!(
        !f.store
            .renew_workspace_execution(value.id, previous, attempt)?
    );
    f.store.begin_workspace_revocation(value.id, previous)?;
    f.store
        .observe_workspace_grant(value.id, previous, storage, true)?;
    f.store.observe_workspace_mount(
        value.id,
        previous,
        value.execution.attempt,
        MountState::Detached,
        None,
    )?;
    let mut client = f.client.clone();
    client.attempt = attempt;
    f.store.connection.execute(
        "UPDATE instances SET record=?1 WHERE id=?2",
        params![serde_json::to_string(&client)?, client.id.to_string()],
    )?;
    assert!(
        f.store
            .renew_workspace_execution(value.id, previous, attempt)?
    );
    let renewed = f.store.workspace_attachment(value.id)?;
    assert_ne!(renewed.execution.id, previous);
    assert_eq!(renewed.execution.generation, 2);
    assert!(
        !f.store
            .observe_workspace_grant(value.id, previous, storage, true)?
    );
    assert!(!f.store.observe_workspace_mount(
        value.id,
        previous,
        value.execution.attempt,
        MountState::Detached,
        None
    )?);
    assert_eq!(f.store.attach_workspace("shared", input)?.id, value.id);
    Ok(())
}

#[test]
fn test_create_and_remove_replay_survive_reopen_and_name_reuse() -> Result {
    let mut f = Fixture::new()?;
    let input = workspace::CreateRequest {
        request_id: f.workspace.creation_request,
        name: "shared".into(),
        storage: f.storage.id.to_string(),
        quota: f.workspace.quota,
    };
    let request = RequestId::new();
    f.store.remove_workspace("shared", request)?;
    f.store
        .observe_workspace_removed(f.workspace.id, request, f.storage.attempt)?;
    let mut replacement = input.clone();
    replacement.request_id = RequestId::new();
    let replacement = f.store.create_workspace(replacement)?;
    assert_ne!(replacement.id, f.workspace.id);
    assert_ne!(replacement.uid, f.workspace.uid);
    let path = f.root.path().join("controller.db");
    drop(f.store);
    let mut store = ControllerStore::open(&path)?;
    assert_eq!(store.create_workspace(input)?.id, f.workspace.id);
    assert_eq!(
        store.remove_workspace("shared", request)?.id,
        f.workspace.id
    );
    assert!(!store.observe_workspace_ready(f.workspace.id, f.storage.attempt)?);
    Ok(())
}

#[test]
fn test_quota_rejection_rolls_back_uid_and_name_reservations() -> Result {
    let mut f = Fixture::new()?;
    let make = |name: &str, bytes| workspace::CreateRequest {
        request_id: RequestId::new(),
        name: name.into(),
        storage: f.storage.id.to_string(),
        quota: workspace::Quota { bytes, inodes: 32 },
    };
    let first = f.store.create_workspace(make("large", 64 * 1024 * 1024))?;
    assert!(matches!(
        f.store.create_workspace(make("another", 64 * 1024 * 1024)),
        Err(StoreError::Busy(_))
    ));
    let next = f.store.create_workspace(make("another", 64 * 1024))?;
    assert_eq!(next.uid, first.uid + 1);
    Ok(())
}

#[test]
fn test_full_history_keeps_detach_and_removal_available() -> Result {
    let mut f = Fixture::new()?;
    let value = f
        .store
        .attach_workspace("shared", f.input(Access::ReadWrite)?)?;
    let tx = f
        .store
        .connection
        .transaction_with_behavior(TransactionBehavior::Immediate)?;
    let record = serde_json::to_string(&Receipt::Remove {
        target: "retained".into(),
        workspace: f.workspace.id,
    })?;
    for _ in 2..workspace::MAX_NEW_REQUESTS {
        tx.execute(
            "INSERT INTO requests(kind,request,record) VALUES('workspace',?1,?2)",
            params![RequestId::new().to_string(), record],
        )?;
    }
    tx.commit()?;
    let mut next = f.input(Access::ReadOnly)?;
    next.target = "/workspaces/another".into();
    assert!(matches!(
        f.store.attach_workspace("shared", next),
        Err(StoreError::Busy(_))
    ));
    f.store.detach_workspace(
        value.id,
        workspace::DetachRequest {
            request_id: RequestId::new(),
            mode: workspace::DetachMode::Revoke,
        },
    )?;
    assert!(!f.store.workspace_attachment(value.id)?.protects_files());
    f.store.remove_workspace("shared", RequestId::new())?;
    Ok(())
}

#[test]
fn test_concurrent_writers_share_one_transactional_reservation() -> Result {
    use std::sync::{Arc, Barrier};
    let f = Fixture::new()?;
    let path = f.root.path().join("controller.db");
    let input = f.input(Access::ReadWrite)?;
    drop(f.store);
    let barrier = Arc::new(Barrier::new(2));
    let threads: Vec<_> = (0..2)
        .map(|index| {
            let barrier = Arc::clone(&barrier);
            let path = path.clone();
            let mut input = input.clone();
            input.request_id = RequestId::new();
            input.target = format!("/workspaces/writer-{index}");
            std::thread::spawn(move || -> std::result::Result<bool, String> {
                let mut store = ControllerStore::open(&path).map_err(|e| e.to_string())?;
                barrier.wait();
                match store.attach_workspace("shared", input) {
                    Ok(_) => Ok(true),
                    Err(StoreError::Busy(_)) => Ok(false),
                    Err(error) => Err(error.to_string()),
                }
            })
        })
        .collect();
    let mut accepted = 0;
    for thread in threads {
        accepted += usize::from(
            thread
                .join()
                .map_err(|_| std::io::Error::other("writer test panicked"))?
                .map_err(std::io::Error::other)?,
        );
    }
    assert_eq!(accepted, 1);
    Ok(())
}

#[test]
fn test_backing_volume_prevents_competing_storage_and_preserves_uid_lineage() -> Result {
    let mut f = Fixture::new()?;
    let mut replacement = f.storage.spec.clone();
    replacement.name = "replacement".into();
    let replacement = f.store.create(RequestId::new(), replacement)?.instance;
    let input = workspace::CreateRequest {
        request_id: RequestId::new(),
        name: "other".into(),
        storage: replacement.id.to_string(),
        quota: f.workspace.quota,
    };
    assert!(f.store.create_workspace(input.clone()).is_err());
    let request = RequestId::new();
    f.store.remove_workspace("shared", request)?;
    f.store
        .observe_workspace_removed(f.workspace.id, request, f.storage.attempt)?;
    let created = f.store.create_workspace(input)?;
    assert!(created.uid > f.workspace.uid);
    Ok(())
}

#[test]
fn test_storage_removal_protects_workspaces_and_client_removal_preserves_files() -> Result {
    use crate::domain::{ObservedState, OperationKind};
    let mut f = Fixture::new()?;
    let binding = f.mount()?;
    f.store.observe(
        f.storage.id,
        f.storage.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    assert!(matches!(
        f.store
            .request(f.storage.id, RequestId::new(), OperationKind::Remove),
        Err(StoreError::Busy(_))
    ));
    assert!(
        f.store
            .remove_volume(&f.workspace.volume.to_string(), RequestId::new())
            .is_err()
    );
    f.store.observe(
        f.client.id,
        f.client.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    f.store
        .request(f.client.id, RequestId::new(), OperationKind::Remove)?;
    let binding = f.store.workspace_attachment(binding.id)?;
    assert!(matches!(
        binding.intent,
        Intent::Detached {
            mode: workspace::DetachMode::Revoke,
            ..
        }
    ));
    assert!(matches!(binding.execution.grant, Grant::Revoking { .. }));
    assert_eq!(f.store.workspace("shared")?.state, State::Ready);
    Ok(())
}

#[test]
fn test_authority_recovers_workspace_and_writer_ownership_after_database_loss() -> Result {
    let mut f = Fixture::new()?;
    let binding = f.mount()?;
    let path = f.root.path().join("controller.db");
    drop(f.store);
    std::fs::remove_file(&path)?;
    let store = ControllerStore::open(&path)?;
    assert_eq!(store.workspace("shared")?.id, f.workspace.id);
    assert_eq!(store.workspace_attachment(binding.id)?, binding);
    Ok(())
}

#[test]
fn test_dormant_writer_recovery_cannot_take_another_execution_reservation() -> Result {
    let mut f = Fixture::new()?;
    let old = f.mount()?;
    f.store
        .begin_workspace_revocation(old.id, old.execution.id)?;
    f.store
        .observe_workspace_grant(old.id, old.execution.id, f.storage.attempt, true)?;
    f.store.observe_workspace_mount(
        old.id,
        old.execution.id,
        old.execution.attempt,
        MountState::Detached,
        None,
    )?;
    let mut next = f.input(Access::ReadWrite)?;
    next.target = "/workspaces/replacement".into();
    let next = f.store.attach_workspace("shared", next)?;
    assert!(
        !f.store
            .renew_workspace_execution(old.id, old.execution.id, f.client.attempt)?
    );
    assert_eq!(
        f.store.workspace_attachment(next.id)?.execution.grant,
        Grant::Reserved
    );
    Ok(())
}

#[test]
fn test_vm_termination_detaches_client_but_does_not_release_storage_authority() -> Result {
    let mut f = Fixture::new()?;
    let value = f.mount()?;
    f.store
        .observe_workspace_termination(f.client.id, AttemptId::new())?;
    assert_eq!(f.store.workspace_attachment(value.id)?, value);
    f.store
        .observe_workspace_termination(f.client.id, value.execution.attempt)?;
    let pending = f.store.workspace_attachment(value.id)?;
    assert_eq!(pending.execution.mount, MountState::Detached);
    assert_eq!(
        pending.execution.grant,
        Grant::Revoking {
            storage_attempt: f.storage.attempt
        }
    );
    assert!(
        f.store
            .attach_workspace("shared", f.input(Access::ReadWrite)?)
            .is_err()
    );
    f.store
        .observe_workspace_termination(f.storage.id, f.storage.attempt)?;
    assert_eq!(
        f.store.workspace_attachment(value.id)?.execution.grant,
        Grant::Revoked
    );
    Ok(())
}

#[test]
fn test_checkpoint_rejects_detached_workspace_with_unreleased_mount() -> Result {
    let mut f = Fixture::new()?;
    let value = f.mount()?;
    f.store.observe(
        f.client.id,
        f.client.attempt,
        crate::domain::ObservedState::Running {
            application_ready: true,
            readiness: None,
        },
    )?;
    f.store.detach_workspace(
        value.id,
        workspace::DetachRequest {
            request_id: RequestId::new(),
            mode: workspace::DetachMode::Revoke,
        },
    )?;
    f.store
        .observe_workspace_termination(f.storage.id, f.storage.attempt)?;
    assert!(startup_mounts(&f.store.connection, f.client.id)?.is_empty());
    let error = f
        .store
        .create_checkpoint(&crate::checkpoint::CreateRequest {
            request_id: RequestId::new(),
            instance: f.client.id.to_string(),
            name: None,
        })
        .err()
        .ok_or("unreleased mount must prevent checkpoint acceptance")?;
    assert!(error.to_string().contains("cleanup"));
    assert!(f.store.checkpoints()?.is_empty());
    assert_eq!(f.store.get("parent")?.desired, DesiredState::Running);
    Ok(())
}

#[test]
fn test_storage_termination_revokes_grant_without_claiming_live_guest_unmount() -> Result {
    let mut f = Fixture::new()?;
    let value = f.mount()?;
    f.store
        .observe_workspace_termination(f.storage.id, f.storage.attempt)?;
    let revoked = f.store.workspace_attachment(value.id)?;
    assert_eq!(revoked.execution.grant, Grant::Revoked);
    assert_eq!(revoked.execution.mount, MountState::Mounted);
    assert!(revoked.protects_files());
    assert!(
        f.store
            .remove_workspace("shared", RequestId::new())
            .is_err()
    );
    Ok(())
}

#[test]
fn test_endpoint_cleanup_pins_attempts_until_actual_release() -> Result {
    let mut f = Fixture::new()?;
    let value = f.mount()?;
    assert!(references_attempt(&f.store.connection, f.client.attempt)?);
    assert!(references_attempt(&f.store.connection, f.storage.attempt)?);
    f.store
        .observe_workspace_termination(f.client.id, f.client.attempt)?;
    assert!(!references_attempt(&f.store.connection, f.client.attempt)?);
    assert!(references_attempt(&f.store.connection, f.storage.attempt)?);
    f.store
        .observe_workspace_termination(f.storage.id, f.storage.attempt)?;
    assert!(!references_attempt(&f.store.connection, f.storage.attempt)?);
    assert_eq!(
        f.store.workspace_attachment(value.id)?.execution.mount,
        MountState::Detached
    );
    Ok(())
}

#[test]
fn test_data_admission_rejects_foreign_source_grant_and_attempt() -> Result {
    use crate::domain::ObservedState;
    use crate::workspace::data::{self, Source};
    let mut f = Fixture::new()?;
    let mount = f.mount()?;
    for instance in [&f.client, &f.storage] {
        f.store.observe(
            instance.id,
            instance.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
            },
        )?;
    }
    let source = Source {
        instance: f.client.id,
        attempt: f.client.attempt,
        attachment: mount.id,
        grant: mount.execution.id,
    };
    assert!(data::authorize(&f.store, source, None, true).is_ok());
    assert!(data::authorize(&f.store, source, Some(crate::domain::NodeId::new()), true).is_err());
    for forged in [
        Source {
            grant: WorkspaceGrantId::new(),
            ..source
        },
        Source {
            attempt: AttemptId::new(),
            ..source
        },
        Source {
            instance: f.storage.id,
            ..source
        },
    ] {
        assert!(data::authorize(&f.store, forged, None, true).is_err());
    }
    f.store
        .begin_workspace_revocation(mount.id, mount.execution.id)?;
    assert!(data::authorize(&f.store, source, None, true).is_err());
    Ok(())
}

#[test]
fn test_data_stream_survives_unknown_client_observation_but_new_admission_waits() -> Result {
    use crate::domain::ObservedState;
    use crate::workspace::data::{self, Source};
    let mut f = Fixture::new()?;
    let mount = f.mount()?;
    for instance in [&f.client, &f.storage] {
        f.store.observe(
            instance.id,
            instance.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
            },
        )?;
    }
    let source = Source {
        instance: f.client.id,
        attempt: f.client.attempt,
        attachment: mount.id,
        grant: mount.execution.id,
    };
    f.store.observe(
        f.client.id,
        f.client.attempt,
        ObservedState::Unknown {
            reason: "control partition".into(),
        },
    )?;
    assert!(data::authorize(&f.store, source, None, false).is_ok());
    assert!(data::authorize(&f.store, source, None, true).is_err());
    f.store.request(
        f.client.id,
        RequestId::new(),
        crate::domain::OperationKind::Stop,
    )?;
    assert!(data::authorize(&f.store, source, None, false).is_err());
    Ok(())
}
