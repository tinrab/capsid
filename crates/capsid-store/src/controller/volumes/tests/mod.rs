mod catalog;

use std::num::NonZeroU64;

use capsid_authority::Authority;
use capsid_core::{Category, testing::Result};
use capsid_database::records;
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{
    ClusterId, InstanceSpec, ProjectId, RequestId, Runtime, Valid,
    cluster::WorkerSession,
    relocation,
    time::UnixMillis,
    volume::{
        self, GrowRequest, Source, Spec, State,
        backup::{self},
        remote::Snapshot,
    },
};
use capsid_worker_journal::WorkerJournal;

use crate::{
    ControllerStore,
    controller::volumes::*,
    testing::{backup_content, enrolled_journal, keyring, new_instance, spec, valid_name},
};

const NOW: UnixMillis = UnixMillis::from_ms(10);

struct Fixture {
    root: tempfile::TempDir,

    source: ControllerStore,

    worker: WorkerJournal,

    session: WorkerSession,

    cluster: ClusterId,

    volume: Volume,
}

impl Fixture {
    fn create() -> Result<Self> {
        let root = tempfile::tempdir()?;
        let state = StateRoot::new(root.path());
        let mut source = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
        let (worker, session) = enrolled_journal(&state.worker_db())?;
        let cluster = session.cluster;
        let volume = source.create_volume(
            RequestId::new(),
            Valid::create(Spec {
                runtime: Default::default(),
                filesystem: volume::Filesystem::Ext4,
                name: valid_name("data"),
                size_mib: 32,
                uid: 0,
                gid: 0,
            })?,
            session.node,
            UnixMillis::now(),
        )?;
        Ok(Self {
            root,
            source,
            worker,
            session,
            cluster,
            volume,
        })
    }

    fn snapshot(&self) -> capsid_database::Result<Snapshot> {
        self.source.volume_snapshot(self.cluster, self.session.node)
    }
}

#[test]
fn test_worker_facts_require_current_catalogue_and_ready_storage_cannot_be_rewound() -> Result {
    let mut f = Fixture::create()?;
    let creating = f.snapshot()?;
    f.worker.accept_volumes(f.session, &creating)?;
    f.worker.observe_worker_volume(f.volume.id, State::Ready)?;
    f.source
        .observe_volumes(&creating, &f.worker.volume_report()?, UnixMillis::now())?;
    assert_eq!(f.source.find_volume("data")?.state, State::Ready);
    let ready = f.snapshot()?;
    f.worker.accept_volumes(f.session, &ready)?;
    assert!(f.worker.accept_volumes(f.session, &creating).is_err());
    let mut omitted = ready.clone();
    omitted.volumes.clear();
    assert!(f.worker.accept_volumes(f.session, &omitted).is_err());
    let mut foreign = ready.clone();
    foreign.node = NodeId::new();
    assert!(f.worker.accept_volumes(f.session, &foreign).is_err());
    let mut stale = f.session;
    stale.controller_epoch = NonZeroU64::new(2).ok_or("epoch")?;
    assert!(f.worker.accept_volumes(stale, &ready).is_err());
    let reopened = WorkerJournal::open(&StateRoot::new(f.root.path()).worker_db())?;
    assert_eq!(reopened.list_worker_volumes()?[0].state, State::Ready);
    Ok(())
}

#[test]
fn test_removal_receipts_survive_name_reuse_and_stale_ready_facts_cannot_resurrect_storage()
-> Result {
    let mut f = Fixture::create()?;
    let creating = f.snapshot()?;
    f.worker.accept_volumes(f.session, &creating)?;
    f.worker.observe_worker_volume(f.volume.id, State::Ready)?;
    let stale = f.worker.volume_report()?;
    f.source
        .observe_volumes(&creating, &stale, UnixMillis::now())?;
    f.source
        .remove_volume("data", RequestId::new(), UnixMillis::now())?;
    let deleting = f.snapshot()?;
    f.source
        .observe_volumes(&deleting, &stale, UnixMillis::now())?;
    assert_eq!(f.source.find_volume("data")?.state, State::Deleting);
    f.worker.accept_volumes(f.session, &deleting)?;
    f.worker
        .observe_worker_volume(f.volume.id, State::Removed)?;
    f.source
        .observe_volumes(&deleting, &f.worker.volume_report()?, UnixMillis::now())?;
    let removed = f.snapshot()?;
    f.worker.accept_volumes(f.session, &removed)?;
    let next = f.source.create_volume(
        RequestId::new(),
        Valid::create(f.volume.spec.clone())?,
        f.session.node,
        UnixMillis::now(),
    )?;
    assert_ne!(next.id, f.volume.id);
    f.worker.accept_volumes(f.session, &f.snapshot()?)?;
    let rows = f.worker.list_worker_volumes()?;
    assert!(
        rows.iter()
            .any(|v| v.id == f.volume.id && v.state == State::Removed)
    );
    assert!(
        rows.iter()
            .any(|v| v.id == next.id && v.state == State::Creating)
    );
    assert!(f.worker.accept_volumes(f.session, &creating).is_err());
    Ok(())
}

#[test]
fn test_lost_projection_and_ready_volume_without_history_fail_before_reprovisioning() -> Result {
    let mut f = Fixture::create()?;
    let mut snapshot = f.snapshot()?;
    snapshot.volumes[0].state = State::Ready;
    assert!(f.worker.accept_volumes(f.session, &snapshot).is_err());
    assert_eq!(f.worker.list_worker_volumes()?, []);
    f.worker.accept_volumes(f.session, &f.snapshot()?)?;
    f.worker
        .connection
        .execute("DELETE FROM worker_volumes", [])?;
    assert!(WorkerJournal::open(&StateRoot::new(f.root.path()).worker_db()).is_err());
    Ok(())
}

#[test]
fn test_a_moved_volume_hands_its_name_to_an_import_and_the_old_worker_exports_it() -> Result {
    let mut f = Fixture::create()?;
    let creating = f.snapshot()?;
    f.worker.accept_volumes(f.session, &creating)?;
    f.worker.observe_worker_volume(f.volume.id, State::Ready)?;
    f.source
        .observe_volumes(&creating, &f.worker.volume_report()?, UnixMillis::now())?;
    let target = NodeId::new();
    let request = relocation::MoveRequest {
        request_id: RequestId::new(),
        node: Some(target),
        force: false,
    };
    let new = f
        .source
        .move_volume("data", &request, target, UnixMillis::now())?;
    assert_eq!(
        f.source
            .move_volume("data", &request, target, UnixMillis::now())?
            .id,
        new.id
    );
    assert_eq!(new.source, Some(Source::Volume { id: f.volume.id }));
    assert_eq!(f.source.find_volume("data")?.id, new.id);
    assert_eq!(
        f.source
            .move_volume(f.volume.id, &request, target, UnixMillis::now())?
            .id,
        new.id
    );
    let elsewhere = relocation::MoveRequest {
        node: Some(NodeId::new()),
        ..request
    };
    assert!(
        f.source
            .move_volume("data", &elsewhere, target, UnixMillis::now())
            .is_err()
    );

    let moving = f.snapshot()?;
    f.worker.accept_volumes(f.session, &moving)?;
    assert_eq!(f.worker.list_volume_exports()?.len(), 1);
    assert!(f.source.volume_import(f.volume.id, NodeId::new()).is_err());
    assert_eq!(f.source.volume_import(f.volume.id, target)?.id, f.volume.id);
    f.source
        .finish_volume_export(f.volume.id, UnixMillis::now())?;
    assert_eq!(f.source.advance_volume_moves(UnixMillis::now())?, []);

    f.source
        .observe_volume(new.id, State::Ready, UnixMillis::now())?;
    assert_eq!(f.source.advance_volume_moves(UnixMillis::now())?, []);
    assert_eq!(f.source.find_volume(f.volume.id)?.state, State::Deleting);
    f.source
        .observe_volume(f.volume.id, State::Removed, UnixMillis::now())?;
    let finished = f.source.advance_volume_moves(UnixMillis::now())?;
    assert_eq!(finished.len(), 1);
    assert_eq!(f.source.advance_volume_moves(UnixMillis::now())?, []);
    assert_eq!(f.source.find_volume("data")?.id, new.id);
    Ok(())
}

#[test]
fn test_a_failed_import_gives_the_old_volume_its_name_back() -> Result {
    let mut f = Fixture::create()?;
    let creating = f.snapshot()?;
    f.worker.accept_volumes(f.session, &creating)?;
    f.worker.observe_worker_volume(f.volume.id, State::Ready)?;
    f.source
        .observe_volumes(&creating, &f.worker.volume_report()?, UnixMillis::now())?;
    let target = NodeId::new();
    let new = f.source.move_volume(
        "data",
        &relocation::MoveRequest {
            request_id: RequestId::new(),
            node: Some(target),
            force: false,
        },
        target,
        UnixMillis::now(),
    )?;
    f.source.observe_volume(
        new.id,
        State::Failed {
            reason: "manifest mismatch".into(),
        },
        UnixMillis::now(),
    )?;
    assert_eq!(f.source.advance_volume_moves(UnixMillis::now())?, []);
    assert_eq!(f.source.find_volume(new.id)?.state, State::Deleting);
    f.source
        .observe_volume(new.id, State::Removed, UnixMillis::now())?;
    assert_eq!(f.source.advance_volume_moves(UnixMillis::now())?.len(), 1);
    let back = f.source.find_volume("data")?;
    assert_eq!(back.id, f.volume.id);
    assert_eq!(back.state, State::Ready);
    assert_eq!(back.move_error.as_deref(), Some("manifest mismatch"));
    assert!(references::movable(&f.source.connection, &back, None)?);
    Ok(())
}

fn ready(f: &mut Fixture) -> Result {
    let creating = f.snapshot()?;
    f.worker.accept_volumes(f.session, &creating)?;
    f.worker.observe_worker_volume(f.volume.id, State::Ready)?;
    f.source
        .observe_volumes(&creating, &f.worker.volume_report()?, UnixMillis::now())?;
    Ok(())
}

#[test]
fn test_a_backup_reaches_the_worker_through_its_catalogue_and_replays_by_request() -> Result {
    let mut f = Fixture::create()?;
    let request = backup::CreateRequest {
        request_id: RequestId::new(),
        name: Some("first".into()),
    };
    assert!(
        f.source
            .create_backup("data", &request, UnixMillis::from_ms(1))
            .is_err()
    );
    ready(&mut f)?;
    let created = f
        .source
        .create_backup("data", &request, UnixMillis::from_ms(1))?;
    assert_eq!(
        f.source
            .create_backup("data", &request, UnixMillis::from_ms(2))?
            .id,
        created.id
    );
    assert_eq!(f.source.find_volume("data")?.backup, Some(created.id));
    let busy = backup::CreateRequest {
        request_id: RequestId::new(),
        name: None,
    };
    assert!(
        f.source
            .create_backup("data", &busy, UnixMillis::from_ms(3))
            .is_err()
    );

    f.worker.accept_volumes(f.session, &f.snapshot()?)?;
    let pending = f.worker.list_volume_backups()?;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].backup, Some(created.id));

    f.source
        .finish_backup(created.id, backup_content(), UnixMillis::from_ms(5))?;
    let taken = f.source.find_backup("first")?;
    assert_eq!(taken.state, backup::State::Ready);
    assert_eq!(taken.taken_at, Some(UnixMillis::from_ms(5)));
    assert_eq!(f.source.find_volume("data")?.backup, None);
    f.worker.accept_volumes(f.session, &f.snapshot()?)?;
    assert_eq!(f.worker.list_volume_backups()?, []);

    let removal = RequestId::new();
    f.source
        .remove_backup("first", removal, UnixMillis::now())?;
    assert_eq!(
        f.source
            .remove_backup("first", removal, UnixMillis::now())?
            .id,
        created.id
    );
    assert_eq!(f.source.list_backups(Some(f.volume.id))?, []);
    Ok(())
}

#[test]
fn test_a_restore_fills_a_new_volume_that_takes_the_name() -> Result {
    let mut f = Fixture::create()?;
    ready(&mut f)?;
    let taken = f.source.create_backup(
        "data",
        &backup::CreateRequest {
            request_id: RequestId::new(),
            name: Some("nightly".into()),
        },
        UnixMillis::from_ms(1),
    )?;
    let request = backup::RestoreRequest {
        request_id: RequestId::new(),
        backup: "nightly".into(),
        node: None,
        size_mib: None,
    };
    assert!(
        f.source
            .restore_volume("data", &request, f.session.node, None, UnixMillis::now())
            .is_err()
    );
    f.source
        .finish_backup(taken.id, backup_content(), UnixMillis::from_ms(2))?;

    let copy = f.source.create_volume(
        RequestId::new(),
        VolumeInput {
            backup: Some(taken.id),
            ..VolumeInput::from(Valid::create(Spec {
                name: valid_name("copy"),
                ..f.volume.spec.clone()
            })?)
        },
        f.session.node,
        UnixMillis::now(),
    )?;
    assert_eq!(
        copy.source,
        Some(Source::Backup {
            id: taken.id,
            manifest: backup_content().manifest
        })
    );
    assert_eq!(
        f.source.backup_import(copy.id, f.session.node)?.id,
        taken.id
    );
    assert!(f.source.backup_import(copy.id, NodeId::new()).is_err());
    assert!(
        f.source
            .remove_backup("nightly", RequestId::new(), UnixMillis::now())
            .is_err()
    );

    let new = f
        .source
        .restore_volume("data", &request, f.session.node, None, UnixMillis::now())?;
    assert_eq!(
        f.source
            .restore_volume(
                f.volume.id,
                &request,
                f.session.node,
                None,
                UnixMillis::now()
            )?
            .id,
        new.id
    );
    let other = backup::RestoreRequest {
        backup: "weekly".into(),
        ..request
    };
    assert!(
        f.source
            .restore_volume("data", &other, f.session.node, None, UnixMillis::now())
            .is_err()
    );
    assert_eq!(f.source.find_volume("data")?.id, new.id);
    f.source
        .observe_volume(new.id, State::Ready, UnixMillis::now())?;
    assert_eq!(f.source.advance_volume_moves(UnixMillis::now())?, []);
    assert_eq!(f.source.find_volume(f.volume.id)?.state, State::Deleting);
    f.source
        .observe_volume(f.volume.id, State::Removed, UnixMillis::now())?;
    assert_eq!(f.source.advance_volume_moves(UnixMillis::now())?.len(), 1);
    assert_eq!(f.source.find_volume("data")?.id, new.id);
    // The backups follow the name to the new allocation.
    assert_eq!(f.source.find_backup("nightly")?.volume, new.id);
    assert_eq!(f.source.list_backups(Some(new.id))?.len(), 1);
    Ok(())
}

#[test]
fn test_a_volume_grows_on_its_worker_and_keeps_its_size_when_an_older_backup_fills_it() -> Result {
    let mut f = Fixture::create()?;
    ready(&mut f)?;
    let taken = f.source.create_backup(
        "data",
        &backup::CreateRequest {
            request_id: RequestId::new(),
            name: Some("small".into()),
        },
        UnixMillis::from_ms(1),
    )?;
    f.source
        .finish_backup(taken.id, backup_content(), UnixMillis::from_ms(2))?;
    let pending = f.source.create_backup(
        "data",
        &backup::CreateRequest {
            request_id: RequestId::new(),
            name: Some("large".into()),
        },
        UnixMillis::from_ms(3),
    )?;

    let to = |size_mib| {
        Valid::create(GrowRequest {
            request_id: RequestId::new(),
            size_mib,
        })
    };
    let grown = f.source.grow_volume("data", to(96)?, NOW)?;
    let growing = Some(volume::Growth {
        from_mib: 32,
        error: None,
    });
    assert_eq!((grown.spec.size_mib, &grown.growing), (96, &growing));
    assert!(f.source.grow_volume("data", to(64)?, NOW).is_err());
    let reserved = reservations(&f.source.connection, f.session.node)?;
    assert_eq!(reserved.disk_bytes, mib(64));

    // What the worker said before it heard of the new size changes nothing.
    let stale = f.worker.volume_report()?;
    let current = f.snapshot()?;
    f.source.observe_volumes(&current, &stale, NOW)?;
    assert_eq!(f.source.find_volume("data")?.growing, growing);

    f.worker.accept_volumes(f.session, &current)?;
    assert_eq!(f.worker.list_worker_volumes()?[0].growing, growing);
    f.worker.observe_volume_growth(f.volume.id, None)?;
    f.source
        .observe_volumes(&current, &f.worker.volume_report()?, NOW)?;
    assert_eq!(f.source.find_volume("data")?.growing, None);

    // The backup that waited was cut from the larger file.
    let content = backup::Content {
        bytes: mib(96),
        ..backup_content()
    };
    f.source.finish_backup(pending.id, content, NOW)?;
    assert_eq!(f.source.find_backup("large")?.spec.size_mib, 96);

    let request = backup::RestoreRequest {
        request_id: RequestId::new(),
        backup: "small".into(),
        node: None,
        size_mib: None,
    };
    let restored = f
        .source
        .restore_volume("data", &request, f.session.node, None, NOW)?;
    assert_eq!(restored.spec.size_mib, 96);
    Ok(())
}

fn named_key(
    store: &ControllerStore,
    sql: &str,
    id: impl rusqlite::ToSql,
) -> Result<Option<String>> {
    Ok(records::value::<Option<String>>(&store.connection, sql, [id])?.flatten())
}

#[test]
fn test_a_volume_key_is_made_once_and_every_copy_of_the_data_names_it() -> Result {
    let mut f = Fixture::create()?;
    ready(&mut f)?;
    let none = Keyring::default();
    let volume = f.source.find_volume("data")?;
    let key = f.source.key_of(&none, &volume)?;
    assert_eq!(f.source.key_of(&none, &volume)?.expose(), key.expose());
    // Without a keyring it is kept plain until one exists.
    assert_eq!(f.source.keyring_status(&none)?.volume_keys_to_rewrap, 1);

    let taken = f.source.create_backup(
        "data",
        &backup::CreateRequest {
            request_id: RequestId::new(),
            name: Some("nightly".into()),
        },
        UnixMillis::from_ms(1),
    )?;
    f.source
        .finish_backup(taken.id, backup_content(), UnixMillis::from_ms(2))?;
    let named = named_key(
        &f.source,
        "SELECT key FROM volumes WHERE id = ?1",
        volume.id,
    )?;
    assert!(named.is_some());
    assert_eq!(
        named_key(
            &f.source,
            "SELECT key FROM volume_backups WHERE id = ?1",
            taken.id
        )?,
        named
    );
    let copy = f.source.create_volume(
        RequestId::new(),
        VolumeInput {
            backup: Some(taken.id),
            ..VolumeInput::from(Valid::create(Spec {
                name: valid_name("copy"),
                ..f.volume.spec.clone()
            })?)
        },
        f.session.node,
        UnixMillis::now(),
    )?;
    assert_eq!(f.source.key_of(&none, &copy)?.expose(), key.expose());

    let target = NodeId::new();
    let moved = f.source.move_volume(
        "data",
        &relocation::MoveRequest {
            request_id: RequestId::new(),
            node: Some(target),
            force: false,
        },
        target,
        UnixMillis::now(),
    )?;
    assert_eq!(f.source.key_of(&none, &moved)?.expose(), key.expose());
    assert_eq!(f.source.keyring_status(&none)?.volume_keys_to_rewrap, 1);
    Ok(())
}

#[test]
fn test_a_volume_key_is_sealed_once_a_keyring_exists_and_swept_when_nothing_names_it() -> Result {
    let mut f = Fixture::create()?;
    let volume = f.source.find_volume("data")?;
    let key = f.source.key_of(&Keyring::default(), &volume)?;
    let unsealed = keyring(&mut f.source)?;
    assert_eq!(f.source.keyring_status(&unsealed)?.volume_keys_to_rewrap, 1);
    f.source.rewrap_keyring(&unsealed.root()?)?;
    assert_eq!(f.source.keyring_status(&unsealed)?.volume_keys_to_rewrap, 0);
    assert_eq!(f.source.key_of(&unsealed, &volume)?.expose(), key.expose());
    assert!(f.source.key_of(&Keyring::default(), &volume).is_err());

    let tx = f.source.connection.write()?;
    records::execute(
        &tx,
        "UPDATE volumes SET key = NULL WHERE id = ?1",
        [volume.id],
    )?;
    assert_eq!(records::execute(&tx, keys::DELETE_UNUSED_KEYS, [])?, 1);
    tx.commit()?;
    Ok(())
}

#[test]
fn test_only_a_firecracker_volume_has_a_key_and_only_a_mounting_instance_gets_it() -> Result {
    let mut f = Fixture::create()?;
    let none = Keyring::default();
    let instance = f
        .source
        .create_instance(new_instance(RequestId::new(), spec("other")))?
        .instance;
    assert!(
        f.source
            .volume_key(&none, f.session.node, instance.id, f.volume.id)
            .is_err()
    );

    // Nor does a worker get it for an instance that mounts it on another one.
    f.source
        .observe_volume(f.volume.id, State::Ready, UnixMillis::now())?;
    let mounting = InstanceSpec {
        mounts: vec![VolumeMount {
            volume: f.volume.id,
            target: "/data".into(),
            read_only: false,
        }],
        ..spec("mounting")
    };
    let mounting = f
        .source
        .create_instance(new_instance(RequestId::new(), mounting).on(f.session.node))?
        .instance;
    let mut key = |node| {
        f.source
            .volume_key(&none, node, mounting.id, f.volume.id)
            .err()
            .map(|error| error.category())
    };
    assert_eq!(key(f.session.node), None);
    assert_eq!(key(NodeId::new()), Some(Category::PermissionDenied));
    let gvisor = f.source.create_volume(
        RequestId::new(),
        Valid::create(Spec {
            name: valid_name("plain"),
            runtime: Runtime::Gvisor,
            ..f.volume.spec.clone()
        })?,
        f.session.node,
        UnixMillis::now(),
    )?;
    assert!(f.source.key_of(&none, &gvisor).is_err());
    Ok(())
}

#[test]
fn test_a_copy_in_another_project_gets_a_key_of_its_own_with_the_same_bytes() -> Result {
    let mut f = Fixture::create()?;
    let none = Keyring::default();
    let volume = f.source.find_volume("data")?;
    let key = f.source.key_of(&none, &volume)?;
    let mut copy = volume.clone();
    copy.id = VolumeId::new();
    copy.project = ProjectId::new();
    copy.source = Some(Source::Volume { id: volume.id });
    copy.spec.name = valid_name("elsewhere");
    insert_volume(&f.source.connection, &copy, UnixMillis::now())?;
    let before = named_key(&f.source, "SELECT key FROM volumes WHERE id = ?1", copy.id)?;
    assert_eq!(f.source.key_of(&none, &copy)?.expose(), key.expose());
    let after = named_key(&f.source, "SELECT key FROM volumes WHERE id = ?1", copy.id)?;
    assert!(before.is_some() && after.is_some() && before != after);
    Ok(())
}
