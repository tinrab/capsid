use std::num::NonZeroU64;

use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    ClusterId, RequestId, Valid,
    cluster::WorkerSession,
    time::UnixMillis,
    volume::{
        Source, Spec, State,
        backup::{self, Policy},
        remote::{self as protocol, Snapshot},
    },
};
use capsid_worker_journal::WorkerJournal;

use crate::{
    ControllerStore,
    controller::{reaper::REMOVED_RETENTION_MS, volumes::*},
    testing::{enrolled_journal, valid_name},
};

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
        let mut source = ControllerStore::open(&Authority::isolated(
            &StateRoot::new(root.path()).controller_db(),
        )?)?;
        let (worker, session) = enrolled_journal(&StateRoot::new(root.path()).worker_db())?;
        let cluster = session.cluster;
        let volume = source.create_volume_on(
            RequestId::new(),
            Valid::create(Spec {
                runtime: Default::default(),
                filesystem: capsid_model::volume::Filesystem::Ext4,
                name: valid_name("data"),
                size_mib: 32,
                uid: 0,
                gid: 0,
            })?,
            Some(session.node),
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
        .observe_volumes(&creating, &f.worker.volume_report()?)?;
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
    f.source.observe_volumes(&creating, &stale)?;
    f.source.remove_volume("data", RequestId::new())?;
    let deleting = f.snapshot()?;
    f.source.observe_volumes(&deleting, &stale)?;
    assert_eq!(f.source.find_volume("data")?.state, State::Deleting);
    f.worker.accept_volumes(f.session, &deleting)?;
    f.worker
        .observe_worker_volume(f.volume.id, State::Removed)?;
    f.source
        .observe_volumes(&deleting, &f.worker.volume_report()?)?;
    let removed = f.snapshot()?;
    f.worker.accept_volumes(f.session, &removed)?;
    let next = f.source.create_volume_on(
        RequestId::new(),
        Valid::create(f.volume.spec.clone())?,
        Some(f.session.node),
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
    assert!(f.worker.list_worker_volumes()?.is_empty());
    f.worker.accept_volumes(f.session, &f.snapshot()?)?;
    f.worker
        .connection
        .execute("DELETE FROM worker_volumes", [])?;
    assert!(WorkerJournal::open(&StateRoot::new(f.root.path()).worker_db()).is_err());
    Ok(())
}

#[test]
fn test_malformed_catalogues_and_observations_preserve_original_allocation() -> Result {
    let mut f = Fixture::create()?;
    let original = f.snapshot()?;
    let mut duplicate = original.clone();
    duplicate.volumes.push(f.volume.clone());
    assert!(f.worker.accept_volumes(f.session, &duplicate).is_err());
    assert!(f.worker.list_worker_volumes()?.is_empty());
    f.worker.accept_volumes(f.session, &original)?;
    let mut changed = original.clone();
    changed.volumes[0].spec.uid = 1000;
    assert!(f.worker.accept_volumes(f.session, &changed).is_err());
    let mut report = f.worker.volume_report()?;
    report.volumes[0].worker = Some(NodeId::new());
    assert!(f.source.observe_volumes(&original, &report).is_err());
    assert_eq!(f.source.find_volume("data")?.state, State::Creating);
    let mut oversized = original;
    oversized.volumes = vec![f.volume; usize::try_from(protocol::CAPACITY + 1)?];
    assert!(protocol::digest(&oversized).is_err());
    Ok(())
}

#[test]
fn test_a_moved_volume_hands_its_name_to_an_import_and_the_old_worker_exports_it() -> Result {
    let mut f = Fixture::create()?;
    let creating = f.snapshot()?;
    f.worker.accept_volumes(f.session, &creating)?;
    f.worker.observe_worker_volume(f.volume.id, State::Ready)?;
    f.source
        .observe_volumes(&creating, &f.worker.volume_report()?)?;
    let target = NodeId::new();
    let request = capsid_model::relocation::MoveRequest {
        request_id: RequestId::new(),
        node: Some(target),
        force: false,
    };
    let new = f.source.move_volume("data", &request, target, None)?;
    assert_eq!(
        f.source.move_volume("data", &request, target, None)?.id,
        new.id
    );
    assert_eq!(new.source, Some(Source::Volume { id: f.volume.id }));
    assert_eq!(f.source.find_volume("data")?.id, new.id);
    assert!(
        f.source
            .move_volume(f.volume.id.to_string(), &request, NodeId::new(), None)
            .is_err()
    );

    let moving = f.snapshot()?;
    f.worker.accept_volumes(f.session, &moving)?;
    assert_eq!(f.worker.list_volume_exports()?.len(), 1);
    assert!(f.source.volume_import(f.volume.id, NodeId::new()).is_err());
    assert_eq!(f.source.volume_import(f.volume.id, target)?.id, f.volume.id);
    f.source.finish_volume_export(f.volume.id)?;
    assert!(f.source.advance_volume_moves()?.is_empty());

    f.source.observe_volume(new.id, State::Ready)?;
    assert!(f.source.advance_volume_moves()?.is_empty());
    assert_eq!(f.source.find_volume(f.volume.id)?.state, State::Deleting);
    f.source.observe_volume(f.volume.id, State::Removed)?;
    let finished = f.source.advance_volume_moves()?;
    assert_eq!(finished.len(), 1);
    assert!(f.source.advance_volume_moves()?.is_empty());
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
        .observe_volumes(&creating, &f.worker.volume_report()?)?;
    let target = NodeId::new();
    let new = f.source.move_volume(
        "data",
        &capsid_model::relocation::MoveRequest {
            request_id: RequestId::new(),
            node: Some(target),
            force: false,
        },
        target,
        None,
    )?;
    f.source.observe_volume(
        new.id,
        State::Failed {
            reason: "manifest mismatch".into(),
        },
    )?;
    assert!(f.source.advance_volume_moves()?.is_empty());
    assert_eq!(f.source.find_volume(new.id)?.state, State::Deleting);
    f.source.observe_volume(new.id, State::Removed)?;
    assert_eq!(f.source.advance_volume_moves()?.len(), 1);
    let back = f.source.find_volume("data")?;
    assert_eq!(back.id, f.volume.id);
    assert_eq!(back.state, State::Ready);
    assert_eq!(back.move_error.as_deref(), Some("manifest mismatch"));
    assert!(!f.source.volume_movable(&back, None)? || back.move_error.is_some());
    Ok(())
}

fn ready(f: &mut Fixture) -> Result {
    let creating = f.snapshot()?;
    f.worker.accept_volumes(f.session, &creating)?;
    f.worker.observe_worker_volume(f.volume.id, State::Ready)?;
    f.source
        .observe_volumes(&creating, &f.worker.volume_report()?)?;
    Ok(())
}

const MINUTE: u64 = 60_000;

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

    f.source.finish_backup(created.id, UnixMillis::from_ms(5))?;
    let taken = f.source.find_backup("first")?;
    assert_eq!(taken.state, backup::State::Ready);
    assert_eq!(taken.taken_at, Some(UnixMillis::from_ms(5)));
    assert_eq!(f.source.find_volume("data")?.backup, None);
    f.worker.accept_volumes(f.session, &f.snapshot()?)?;
    assert!(f.worker.list_volume_backups()?.is_empty());

    let removal = RequestId::new();
    f.source.remove_backup("first", removal)?;
    assert_eq!(f.source.remove_backup("first", removal)?.id, created.id);
    assert!(f.source.list_backups(Some(f.volume.id))?.is_empty());
    Ok(())
}

#[test]
fn test_a_failed_backup_clears_the_volume_and_docker_volumes_are_refused() -> Result {
    let mut f = Fixture::create()?;
    ready(&mut f)?;
    let request = backup::CreateRequest {
        request_id: RequestId::new(),
        name: None,
    };
    let created = f
        .source
        .create_backup("data", &request, UnixMillis::from_ms(1))?;
    f.source
        .fail_backup(created.id, "the guest did not freeze")?;
    assert!(matches!(
        f.source.find_backup(created.id)?.state,
        backup::State::Failed { .. }
    ));
    assert_eq!(f.source.find_volume("data")?.backup, None);

    let docker = f.source.create_volume(
        RequestId::new(),
        Valid::create(Spec {
            runtime: capsid_model::Runtime::Docker,
            name: valid_name("engine"),
            ..f.volume.spec.clone()
        })?,
    )?;
    f.source.observe_volume(docker.id, State::Ready)?;
    assert!(
        f.source
            .create_backup(
                "engine",
                &backup::CreateRequest {
                    request_id: RequestId::new(),
                    name: None,
                },
                UnixMillis::from_ms(1),
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_scheduled_backups_collapse_missed_slots_and_keep_only_the_newest() -> Result {
    let mut f = Fixture::create()?;
    ready(&mut f)?;
    let manual = f.source.create_backup(
        "data",
        &backup::CreateRequest {
            request_id: RequestId::new(),
            name: Some("manual".into()),
        },
        UnixMillis::from_ms(1),
    )?;
    f.source.finish_backup(manual.id, UnixMillis::from_ms(2))?;
    f.source.set_backup_policy(
        "data",
        Some(Valid::create(Policy {
            schedule: "* * * * *".into(),
            keep: 2,
        })?),
    )?;

    let mut now = 10 * MINUTE;
    for _ in 0..4 {
        let started = f.source.schedule_backups(UnixMillis::from_ms(now))?;
        assert_eq!(started.len(), 1);
        assert!(
            f.source
                .schedule_backups(UnixMillis::from_ms(now))?
                .is_empty()
        );
        f.source
            .finish_backup(started[0].id, UnixMillis::from_ms(now + 1))?;
        // Ten missed slots start one backup, not ten.
        now += 10 * MINUTE;
    }

    f.source.schedule_backups(UnixMillis::from_ms(now))?;
    let backups = f.source.list_backups(Some(f.volume.id))?;
    let ready = backups
        .iter()
        .filter(|backup| backup.scheduled && backup.state == backup::State::Ready)
        .count();
    assert_eq!(ready, 2);
    assert!(backups.iter().any(|backup| backup.id == manual.id));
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
    };
    assert!(
        f.source
            .restore_volume("data", &request, Some(f.session.node), None)
            .is_err()
    );
    f.source.finish_backup(taken.id, UnixMillis::from_ms(2))?;

    let copy = f.source.create_volume_with(
        RequestId::new(),
        Valid::create(Spec {
            name: valid_name("copy"),
            ..f.volume.spec.clone()
        })?,
        Some(f.session.node),
        Some(taken.id),
        None,
    )?;
    assert_eq!(copy.source, Some(Source::Backup { id: taken.id }));
    assert_eq!(
        f.source.backup_import(copy.id, f.session.node)?.id,
        taken.id
    );
    assert!(f.source.backup_import(copy.id, NodeId::new()).is_err());
    assert!(f.source.remove_backup("nightly", RequestId::new()).is_err());

    let new = f
        .source
        .restore_volume("data", &request, Some(f.session.node), None)?;
    assert_eq!(
        f.source
            .restore_volume("data", &request, Some(f.session.node), None)?
            .id,
        new.id
    );
    assert_eq!(f.source.find_volume("data")?.id, new.id);
    f.source.observe_volume(new.id, State::Ready)?;
    assert!(f.source.advance_volume_moves()?.is_empty());
    assert_eq!(f.source.find_volume(f.volume.id)?.state, State::Deleting);
    f.source.observe_volume(f.volume.id, State::Removed)?;
    assert_eq!(f.source.advance_volume_moves()?.len(), 1);
    assert_eq!(f.source.find_volume("data")?.id, new.id);
    // The backups follow the name to the new allocation.
    assert_eq!(f.source.find_backup("nightly")?.volume, new.id);
    assert_eq!(f.source.list_backups(Some(new.id))?.len(), 1);
    Ok(())
}

#[test]
fn test_a_worker_forgets_a_removed_volume_once_the_controller_deletes_it() -> Result {
    let mut f = Fixture::create()?;
    let creating = f.snapshot()?;
    f.worker.accept_volumes(f.session, &creating)?;
    f.worker.observe_worker_volume(f.volume.id, State::Ready)?;
    f.source
        .observe_volumes(&creating, &f.worker.volume_report()?)?;
    let ready = f.snapshot()?;
    f.worker.accept_volumes(f.session, &ready)?;
    f.source.remove_volume("data", RequestId::new())?;
    let deleting = f.snapshot()?;
    f.worker.accept_volumes(f.session, &deleting)?;
    // A live volume cannot be dropped.
    let mut dropped = deleting.clone();
    dropped.volumes.clear();
    assert!(f.worker.accept_volumes(f.session, &dropped).is_err());
    f.worker
        .observe_worker_volume(f.volume.id, State::Removed)?;
    f.source
        .observe_volumes(&deleting, &f.worker.volume_report()?)?;
    f.worker.accept_volumes(f.session, &f.snapshot()?)?;
    f.source.reap_removed(UnixMillis::from_ms(1))?;
    f.source
        .reap_removed(UnixMillis::from_ms(2 * REMOVED_RETENTION_MS))?;
    let reaped = f.snapshot()?;
    assert!(reaped.volumes.is_empty());
    f.worker.accept_volumes(f.session, &reaped)?;
    assert!(f.worker.list_worker_volumes()?.is_empty());
    Ok(())
}
