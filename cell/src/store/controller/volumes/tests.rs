use std::{error::Error, num::NonZeroU64};

use super::*;
use crate::{
    cluster::sessions::Session,
    domain::{ClusterId, RequestId},
    host::StateLayout,
    remote_volumes as protocol,
    remote_volumes::Snapshot,
    store::WorkerJournal,
    volume::{VolumeSpec, VolumeState},
};

type Result = std::result::Result<(), Box<dyn Error>>;

struct Fixture {
    root: tempfile::TempDir,
    source: ControllerStore,
    worker: WorkerJournal,
    session: Session,
    cluster: ClusterId,
    volume: Volume,
}

impl Fixture {
    fn create() -> std::result::Result<Self, Box<dyn Error>> {
        let root = tempfile::tempdir()?;
        let mut source = ControllerStore::open(&root.path().controller_db())?;
        let mut worker = WorkerJournal::open(&root.path().worker_db())?;
        let cluster = ClusterId::new();
        worker.join_cluster(cluster, &"b".repeat(64), crate::cluster::Role::Worker)?;
        let agent = worker.begin_agent()?.tag;
        worker.accept_controller_epoch(NonZeroU64::MIN)?;
        let session = Session {
            node: worker.node_id()?,
            agent,
            controller_epoch: NonZeroU64::MIN,
        };
        let volume = source.create_volume_on(
            RequestId::new(),
            VolumeSpec {
                runtime: Default::default(),
                filesystem: crate::volume::Filesystem::Ext4,
                name: "data".into(),
                size_mib: 32,
                uid: 0,
                gid: 0,
            },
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

    fn snapshot(&self) -> std::result::Result<Snapshot, StoreError> {
        self.source.volume_snapshot(self.cluster, self.session.node)
    }
}

#[test]
fn test_worker_facts_require_current_catalogue_and_ready_storage_cannot_be_rewound() -> Result {
    let mut f = Fixture::create()?;
    let creating = f.snapshot()?;
    f.worker.accept_volumes(f.session, &creating)?;
    f.worker
        .observe_worker_volume(f.volume.id, VolumeState::Ready)?;
    f.source
        .observe_volumes(&creating, &f.worker.volume_report()?)?;
    assert_eq!(f.source.find_volume("data")?.state, VolumeState::Ready);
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
    let reopened = WorkerJournal::open(&f.root.path().worker_db())?;
    assert_eq!(reopened.list_worker_volumes()?[0].state, VolumeState::Ready);
    Ok(())
}

#[test]
fn test_removal_receipts_survive_name_reuse_and_stale_ready_facts_cannot_resurrect_storage()
-> Result {
    let mut f = Fixture::create()?;
    let creating = f.snapshot()?;
    f.worker.accept_volumes(f.session, &creating)?;
    f.worker
        .observe_worker_volume(f.volume.id, VolumeState::Ready)?;
    let stale = f.worker.volume_report()?;
    f.source.observe_volumes(&creating, &stale)?;
    f.source.remove_volume("data", RequestId::new())?;
    let deleting = f.snapshot()?;
    f.source.observe_volumes(&deleting, &stale)?;
    assert_eq!(f.source.find_volume("data")?.state, VolumeState::Deleting);
    f.worker.accept_volumes(f.session, &deleting)?;
    f.worker
        .observe_worker_volume(f.volume.id, VolumeState::Removed)?;
    f.source
        .observe_volumes(&deleting, &f.worker.volume_report()?)?;
    let removed = f.snapshot()?;
    f.worker.accept_volumes(f.session, &removed)?;
    let next = f.source.create_volume_on(
        RequestId::new(),
        f.volume.spec.clone(),
        Some(f.session.node),
    )?;
    assert_ne!(next.id, f.volume.id);
    f.worker.accept_volumes(f.session, &f.snapshot()?)?;
    let rows = f.worker.list_worker_volumes()?;
    assert!(
        rows.iter()
            .any(|v| v.id == f.volume.id && v.state == VolumeState::Removed)
    );
    assert!(
        rows.iter()
            .any(|v| v.id == next.id && v.state == VolumeState::Creating)
    );
    assert!(f.worker.accept_volumes(f.session, &creating).is_err());
    Ok(())
}

#[test]
fn test_lost_projection_and_ready_volume_without_history_fail_before_reprovisioning() -> Result {
    let mut f = Fixture::create()?;
    let mut snapshot = f.snapshot()?;
    snapshot.volumes[0].state = VolumeState::Ready;
    assert!(f.worker.accept_volumes(f.session, &snapshot).is_err());
    assert!(f.worker.list_worker_volumes()?.is_empty());
    f.worker.accept_volumes(f.session, &f.snapshot()?)?;
    f.worker
        .connection
        .execute("DELETE FROM worker_volumes", [])?;
    assert!(WorkerJournal::open(&f.root.path().worker_db()).is_err());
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
    assert_eq!(f.source.find_volume("data")?.state, VolumeState::Creating);
    let mut oversized = original;
    oversized.volumes = vec![f.volume; protocol::CAPACITY + 1];
    assert!(protocol::digest(&oversized).is_err());
    Ok(())
}
