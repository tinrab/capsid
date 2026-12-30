use std::time::Instant;

use capsid_core::testing::Result;
use capsid_model::{
    CheckpointId, DesiredState, InstanceSpec, NodeId, OperationKind, SleepReason, StartupStage,
    Valid, VolumeId, VolumeMount, VolumeMountRequest,
    drain::{self, DrainRequest},
    relocation::{Restored, VolumeMove},
    restart::Policy,
    time::UnixMillis,
    volume::{self, Volume, backup},
    worker::CleanupState,
};

use crate::{
    Wake,
    controller::relocations::*,
    testing::{
        self, backup_content, candidate, new_instance, small_spec, valid_name, workers::Workers,
    },
};

const NOW: UnixMillis = UnixMillis::from_ms(1_800_000_000_000);

fn to(node: Option<NodeId>) -> MoveRequest {
    MoveRequest {
        request_id: RequestId::new(),
        node,
        force: false,
    }
}

// Two workers, and the steps that the controller's loop takes.
struct Cluster {
    store: ControllerStore,

    workers: Workers,

    from: NodeId,

    to: NodeId,
}

impl Cluster {
    fn create() -> Result<Self> {
        Ok(Self {
            store: testing::store()?,
            workers: Workers::default(),
            from: NodeId::new(),
            to: NodeId::new(),
        })
    }

    fn volume(&mut self, name: &str) -> Result<Volume> {
        let volume = self.store.create_volume(
            RequestId::new(),
            Valid::create(volume::Spec {
                runtime: Default::default(),
                filesystem: volume::Filesystem::Ext4,
                name: valid_name(name),
                size_mib: 32,
                uid: 0,
                gid: 0,
            })?,
            self.from,
            NOW,
        )?;
        Workers::run_volumes(&mut self.store, self.from)?;
        Ok(self.store.find_volume(volume.id)?)
    }

    fn running(&mut self, name: &str, volumes: &[VolumeId]) -> Result<Instance> {
        let spec = InstanceSpec {
            restart: Policy::UnlessStopped,
            mounts: volumes
                .iter()
                .enumerate()
                .map(|(index, volume)| VolumeMount {
                    volume: *volume,
                    target: format!("/data{index}"),
                    read_only: false,
                })
                .collect(),
            ..small_spec(name)
        };
        self.run(spec)
    }

    fn run(&mut self, spec: InstanceSpec) -> Result<Instance> {
        let instance = self
            .store
            .create_instance(new_instance(RequestId::new(), spec).on(self.from))?
            .instance;
        self.workers.run(&mut self.store, self.from)?;
        Ok(self.store.find_instance(instance.id)?)
    }

    fn asleep(&mut self, id: InstanceId, reason: SleepReason) -> Result<CheckpointId> {
        let instance = self
            .store
            .sleep_instance(id, RequestId::new(), reason, NOW)?;
        self.workers.run(&mut self.store, instance.worker)?;
        Ok(instance.sleep.ok_or("awake")?.checkpoint)
    }

    // A move that has found its target, with what the sandbox takes along.
    fn set_out(
        &mut self,
        id: InstanceId,
        checkpoint: Option<CheckpointId>,
        wake: bool,
    ) -> Result<Relocation> {
        let request = to(Some(self.to));
        let record = self.store.move_instance(id, &request, NOW)?;
        self.depart(&record, checkpoint, wake)
    }

    fn depart(
        &mut self,
        record: &Relocation,
        checkpoint: Option<CheckpointId>,
        wake: bool,
    ) -> Result<Relocation> {
        let mounts = self.store.find_instance(record.instance)?.spec.mounts;
        let next = Relocation {
            node: Some(self.to),
            checkpoint,
            volumes: mounts
                .iter()
                .map(|mount| VolumeMove {
                    from: mount.volume,
                    request_id: RequestId::new(),
                    to: None,
                    restored: None,
                })
                .collect(),
            wake,
            state: State::Copying,
            ..record.clone()
        };
        assert!(self.store.advance_relocation(record, &next)?);
        Ok(next)
    }

    fn copied(&mut self, record: &Relocation) -> Result<Relocation> {
        let record = self.store.copy_for_relocation(record, UnixMillis::now())?;
        Workers::run_volumes(&mut self.store, self.from)?;
        Workers::run_volumes(&mut self.store, self.to)?;
        Workers::run_copies(&mut self.store, self.to)?;
        assert!(self.store.relocation_copied(&record)?);
        Ok(record)
    }

    fn handed_over(&mut self, record: &Relocation) -> Result<Relocation> {
        Ok(self
            .store
            .hand_over_relocation(record, &[candidate(self.to)], UnixMillis::now())?)
    }

    // Removes what the workers were told to.
    fn clean(&mut self, node: NodeId) -> Result {
        self.workers.run(&mut self.store, node)?;
        Workers::run_volumes(&mut self.store, node)
    }
}

#[test]
fn test_a_running_sandbox_moves_with_its_memory_and_keeps_its_identity() -> Result {
    let mut c = Cluster::create()?;
    let source = c.running("session", &[])?;
    let request = to(Some(c.to));
    let record = c.store.move_instance("session", &request, NOW)?;
    assert_eq!(c.store.move_instance("session", &request, NOW)?, record);
    assert_eq!(record.state, State::Placing);
    let other = to(None);
    assert!(
        c.store
            .move_instance("session", &other, NOW)
            .is_err_and(|error| error.is_busy())
    );
    assert_eq!(
        c.store.place_relocation(
            &source,
            record.node,
            true,
            &[candidate(c.from), candidate(c.to)],
            UnixMillis::now()
        )?,
        c.to
    );

    let checkpoint = c.asleep(source.id, SleepReason::Moving)?;
    let record = c.depart(&record, Some(checkpoint), true)?;
    let record = c.store.copy_for_relocation(&record, UnixMillis::now())?;
    // Without volumes, it wakes there before all of its memory has arrived.
    assert!(c.store.relocation_copied(&record)?);
    let record = c.handed_over(&record)?;
    assert_eq!(record.state, State::Landing);
    let moved = c.store.find_instance("session")?;
    assert_eq!((moved.id, moved.worker), (source.id, c.to));
    assert_eq!(moved.desired, DesiredState::Running);
    assert_eq!(moved.previous_attempt, None);

    c.workers.run(&mut c.store, c.to)?;
    let told = &c.workers.told[&(c.to, source.id)];
    assert_eq!(told.attempts.len(), 1);
    assert_eq!(
        told.restore.as_ref().map(|restore| restore.checkpoint),
        Some(checkpoint)
    );

    // The old worker keeps everything until the new one has all of it.
    c.workers.run(&mut c.store, c.from)?;
    assert_eq!(
        c.workers.told[&(c.from, source.id)].instance.desired,
        DesiredState::Stopped
    );
    assert_eq!(c.store.land_relocation(&record, UnixMillis::now())?, None);
    Workers::run_copies(&mut c.store, c.to)?;
    let record = c
        .store
        .land_relocation(&record, UnixMillis::now())?
        .ok_or("not landed")?;
    assert_eq!(record.state, State::Moved);
    assert_eq!(c.store.find_checkpoint(checkpoint)?.holder, c.to);
    let back = to(Some(c.from));
    let back = c.store.move_instance("session", &back, NOW)?;
    let moved = c.store.find_instance("session")?;
    assert!(
        c.store
            .place_relocation(
                &moved,
                back.node,
                true,
                &[candidate(c.from)],
                UnixMillis::now()
            )
            .is_err_and(|error| error.is_busy())
    );

    c.clean(c.from)?;
    let told = &c.workers.told[&(c.from, source.id)];
    assert_eq!(told.instance.desired, DesiredState::Absent);
    assert_eq!(told.checkpoints.len(), 1);
    assert_eq!(c.store.list_departures(c.from)?, []);
    assert_eq!(
        c.store.place_relocation(
            &moved,
            back.node,
            true,
            &[candidate(c.from)],
            UnixMillis::now()
        )?,
        c.from
    );
    Ok(())
}

#[test]
fn test_a_sleeping_sandbox_moves_asleep_with_its_volumes_and_wakes_there() -> Result {
    let mut c = Cluster::create()?;
    let volumes = [c.volume("one")?, c.volume("two")?];
    let source = c.running("session", &[volumes[0].id, volumes[1].id])?;
    let checkpoint = c.asleep(source.id, SleepReason::Requested)?;
    let before = c.store.find_instance(source.id)?;
    let record = c.set_out(source.id, Some(checkpoint), false)?;
    let record = c.store.copy_for_relocation(&record, UnixMillis::now())?;
    assert!(!c.store.relocation_copied(&record)?);
    // The copies have no names, and nothing else may use the originals.
    assert_eq!(c.store.list_volumes()?.len(), 2);
    assert_eq!(c.store.find_volume("one")?.id, volumes[0].id);
    assert!(
        c.store
            .resolve_mounts(
                Default::default(),
                &[VolumeMountRequest {
                    volume: "one".into(),
                    target: "/data".into(),
                    read_only: false,
                }]
            )
            .is_err_and(|error| error.is_busy())
    );
    let record = c.copied(&record)?;
    let record = c.handed_over(&record)?;
    assert_eq!(record.state, State::Moved);

    let moved = c.store.find_instance(source.id)?;
    assert_eq!(moved.worker, c.to);
    assert_eq!(moved.sleep, before.sleep);
    assert!(moved.asleep());
    for (index, name) in ["one", "two"].into_iter().enumerate() {
        let volume = c.store.find_volume(name)?;
        assert_eq!(volume.worker, c.to);
        assert_eq!(moved.spec.mounts[index].volume, volume.id);
        assert_eq!(
            c.store.find_volume(volumes[index].id)?.state,
            volume::State::Deleting
        );
    }

    // The new worker hears of it when it wakes.
    c.workers.run(&mut c.store, c.to)?;
    assert!(!c.workers.told.contains_key(&(c.to, source.id)));
    c.clean(c.from)?;
    assert_eq!(c.store.list_departures(c.from)?, []);
    assert!(matches!(
        c.store.wake_instance(source.id, NOW)?,
        Wake::Waking(Some(_))
    ));
    c.workers.run(&mut c.store, c.to)?;
    c.store.advance_sleep(NOW, Instant::now())?;
    let woken = c.store.find_instance(source.id)?;
    assert!(woken.serves_traffic() && woken.sleep.is_none());
    Ok(())
}

#[test]
fn test_a_sandbox_that_fails_on_its_new_worker_wakes_where_it_was() -> Result {
    let mut c = Cluster::create()?;
    let volume = c.volume("data")?;
    let source = c.running("session", &[volume.id])?;
    let checkpoint = c.asleep(source.id, SleepReason::Moving)?;
    let record = c.set_out(source.id, Some(checkpoint), true)?;
    let record = c.copied(&record)?;
    let record = c.handed_over(&record)?;
    let copy = c.store.find_volume("data")?;
    assert_ne!(copy.id, volume.id);

    let to = c.to;
    let command = c.store.worker_command(to, None)?.ok_or("no command")?;
    c.store.worker_command(to, Some(&command.receipt()?))?;
    let failed = ObservedState::Failed {
        stage: StartupStage::Application,
        category: None,
        reason: "no such CPU".into(),
    };
    c.workers.report(
        &mut c.store,
        to,
        &command,
        failed,
        CleanupState::TerminationConfirmed,
    )?;
    let mut checkpoint = c.store.find_checkpoint(checkpoint)?;
    checkpoint.state = checkpoint::State::Ready;
    checkpoint.last_error = Some("no such CPU".into());
    c.store.observe_checkpoint(&checkpoint, NOW)?;

    let returning = Relocation {
        state: State::Returning {
            reason: "no such CPU".into(),
        },
        ..record.clone()
    };
    c.store.advance_relocation(&record, &returning)?;
    let record = c
        .store
        .return_relocation(&returning, "no such CPU", UnixMillis::now())?
        .ok_or("still returning")?;
    assert!(matches!(record.state, State::Failed { .. }));
    let back = c.store.find_instance(source.id)?;
    assert_eq!(back.worker, c.from);
    assert_eq!(back.desired, DesiredState::Running);
    assert_eq!(back.previous_attempt, Some(source.attempt));
    assert_eq!(c.store.find_volume("data")?.id, volume.id);
    assert_eq!(c.store.find_volume(copy.id)?.state, volume::State::Deleting);
    c.workers.run(&mut c.store, c.from)?;
    assert!(c.store.find_instance(source.id)?.serves_traffic());
    assert_eq!(c.store.list_departures(to)?, [source.id]);
    Ok(())
}

#[test]
fn test_a_wake_during_a_move_waits_for_the_new_worker() -> Result {
    let mut c = Cluster::create()?;
    let volume = c.volume("data")?;
    let source = c.running("session", &[volume.id])?;
    let checkpoint = c.asleep(source.id, SleepReason::Requested)?;
    let record = c.set_out(source.id, Some(checkpoint), false)?;
    let record = c.copied(&record)?;
    assert!(matches!(
        c.store.wake_instance(source.id, NOW)?,
        Wake::Waking(None)
    ));
    for action in [
        OperationKind::Start,
        OperationKind::Stop,
        OperationKind::Remove,
    ] {
        assert!(
            c.store
                .request_operation(source.id, RequestId::new(), action, UnixMillis::now())
                .is_err_and(|error| error.is_busy())
        );
    }
    assert!(c.store.discard_sleep(source.id, NOW).is_err());
    assert!(
        c.handed_over(&record).is_err(),
        "the wake changed the record"
    );

    let record = c.store.find_relocation(record.id)?;
    let record = c.handed_over(&record)?;
    assert_eq!(record.state, State::Landing);
    c.workers.run(&mut c.store, c.to)?;
    assert!(c.store.find_instance(source.id)?.serves_traffic());
    assert!(
        c.store
            .land_relocation(&record, UnixMillis::now())?
            .is_some()
    );
    Ok(())
}

#[test]
fn test_a_whole_copy_survives_the_loss_of_the_worker_it_came_from() -> Result {
    let mut c = Cluster::create()?;
    let volume = c.volume("data")?;
    let source = c.running("session", &[volume.id])?;
    let checkpoint = c.asleep(source.id, SleepReason::Requested)?;
    let record = c.set_out(source.id, Some(checkpoint), false)?;
    let record = c.copied(&record)?;
    c.store.forget_worker(c.from, RequestId::new(), NOW)?;
    assert!(c.store.relocation_copied(&record)?);
    let record = c.handed_over(&record)?;
    assert_eq!(record.state, State::Moved);
    assert!(c.store.find_instance(source.id)?.asleep());
    assert_eq!(c.store.list_departures(c.from)?, []);
    assert_eq!(
        c.store.find_volume(volume.id)?.state,
        volume::State::Removed
    );
    assert_eq!(c.store.find_volume("data")?.state, volume::State::Ready);
    Ok(())
}

#[test]
fn test_a_drain_waits_until_its_worker_removed_what_a_sandbox_left() -> Result {
    let mut c = Cluster::create()?;
    let volume = c.volume("data")?;
    let source = c.running("session", &[volume.id])?;
    let checkpoint = c.asleep(source.id, SleepReason::Requested)?;
    c.store.drain_node(
        c.from,
        Valid::create(DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: 60_000,
        })?,
        NOW,
    )?;
    let record = c.set_out(source.id, Some(checkpoint), false)?;
    let record = c.copied(&record)?;
    c.handed_over(&record)?;
    let inspection = c.store.inspect_node_drain(c.from, NOW)?;
    assert!(matches!(
        inspection.blockers[..],
        [
            drain::Blocker::Moving { instance },
            drain::Blocker::MovingVolume { .. }
        ] if instance == source.id
    ));
    c.clean(c.from)?;
    assert_eq!(
        c.store.inspect_node_drain(c.from, NOW)?.phase,
        drain::Phase::Drained
    );
    Ok(())
}

#[test]
fn test_a_sandbox_starts_from_a_backup_only_once_it_mounts_what_that_filled() -> Result {
    let mut c = Cluster::create()?;
    let volume = c.volume("data")?;
    let source = c.running("stateful", &[volume.id])?;
    let backup = backup::CreateRequest {
        request_id: RequestId::new(),
        name: None,
    };
    let backup = c.store.create_backup(volume.id, &backup, NOW)?;
    c.store.finish_backup(backup.id, backup_content(), NOW)?;
    let loss = RequestId::new();
    c.store.forget_worker(c.from, loss, NOW)?;
    let record = c.store.create_relocation(source.id, Some(loss))?;
    let record = c.depart(&record, None, true)?;

    let mut next = record.clone();
    let request_id = next.volumes[0].request_id;
    let request = backup::RestoreRequest {
        request_id,
        backup: backup.id.to_string(),
        node: Some(c.to),
        size_mib: None,
    };
    let filled = c
        .store
        .restore_volume(volume.id, &request, c.to, Some(source.id), NOW)?;
    next.volumes[0].to = Some(filled.id);
    next.volumes[0].restored = Some(Restored {
        backup: backup.id,
        taken_at: Some(NOW),
    });
    assert!(c.store.advance_relocation(&record, &next)?);
    let record = c.store.copy_for_relocation(&next, UnixMillis::now())?;
    assert!(!c.store.relocation_copied(&record)?);

    // The worker has filled the volume, and no sweep has come by since.
    c.store
        .observe_volume(filled.id, volume::State::Ready, UnixMillis::now())?;
    assert!(!c.store.relocation_copied(&record)?);
    c.store.advance_volume_moves(UnixMillis::now())?;
    assert!(c.store.relocation_copied(&record)?);
    c.handed_over(&record)?;
    let landed = c.store.find_instance(source.id)?;
    assert_eq!(landed.worker, c.to);
    assert_eq!(landed.desired, DesiredState::Running);
    assert_eq!(landed.spec.mounts[0].volume, filled.id);
    Ok(())
}
