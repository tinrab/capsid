use std::slice;

use capsid_core::testing::Result;
use capsid_model::{
    InstanceSpec, OperationKind, RequestId, failure::GRACE_MS, project::Limit, time::UnixMillis,
};

use super::*;
use crate::{
    WorkerPresence,
    testing::{
        self, new_instance,
        sleepers::{self, NOW},
        spec,
    },
};

fn running(store: &mut ControllerStore, standby: Standby) -> Result<Instance> {
    let spec = InstanceSpec {
        standby,
        ..spec(standby.to_string())
    };
    let instance = store
        .create_instance(new_instance(RequestId::new(), spec))?
        .instance;
    sleepers::observe_running(store, &instance)
}

// A save that the second worker has whole.
fn whole_save(store: &mut ControllerStore, instance: &Instance, second: NodeId) -> Result<Save> {
    store.take_save(instance.id, second, NOW)?;
    let next = store.find_instance(instance.id)?.saves.next;
    let save = next.ok_or("no save was taken")?;
    let mut record = store.find_checkpoint(save.checkpoint)?;
    record.state = checkpoint::State::Ready;
    store.observe_checkpoint(&record, NOW)?;
    store.finish_checkpoint_copy(save.checkpoint, second)?;
    store.advance_saves(NOW)?;
    assert_eq!(store.find_instance(instance.id)?.saves.latest, Some(save));
    Ok(save)
}

#[test]
fn test_only_what_another_worker_may_take_over_has_a_lease() -> Result {
    let mut store = testing::store()?;
    let always = running(&mut store, Standby::Always)?;
    running(&mut store, Standby::Asleep)?;
    let authority = store.authority();
    let worker = always.worker;
    assert_eq!(leased(&authority, worker)?, [always.attempt]);
    assert_eq!(leased(&authority, NodeId::new())?, []);

    // One that the leader misses gets none, until it has noticed the worker.
    let mut presence = WorkerPresence {
        node: worker,
        online: false,
        reported: true,
    };
    store.observe_worker_availability(1, 0, slice::from_ref(&presence))?;
    assert_eq!(leased(&authority, worker)?, []);
    presence.online = true;
    store.observe_worker_availability(1, 1, &[presence])?;
    assert_eq!(leased(&authority, worker)?, [always.attempt]);
    Ok(())
}

#[test]
fn test_a_worker_declared_lost_counts_as_silent_only_after_its_leases() -> Result {
    let mut store = testing::store()?;
    let instance = running(&mut store, Standby::Always)?;
    let worker = instance.worker;
    store.forget_worker(worker, RequestId::new(), NOW)?;
    assert_eq!(leased(&store.authority(), worker)?, []);
    assert!(store.worker_unavailable(worker)?.is_some());
    assert!(!failure::silent(&store.connection, worker)?);

    // Even if it still reports.
    let online = WorkerPresence {
        node: worker,
        online: true,
        reported: true,
    };
    store.observe_worker_availability(1, 0, slice::from_ref(&online))?;
    assert!(!failure::silent(&store.connection, worker)?);
    store.observe_worker_availability(1, GRACE_MS, &[online])?;
    assert!(failure::silent(&store.connection, worker)?);
    assert_eq!(store.list_worker_losses()?, []);
    Ok(())
}

#[test]
fn test_a_save_is_due_after_the_interval_and_gives_way_to_a_stop() -> Result {
    let mut store = testing::store()?;
    let instance = running(&mut store, Standby::Always)?;
    let second = NodeId::new();
    assert_eq!(store.saves_due(NOW)?.len(), 1);
    let save = whole_save(&mut store, &instance, second)?;
    assert_eq!(store.saves_due(NOW)?, []);
    let later = NOW.after(every_ms(None, 0));
    assert_eq!(store.saves_due(later)?.len(), 1);

    store.take_save(instance.id, second, later)?;
    assert!(store.take_save(instance.id, second, later).is_err());
    assert_eq!(store.saves_due(later)?, []);
    store.request_operation(
        instance.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    assert_eq!(store.find_instance(instance.id)?.saves, Saves::default());
    assert_eq!(
        store.find_checkpoint(save.checkpoint)?.state,
        checkpoint::State::Deleting
    );
    Ok(())
}

#[test]
fn test_an_operator_cannot_use_a_save() -> Result {
    let mut store = testing::store()?;
    let instance = running(&mut store, Standby::Always)?;
    let save = whole_save(&mut store, &instance, NodeId::new())?.checkpoint;
    let request = RequestId::new();
    assert!(store.remove_checkpoint(save, request, NOW).is_err());
    assert!(store.restore_checkpoint(save, request, NOW).is_err());
    assert!(store.share_checkpoint(save, true).is_err());
    assert!(store.export_checkpoint(save).is_err());
    assert_eq!(store.find_checkpoint(save)?.state, checkpoint::State::Ready);
    Ok(())
}

#[test]
fn test_a_save_counts_on_both_workers() -> Result {
    let mut store = testing::store()?;
    let instance = running(&mut store, Standby::Always)?;
    let once = quota::capture_estimate(&instance.spec, &[]).get(Limit::SnapshotMib);
    store.take_save(instance.id, NodeId::new(), NOW)?;
    let usage = store.project_usage(instance.project)?;
    assert_eq!(usage.get(Limit::SnapshotMib), 2 * once);
    Ok(())
}
