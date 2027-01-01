use capsid_model::image::ObjectSpec;
use capsid_protocol::ContentDigest;
use capsid_store::testing::image_id;

use super::*;

#[test]
fn test_transient_admission_preserves_attempt_without_allocation_and_allows_cancellation() -> Result
{
    let (_root, mut worker, mut controller, spec) = admission_fixture()?;
    let instance = controller.create(&mut worker, spec)?;
    worker.reserve_management(None);
    for _ in 0..3 {
        let current = worker.journal.find_execution_instance(instance.id)?;
        worker.reconcile_one(&current, slice::from_ref(&current))?;
        let pending = worker.journal.find_execution_instance(instance.id)?;
        assert_eq!(pending.attempt, instance.attempt);
        assert_eq!(
            pending.observed,
            ObservedState::Pending {
                stage: StartupStage::Admission,
                reason: Some(PendingReason::ReservationsUnavailable),
            }
        );
        assert!(worker.journal.get_attempt(instance.attempt)?.is_none());
        assert!(!worker.root.attempt(instance.attempt).exists());
        assert!(worker.children.is_empty());
    }
    controller.request(&mut worker, instance.id, OperationKind::Stop)?;
    let current = worker.journal.find_execution_instance(instance.id)?;
    worker.reconcile_one(&current, slice::from_ref(&current))?;
    assert_eq!(
        observed(&worker, instance.id)?,
        ObservedState::Stopped { outcome: None }
    );
    controller.request(&mut worker, instance.id, OperationKind::Remove)?;
    let current = worker.journal.find_execution_instance(instance.id)?;
    worker.reconcile_one(&current, slice::from_ref(&current))?;
    assert_eq!(observed(&worker, instance.id)?, ObservedState::Removed);
    worker.reserve_management(Some(Reservations::default()));
    let current = worker.journal.find_execution_instance(instance.id)?;
    worker.reconcile_one(&current, slice::from_ref(&current))?;
    assert_eq!(observed(&worker, instance.id)?, ObservedState::Removed);
    assert!(worker.children.is_empty());
    Ok(())
}

#[test]
fn test_pending_diagnostics_change_without_rewinding_preparation_and_survive_reopen() -> Result {
    let (_root, mut worker, mut controller, spec) = admission_fixture()?;
    let instance = controller.create(&mut worker, spec)?;
    worker.journal.observe_execution(
        instance.id,
        instance.attempt,
        ObservedState::Pending {
            stage: StartupStage::Preparation,
            reason: Some(PendingReason::AuthorityUnavailable),
        },
    )?;
    worker.reserve_management(None);
    let current = worker.journal.find_execution_instance(instance.id)?;
    worker.reconcile_one(&current, slice::from_ref(&current))?;
    assert_eq!(
        observed(&worker, instance.id)?,
        ObservedState::Pending {
            stage: StartupStage::Preparation,
            reason: Some(PendingReason::ReservationsUnavailable),
        }
    );
    let state = worker.root.clone();
    drop(worker);
    let worker = testing::worker(&state)?;
    let retained = worker.journal.find_execution_instance(instance.id)?;
    assert_eq!(retained.attempt, instance.attempt);
    assert_eq!(
        retained.observed,
        ObservedState::Pending {
            stage: StartupStage::Preparation,
            reason: Some(PendingReason::ReservationsUnavailable),
        }
    );
    Ok(())
}

fn admission_fixture() -> Result<(tempfile::TempDir, Worker, Controller, InstanceSpec)> {
    let (root, worker, controller, instance, _) = uncreated_attempt(EgressPolicy::None)?;
    let mut spec = instance.spec;
    spec.name = valid_name("admitted");
    spec.image = image_id('a');
    spec.process.readiness = Some(serde_json::from_value(serde_json::json!({
        "kind":"http", "port":8080, "path":"/ready", "interval_ms":100,
        "timeout_ms":100, "success_threshold":1, "failure_threshold":1
    }))?);
    let builder = &worker.drivers.guest_assets()?.builder_disk.digest;
    let made = root.path().join("unopened.ext4");
    fs::write(&made, b"disk")?;
    let disk = ObjectSpec {
        digest: ContentDigest::of(b"disk"),
        bytes: 4,
    };
    files::private_directory(&worker.root.image(&spec.image))?;
    let cache = worker.images.cache();
    cache.publish_disk(&spec.image, builder, &disk, &made)?;
    Ok((root, worker, controller, spec))
}
