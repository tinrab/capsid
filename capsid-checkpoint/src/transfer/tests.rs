use std::{
    collections::BTreeSet,
    fs,
    sync::atomic::{AtomicUsize, Ordering},
};

use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::CheckpointId;
use capsid_transfer::{FETCHED, MANIFEST, Retention, Step};

use crate::{
    fixtures::{artifact, captured},
    transfer::{FILES, discard, fetch, present, read, receive, sweep, upload},
};

fn same_files(left: &StateRoot, right: &StateRoot, id: CheckpointId) -> Result<bool> {
    for name in FILES.into_iter().chain([MANIFEST]) {
        if fs::read(left.checkpoint(id).join(name))? != fs::read(right.checkpoint(id).join(name))? {
            return Ok(false);
        }
    }
    Ok(true)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_checkpoint_uploads_to_a_controller_and_a_worker_fetches_it() -> Result {
    let (worker, controller, other) = (
        tempfile::tempdir()?,
        tempfile::tempdir()?,
        tempfile::tempdir()?,
    );
    let manifest = captured(&StateRoot::new(worker.path()))?;
    let id = manifest.id;
    let steps = AtomicUsize::new(0);
    upload(&StateRoot::new(worker.path()), id, |step| {
        steps.fetch_add(1, Ordering::Relaxed);
        let result = receive(&StateRoot::new(controller.path()), &manifest, step);
        async move { result }
    })
    .await?;
    assert!(present(&StateRoot::new(controller.path()), id));
    assert!(same_files(
        &StateRoot::new(worker.path()),
        &StateRoot::new(controller.path()),
        id
    )?);
    // Begin, a hole, the data, and a hole of the memory file, one extent for
    // each small file, and finish.
    assert_eq!(steps.load(Ordering::Relaxed), 7);
    // Another upload of a published checkpoint stops at its first step.
    upload(&StateRoot::new(worker.path()), id, |step| {
        let result = receive(&StateRoot::new(controller.path()), &manifest, step);
        async move { result }
    })
    .await?;

    fetch(
        &StateRoot::new(other.path()),
        id,
        Some(&manifest),
        Retention::Sweep,
        |part, offset| {
            let result = read(&StateRoot::new(controller.path()), id, &part, offset);
            async move { result }
        },
    )
    .await?;
    assert!(same_files(
        &StateRoot::new(controller.path()),
        &StateRoot::new(other.path()),
        id
    )?);
    let other = StateRoot::new(other.path());
    assert!(other.checkpoint(id).join(FETCHED).is_file());
    assert_eq!(sweep(&other, &BTreeSet::from([id]))?, 0);
    assert!(present(&other, id));
    assert_eq!(sweep(&other, &BTreeSet::new())?, 1);
    assert!(!present(&other, id));

    discard(&StateRoot::new(controller.path()), id)?;
    assert!(!present(&StateRoot::new(controller.path()), id));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_an_upload_that_skips_its_beginning_or_differs_from_the_record_is_refused() -> Result {
    let (worker, controller) = (tempfile::tempdir()?, tempfile::tempdir()?);
    let state_root = StateRoot::new(controller.path());
    let state = StateRoot::new(worker.path());
    let manifest = captured(&state)?;
    assert!(receive(&state_root, &manifest, Step::Finish).is_err());
    let mut other = manifest.clone();
    other.private_disk = artifact(b"another filesystem");
    let bytes = serde_json::to_vec(&manifest)?;
    assert!(receive(&state_root, &other, Step::Begin { manifest: bytes }).is_err());
    // A copy whose files differ from the record's manifest is not published.
    let failed = upload(&state, manifest.id, |step| {
        let result = receive(&state_root, &other, step);
        async move { result }
    })
    .await;
    assert!(failed.is_err());
    assert!(!present(&state_root, manifest.id));
    Ok(())
}
