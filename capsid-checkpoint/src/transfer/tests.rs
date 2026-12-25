use std::{
    collections::BTreeSet,
    fs::{self, File},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use capsid_core::{sync::lock, testing::Result};
use capsid_error::Error;
use capsid_host::{
    StateRoot,
    secret::{MAX_SECRET_BYTES, SealingKey, seal_file},
};
use capsid_model::{CheckpointId, checkpoint::Manifest};
use capsid_runtime::firecracker::{PRIVATE_DISK, SNAPSHOT_MACHINE, SNAPSHOT_MEMORY};
use capsid_transfer::{FETCHED, MANIFEST, Part, Retention};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::UnixStream,
    time,
};

use crate::{
    fixtures::{artifact, captured, sealed_memory},
    keys,
    transfer::{
        discard, fetch,
        lazy::{self},
        present, read, receive, sweep, upload,
    },
};

fn same_files(left: &StateRoot, right: &StateRoot, id: CheckpointId) -> Result<bool> {
    for name in [SNAPSHOT_MEMORY, SNAPSHOT_MACHINE, PRIVATE_DISK, MANIFEST] {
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
    sweep(&other, &BTreeSet::from([id]))?;
    assert!(present(&other, id));
    sweep(&other, &BTreeSet::new())?;
    assert!(!present(&other, id));

    discard(&StateRoot::new(controller.path()), id)?;
    assert!(!present(&StateRoot::new(controller.path()), id));
    Ok(())
}

// A captured checkpoint whose memory is a sealed file of `pieces` pieces,
// all of them data.
fn sealed_capture(root: &StateRoot, pieces: usize) -> Result<Manifest> {
    let mut manifest = captured(root)?;
    let folder = root.checkpoint(manifest.id);
    let plain = folder.join("plain");
    let data: Vec<u8> = (1..=251_u8)
        .cycle()
        .take(pieces * MAX_SECRET_BYTES)
        .collect();
    fs::write(&plain, data)?;
    fs::remove_file(folder.join(SNAPSHOT_MEMORY))?;
    let memory = File::create(folder.join(SNAPSHOT_MEMORY))?;
    seal_file(
        &SealingKey::from_bytes(&[5; 32])?,
        keys::binding(manifest.id, SNAPSHOT_MEMORY)?,
        &File::open(&plain)?,
        &memory,
    )?;
    fs::remove_file(plain)?;
    *sealed_memory(&mut manifest)? = artifact(&fs::read(folder.join(SNAPSHOT_MEMORY))?);
    fs::write(folder.join(MANIFEST), serde_json::to_vec(&manifest)?)?;
    Ok(manifest)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_lazy_copy_fetches_what_is_asked_first_and_publishes_the_whole_copy() -> Result {
    let (holder, reader) = (tempfile::tempdir()?, tempfile::tempdir()?);
    let holder = StateRoot::new(holder.path());
    let reader = StateRoot::new(reader.path());
    let mut manifest = sealed_capture(&holder, 256)?;
    let id = manifest.id;
    let offsets = Arc::new(Mutex::new(Vec::new()));
    let fetching = {
        let (holder, reader, offsets) = (holder.clone(), reader.clone(), Arc::clone(&offsets));
        tokio::spawn(async move {
            lazy::fetch(&reader, id, |part, offset| {
                let memory = part
                    == Part::File {
                        name: SNAPSHOT_MEMORY.into(),
                    };
                if memory {
                    lock(&offsets).push(offset);
                }
                let read = read(&holder, id, &part, offset);
                async move {
                    // Slow enough that the ask below comes before the end.
                    if memory {
                        time::sleep(Duration::from_millis(20)).await;
                    }
                    read
                }
            })
            .await
        })
    };

    let ready = time::timeout(Duration::from_secs(10), async {
        while !lazy::ready(&reader, id)? {
            time::sleep(Duration::from_millis(5)).await;
        }
        Ok::<_, Error>(())
    });
    ready.await??;
    assert!(!present(&reader, id));
    let mut asking =
        UnixStream::connect(lazy::directory(&reader, id).join(lazy::PIECES_SOCKET)).await?;
    let size = sealed_memory(&mut manifest)?.size_bytes;
    asking.write_u64(size - 1000).await?;
    asking.write_u64(1000).await?;
    assert_eq!(asking.read_u8().await?, 0);

    fetching.await??;
    assert!(present(&reader, id));
    assert!(same_files(&holder, &reader, id)?);
    // The asked range came before the rest of the file.
    let offsets = lock(&offsets).clone();
    assert!(offsets.windows(2).any(|pair| pair[1] < pair[0]));
    // A request after the copy is whole is answered at once.
    asking.write_u64(0).await?;
    asking.write_u64(size).await?;
    assert_eq!(asking.read_u8().await?, 0);
    Ok(())
}
