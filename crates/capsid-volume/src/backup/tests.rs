use std::{
    fs::{self, File},
    future::{self, Future},
    os::unix::fs::FileExt,
    sync::atomic::{AtomicUsize, Ordering},
};

use capsid_core::{
    files,
    testing::Result,
    units::{MIB, bytes_usize, mib},
};
use capsid_error::Error;
use capsid_host::StateRoot;
use capsid_model::{BackupId, ProjectId, RuntimeMode, VolumeId, dataset::Missing};
use capsid_protocol::ContentDigest;

use crate::{
    backup::{self, PIECE_BYTES, Receiver},
    provision::Config,
    testing::volume,
};

const CHUNK: usize = bytes_usize(3 * MIB);

// The controller's half, which goes away after so many requests.
struct Controller {
    root: StateRoot,

    left: AtomicUsize,

    received: AtomicUsize,
}

impl Controller {
    fn up_for(root: &StateRoot, requests: usize) -> Self {
        Self {
            root: root.clone(),
            left: AtomicUsize::new(requests),
            received: AtomicUsize::new(0),
        }
    }

    fn answer(&self) -> capsid_error::Result<()> {
        self.left
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(1)
            })
            .map(|_| ())
            .map_err(|_| Error::busy("the controller is gone"))
    }
}

impl Receiver for Controller {
    fn lacking(
        &self,
        files: Vec<Missing>,
    ) -> impl Future<Output = capsid_error::Result<Vec<Missing>>> {
        future::ready(
            self.answer()
                .and_then(|()| backup::lacking(&self.root, ProjectId::DEFAULT, files)),
        )
    }

    fn send(
        &self,
        file: Missing,
        data: Vec<u8>,
    ) -> impl Future<Output = capsid_error::Result<Option<Missing>>> {
        self.received.fetch_add(data.len(), Ordering::Relaxed);
        future::ready(
            self.answer()
                .and_then(|()| backup::receive(&self.root, ProjectId::DEFAULT, file, &data)),
        )
    }

    fn fail(&self, reason: String) -> impl Future<Output = capsid_error::Result<()>> {
        future::ready(Err(Error::internal(reason)))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_backup_cut_off_at_any_step_is_never_complete_and_goes_on() -> Result {
    let worker = tempfile::tempdir()?;
    let worker = StateRoot::new(worker.path());
    let controller = tempfile::tempdir()?;
    let controller = StateRoot::new(controller.path());
    let volume = volume();
    let data = worker.volume(volume.id).data();
    files::private_directory(&worker.volume(volume.id))?;
    let file = File::create_new(&data)?;
    file.set_len(mib(volume.spec.size_mib))?;
    file.write_all_at(&vec![1; bytes_usize(5 * MIB)], 0)?;
    file.write_all_at(b"last", mib(volume.spec.size_mib) - 4)?;

    let id = BackupId::new();
    let mut requests = 0;
    let manifest = loop {
        let receiver = Controller::up_for(&controller, requests);
        match backup::send(&worker, &volume, id, CHUNK, &receiver).await {
            Ok(manifest) => break manifest,
            Err(error) => assert_eq!(error.to_string(), "the controller is gone"),
        }
        assert!(
            !controller
                .volume_backups_of(volume.project)
                .manifests()
                .try_exists()?
        );
        requests += 1;
    };
    let content = backup::complete(&controller, volume.project, &manifest)?;
    assert_eq!(content.bytes, mib(volume.spec.size_mib));
    assert_eq!(content.written_bytes, 3 * PIECE_BYTES);

    // The next one sends what changed.
    file.write_all_at(b"changed", 0)?;
    let receiver = Controller::up_for(&controller, usize::MAX);
    let next = backup::send(&worker, &volume, BackupId::new(), CHUNK, &receiver).await?;
    assert!(receiver.received.into_inner() < bytes_usize(5 * MIB));
    backup::complete(&controller, volume.project, &next)?;

    let mut copy = volume.clone();
    copy.id = VolumeId::new();
    let folder = worker.volume(copy.id);
    files::private_directory(&folder)?;
    let config = Config {
        id: copy.id,
        attempt: copy.attempt,
        spec: copy.spec.clone(),
        mode: RuntimeMode::Confined,
    };
    capsid_host::atomic_json(&folder.config(), &config)?;
    let versions = backup::stored(&controller, volume.project);
    let read = |piece: Option<ContentDigest>, offset| {
        let part = versions.read(&next, piece.as_ref(), offset, CHUNK);
        async move { part }
    };
    backup::import(&worker, &copy, &next, read).await?;
    assert_eq!(fs::read(folder.data())?, fs::read(&data)?);
    Ok(())
}
