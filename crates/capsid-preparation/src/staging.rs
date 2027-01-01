use std::{
    fs::{self, File},
    path::Path,
    process::{self, Child, Stdio},
    time::Duration,
};

use capsid_artifact::ImageBlobs;
use capsid_core::{files, units::MIB};
use capsid_error::{Error, Result};
use capsid_host::{ImageWorkDir, StateRoot};
use capsid_image::Blobs;
use capsid_model::{
    AttemptId,
    image::{Image, Layer},
};
use capsid_protocol::ContentDigest;
use capsid_task::{Invocation, Task};
use tokio_util::sync::CancellationToken;

use crate::check::{Outcome, Request};

const CHECK_TIMEOUT: Duration = Duration::from_mins(5);

// A check may take a second more for each of these.
const CHECK_BYTES_PER_SECOND: u64 = 4 * MIB;

const POLL_INTERVAL: Duration = Duration::from_millis(50);

// The directory where a new image comes together on the leader. It goes with
// this value.
pub struct Staging {
    root: StateRoot,

    id: AttemptId,

    work: ImageWorkDir,

    cancelled: CancellationToken,
}

impl Staging {
    pub fn create(root: &StateRoot, cancelled: CancellationToken) -> Result<Self> {
        let id = AttemptId::new();
        let work = root.image_work_of(id);
        files::private_directory(&root.image_work())?;
        files::private_directory(&work)?;
        Ok(Self {
            root: root.clone(),
            id,
            work,
            cancelled,
        })
    }

    // Where the blobs go that the image needs and the leader doesn't have.
    pub fn blobs(&self) -> Result<Blobs> {
        let blobs = Blobs::of_layout(&self.work.layout());
        fs::create_dir_all(blobs.directory())?;
        Ok(blobs)
    }

    // Unpacks the archive of an OCI layout, and checks the image that it has,
    // under `reference` if one is given.
    pub fn unpack(&self, archive: &Path, reference: Option<String>) -> Result<Image> {
        let bytes = File::open(archive)?.metadata()?.len();
        self.run(
            &Request::Archive {
                path: archive.to_owned(),
                reference,
            },
            bytes,
        )
    }

    // Reads the image whose blobs are here, except for those layers in `known`
    // that aren't.
    pub fn check(&self, image: &ContentDigest, known: Vec<Layer>) -> Result<Image> {
        let mut bytes = 0;
        for blob in fs::read_dir(self.blobs()?.directory())? {
            bytes += blob?.metadata()?.len();
        }

        self.run(
            &Request::Blobs {
                image: image.clone(),
                known,
            },
            bytes,
        )
    }

    // Moves the blobs of a checked image to those that every controller keeps.
    pub fn publish(&self, image: &Image) -> Result<()> {
        ImageBlobs::of(&self.root).publish(self.blobs()?.directory(), image)
    }

    fn run(&self, request: &Request, bytes: u64) -> Result<Image> {
        capsid_host::atomic_json(&self.work.request(), request)?;
        let task = Task::CheckImage {
            id: self.id,
            owner: capsid_host::process_identity(process::id())?,
        };
        let mut helper = Invocation::new(&self.root, task)
            .reexec()
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        let timeout = CHECK_TIMEOUT + Duration::from_secs(bytes / CHECK_BYTES_PER_SECOND);
        let ended = self.wait(&mut helper, timeout);
        let status = capsid_host::reap(&mut helper)?;
        ended?;
        match capsid_host::read_json_optional(&self.work.result())? {
            Some(Outcome::Checked { image }) => Ok(*image),
            Some(Outcome::Failed { failure }) => Err(failure.into()),
            None => Err(Error::internal(format!(
                "the check of the image ended without a result: {status}"
            ))),
        }
    }

    fn wait(&self, helper: &mut Child, timeout: Duration) -> Result<()> {
        capsid_core::poll_until(timeout, POLL_INTERVAL, || {
            if self.cancelled.is_cancelled() {
                return Err(Error::internal("the daemon stopped the check of the image"));
            }
            Ok(helper.try_wait()?.map(drop))
        })?
        .ok_or_else(|| Error::timed_out("the check of the image took too long"))
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&*self.work);
    }
}
