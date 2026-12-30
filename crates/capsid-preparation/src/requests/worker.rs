use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::mpsc::{self, Receiver, SyncSender},
    thread::{self, JoinHandle},
};

use capsid_artifact::ensure_room;
use capsid_core::thread::JoinExt as _;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_image::{MAX_SOURCE_BYTES, selection::check_descriptor};
use capsid_model::{
    RegistryReference,
    image::{Image, Layer, ObjectSpec, version::Origin},
};
use capsid_oci_spec::image::Descriptor;
use capsid_registry::{Credentials, RegistryClient};
use tokio::runtime::Builder;
use tokio_util::sync::CancellationToken;

use crate::Staging;

// A worker makes one report, waits for its answer, and makes another.
const MAX_PENDING_REPORTS: usize = 2;

pub(crate) enum Task {
    Pull(Pull),

    Import {
        archive: PathBuf,

        reference: Option<String>,

        origin: Origin,
    },
}

pub(crate) struct Pull {
    pub(crate) client: RegistryClient,

    pub(crate) reference: RegistryReference,

    pub(crate) credentials: Option<Credentials>,
}

pub(crate) enum Report {
    // The blobs of the image that the reference led to. The worker waits for
    // the layers that it can leave out.
    Resolved {
        blobs: Vec<ObjectSpec>,

        known: SyncSender<Vec<Layer>>,
    },

    Checking,
}

// An image whose blobs the leader has now.
#[derive(Debug)]
pub struct Stored {
    pub image: Image,

    pub origin: Origin,
}

// The thread that fetches one image and checks it, which ends with this value.
pub(crate) struct Worker {
    thread: Option<JoinHandle<Result<Stored>>>,

    reports: Option<Receiver<Report>>,

    cancelled: CancellationToken,
}

impl Worker {
    pub(crate) fn start(root: &StateRoot, task: Task) -> Result<Self> {
        let (sender, reports) = mpsc::sync_channel(MAX_PENDING_REPORTS);
        let cancelled = CancellationToken::new();
        let running = Running {
            root: root.clone(),
            reports: sender,
            cancelled: cancelled.clone(),
        };
        let thread = thread::Builder::new()
            .name("capsid-image".into())
            .spawn(move || running.run(task))?;
        Ok(Self {
            thread: Some(thread),
            reports: Some(reports),
            cancelled,
        })
    }

    pub(crate) fn next_report(&self) -> Option<Report> {
        self.reports.as_ref()?.try_recv().ok()
    }

    // What came of it, once the thread has ended.
    pub(crate) fn finish(&mut self) -> Option<Result<Stored>> {
        let thread = self.thread.take_if(|thread| thread.is_finished())?;
        Some(
            thread
                .join_named("image worker")
                .unwrap_or_else(|error| Err(error.into())),
        )
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.cancelled.cancel();
        // A worker that waits for an answer gets none.
        self.reports = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

// The side of the thread.
struct Running {
    root: StateRoot,

    reports: SyncSender<Report>,

    cancelled: CancellationToken,
}

impl Running {
    fn run(&self, task: Task) -> Result<Stored> {
        let staging = Staging::create(&self.root, self.cancelled.clone())?;
        let stored = match task {
            Task::Pull(pull) => self.pull(&staging, pull)?,
            Task::Import {
                archive,
                reference,
                origin,
            } => self.import(&staging, &archive, reference, origin)?,
        };
        staging.publish(&stored.image)?;
        Ok(stored)
    }

    fn report(&self, report: Report) -> Result<()> {
        // no-slop-allow: no-discarded-error -- the error is the report itself, and the message says what happened
        self.reports.send(report).map_err(|_| stopped())
    }

    fn import(
        &self,
        staging: &Staging,
        archive: &Path,
        reference: Option<String>,
        origin: Origin,
    ) -> Result<Stored> {
        self.report(Report::Checking)?;
        ensure_room(&self.root, fs::metadata(archive)?.len())?;
        Ok(Stored {
            image: staging.unpack(archive, reference)?,
            origin,
        })
    }

    fn pull(&self, staging: &Staging, pull: Pull) -> Result<Stored> {
        // no-slop-allow: no-runtime-builder -- a pull runs on its own thread, whose waits for the controller are synchronous
        let runtime = Builder::new_current_thread().enable_all().build()?;
        runtime.block_on(async {
            tokio::select! {
                stored = self.fetch(staging, pull) => stored,
                () = self.cancelled.cancelled() => Err(stopped()),
            }
        })
    }

    async fn fetch(&self, staging: &Staging, pull: Pull) -> Result<Stored> {
        let Pull {
            client,
            reference,
            credentials,
        } = pull;
        let mut session = client.session(reference.clone(), credentials.as_ref())?;
        let resolved = session.resolve().await?;
        let blobs = staging.blobs()?;
        let image = blob(&resolved.manifest.descriptor)?.digest;
        for document in [&resolved.manifest, &resolved.configuration] {
            let path = blobs.path(&blob(&document.descriptor)?.digest);
            fs::write(path, &document.bytes)?;
        }

        // Each blob once, since two layers may be the same.
        let distinct: BTreeMap<_, _> = [&resolved.manifest, &resolved.configuration]
            .map(|document| &document.descriptor)
            .into_iter()
            .chain(&resolved.layers)
            .map(|descriptor| {
                let blob = blob(descriptor)?;
                Ok((blob.digest.clone(), blob))
            })
            .collect::<Result<_>>()?;
        let (known, answer) = mpsc::sync_channel(1);
        self.report(Report::Resolved {
            blobs: distinct.into_values().collect(),
            known,
        })?;
        let known = answer
            .recv()
            .map_err(|error| stopped().with_source(error))?;
        for layer in &resolved.layers {
            let object = blob(layer)?;
            let path = blobs.path(&object.digest);
            if !known.iter().any(|known| known.blob == object) && !path.try_exists()? {
                session.download(layer, &path).await?;
            }
        }

        self.report(Report::Checking)?;
        Ok(Stored {
            image: staging.check(&image, known)?,
            origin: Origin::Pull {
                reference,
                digest: resolved.root,
            },
        })
    }
}

fn blob(descriptor: &Descriptor) -> Result<ObjectSpec> {
    Ok(ObjectSpec {
        digest: check_descriptor(descriptor, MAX_SOURCE_BYTES)?,
        bytes: descriptor.size.get(),
    })
}

fn stopped() -> Error {
    Error::internal("the daemon stopped the request for the image")
}
