mod worker;

use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{
        Arc,
        mpsc::{self, Receiver, SyncSender, TryRecvError},
    },
    time::{Duration, Instant},
};

use capsid_artifact::ImageBlobs;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{
    InstanceId, PendingReason, RequestId,
    image::{
        AssetImage, Image, Layer, ObjectSpec,
        request::{ImageOperation, ImageRequest, Source, State},
        version::{Origin, validate_name},
    },
    time::UnixMillis,
};
use capsid_placement::reservation::Reservations;
use capsid_protocol::{ContentDigest, image::FailureCategory};
use capsid_registry::{RegistryClient, RegistryOptions};
use capsid_runtime::GuestAssets;
use capsid_store::{ControllerStore, Requester, Scope, VersionRequest};

pub use self::worker::Stored;
use self::worker::{Pull, Report, Task, Worker};
use crate::{
    registry_login,
    turns::{admit, in_turns},
};

const MAX_RUNNING: usize = 2;

const MAX_QUEUED: u64 = 128;

// What the check of an image takes, whose helper has a higher limit.
const RUNNING_MEMORY_MIB: u64 = 256;

// How long an answer to a request is kept in memory. The version that a request
// made is found again by the receipt in the store.
const FINISHED_TTL: Duration = Duration::from_hours(1);

// The room of the leader's host, which pulls and imports share with the rest.
pub trait ImageAdmission {
    fn hold_images(&mut self, reservations: Reservations);

    // Why nothing more fits, if `needed` more doesn't.
    fn image_wait(&self, needed: Reservations) -> Result<Option<PendingReason>>;
}

// What the requests need of the controller to go on.
pub struct Turn<'a> {
    pub store: &'a mut ControllerStore,

    pub admission: &'a mut dyn ImageAdmission,

    pub keyring: &'a Keyring,

    pub now: UnixMillis,
}

enum Step {
    Waiting,

    Running(Worker),

    // Whoever reads the sandbox's layer sends the image that it makes.
    Committing(Receiver<Result<Stored>>),

    // The blobs are stored, and the version isn't.
    Stored(Box<Stored>),

    Finished(Instant),
}

// Where an image comes from.
#[derive(Clone, PartialEq, Eq)]
enum Input {
    Source(Source),

    Built(Built),

    Commit(Commit),
}

impl Input {
    fn asked(&self) -> VersionRequest {
        match self {
            Self::Source(source) => VersionRequest::Fetch {
                source: source.clone(),
            },
            Self::Built(_) => VersionRequest::Build,
            Self::Commit(commit) => VersionRequest::Commit {
                instance: commit.instance,
                base_process: commit.base_process,
            },
        }
    }
}

// The changes of a sandbox, on top of its image.
#[derive(Clone, PartialEq, Eq)]
pub struct Commit {
    pub instance: InstanceId,

    pub base_process: bool,
}

// A commit, with where its image goes if it only started.
pub struct Started {
    pub operation: ImageOperation,

    pub image: Option<SyncSender<Result<Stored>>>,
}

// An archive that a build of this project's left on the leader.
#[derive(Clone, PartialEq, Eq)]
pub struct Built {
    pub archive: PathBuf,

    pub origin: Origin,
}

struct Job {
    input: Input,

    requester: Requester,

    operation: ImageOperation,

    step: Step,

    // What the worker still writes.
    disk_bytes: u64,
}

// An image from the guest assets, since this daemon leads.
enum Asset {
    Checking(Worker),

    Stored(ContentDigest),
}

// The pulls, imports, and commits on the leader. They start over when another
// controller leads, since whoever waits for one asks again under the same ID.
pub struct ImageRequests {
    root: StateRoot,

    client: RegistryClient,

    assets: Option<Arc<GuestAssets>>,

    jobs: Vec<Job>,

    asset_images: HashMap<AssetImage, Asset>,
}

impl ImageRequests {
    pub fn create(
        root: &StateRoot,
        options: RegistryOptions,
        assets: Option<Arc<GuestAssets>>,
    ) -> Result<Self> {
        Ok(Self {
            root: root.clone(),
            client: RegistryClient::create(options)?,
            assets,
            jobs: Vec::new(),
            asset_images: HashMap::new(),
        })
    }

    pub fn client(&self) -> RegistryClient {
        self.client.clone()
    }

    // Ends everything, on a controller that doesn't lead.
    pub fn abandon(&mut self) {
        self.jobs.clear();
        self.asset_images.clear();
    }

    // Starts a request for the store's project, or finds what came of it.
    pub fn start(
        &mut self,
        store: &ControllerStore,
        request: ImageRequest,
    ) -> Result<ImageOperation> {
        let name = request.source.name();
        if matches!(request.source, Source::Archive { .. }) {
            validate_name(&name)?;
        }
        self.accept(
            store,
            request.request_id,
            name,
            Input::Source(request.source),
        )
    }

    // Stores the image that a build left as the next version of `name`.
    pub fn store_built(
        &mut self,
        store: &ControllerStore,
        request_id: RequestId,
        name: String,
        built: Built,
    ) -> Result<ImageOperation> {
        self.accept(store, request_id, name, Input::Built(built))
    }

    // Starts a commit, whose image the caller makes and sends, or finds what
    // came of it.
    pub fn commit(
        &mut self,
        store: &ControllerStore,
        request_id: RequestId,
        name: String,
        commit: Commit,
    ) -> Result<Started> {
        validate_name(&name)?;
        let input = Input::Commit(commit);
        if let Some(operation) = self.known(store, request_id, &name, &input)? {
            return Ok(Started {
                operation,
                image: None,
            });
        }

        let (image, committed) = mpsc::sync_channel(1);
        let operation = ImageOperation {
            request_id,
            project: store.project(),
            name,
            state: State::Transferring,
        };
        self.add(store, operation.clone(), input, Step::Committing(committed))?;
        Ok(Started {
            operation,
            image: Some(image),
        })
    }

    fn accept(
        &mut self,
        store: &ControllerStore,
        request_id: RequestId,
        name: String,
        input: Input,
    ) -> Result<ImageOperation> {
        if let Some(operation) = self.known(store, request_id, &name, &input)? {
            return Ok(operation);
        }

        let operation = ImageOperation {
            request_id,
            project: store.project(),
            name,
            state: State::Queued { reason: None },
        };
        self.add(store, operation.clone(), input, Step::Waiting)?;
        Ok(operation)
    }

    // What came of a request that was made before.
    fn known(
        &self,
        store: &ControllerStore,
        request_id: RequestId,
        name: &str,
        input: &Input,
    ) -> Result<Option<ImageOperation>> {
        let project = store.project();
        if let Some(job) = self.find_job(request_id) {
            if job.operation.project != project || job.operation.name != name || job.input != *input
            {
                return Err(Error::conflict(
                    "the request ID was already used for another image",
                ));
            }
            return Ok(Some(job.operation.clone()));
        }

        let made = store.replay_image_version(request_id, name, &input.asked())?;
        Ok(made.map(|image| ImageOperation {
            request_id,
            project,
            name: name.to_owned(),
            state: State::Ready { image },
        }))
    }

    fn add(
        &mut self,
        store: &ControllerStore,
        operation: ImageOperation,
        input: Input,
        step: Step,
    ) -> Result<()> {
        let project = operation.project;
        let waiting: Vec<_> = self.unfinished().collect();
        admit("image queue", MAX_QUEUED, project, &waiting, |job| {
            job.operation.project
        })?;
        self.jobs.push(Job {
            input,
            requester: Requester {
                scope: Scope::Project(project),
                home: store.home(),
                actor: store.actor().cloned(),
            },
            operation,
            step,
            disk_bytes: 0,
        });
        Ok(())
    }

    fn find_job(&self, id: RequestId) -> Option<&Job> {
        self.jobs.iter().find(|job| job.operation.request_id == id)
    }

    // How far a request is that the store's scope sees. A new leader knows only
    // those that made a version.
    pub fn find(&self, store: &ControllerStore, id: RequestId) -> Result<ImageOperation> {
        let project = store.project();
        if let Some(job) = self.find_job(id)
            && job.operation.project == project
        {
            return Ok(job.operation.clone());
        }

        let image = store.find_image_receipt(id)?.ok_or_else(|| {
            Error::not_found("the image request isn't known here; send it again under its ID")
        })?;
        Ok(ImageOperation {
            request_id: id,
            project,
            name: image.name.clone(),
            state: State::Ready { image },
        })
    }

    fn unfinished(&self) -> impl Iterator<Item = &Job> {
        self.jobs
            .iter()
            .filter(|job| !matches!(job.step, Step::Finished(_)))
    }

    // What the project's requests do that aren't done, or everyone's.
    pub fn list(&self, scope: Scope) -> Vec<ImageOperation> {
        self.unfinished()
            .map(|job| &job.operation)
            .filter(|operation| {
                scope
                    .project()
                    .is_none_or(|project| project == operation.project)
            })
            .cloned()
            .collect()
    }

    // An image that Capsid brings itself, once its blobs are stored.
    pub fn asset(
        &mut self,
        store: &mut ControllerStore,
        kind: AssetImage,
        now: UnixMillis,
    ) -> Result<Option<Image>> {
        match self.asset_images.get_mut(&kind) {
            Some(Asset::Stored(id)) => match store.find_image_record(id) {
                Ok(image) => return Ok(Some(image)),
                // Nothing used it for a while, and its blobs went with it.
                Err(error) if error.is_not_found() => {}
                Err(error) => return Err(error.into()),
            },
            Some(Asset::Checking(worker)) => {
                let Some(finished) = worker.finish() else {
                    return Ok(None);
                };
                self.asset_images.remove(&kind);
                let image = finished?.image;
                store.add_image(&image, now)?;
                self.asset_images
                    .insert(kind, Asset::Stored(image.id().clone()));
                return Ok(Some(image));
            }
            None => {}
        }

        let assets = self.assets.as_ref().ok_or_else(|| {
            Error::unsupported(format!(
                "{} need guest assets; start the daemon with --guest-assets",
                kind.user()
            ))
        })?;
        let archive = match kind {
            AssetImage::ScriptHost => &assets.script_host,
            AssetImage::Build => &assets.build,
        };
        let worker = Worker::start(
            &self.root,
            Task::Import {
                archive: archive.path.clone(),
                reference: None,
                origin: Origin::Import,
            },
        )?;
        self.asset_images.insert(kind, Asset::Checking(worker));
        Ok(None)
    }

    pub fn reservations(&self) -> Reservations {
        self.jobs
            .iter()
            .filter(|job| matches!(job.step, Step::Running(_)))
            .fold(Reservations::default(), |held, job| {
                held + Reservations {
                    memory_mib: RUNNING_MEMORY_MIB,
                    disk_bytes: job.disk_bytes,
                    ..Reservations::default()
                }
            })
    }

    // Moves every request on as far as it gets. Answers the first error after
    // each had its turn, so that one doesn't hold up the others.
    pub fn poll(&mut self, turn: &mut Turn<'_>) -> Result<()> {
        self.jobs
            .retain(|job| !matches!(job.step, Step::Finished(at) if at.elapsed() >= FINISHED_TTL));
        let blobs = ImageBlobs::of(&self.root);
        let own = turn.store.requester();
        let mut result = Ok(());
        for job in &mut self.jobs {
            turn.store.act_for(job.requester.clone());
            let advanced = job.advance(turn.store, &blobs, turn.now);
            result = result.and(advanced);
        }

        turn.store.act_for(own);
        turn.admission.hold_images(self.reservations());
        let launched = self.launch(turn);
        result.and(launched)
    }

    fn launch(&mut self, turn: &Turn<'_>) -> Result<()> {
        let mut running = self
            .jobs
            .iter()
            .filter(|job| matches!(job.step, Step::Running(_)))
            .count();
        let waiting = self
            .jobs
            .iter_mut()
            .filter(|job| matches!(job.step, Step::Waiting))
            .collect();
        for job in in_turns(waiting, |job: &&mut Job| job.operation.project) {
            if running >= MAX_RUNNING {
                break;
            }

            let needed = Reservations {
                memory_mib: RUNNING_MEMORY_MIB,
                ..Reservations::default()
            };
            if let Some(reason) = turn.admission.image_wait(needed)? {
                job.operation.state = State::Queued {
                    reason: Some(reason),
                };
                break;
            }

            match job.task(&self.root, &self.client, turn) {
                Ok(task) => {
                    job.step = Step::Running(Worker::start(&self.root, task)?);
                    job.operation.state = State::Resolving;
                    running += 1;
                }
                Err(error) => job.settle(error)?,
            }
        }
        Ok(())
    }
}

impl Job {
    fn task(&self, root: &StateRoot, client: &RegistryClient, turn: &Turn<'_>) -> Result<Task> {
        let project = self.operation.project;
        Ok(match &self.input {
            Input::Source(Source::Registry { reference }) => Task::Pull(Pull {
                client: client.clone(),
                reference: reference.clone(),
                credentials: registry_login(turn.store, turn.keyring, project, reference)?,
            }),
            Input::Source(Source::Archive {
                archive, reference, ..
            }) => {
                let path = root.import(project, archive);
                if !path.try_exists()? {
                    return Err(Error::not_found("the archive isn't here; upload it again"));
                }
                Task::Import {
                    archive: path,
                    reference: reference.clone(),
                    origin: Origin::Import,
                }
            }
            Input::Built(Built { archive, origin }) => Task::Import {
                archive: archive.clone(),
                reference: None,
                origin: origin.clone(),
            },
            Input::Commit(_) => {
                return Err(Error::internal("a commit has no image to fetch"));
            }
        })
    }

    fn advance(
        &mut self,
        store: &mut ControllerStore,
        blobs: &ImageBlobs,
        now: UnixMillis,
    ) -> Result<()> {
        if let Step::Running(worker) = &mut self.step {
            while let Some(report) = worker.next_report() {
                match report {
                    Report::Checking => self.operation.state = State::Checking,
                    Report::Resolved {
                        blobs: resolved,
                        known,
                    } => match missing(store, blobs, &resolved) {
                        Ok((layers, bytes)) => {
                            self.disk_bytes = bytes;
                            self.operation.state = State::Transferring;
                            let _ = known.send(layers);
                        }
                        Err(error) => return self.settle(error),
                    },
                }
            }

            match worker.finish() {
                None => return Ok(()),
                Some(Ok(stored)) => self.step = Step::Stored(Box::new(stored)),
                Some(Err(error)) => return self.settle(error),
            }
        }

        if let Step::Committing(image) = &self.step {
            match image.try_recv() {
                Ok(Ok(stored)) => self.step = Step::Stored(Box::new(stored)),
                Ok(Err(error)) => return self.settle(error),
                Err(TryRecvError::Empty) => return Ok(()),
                Err(error @ TryRecvError::Disconnected) => {
                    return self.settle(Error::internal("the commit stopped").with_source(error));
                }
            }
        }

        let Step::Stored(stored) = &self.step else {
            return Ok(());
        };
        let added = store.add_image_version(
            self.operation.request_id,
            &self.operation.name,
            self.input.asked(),
            &stored.image,
            stored.origin.clone(),
            now,
        );
        match added {
            Ok(image) => {
                self.finish(State::Ready { image });
                Ok(())
            }
            Err(error) => self.settle(error.into()),
        }
    }

    fn finish(&mut self, state: State) {
        self.operation.state = state;
        self.step = Step::Finished(Instant::now());
        self.disk_bytes = 0;
    }

    // Fails the request for an error that stays. A store or a keyring that
    // can't answer now is asked again.
    fn settle(&mut self, error: Error) -> Result<()> {
        let asks_store = matches!(self.step, Step::Waiting | Step::Stored(_));
        if asks_store && (error.is_infrastructure() || error.is_busy()) {
            return Err(error);
        }

        self.finish(State::Failed {
            category: error.category(),
            reason: error.image_failure(FailureCategory::Unclassified).reason,
        });
        Ok(())
    }
}

// The layers of `resolved` that needn't be fetched, and how much the others
// take of the disk.
fn missing(
    store: &ControllerStore,
    blobs: &ImageBlobs,
    resolved: &[ObjectSpec],
) -> Result<(Vec<Layer>, u64)> {
    store.check_image_blobs(resolved)?;
    let mut layers = store.seen_layers(resolved)?;
    layers.retain(|layer| blobs.pieces().holds(&layer.blob.digest));
    let bytes = resolved
        .iter()
        .filter(|blob| !layers.iter().any(|layer| layer.blob == **blob))
        .map(|blob| blob.bytes)
        .sum();
    blobs.ensure_room(bytes)?;
    Ok((layers, bytes))
}
