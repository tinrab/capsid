pub(crate) mod assets;
mod cache;
mod executor;
mod guard;
mod inspection;

use std::{
    collections::HashMap,
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    str::FromStr,
    time::{Duration, Instant},
};

use assets::Assets;
pub use cache::ConversionKey;
use capsid_host::{PreparationDir, StateLayout, systemd};
use capsid_image::MAX_SOURCE_BYTES;
use capsid_model::{
    AttemptId, IMAGE_ALIAS, PreparationId, ProjectId, RequestId, Runtime, RuntimeMode,
    time::BootId, versions, worker::CleanupState,
};
use capsid_protocol::{
    ContentDigest,
    image::{FailureCategory, ImageDefaults, ImageFailure},
};
use capsid_store::{ImageCatalog, ImageTransaction, reservation::Reservations};
use capsid_vmm::{Drivers, ManagementRuntime};
pub(crate) use executor::run as run_executor;
use executor::{Config, ExecutionState, Snapshot};
pub(crate) use guard::{recovery_blockers, run as run_guard};
pub use inspection::{
    CacheFootprint, CachedPreparation, CachedSource, ImageCacheInspection, ImageInspection,
};
use serde::{Deserialize, Serialize};

use capsid_error::{Error, Result};
use capsid_task::{Invocation, Task};
use crate::{pull, worker::admission::{self, HostMemory}};
use capsid_supervisor as supervisor;
use capsid_artifact::Roots;
use capsid_attempt::ProcessState;

const LAUNCH_RETRY_INTERVAL: Duration = Duration::from_secs(1);

const BUILDER_GUEST_MIB: u64 = 1024;

const BUILDER_VCPUS: u64 = 2;

const BUILDER_MEMORY_MIB: u64 = BUILDER_GUEST_MIB + 128;

const MAX_REFERENCE_BYTES: usize = 128;

pub fn validate_guest_assets(path: &Path) -> Result<()> {
    Assets::load(path).map(|_| ())
}

pub fn guest_agent(path: &Path) -> Result<PathBuf> {
    Ok(Assets::load(path)?.agent.path)
}

#[derive(Debug, Clone, Copy)]
pub struct BuilderConcurrency(u8);

impl Default for BuilderConcurrency {
    fn default() -> Self {
        Self(2)
    }
}

impl FromStr for BuilderConcurrency {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Error> {
        match value.parse::<u8>() {
            Ok(limit @ 1..=4) => Ok(Self(limit)),
            _ => Err(Error::invalid("builder concurrency must be 1..=4")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImportRequest {
    pub request_id: RequestId,

    pub archive: ContentDigest,

    pub name: String,

    pub reference: Option<String>,

    #[serde(default)]
    pub runtime: Runtime,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedRecord {
    pub id: ContentDigest,

    pub manifest: ContentDigest,

    pub defaults: ImageDefaults,

    pub assets: String,

    #[serde(default)]
    pub conversion: Option<ConversionKey>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum State {
    Queued,

    Preparing {
        stage: String,
    },

    Ready {
        image: Box<PreparedRecord>,

        #[serde(default)]
        cache_hit: bool,
    },

    Failed {
        reason: String,

        category: FailureCategory,
    },

    Unknown {
        reason: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedSource {
    pub manifest: ContentDigest,

    pub conversion: ConversionKey,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Preparation {
    pub id: PreparationId,

    pub attempt: AttemptId,

    pub request: ImportRequest,

    pub state: State,

    pub cleanup: CleanupState,

    #[serde(default)]
    pub resolution: Option<ResolvedSource>,

    #[serde(default)]
    pub availability: Availability,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Availability {
    #[default]
    Available,

    Evicted,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CatalogEntry {
    pub name: String,

    // Shared from `default` rather than the caller's project's own.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub shared: bool,

    pub preparation: Preparation,
}

pub struct Controller {
    root: PathBuf,
    catalog: ImageCatalog,
    assets: Option<Assets>,
    drivers: Drivers,
    mode: RuntimeMode,
    boot: BootId,
    children: Vec<Child>,
    launches: HashMap<PreparationId, Instant>,
    concurrency: BuilderConcurrency,
}

impl Controller {
    pub(crate) fn management_runtime(&self) -> Option<ManagementRuntime> {
        self.assets.as_ref().map(|assets| ManagementRuntime {
            kernel: assets.kernel.clone(),
            runtime: assets.runtime.clone(),
        })
    }

    pub fn open(
        root: &Path,
        mode: RuntimeMode,
        drivers: Drivers,
        assets: Option<&Path>,
        concurrency: BuilderConcurrency,
    ) -> Result<Self> {
        capsid_host::private_directory(&root.preparations())?;
        capsid_host::private_directory(&root.conversions())?;
        let catalog = ImageCatalog::open(root)?;
        Ok(Self {
            root: root.to_owned(),
            catalog,
            assets: assets.map(Assets::load).transpose()?,
            drivers,
            mode,
            boot: capsid_host::boot_id()?,
            children: Vec::new(),
            launches: Default::default(),
            concurrency,
        })
    }

    pub(crate) fn require_assets(&self) -> Result<()> {
        if self.assets.is_none() {
            return Err(Error::internal(
                "image acquisition needs a guest asset bundle; configure the daemon with --guest-assets",
            ));
        }
        Ok(())
    }

    pub fn import(&mut self, project: ProjectId, request: ImportRequest) -> Result<Preparation> {
        self.import_inner(request, Some(project))
    }

    pub(crate) fn import_registry(&mut self, request: ImportRequest) -> Result<Preparation> {
        let reference = request.name.parse::<capsid_model::RegistryReference>()?;
        if reference.to_string() != request.name {
            return Err(Error::internal(
                "registry preparation requires a normalized reference",
            ));
        }
        self.import_inner(request, None)
    }

    // A local import binds its name in `alias`; a registry preparation's names
    // are published once its pull finishes.
    fn import_inner(
        &mut self,
        request: ImportRequest,
        alias: Option<ProjectId>,
    ) -> Result<Preparation> {
        if alias.is_some() {
            validate_local(&request)?;
        }

        if let Some(existing) = self.replay(&request)? {
            return Ok(existing);
        }

        let assets = self.assets.clone().ok_or_else(|| {
            Error::internal(
                "image import needs a guest asset bundle; configure the daemon with --guest-assets",
            )
        })?;
        check_source(&self.root.artifact(&request.archive))?;
        // This transport key avoids repeated conversion of identical uploads.
        // The resulting OCI manifest digest remains the semantic image identity.
        let cache_key = ContentDigest::of(
            serde_json::to_string(&(
                request.archive.clone(),
                request.reference.clone(),
                assets.fingerprint(),
                request.runtime,
            ))?
            .as_bytes(),
        )
        .hex()
        .to_owned();
        let reusable = self.reusable(&cache_key)?;
        let created = reusable.is_none();
        let job = reusable.unwrap_or_else(|| Preparation {
            id: PreparationId::new(),
            attempt: AttemptId::new(),
            request: request.clone(),
            state: State::Queued,
            cleanup: CleanupState::Pending,
            resolution: None,
            availability: Availability::Available,
        });
        let transaction = self.catalog.transaction()?;
        if let Some(project) = alias {
            check_name_owner(&transaction, project, &request, job.id)?;
        }

        if created {
            let directory = self.root.preparation(job.id);
            capsid_host::private_directory(&directory)?;
            capsid_host::atomic_json(
                &directory.config(),
                &Config {
                    id: job.id,
                    attempt: job.attempt,
                    request: request.clone(),
                    assets,
                    mode: self.mode,
                    firecracker: self.drivers.firecracker.clone(),
                    host_boot_id: self.boot.clone(),
                    storage_version: versions::PREPARATION_STORAGE,
                },
            )?;
            transaction.insert_preparation(job.id, &cache_key, &job)?;
        }

        transaction.insert_import(request.request_id, &request, job.id)?;
        if let Some(project) = alias {
            transaction.put_name(project, &request.name, request.runtime, job.id)?;
        }

        transaction.commit()?;
        Ok(job)
    }

    fn replay(&self, request: &ImportRequest) -> Result<Option<Preparation>> {
        let Some((spec, id)) = self.catalog.import::<ImportRequest>(request.request_id)? else {
            return Ok(None);
        };
        if spec != *request {
            return Err(Error::conflict(
                "image import request ID was already used with different input",
            ));
        }
        self.get(id).map(Some)
    }

    fn reusable(&self, cache_key: &str) -> Result<Option<Preparation>> {
        Ok(self.catalog.reusable(cache_key)?)
    }

    pub(crate) fn publish_registry_name(
        &self,
        project: ProjectId,
        name: &str,
        runtime: Runtime,
        id: PreparationId,
    ) -> Result<()> {
        Ok(self.catalog.put_name(project, name, runtime, id)?)
    }

    // Shares a name of `default` with every project, or stops sharing it.
    pub(crate) fn share(&self, name: &str, shared: bool) -> Result<()> {
        if self.catalog.share(name, shared)? {
            Ok(())
        } else {
            Err(Error::not_found(format!(
                "image {name} is not named in the default project"
            )))
        }
    }

    pub(crate) fn holds(&self, project: ProjectId, id: PreparationId) -> Result<bool> {
        Ok(self.catalog.holds(project, id)?)
    }

    // Whether a name the project sees resolves to this prepared image.
    pub(crate) fn names_image(&self, project: ProjectId, image: &ContentDigest) -> Result<bool> {
        Ok(self.list(Some(project))?.into_iter().any(|entry| {
            matches!(entry.preparation.state, State::Ready { image: ref ready, .. } if ready.id == *image)
        }))
    }

    pub fn get(&self, id: PreparationId) -> Result<Preparation> {
        self.catalog
            .preparation(id)?
            .ok_or_else(|| Error::not_found("image preparation not found"))
    }

    // The names a project sees, or every name when `project` is `None`.
    pub fn list(&self, project: Option<ProjectId>) -> Result<Vec<CatalogEntry>> {
        Ok(self
            .catalog
            .catalog(project)?
            .into_iter()
            .map(|name| CatalogEntry {
                name: name.name,
                shared: name.shared,
                preparation: name.record,
            })
            .collect())
    }

    pub fn inspect(
        &self,
        project: ProjectId,
        name: &str,
        runtime: Option<Runtime>,
    ) -> Result<CatalogEntry> {
        let found = self
            .catalog
            .resolve(project, name, runtime)?
            .ok_or_else(|| Error::not_found("image is not imported"))?;
        Ok(CatalogEntry {
            name: found.name,
            shared: found.shared,
            preparation: found.record,
        })
    }

    pub(crate) fn lookup(
        &self,
        project: ProjectId,
        name: &str,
        runtime: Option<Runtime>,
    ) -> Result<CatalogEntry> {
        match self.inspect(project, name, runtime) {
            Ok(entry) => Ok(entry),
            Err(error) if error.is_not_found() => {
                let reference = name.parse::<capsid_model::RegistryReference>()?;
                self.inspect(project, &reference.to_string(), runtime)
            }
            Err(error) => Err(error),
        }
    }

    pub(crate) fn inspection(&self, project: ProjectId, name: &str) -> Result<ImageInspection> {
        let entry = match self.lookup(project, name, None) {
            Ok(entry) => entry,
            Err(error) if error.is_not_found() => {
                let id = name.parse::<PreparationId>().map_err(|_| error)?;
                // A preparation is visible only through a name the project sees.
                if !self.catalog.holds(project, id)? {
                    return Err(Error::not_found("image is not imported"));
                }

                let preparation = self.get(id)?;
                CatalogEntry {
                    name: preparation.request.name.clone(),
                    shared: false,
                    preparation,
                }
            }
            Err(error) => return Err(error),
        };
        Ok(inspection::inspect(&self.root, entry))
    }

    pub(crate) fn reservations(&self) -> Result<Reservations> {
        self.jobs()?
            .iter()
            .filter(|job| matches!(job.state, State::Preparing { .. } | State::Unknown { .. }))
            .try_fold(Reservations::default(), |reserved, job| {
                let config: Config =
                    capsid_host::read_json(&self.root.preparation(job.id).config())?;
                Ok(reserved
                    + Reservations {
                        memory_mib: BUILDER_MEMORY_MIB,
                        disk_bytes: disk_reservation(&self.root, &config)?,
                    })
            })
    }

    pub(crate) fn cache_roots(&self, all: bool) -> Result<Roots> {
        let mut roots = Roots::default();
        if !all {
            for entry in self.list(None)? {
                if let State::Ready { image, .. } = entry.preparation.state {
                    roots.images.insert(image.id);
                }
            }
        }

        for job in self.jobs()? {
            if job.cleanup == CleanupState::ResourcesRemoved {
                continue;
            }

            roots.objects.insert(job.request.archive.clone());
            if let State::Ready { image, .. } = &job.state {
                roots.images.insert(image.id.clone());
            }

            roots.preparations.push((job.id, job.attempt));
        }

        pull::cache_roots(&self.root, self, &mut roots)?;
        Ok(roots)
    }

    pub(crate) fn eviction_candidates(
        &self,
        images: &[ContentDigest],
    ) -> Result<Vec<PreparationId>> {
        Ok(self
            .jobs()?
            .into_iter()
            .filter_map(|job| {
                matches!(&job.state, State::Ready { image, .. } if images.contains(&image.id))
                    .then_some(job.id)
            })
            .collect())
    }

    pub(crate) fn newer_cache_roots(
        &self,
        evicted: &[PreparationId],
    ) -> Result<Vec<ContentDigest>> {
        Ok(self
            .jobs()?
            .into_iter()
            .filter_map(|job| match job.state {
                State::Ready { image, .. }
                    if job.availability == Availability::Available
                        && !evicted.contains(&job.id) =>
                {
                    Some(image.id)
                }
                _ => None,
            })
            .collect())
    }

    pub(crate) fn evict(&mut self, ids: &[PreparationId]) -> Result<()> {
        let mut jobs = self.jobs()?;
        let transaction = self.catalog.transaction()?;
        for job in &mut jobs {
            if ids.contains(&job.id) {
                job.availability = Availability::Evicted;
                transaction.put_preparation(job.id, job)?;
                transaction.remove_names(job.id)?;
            }
        }
        Ok(transaction.commit()?)
    }

    pub(crate) fn reconcile(&mut self, shared: Reservations) -> Result<()> {
        self.children
            .retain_mut(|child| !matches!(child.try_wait(), Ok(Some(_))));
        let jobs = self.jobs()?;
        self.launches.retain(|id, _| {
            jobs.iter()
                .any(|job| job.id == *id && matches!(job.state, State::Preparing { .. }))
        });
        for mut job in jobs {
            if job.cleanup == CleanupState::ResourcesRemoved {
                continue;
            }

            let directory = self.root.preparation(job.id);
            if let Some(observation) = guard::observe(&self.root, job.id, job.attempt, &self.boot)?
            {
                observe_guard(&mut job, observation);
                self.save(&job)?;
            } else if let Some(snapshot) =
                capsid_host::read_json_optional::<Snapshot>(&directory.status())?
            {
                let settled = self.observe_unguarded(&mut job, &directory, snapshot)?;
                self.save(&job)?;
                if !settled {
                    continue;
                }
            }

            if job.cleanup == CleanupState::TerminationConfirmed {
                self.remove_resources(&mut job, &directory)?;
            } else if !directory.status().exists()
                && !directory.guard().exists()
                && matches!(job.state, State::Preparing { .. })
            {
                self.launch(&job)?;
            } else if matches!(job.state, State::Queued) {
                self.start(&mut job, &directory, shared)?;
            }
        }
        Ok(())
    }

    // Reads a preparation whose guard record is gone. Returns false while
    // formatter termination is unconfirmed, which leaves its resources alone.
    fn observe_unguarded(
        &self,
        job: &mut Preparation,
        directory: &PreparationDir,
        mut snapshot: Snapshot,
    ) -> Result<bool> {
        if snapshot.id != job.id || snapshot.attempt != job.attempt {
            return Err(Error::internal("builder snapshot identity does not match"));
        }

        let current = snapshot.host_boot_id == self.boot;
        let supervisor_live = current && capsid_host::process_is_live(&snapshot.supervisor)?;
        if current && !supervisor_live {
            let final_snapshot: Snapshot = capsid_host::read_json(&directory.status())?;
            if final_snapshot.id != job.id
                || final_snapshot.attempt != job.attempt
                || final_snapshot.supervisor != snapshot.supervisor
                || final_snapshot.host_boot_id != snapshot.host_boot_id
            {
                return Err(Error::internal("builder snapshot changed owners"));
            }

            snapshot = final_snapshot;
            job.resolution = snapshot.resolution.clone();
            if let Some(reason) = formatter_unconfirmed(&snapshot.formatter)? {
                job.state = State::Unknown {
                    reason: reason.to_owned(),
                };
                return Ok(false);
            }
        }

        job.resolution = snapshot.resolution.clone();
        let interrupted = |reason: &str| State::Failed {
            category: FailureCategory::Interrupted,
            reason: reason.to_owned(),
        };
        if supervisor_live {
            job.state = State::Preparing {
                stage: match &snapshot.state {
                    ExecutionState::Preparing { stage } => stage.clone(),
                    _ => "publishing".to_owned(),
                },
            };
        } else if matches!(snapshot.runtime, ProcessState::Exited { .. }) {
            job.state = terminal_state(Some(&snapshot));
            job.cleanup = CleanupState::TerminationConfirmed;
        } else if !current {
            job.state = interrupted("host reboot interrupted image preparation");
            job.cleanup = CleanupState::TerminationConfirmed;
        } else if let ProcessState::Running { process } = &snapshot.runtime {
            capsid_host::terminate_process(process)?;
            if !capsid_host::process_is_live(process)? {
                job.state =
                    interrupted("builder supervisor disappeared; its recorded VMM was terminated");
                job.cleanup = CleanupState::TerminationConfirmed;
            }
        } else if matches!(snapshot.runtime, ProcessState::NotStarted) {
            job.state = interrupted(
                "builder supervisor disappeared before VMM startup; its formatter has terminated",
            );
            job.cleanup = CleanupState::TerminationConfirmed;
        } else {
            job.state = State::Unknown {
                reason: "builder supervisor disappeared without an authoritative VMM spawn result"
                    .to_owned(),
            };
        }
        Ok(true)
    }

    fn remove_resources(
        &mut self,
        job: &mut Preparation,
        directory: &PreparationDir,
    ) -> Result<()> {
        let config: Config = capsid_host::read_json(&directory.config())?;
        if config.mode == RuntimeMode::Jailed && systemd::cgroup_directory(config.attempt).exists()
        {
            return Ok(());
        }

        let vm = if config.mode == RuntimeMode::Jailed {
            self.root
                .join("jails/firecracker")
                .join(config.attempt.to_string())
        } else {
            executor::runtime_dir(&self.root, &config)
        };
        for path in [vm, directory.input()] {
            if path.exists() {
                fs::remove_dir_all(path)?;
            }
        }

        capsid_host::sync_directory(directory)?;
        job.cleanup = CleanupState::ResourcesRemoved;
        self.save(job)
    }

    fn start(
        &mut self,
        job: &mut Preparation,
        directory: &PreparationDir,
        shared: Reservations,
    ) -> Result<()> {
        let builders = self.reservations()?;
        if builders.memory_mib >= u64::from(self.concurrency.0) * BUILDER_MEMORY_MIB
            || !admitted(
                &self.root,
                shared,
                builders,
                &capsid_host::read_json::<Config>(&directory.config())?,
            )?
        {
            return Ok(());
        }

        job.state = State::Preparing {
            stage: "starting".to_owned(),
        };
        self.save(job)?;
        self.launch(job)
    }

    fn jobs(&self) -> Result<Vec<Preparation>> {
        Ok(self.catalog.preparations()?)
    }

    fn save(&self, job: &Preparation) -> Result<()> {
        Ok(self.catalog.put_preparation(job.id, job)?)
    }

    fn launch(&mut self, job: &Preparation) -> Result<()> {
        let now = Instant::now();
        if self
            .launches
            .get(&job.id)
            .is_some_and(|last| now.duration_since(*last) < LAUNCH_RETRY_INTERVAL)
        {
            return Ok(());
        }

        self.launches.insert(job.id, now);
        let directory = self.root.preparation(job.id);
        if !directory.launch_intent().exists() {
            let mut file = File::options()
                .write(true)
                .create_new(true)
                .open(directory.launch_intent())?;
            file.write_all(
                b"Supervisor must durably claim this image preparation before creating a VMM.\n",
            )?;
            file.sync_all()?;
            capsid_host::sync_directory(&directory)?;
        }

        let mut command = if self.mode == RuntimeMode::Jailed {
            let mut command = Command::new("systemd-run");
            command
                .args([
                    "--quiet",
                    "--collect",
                    "--service-type=exec",
                    "--property=Restart=no",
                    "--property=KillMode=control-group",
                    "--property=TasksMax=64",
                ])
                .arg(format!("--property=MemoryMax={BUILDER_MEMORY_MIB}M"))
                .arg(format!("--property=CPUQuota={}%", BUILDER_VCPUS * 100))
                .arg(format!("--unit={}", systemd::unit_name(job.attempt)))
                .args(capsid_host::systemd::unit_environment())
                .arg(&self.drivers.executable);
            command
        } else {
            Command::new(&self.drivers.executable)
        };
        command
            .args(Invocation::new(&self.root, Task::PrepareImage { id: job.id }).args())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if self.mode == RuntimeMode::Jailed {
            if !command.status()?.success() {
                return Err(Error::internal(
                    "could not launch image preparation service",
                ));
            }
        } else {
            self.children.push(command.spawn()?);
        }
        Ok(())
    }
}

fn terminal_state(snapshot: Option<&Snapshot>) -> State {
    match snapshot.map(|snapshot| &snapshot.state) {
        Some(ExecutionState::Ready { image, cache_hit }) => State::Ready {
            image: image.clone(),
            cache_hit: *cache_hit,
        },
        Some(ExecutionState::Failed { reason, category }) => State::Failed {
            reason: reason.clone(),
            category: *category,
        },
        _ => State::Failed {
            category: FailureCategory::Interrupted,
            reason: "builder exited without a result".to_owned(),
        },
    }
}

pub(crate) fn snapshot_images(
    root: &Path,
    jobs: &[(PreparationId, AttemptId)],
) -> Result<Vec<ContentDigest>> {
    let mut images = Vec::new();
    for (id, attempt) in jobs {
        let path = root.preparation(*id).status();
        let Some(snapshot) = capsid_host::read_json_optional::<Snapshot>(&path)? else {
            continue;
        };
        if snapshot.id != *id || snapshot.attempt != *attempt {
            return Err(Error::internal("builder snapshot identity does not match"));
        }
        if let ExecutionState::Ready { image, .. } = snapshot.state {
            images.push(image.id);
        }
    }
    Ok(images)
}

fn admitted(
    root: &Path,
    shared: Reservations,
    builders: Reservations,
    config: &Config,
) -> Result<bool> {
    let HostMemory {
        total_mib: total_memory,
        available_mib: available_memory,
    } = admission::host_memory()?;
    let disk = rustix::fs::statvfs(root)?;
    Ok(
        (shared + builders).fits_memory(total_memory, BUILDER_MEMORY_MIB)
            && builders.fits_memory(available_memory, BUILDER_MEMORY_MIB)
            && (shared + builders).fits_disk(
                disk.f_bavail.saturating_mul(disk.f_frsize),
                disk_reservation(root, config)?,
            ),
    )
}

fn disk_reservation(root: &Path, config: &Config) -> Result<u64> {
    let archive = root.artifact(&config.request.archive).metadata()?.len();
    let input_disk = (archive.div_ceil(1024 * 1024) + 16).max(32) * 1024 * 1024;
    Ok(2048 * 1024 * 1024
        + archive
        + input_disk
        + 2 * config.assets.kernel.size_bytes
        + config.assets.builder.size_bytes
        + config.assets.runtime.size_bytes)
}

fn observe_guard(job: &mut Preparation, observation: guard::Observation) {
    let (snapshot, state, terminated) = match observation {
        guard::Observation::Active { snapshot } => {
            let stage = match snapshot.as_ref().map(|snapshot| &snapshot.state) {
                Some(ExecutionState::Preparing { stage }) => stage.clone(),
                Some(ExecutionState::Ready { .. }) => "publishing".to_owned(),
                Some(ExecutionState::Failed { .. }) => "stopping".to_owned(),
                None => "starting".to_owned(),
            };
            (snapshot, State::Preparing { stage }, false)
        }
        guard::Observation::Terminated { snapshot, outcome } => {
            let state = match outcome {
                guard::Outcome::WorkerFinished { .. } => terminal_state(snapshot.as_ref()),
                guard::Outcome::Failed { failure } => State::Failed {
                    reason: failure.reason,
                    category: failure.category,
                },
            };
            (snapshot, state, true)
        }
        guard::Observation::Unknown { snapshot, reason } => {
            (snapshot, State::Unknown { reason }, false)
        }
    };
    if let Some(snapshot) = snapshot {
        job.resolution = snapshot.resolution;
    }

    job.state = state;
    if terminated {
        job.cleanup = CleanupState::TerminationConfirmed;
    }
}

// A formatter left behind by a lost supervisor must be confirmed dead before
// the preparation can settle.
fn formatter_unconfirmed(formatter: &executor::FormatterState) -> Result<Option<&'static str>> {
    match formatter {
        executor::FormatterState::Running { process } => {
            capsid_host::terminate_process(process)?;
            Ok(capsid_host::process_is_live(process)?
                .then_some("builder formatter termination remains unconfirmed"))
        }
        executor::FormatterState::Starting => Ok(Some(
            "builder supervisor disappeared without an authoritative formatter spawn result",
        )),
        executor::FormatterState::NotStarted | executor::FormatterState::Exited { .. } => Ok(None),
    }
}

fn validate_local(request: &ImportRequest) -> Result<()> {
    if IMAGE_ALIAS.validate(&request.name).is_err()
        || request.reference.as_ref().is_some_and(|value| {
            value.is_empty() || value.len() > MAX_REFERENCE_BYTES || value.contains(['\0', '\n'])
        })
    {
        return Err(Error::internal("invalid local image name or OCI reference"));
    }
    Ok(())
}

fn check_source(source: &Path) -> Result<()> {
    let metadata = source.metadata().map_err(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            Error::from(ImageFailure::new(
                FailureCategory::ContentUnavailable,
                "source archive is missing",
            ))
        } else {
            Error::from(error)
        }
    })?;
    if !metadata.is_file() {
        return Err(Error::from(ImageFailure::new(
            FailureCategory::InvalidInput,
            "source archive is not a regular file",
        )));
    }

    if metadata.len() > MAX_SOURCE_BYTES {
        return Err(Error::from(ImageFailure::new(
            FailureCategory::ResourceLimit,
            "source archive exceeds 4 GiB",
        )));
    }
    Ok(())
}

fn check_name_owner(
    transaction: &ImageTransaction<'_>,
    project: ProjectId,
    request: &ImportRequest,
    id: PreparationId,
) -> Result<()> {
    let owner = transaction.name_owner::<Preparation>(project, &request.name, request.runtime)?;
    let Some((_, current)) = owner.filter(|(owner, _)| *owner != id) else {
        return Ok(());
    };
    if matches!(current.state, State::Failed { .. }) {
        return Ok(());
    }
    Err(Error::conflict(
        "image name is already reserved for another conversion",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_import_retries_and_shared_aliases_keep_one_durable_preparation() -> Result {
        let temporary = tempfile::tempdir()?;
        let root = temporary.path().join("owned");
        capsid_host::private_directory(&root)?;
        capsid_host::private_directory(&root.artifacts())?;
        let assets = root.join("bundle");
        capsid_host::private_directory(&assets)?;
        let mut artifacts = serde_json::Map::new();
        for name in ["vmlinux", "builder.ext4", "runtime.ext4", "capsid-agent"] {
            let bytes = name.as_bytes();
            fs::write(assets.join(name), bytes)?;
            artifacts.insert(name.to_owned(),serde_json::json!({"path":name,"size_bytes":bytes.len(),"digest":ContentDigest::of(bytes)}));
        }
        let path = assets.join("builder.json");
        fs::write(
            &path,
            serde_json::to_vec(
                &serde_json::json!({"schema_version":capsid_protocol::builder::BUNDLE_SCHEMA_VERSION,"preparer":capsid_protocol::builder::PREPARER,"builder_protocol_version":capsid_protocol::builder::VERSION,"guest_protocol_version":capsid_protocol::VERSION,"architecture":"x86_64","firecracker_version":"1.17.0","artifacts":artifacts}),
            )?,
        )?;
        let archive = ContentDigest::read(&b"opaque archive"[..])?;
        fs::write(root.artifact(&archive), b"opaque archive")?;
        let drivers = crate::testing::drivers;
        let mut store = Controller::open(
            &root,
            RuntimeMode::DiagnosticUnjailed,
            drivers(),
            Some(&path),
            BuilderConcurrency::default(),
        )?;
        let request = ImportRequest {
            request_id: RequestId::new(),
            archive,
            name: "first".to_owned(),
            reference: None,
            runtime: Runtime::Firecracker,
        };
        let first = store.import(ProjectId::DEFAULT, request.clone())?;
        let alias = store.import(
            ProjectId::DEFAULT,
            ImportRequest {
                request_id: RequestId::new(),
                name: "alias".to_owned(),
                ..request.clone()
            },
        )?;
        assert_eq!(first.id, alias.id);
        assert_eq!(first.attempt, alias.attempt);
        assert_eq!(store.list(None)?.len(), 2);

        // Another project sees neither the names nor the preparation until
        // `default` shares a name.
        let team = ProjectId::new();
        assert!(store.lookup(team, "first", None).is_err());
        assert!(store.inspection(team, &first.id.to_string()).is_err());
        assert!(store.list(Some(team))?.is_empty());
        store.share("first", true)?;
        let shared = store.lookup(team, "first", None)?;
        assert!(shared.shared);
        assert!(store.holds(team, first.id)?);
        assert_eq!(store.list(Some(team))?.len(), 1);
        assert!(!store.lookup(ProjectId::DEFAULT, "first", None)?.shared);
        assert!(store.share("missing", true).is_err());
        store.share("first", false)?;
        assert!(store.lookup(team, "first", None).is_err());
        drop(store);
        let mut reopened = Controller::open(
            &root,
            RuntimeMode::DiagnosticUnjailed,
            drivers(),
            Some(&path),
            BuilderConcurrency::default(),
        )?;
        let retry = reopened.import(ProjectId::DEFAULT, request.clone())?;
        assert_eq!(retry.id, first.id);
        assert_eq!(retry.attempt, first.attempt);
        let mut completed = retry.clone();
        completed.state = State::Ready {
            image: Box::new(PreparedRecord {
                id: ContentDigest::of(b"prepared"),
                manifest: ContentDigest::read(b"manifest".as_slice())?,
                defaults: ImageDefaults {
                    entrypoint: vec!["/app".to_owned()],
                    command: Vec::new(),
                    environment: Default::default(),
                    working_directory: "/".to_owned(),
                    user: "0".to_owned(),
                    stop_signal: "SIGTERM".to_owned(),
                },
                assets: "assets".to_owned(),
                conversion: None,
            }),
            cache_hit: false,
        };
        completed.cleanup = CleanupState::ResourcesRemoved;
        reopened.save(&completed)?;

        // A name in any project keeps its image through a prune, not only
        // names in `default`.
        let team_archive = ContentDigest::read(&b"team archive"[..])?;
        fs::write(root.artifact(&team_archive), b"team archive")?;
        let team = ProjectId::new();
        let mut team_image = reopened.import(
            team,
            ImportRequest {
                request_id: RequestId::new(),
                archive: team_archive,
                name: "team-only".to_owned(),
                ..request.clone()
            },
        )?;
        let State::Ready { image, .. } = &completed.state else {
            return Err("the fixture preparation is not ready".into());
        };
        let mut team_record = image.clone();
        team_record.id = ContentDigest::of(b"team prepared");
        team_image.state = State::Ready {
            image: team_record,
            cache_hit: false,
        };
        team_image.cleanup = CleanupState::ResourcesRemoved;
        reopened.save(&team_image)?;
        let roots = reopened.cache_roots(false)?;
        assert!(roots.images.contains(&ContentDigest::of(b"team prepared")));
        assert!(roots.images.contains(&ContentDigest::of(b"prepared")));
        reopened.evict(&[team_image.id])?;

        reopened.evict(&[completed.id])?;
        assert!(reopened.list(None)?.is_empty());
        let historical = reopened.import(ProjectId::DEFAULT, request.clone())?;
        assert_eq!(historical.id, first.id);
        assert_eq!(historical.availability, Availability::Evicted);
        assert!(matches!(historical.state, State::Ready { .. }));
        let replacement = reopened.import(
            ProjectId::DEFAULT,
            ImportRequest {
                request_id: RequestId::new(),
                ..request.clone()
            },
        )?;
        assert_ne!(replacement.id, first.id);
        assert_eq!(replacement.availability, Availability::Available);
        assert!(
            reopened
                .import(
                    ProjectId::DEFAULT,
                    ImportRequest {
                        name: "changed".to_owned(),
                        ..request
                    }
                )
                .is_err()
        );
        Ok(())
    }
}
