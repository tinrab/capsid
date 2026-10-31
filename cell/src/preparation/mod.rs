//! Durable OCI image jobs and a local image catalog, separate from instances.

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

use cell_image::failure::FailureCategory;
use cell_image::{ContentDigest, ImageDefaults, builder::MAX_SOURCE_BYTES};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::{
    admission::Reservations,
    domain::{AttemptId, CleanupState, PreparationId, RequestId, Runtime},
    host,
    pruning::Roots,
    pull, store,
    supervisor::{self, ProcessState, RuntimeMode},
    worker::DriverPaths,
};
use assets::Assets;
use executor::{Config, ExecutionState, Snapshot};

pub use cache::ConversionKey;
pub use executor::run_worker;
pub(crate) use guard::recovery_blockers;
pub use guard::run;
pub use inspection::{
    CacheFootprint, CachedPreparation, CachedSource, ImageCacheInspection, ImageInspection,
};

/// Builder guest RAM: page cache for unpacking and formatting large images.
const BUILDER_GUEST_MIB: u64 = 1024;
/// Builder guest CPUs: decompression and formatting overlap.
const BUILDER_VCPUS: u64 = 2;
/// Builder reservation: guest RAM plus VMM and supervisor overhead.
const BUILDER_MEMORY_MIB: u64 = BUILDER_GUEST_MIB + 128;

/// Check guest bundle compatibility and artifact identities without modifying it.
pub fn validate_guest_assets(path: &Path) -> io::Result<()> {
    Assets::load(path).map(|_| ())
}

/// The verified static guest agent of a guest asset bundle.
pub fn guest_agent(path: &Path) -> io::Result<PathBuf> {
    Ok(Assets::load(path)?.agent.path)
}

/// Maximum admitted builders, including preparations with an uncertain outcome.
#[derive(Debug, Clone, Copy)]
pub struct BuilderConcurrency(u8);

impl Default for BuilderConcurrency {
    fn default() -> Self {
        Self(2)
    }
}

impl FromStr for BuilderConcurrency {
    type Err = io::Error;

    fn from_str(value: &str) -> io::Result<Self> {
        match value.parse::<u8>() {
            Ok(limit @ 1..=4) => Ok(Self(limit)),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "builder concurrency must be 1..=4",
            )),
        }
    }
}

/// An OCI archive already transferred as immutable content, never a client path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImportRequest {
    /// Stable request identity for retries.
    pub request_id: RequestId,
    /// SHA-256 identity of the archive bytes.
    pub archive: ContentDigest,
    /// Local image alias to reserve.
    pub name: String,
    /// Optional OCI layout reference annotation.
    pub reference: Option<String>,
    /// The runtime the image is prepared for.
    #[serde(default)]
    pub runtime: Runtime,
}

/// Immutable converted image and its preserved OCI configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedRecord {
    /// Cell's internal prepared-manifest content identity.
    pub id: String,
    /// Selected immutable OCI manifest digest.
    pub manifest: ContentDigest,
    /// Process defaults from the OCI image configuration.
    pub defaults: ImageDefaults,
    /// Kernel, runtime, and builder fingerprint.
    pub assets: String,
    /// Canonical identity, absent on records created before builder resolution.
    #[serde(default)]
    pub conversion: Option<ConversionKey>,
}

/// Image operation state, independent of application launch and exit.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PreparationState {
    /// Waiting for admitted builder capacity.
    Queued,
    /// An independent supervisor owns preparation.
    Preparing {
        /// Current preparation stage.
        stage: String,
    },
    /// Complete, verified, published artifacts.
    Ready {
        /// Prepared image identity and defaults.
        image: Box<PreparedRecord>,
        /// This operation validated an existing canonical conversion.
        #[serde(default)]
        cache_hit: bool,
    },
    /// A confirmed preparation failure.
    Failed {
        /// Operator diagnostic.
        reason: String,
        /// Typed failure origin.
        category: FailureCategory,
    },
    /// Execution cannot be established safely.
    Unknown {
        /// Why automatic replay is unsafe.
        reason: String,
    },
}

/// Immutable selection persisted before application layer materialization.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedSource {
    /// Selected OCI manifest digest.
    pub manifest: ContentDigest,
    /// Manifest and complete preparation recipe identity.
    pub conversion: ConversionKey,
}

/// One durable conversion, possibly shared by multiple import requests and aliases.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Preparation {
    /// Stable preparation identity.
    pub id: PreparationId,
    /// One builder VM boot identity.
    pub attempt: AttemptId,
    /// First importing request.
    pub request: ImportRequest,
    /// Current conversion result.
    pub state: PreparationState,
    /// Confirmed resource cleanup progress.
    pub cleanup: CleanupState,
    /// Source selection, independent of transport bytes and local alias.
    #[serde(default)]
    pub resolution: Option<ResolvedSource>,
    /// Historical completion remains visible after explicit cache eviction.
    #[serde(default)]
    pub availability: Availability,
}

/// Whether a completed operation's artifacts remain in the node cache.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Availability {
    /// Not evicted by cache collection.
    #[default]
    Available,
    /// Completed result retained as history, with cache files explicitly evicted.
    Evicted,
}

/// An inspectable local alias and its preparation operation.
#[derive(Debug, Serialize, Deserialize)]
pub struct CatalogEntry {
    /// Local image alias.
    pub name: String,
    /// Shared conversion state.
    pub preparation: Preparation,
}

/// Single-writer catalog and reconciliation of independent builder supervisors.
pub struct ImageJobs {
    root: PathBuf,
    connection: Connection,
    assets: Option<Assets>,
    paths: DriverPaths,
    mode: RuntimeMode,
    boot: String,
    children: Vec<Child>,
    launches: HashMap<PreparationId, Instant>,
    concurrency: BuilderConcurrency,
}

impl ImageJobs {
    pub(crate) fn management_runtime(&self) -> Option<supervisor::ManagementRuntime> {
        self.assets
            .as_ref()
            .map(|assets| supervisor::ManagementRuntime {
                kernel: assets.kernel.clone(),
                runtime: assets.runtime.clone(),
            })
    }
    /// Open durable image state. Assets are selected by the host administrator.
    pub fn open(
        root: PathBuf,
        assets: Option<&Path>,
        mode: RuntimeMode,
        paths: DriverPaths,
        concurrency: BuilderConcurrency,
    ) -> io::Result<Self> {
        supervisor::private_directory(&root.join("preparations"))?;
        supervisor::private_directory(&root.join("conversions"))?;
        let connection =
            store::open_version(&root.join("images.db"), 3).map_err(io::Error::other)?;
        connection
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS preparations(id TEXT PRIMARY KEY, cache_key
            TEXT NOT NULL, record TEXT NOT NULL); CREATE INDEX IF NOT EXISTS
            preparation_cache ON preparations(cache_key); CREATE TABLE IF NOT EXISTS
            imports(request TEXT PRIMARY KEY, spec TEXT NOT NULL, preparation TEXT
            NOT NULL REFERENCES preparations(id)); CREATE TABLE IF NOT EXISTS
            image_names(name TEXT NOT NULL, runtime TEXT NOT NULL, preparation TEXT NOT
            NULL REFERENCES preparations(id), PRIMARY KEY(name, runtime)); PRAGMA
            user_version=3;",
            )
            .map_err(io::Error::other)?;
        Ok(Self {
            root,
            connection,
            assets: assets.map(Assets::load).transpose()?,
            paths,
            mode,
            boot: host::boot_id()?,
            children: Vec::new(),
            launches: Default::default(),
            concurrency,
        })
    }

    /// Reject acquisition before network work when no builder assets are configured.
    pub(crate) fn require_assets(&self) -> io::Result<()> {
        if self.assets.is_none() {
            return Err(io::Error::other(
                "image acquisition needs a guest asset bundle; configure the daemon with --guest-assets",
            ));
        }
        Ok(())
    }

    /// Persist request deduplication and an alias before launching any builder.
    pub fn import(&mut self, request: ImportRequest) -> io::Result<Preparation> {
        self.import_inner(request, true)
    }

    /// Prepare a registry source without publishing its mutable name early.
    pub(crate) fn import_registry(&mut self, request: ImportRequest) -> io::Result<Preparation> {
        let reference = request
            .name
            .parse::<cell_registry::RegistryReference>()
            .map_err(io::Error::other)?;
        if reference.to_string() != request.name {
            return Err(io::Error::other(
                "registry preparation requires a normalized reference",
            ));
        }
        self.import_inner(request, false)
    }

    fn import_inner(
        &mut self,
        request: ImportRequest,
        local_alias: bool,
    ) -> io::Result<Preparation> {
        if local_alias
            && (crate::image::validate_alias(&request.name).is_err()
                || request
                    .reference
                    .as_ref()
                    .is_some_and(|v| v.is_empty() || v.len() > 128 || v.contains(['\0', '\n'])))
        {
            return Err(io::Error::other(
                "invalid local image name or OCI reference",
            ));
        }
        let existing: Option<(String, String)> = self
            .connection
            .query_row(
                "SELECT spec,preparation FROM imports WHERE request=?1",
                [request.request_id.to_string()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(io::Error::other)?;
        if let Some((spec, id)) = existing {
            if serde_json::from_str::<ImportRequest>(&spec).map_err(io::Error::other)? != request {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "image import request ID was already used with different input",
                ));
            }
            return self.get(id.parse().map_err(io::Error::other)?);
        }
        let assets = self.assets.clone().ok_or_else(|| {
            io::Error::other(
                "image import needs a guest asset bundle; configure the daemon with --guest-assets",
            )
        })?;
        let source = self.root.join("artifacts").join(request.archive.hex());
        let metadata = source.metadata().map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                io::Error::other(cell_image::failure::ImageFailure::new(
                    FailureCategory::ContentUnavailable,
                    "source archive is missing",
                ))
            } else {
                error
            }
        })?;
        if !metadata.is_file() {
            return Err(io::Error::other(cell_image::failure::ImageFailure::new(
                FailureCategory::InvalidInput,
                "source archive is not a regular file",
            )));
        }
        if metadata.len() > MAX_SOURCE_BYTES {
            return Err(io::Error::other(cell_image::failure::ImageFailure::new(
                FailureCategory::ResourceLimit,
                "source archive exceeds 4 GiB",
            )));
        }
        // This transport key avoids repeated conversion of identical uploads.
        // The resulting OCI manifest digest remains the semantic image identity.
        let cache_key = crate::image::content_id(
            serde_json::to_string(&(
                request.archive.clone(),
                request.reference.clone(),
                assets.fingerprint(),
                request.runtime,
            ))
            .map_err(io::Error::other)?
            .as_bytes(),
        );
        let old: Option<String> = self
            .connection
            .query_row(
                "SELECT record FROM preparations WHERE cache_key=?1 AND
            json_extract(record,'$.state.kind')!='failed' AND
            COALESCE(json_extract(record,'$.availability'),'available')='available'
            ORDER BY rowid LIMIT 1",
                [&cache_key],
                |row| row.get(0),
            )
            .optional()
            .map_err(io::Error::other)?;
        let (job, created) = match old {
            Some(record) => (
                serde_json::from_str::<Preparation>(&record).map_err(io::Error::other)?,
                false,
            ),
            None => (
                Preparation {
                    id: PreparationId::new(),
                    attempt: AttemptId::new(),
                    request: request.clone(),
                    state: PreparationState::Queued,
                    cleanup: CleanupState::Pending,
                    resolution: None,
                    availability: Availability::Available,
                },
                true,
            ),
        };
        let transaction = self.connection.transaction().map_err(io::Error::other)?;
        let owner: Option<String> = transaction
            .query_row(
                "SELECT preparation FROM image_names WHERE name=?1 AND runtime=?2",
                [request.name.clone(), request.runtime.to_string()],
                |row| row.get(0),
            )
            .optional()
            .map_err(io::Error::other)?;
        if let Some(owner) = owner.filter(|_| local_alias)
            && owner != job.id.to_string()
        {
            let record: String = transaction
                .query_row(
                    "SELECT record FROM preparations WHERE id=?1",
                    [&owner],
                    |row| row.get(0),
                )
                .map_err(io::Error::other)?;
            if !matches!(
                serde_json::from_str::<Preparation>(&record)
                    .map_err(io::Error::other)?
                    .state,
                PreparationState::Failed { .. }
            ) {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "image name is already reserved for another conversion",
                ));
            }
        }
        if created {
            let directory = executor::directory(&self.root, job.id);
            supervisor::private_directory(&directory)?;
            host::atomic_json(
                &directory.join("config.json"),
                &Config {
                    id: job.id,
                    attempt: job.attempt,
                    request: request.clone(),
                    assets,
                    mode: self.mode,
                    paths: self.paths.clone(),
                    host_boot_id: self.boot.clone(),
                    storage_version: 1,
                },
            )?;
            transaction
                .execute(
                    "INSERT INTO preparations(id,cache_key,record) VALUES(?1,?2,?3)",
                    params![
                        job.id.to_string(),
                        cache_key,
                        serde_json::to_string(&job).map_err(io::Error::other)?
                    ],
                )
                .map_err(io::Error::other)?;
        }
        transaction
            .execute(
                "INSERT INTO imports(request,spec,preparation) VALUES(?1,?2,?3)",
                params![
                    request.request_id.to_string(),
                    serde_json::to_string(&request).map_err(io::Error::other)?,
                    job.id.to_string()
                ],
            )
            .map_err(io::Error::other)?;
        if local_alias {
            transaction
                .execute(
                    "INSERT INTO image_names(name,runtime,preparation) VALUES(?1,?2,?3) ON
                CONFLICT(name,runtime) DO UPDATE SET preparation=excluded.preparation",
                    params![
                        request.name,
                        request.runtime.to_string(),
                        job.id.to_string()
                    ],
                )
                .map_err(io::Error::other)?;
        }
        transaction.commit().map_err(io::Error::other)?;
        Ok(job)
    }

    /// Publish a completed registry revision after the pull generation is checked.
    pub(crate) fn publish_registry_name(
        &self,
        name: &str,
        runtime: Runtime,
        id: PreparationId,
    ) -> io::Result<()> {
        self.connection
            .execute(
                "INSERT INTO image_names(name,runtime,preparation) VALUES(?1,?2,?3) ON
            CONFLICT(name,runtime) DO UPDATE SET preparation=excluded.preparation",
                params![name, runtime.to_string(), id.to_string()],
            )
            .map_err(io::Error::other)?;
        Ok(())
    }

    /// Inspect an operation after a CLI disconnect or daemon restart.
    pub fn get(&self, id: PreparationId) -> io::Result<Preparation> {
        let record: Option<String> = self
            .connection
            .query_row(
                "SELECT record FROM preparations WHERE id=?1",
                [id.to_string()],
                |row| row.get(0),
            )
            .optional()
            .map_err(io::Error::other)?;
        serde_json::from_str(&record.ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, "image preparation not found")
        })?)
        .map_err(io::Error::other)
    }

    /// List local aliases with their current preparation state.
    pub fn list(&self) -> io::Result<Vec<CatalogEntry>> {
        let mut statement = self
            .connection
            .prepare(
                "SELECT image_names.name,preparations.record FROM image_names JOIN
            preparations ON preparations.id=image_names.preparation ORDER BY
            image_names.name, image_names.runtime",
            )
            .map_err(io::Error::other)?;
        let rows = statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(io::Error::other)?;
        rows.map(|row| {
            let (name, record) = row.map_err(io::Error::other)?;
            Ok(CatalogEntry {
                name,
                preparation: serde_json::from_str(&record).map_err(io::Error::other)?,
            })
        })
        .collect()
    }

    /// Resolve a local alias without altering its pinned image identity. With
    /// no runtime given, a Firecracker preparation is preferred.
    pub fn inspect(&self, name: &str, runtime: Option<Runtime>) -> io::Result<CatalogEntry> {
        let record: Option<String> = self
            .connection
            .query_row(
                "SELECT preparations.record FROM image_names JOIN preparations ON
                preparations.id=image_names.preparation WHERE image_names.name=?1 AND
                (?2 IS NULL OR image_names.runtime=?2) ORDER BY
                image_names.runtime!='firecracker' LIMIT 1",
                params![name, runtime.map(|runtime| runtime.to_string())],
                |row| row.get(0),
            )
            .optional()
            .map_err(io::Error::other)?;
        let record = record
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "image is not imported"))?;
        Ok(CatalogEntry {
            name: name.to_owned(),
            preparation: serde_json::from_str(&record).map_err(io::Error::other)?,
        })
    }

    /// Prefer an exact local alias, otherwise normalize a registry reference.
    pub(crate) fn lookup(&self, name: &str, runtime: Option<Runtime>) -> io::Result<CatalogEntry> {
        match self.inspect(name, runtime) {
            Ok(entry) => Ok(entry),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let reference = name
                    .parse::<cell_registry::RegistryReference>()
                    .map_err(io::Error::other)?;
                self.inspect(&reference.to_string(), runtime)
            }
            Err(error) => Err(error),
        }
    }

    /// Inspect one catalog entry and its bounded cache metadata without hashing disks.
    pub(crate) fn inspection(&self, name: &str) -> io::Result<ImageInspection> {
        let entry = match self.lookup(name, None) {
            Ok(entry) => entry,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let id = name.parse::<PreparationId>().map_err(|_| error)?;
                let preparation = self.get(id)?;
                CatalogEntry {
                    name: preparation.request.name.clone(),
                    preparation,
                }
            }
            Err(error) => return Err(error),
        };
        Ok(inspection::inspect(&self.root, entry))
    }

    /// Conservative memory reservation for admitted or uncertain builders.
    pub(crate) fn reservations(&self) -> io::Result<Reservations> {
        self.jobs()?
            .iter()
            .filter(|job| {
                matches!(
                    job.state,
                    PreparationState::Preparing { .. } | PreparationState::Unknown { .. }
                )
            })
            .try_fold(Reservations::default(), |reserved, job| {
                let config: Config =
                    host::read_json(&executor::directory(&self.root, job.id).join("config.json"))?;
                Ok(reserved
                    + Reservations {
                        memory_mib: BUILDER_MEMORY_MIB,
                        disk_bytes: disk_reservation(&self.root, &config)?,
                    })
            })
    }

    /// Capture catalog roots on its owning thread, before collection runs.
    pub(crate) fn cache_roots(&self, all: bool) -> io::Result<Roots> {
        let mut roots = Roots::default();
        if !all {
            for entry in self.list()? {
                if let PreparationState::Ready { image, .. } = entry.preparation.state {
                    roots.images.insert(image.id);
                }
            }
        }
        for job in self.jobs()? {
            if job.cleanup == CleanupState::ResourcesRemoved {
                continue;
            }
            roots.objects.insert(job.request.archive.hex().to_owned());
            if let PreparationState::Ready { image, .. } = &job.state {
                roots.images.insert(image.id.clone());
            }
            roots.preparations.push((job.id, job.attempt));
        }
        pull::cache_roots(&self.root, self, &mut roots)?;
        Ok(roots)
    }

    /// Commit eviction independently of historical preparation completion.
    pub(crate) fn eviction_candidates(&self, images: &[String]) -> io::Result<Vec<PreparationId>> {
        Ok(self.jobs()?.into_iter().filter_map(|job| {
            matches!(&job.state, PreparationState::Ready { image, .. } if images.contains(&image.id)).then_some(job.id)
        }).collect())
    }

    /// Protect work completed after an interrupted prune captured its candidates.
    pub(crate) fn newer_cache_roots(&self, evicted: &[PreparationId]) -> io::Result<Vec<String>> {
        Ok(self
            .jobs()?
            .into_iter()
            .filter_map(|job| match job.state {
                PreparationState::Ready { image, .. }
                    if job.availability == Availability::Available
                        && !evicted.contains(&job.id) =>
                {
                    Some(image.id)
                }
                _ => None,
            })
            .collect())
    }

    /// Evict exactly the historical operations selected before the deletion journal.
    pub(crate) fn evict(&mut self, ids: &[PreparationId]) -> io::Result<()> {
        let mut jobs = self.jobs()?;
        let transaction = self.connection.transaction().map_err(io::Error::other)?;
        for job in &mut jobs {
            if ids.contains(&job.id) {
                job.availability = Availability::Evicted;
                transaction
                    .execute(
                        "UPDATE preparations SET record=?1 WHERE id=?2",
                        params![
                            serde_json::to_string(job).map_err(io::Error::other)?,
                            job.id.to_string()
                        ],
                    )
                    .map_err(io::Error::other)?;
                transaction
                    .execute(
                        "DELETE FROM image_names WHERE preparation=?1",
                        [job.id.to_string()],
                    )
                    .map_err(io::Error::other)?;
            }
        }
        transaction.commit().map_err(io::Error::other)
    }

    /// Reconcile builders and admit queued work within node resource limits.
    pub(crate) fn reconcile(&mut self, shared: Reservations) -> io::Result<()> {
        self.children
            .retain_mut(|child| !matches!(child.try_wait(), Ok(Some(_))));
        let jobs = self.jobs()?;
        self.launches.retain(|id, _| {
            jobs.iter()
                .any(|job| job.id == *id && matches!(job.state, PreparationState::Preparing { .. }))
        });
        for mut job in jobs {
            if job.cleanup == CleanupState::ResourcesRemoved {
                continue;
            }
            let directory = executor::directory(&self.root, job.id);
            let guarded = guard::observe(&self.root, job.id, job.attempt, &self.boot)?;
            if let Some(observation) = guarded {
                let (snapshot, state, terminated) = match observation {
                    guard::Observation::Active { snapshot } => {
                        let stage = match snapshot.as_ref().map(|snapshot| &snapshot.state) {
                            Some(ExecutionState::Preparing { stage }) => stage.clone(),
                            Some(ExecutionState::Ready { .. }) => "publishing".to_owned(),
                            Some(ExecutionState::Failed { .. }) => "stopping".to_owned(),
                            None => "starting".to_owned(),
                        };
                        (snapshot, PreparationState::Preparing { stage }, false)
                    }
                    guard::Observation::Terminated { snapshot, outcome } => {
                        let state = match outcome {
                            guard::Outcome::WorkerFinished { .. } => {
                                terminal_state(snapshot.as_ref())
                            }
                            guard::Outcome::Failed { failure } => PreparationState::Failed {
                                reason: failure.reason,
                                category: failure.category,
                            },
                        };
                        (snapshot, state, true)
                    }
                    guard::Observation::Unknown { snapshot, reason } => {
                        (snapshot, PreparationState::Unknown { reason }, false)
                    }
                };
                if let Some(snapshot) = snapshot {
                    job.resolution = snapshot.resolution;
                }
                job.state = state;
                if terminated {
                    job.cleanup = CleanupState::TerminationConfirmed;
                }
                self.save(&job)?;
            } else {
                let snapshot = match host::read_json::<Snapshot>(&directory.join("status.json")) {
                    Ok(snapshot) => Some(snapshot),
                    Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                    Err(error) => return Err(error),
                };
                if let Some(mut snapshot) = snapshot {
                    if snapshot.id != job.id || snapshot.attempt != job.attempt {
                        return Err(io::Error::other("builder snapshot identity does not match"));
                    }
                    let current = snapshot.host_boot_id == self.boot;
                    let supervisor_live = current && host::process_is_live(&snapshot.supervisor)?;
                    if current && !supervisor_live {
                        let final_snapshot: Snapshot =
                            host::read_json(&directory.join("status.json"))?;
                        if final_snapshot.id != job.id
                            || final_snapshot.attempt != job.attempt
                            || final_snapshot.supervisor != snapshot.supervisor
                            || final_snapshot.host_boot_id != snapshot.host_boot_id
                        {
                            return Err(io::Error::other("builder snapshot changed owners"));
                        }
                        snapshot = final_snapshot;
                        job.resolution = snapshot.resolution.clone();
                        match &snapshot.formatter {
                            executor::FormatterState::Running { process } => {
                                host::terminate_process(process)?;
                                if host::process_is_live(process)? {
                                    job.state = PreparationState::Unknown {
                                        reason: "builder formatter termination remains unconfirmed"
                                            .to_owned(),
                                    };
                                    self.save(&job)?;
                                    continue;
                                }
                            }
                            executor::FormatterState::Starting => {
                                job.state = PreparationState::Unknown {
                                reason: "builder supervisor disappeared without an authoritative formatter spawn result".to_owned(),
                            };
                                self.save(&job)?;
                                continue;
                            }
                            _ => {}
                        }
                    }
                    job.resolution = snapshot.resolution.clone();
                    if supervisor_live {
                        job.state = PreparationState::Preparing {
                            stage: match &snapshot.state {
                                ExecutionState::Preparing { stage } => stage.clone(),
                                _ => "publishing".to_owned(),
                            },
                        };
                    } else if matches!(snapshot.runtime, ProcessState::Exited { .. }) {
                        job.state = terminal_state(Some(&snapshot));
                        job.cleanup = CleanupState::TerminationConfirmed;
                    } else if !current {
                        job.state = PreparationState::Failed {
                            category: FailureCategory::Interrupted,
                            reason: "host reboot interrupted image preparation".to_owned(),
                        };
                        job.cleanup = CleanupState::TerminationConfirmed;
                    } else if let ProcessState::Running { process } = &snapshot.runtime {
                        host::terminate_process(process)?;
                        if !host::process_is_live(process)? {
                            job.state = PreparationState::Failed {
                            category: FailureCategory::Interrupted,
                            reason:
                                "builder supervisor disappeared; its recorded VMM was terminated"
                                    .to_owned(),
                        };
                            job.cleanup = CleanupState::TerminationConfirmed;
                        }
                    } else if matches!(snapshot.runtime, ProcessState::NotStarted) {
                        job.state = PreparationState::Failed {
                        category: FailureCategory::Interrupted,
                        reason: "builder supervisor disappeared before VMM startup; its formatter has terminated".to_owned(),
                    };
                        job.cleanup = CleanupState::TerminationConfirmed;
                    } else {
                        job.state=PreparationState::Unknown { reason:"builder supervisor disappeared without an authoritative VMM spawn result".to_owned() };
                    }
                    self.save(&job)?;
                }
            }
            if job.cleanup == CleanupState::TerminationConfirmed {
                let config: Config = host::read_json(&directory.join("config.json"))?;
                if config.mode == RuntimeMode::Jailed
                    && Path::new("/sys/fs/cgroup/system.slice")
                        .join(config.attempt.unit_name())
                        .exists()
                {
                    continue;
                }
                let vm = if config.mode == RuntimeMode::Jailed {
                    self.root
                        .join("jails/firecracker")
                        .join(config.attempt.to_string())
                } else {
                    executor::runtime_dir(&self.root, &config)
                };
                for path in [vm, directory.join("input")] {
                    if path.exists() {
                        fs::remove_dir_all(path)?;
                    }
                }
                File::open(&directory)?.sync_all()?;
                job.cleanup = CleanupState::ResourcesRemoved;
                self.save(&job)?;
                continue;
            }
            if !directory.join("status.json").exists()
                && !directory.join("guard.json").exists()
                && matches!(job.state, PreparationState::Preparing { .. })
            {
                self.launch(&job)?;
            } else if matches!(job.state, PreparationState::Queued) {
                let builders = self.reservations()?;
                if builders.memory_mib < u64::from(self.concurrency.0) * BUILDER_MEMORY_MIB
                    && admitted(
                        &self.root,
                        shared,
                        builders,
                        &host::read_json::<Config>(&directory.join("config.json"))?,
                    )?
                {
                    job.state = PreparationState::Preparing {
                        stage: "starting".to_owned(),
                    };
                    self.save(&job)?;
                    self.launch(&job)?;
                }
            }
        }
        Ok(())
    }

    fn jobs(&self) -> io::Result<Vec<Preparation>> {
        let mut statement = self
            .connection
            .prepare("SELECT record FROM preparations ORDER BY rowid")
            .map_err(io::Error::other)?;
        statement
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(io::Error::other)?
            .map(|row| {
                serde_json::from_str(&row.map_err(io::Error::other)?).map_err(io::Error::other)
            })
            .collect()
    }

    fn save(&self, job: &Preparation) -> io::Result<()> {
        self.connection
            .execute(
                "UPDATE preparations SET record=?1 WHERE id=?2",
                params![
                    serde_json::to_string(job).map_err(io::Error::other)?,
                    job.id.to_string()
                ],
            )
            .map_err(io::Error::other)?;
        Ok(())
    }

    fn launch(&mut self, job: &Preparation) -> io::Result<()> {
        let now = Instant::now();
        if self
            .launches
            .get(&job.id)
            .is_some_and(|last| now.duration_since(*last) < Duration::from_secs(1))
        {
            return Ok(());
        }
        self.launches.insert(job.id, now);
        let directory = executor::directory(&self.root, job.id);
        if !directory.join("launch.intent").exists() {
            let mut file = File::options()
                .write(true)
                .create_new(true)
                .open(directory.join("launch.intent"))?;
            file.write_all(
                b"Supervisor must durably claim this image preparation before creating a VMM.\n",
            )?;
            file.sync_all()?;
            File::open(&directory)?.sync_all()?;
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
                .arg(format!("--unit={}", job.attempt.unit_name()))
                .args(supervisor::unit_environment())
                .arg(&self.paths.cell);
            command
        } else {
            Command::new(&self.paths.cell)
        };
        command
            .args(["internal", "prepare-image"])
            .arg("--state-dir")
            .arg(&self.root)
            .arg("--id")
            .arg(job.id.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if self.mode == RuntimeMode::Jailed {
            if !command.status()?.success() {
                return Err(io::Error::other(
                    "could not launch image preparation service",
                ));
            }
        } else {
            self.children.push(command.spawn()?);
        }
        Ok(())
    }
}

fn terminal_state(snapshot: Option<&Snapshot>) -> PreparationState {
    match snapshot.map(|snapshot| &snapshot.state) {
        Some(ExecutionState::Ready { image, cache_hit }) => PreparationState::Ready {
            image: image.clone(),
            cache_hit: *cache_hit,
        },
        Some(ExecutionState::Failed { reason, category }) => PreparationState::Failed {
            reason: reason.clone(),
            category: *category,
        },
        _ => PreparationState::Failed {
            category: FailureCategory::Interrupted,
            reason: "builder exited without a result".to_owned(),
        },
    }
}

/// Refresh result ownership after the pruner has claimed free conversion locks.
pub(crate) fn snapshot_images(
    root: &Path,
    jobs: &[(PreparationId, AttemptId)],
) -> io::Result<Vec<String>> {
    let mut images = Vec::new();
    for (id, attempt) in jobs {
        let path = executor::directory(root, *id).join("status.json");
        match host::read_json::<Snapshot>(&path) {
            Ok(snapshot) => {
                if snapshot.id != *id || snapshot.attempt != *attempt {
                    return Err(io::Error::other("builder snapshot identity does not match"));
                }
                if let ExecutionState::Ready { image, .. } = snapshot.state {
                    images.push(image.id);
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(images)
}

fn admitted(
    root: &Path,
    shared: Reservations,
    builders: Reservations,
    config: &Config,
) -> io::Result<bool> {
    let (total_memory, available_memory) = crate::admission::host_memory()?;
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

fn disk_reservation(root: &Path, config: &Config) -> io::Result<u64> {
    let archive = root
        .join("artifacts")
        .join(config.request.archive.hex())
        .metadata()?
        .len();
    let input_disk = (archive.div_ceil(1024 * 1024) + 16).max(32) * 1024 * 1024;
    Ok(2048 * 1024 * 1024
        + archive
        + input_disk
        + 2 * config.assets.kernel.size_bytes
        + config.assets.builder.size_bytes
        + config.assets.runtime.size_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::Firecracker;

    #[test]
    fn import_retries_and_shared_aliases_keep_one_durable_preparation()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = tempfile::tempdir()?;
        let root = temporary.path().join("owned");
        supervisor::private_directory(&root)?;
        supervisor::private_directory(&root.join("artifacts"))?;
        let assets = root.join("bundle");
        supervisor::private_directory(&assets)?;
        let mut artifacts = serde_json::Map::new();
        for name in ["vmlinux", "builder.ext4", "runtime.ext4", "cell-agent"] {
            let bytes = name.as_bytes();
            fs::write(assets.join(name), bytes)?;
            artifacts.insert(name.to_owned(),serde_json::json!({"path":name,"size_bytes":bytes.len(),"sha256":crate::image::content_id(bytes)}));
        }
        let path = assets.join("builder.json");
        fs::write(
            &path,
            serde_json::to_vec(
                &serde_json::json!({"schema_version":cell_image::builder::BUNDLE_SCHEMA_VERSION,"preparer":cell_image::builder::PREPARER,"builder_protocol_version":cell_image::builder::BUILDER_PROTOCOL_VERSION,"guest_protocol_version":cell_protocol::VERSION,"architecture":"x86_64","firecracker_version":"1.17.0","artifacts":artifacts}),
            )?,
        )?;
        let archive = ContentDigest::read(&b"opaque archive"[..])?;
        fs::write(
            root.join("artifacts").join(archive.hex()),
            b"opaque archive",
        )?;
        let paths = || DriverPaths {
            cell: "/unused/cell".into(),
            firecracker: Some(Firecracker {
                firecracker: "/unused/firecracker".into(),
                jailer: "/unused/jailer".into(),
            }),
            docker: None,
        };
        let mut store = ImageJobs::open(
            root.clone(),
            Some(&path),
            RuntimeMode::DiagnosticUnjailed,
            paths(),
            BuilderConcurrency::default(),
        )?;
        let request = ImportRequest {
            request_id: RequestId::new(),
            archive,
            name: "first".to_owned(),
            reference: None,
            runtime: Runtime::Firecracker,
        };
        let first = store.import(request.clone())?;
        let alias = store.import(ImportRequest {
            request_id: RequestId::new(),
            name: "alias".to_owned(),
            ..request.clone()
        })?;
        assert_eq!(first.id, alias.id);
        assert_eq!(first.attempt, alias.attempt);
        assert_eq!(store.list()?.len(), 2);
        drop(store);
        let mut reopened = ImageJobs::open(
            root,
            Some(&path),
            RuntimeMode::DiagnosticUnjailed,
            paths(),
            BuilderConcurrency::default(),
        )?;
        let retry = reopened.import(request.clone())?;
        assert_eq!(retry.id, first.id);
        assert_eq!(retry.attempt, first.attempt);
        let mut completed = retry.clone();
        completed.state = PreparationState::Ready {
            image: Box::new(PreparedRecord {
                id: "a".repeat(64),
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
        reopened.evict(&[completed.id])?;
        assert!(reopened.list()?.is_empty());
        let historical = reopened.import(request.clone())?;
        assert_eq!(historical.id, first.id);
        assert_eq!(historical.availability, Availability::Evicted);
        assert!(matches!(historical.state, PreparationState::Ready { .. }));
        let replacement = reopened.import(ImportRequest {
            request_id: RequestId::new(),
            ..request.clone()
        })?;
        assert_ne!(replacement.id, first.id);
        assert_eq!(replacement.availability, Availability::Available);
        assert!(
            reopened
                .import(ImportRequest {
                    name: "changed".to_owned(),
                    ..request
                })
                .is_err()
        );
        Ok(())
    }
}
