use std::{
    collections::HashMap,
    io,
    path::{Path, PathBuf},
    process::Child,
    time::Instant,
};

use capsid_artifact::Roots;
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_image::MAX_SOURCE_BYTES;
use capsid_image_catalog::{ImageCatalog, ImageTransaction};
use capsid_model::{
    AttemptId, IMAGE_ALIAS, MIB, PreparationId, ProjectId, RegistryReference, Runtime, RuntimeMode,
    image::{Availability, CatalogEntry, ImageInspection, ImportRequest, Preparation, State},
    project::queue_share,
    time::BootId,
    versions,
    worker::CleanupState,
};
use capsid_protocol::{
    ContentDigest,
    image::{FailureCategory, ImageFailure},
};
use capsid_runtime::{Drivers, ManagementRuntime};

use crate::{
    assets::Assets, builds::BuilderConcurrency, executor::Config, inspection, pull, turns::in_turns,
};

const MAX_REFERENCE_BYTES: usize = 128;

// Local imports waiting for a builder on this host.
const MAX_QUEUED_BUILDS: usize = 64;

// The image catalog and the builders that fill it; the builder lifecycle is in `builds`.
pub struct Controller {
    pub(crate) root: PathBuf,
    pub(crate) catalog: ImageCatalog,
    pub(crate) assets: Option<Assets>,
    pub(crate) drivers: Drivers,
    pub(crate) mode: RuntimeMode,
    pub(crate) boot: BootId,
    pub(crate) children: Vec<Child>,
    pub(crate) launches: HashMap<PreparationId, Instant>,
    pub(crate) concurrency: BuilderConcurrency,
}

impl Controller {
    pub fn management_runtime(&self) -> Option<ManagementRuntime> {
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
        self.import_inner(request, Some(project), project)
    }

    // `project` is the project whose pull asked for the preparation.
    pub(crate) fn import_registry(
        &mut self,
        request: ImportRequest,
        project: ProjectId,
    ) -> Result<Preparation> {
        let reference = request.name.parse::<RegistryReference>()?;
        if reference.to_string() != request.name {
            return Err(Error::internal(
                "registry preparation requires a normalized reference",
            ));
        }
        self.import_inner(request, None, project)
    }

    // A local import binds its name in `alias`; a registry preparation's names
    // are published once its pull finishes.
    fn import_inner(
        &mut self,
        request: ImportRequest,
        alias: Option<ProjectId>,
        project: ProjectId,
    ) -> Result<Preparation> {
        if alias.is_some() {
            validate_local(&request)?;
        }

        if let Some(existing) = self.replay(alias, &request)? {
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
        // A local import's preparation carries the project's name and reference,
        // so only registry preparations are shared between projects.
        let cache_key = ContentDigest::of(
            serde_json::to_string(&(
                request.archive.clone(),
                request.reference.clone(),
                assets.fingerprint(),
                request.runtime,
                alias,
            ))?
            .as_bytes(),
        );
        let reusable = self.catalog.reusable(&cache_key)?;
        let created = reusable.is_none();
        // Registry preparations are already bounded by the pull queue.
        if created && alias.is_some() {
            self.admit_build(project)?;
        }

        let job = reusable.unwrap_or_else(|| Preparation {
            id: PreparationId::new(),
            attempt: AttemptId::new(),
            project,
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

        transaction.insert_import(request.request_id, &(alias, &request), job.id)?;
        if let Some(project) = alias {
            transaction.put_name(project, &request.name, request.runtime, job.id)?;
        }

        transaction.commit()?;
        Ok(job)
    }

    // An import another project made under the request ID is reported as
    // different input.
    fn replay(
        &self,
        alias: Option<ProjectId>,
        request: &ImportRequest,
    ) -> Result<Option<Preparation>> {
        let Some(((project, spec), id)) = self
            .catalog
            .import::<(Option<ProjectId>, ImportRequest)>(request.request_id)?
        else {
            return Ok(None);
        };
        if project != alias || spec != *request {
            return Err(Error::conflict(
                "image import request ID was already used with different input",
            ));
        }
        self.find(id).map(Some)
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
    pub fn share(&self, name: &str, shared: bool) -> Result<()> {
        if self.catalog.share(name, shared)? {
            Ok(())
        } else {
            Err(Error::not_found(format!(
                "image {name} is not named in the default project"
            )))
        }
    }

    pub fn holds(&self, project: ProjectId, id: PreparationId) -> Result<bool> {
        Ok(self.catalog.holds(project, id)?)
    }

    // Whether a name the project sees resolves to this prepared image.
    pub fn names_image(&self, project: ProjectId, image: &ContentDigest) -> Result<bool> {
        Ok(self.list(Some(project))?.into_iter().any(|entry| {
            matches!(entry.preparation.state, State::Ready { image: ref ready, .. } if ready.id == *image)
        }))
    }

    pub fn find(&self, id: PreparationId) -> Result<Preparation> {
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

    pub(crate) fn inspect(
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
                let reference = name.parse::<RegistryReference>()?;
                self.inspect(project, &reference.to_string(), runtime)
            }
            Err(error) => Err(error),
        }
    }

    pub fn inspection(&self, project: ProjectId, name: &str) -> Result<ImageInspection> {
        let entry = match self.lookup(project, name, None) {
            Ok(entry) => entry,
            Err(error) if error.is_not_found() => {
                let id = name.parse::<PreparationId>().map_err(|_| error)?;
                // A preparation is visible only through a name the project sees.
                if !self.catalog.holds(project, id)? {
                    return Err(Error::not_found("image is not imported"));
                }

                let preparation = self.find(id)?;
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

    // Adds what the catalog and its pulls keep: named images, unless `all`
    // drops them, and the archives and results of live preparations.
    pub(crate) fn protect(&self, all: bool, roots: &mut Roots) -> Result<()> {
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

        pull::protect(&self.root, self, roots)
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
                transaction.update_preparation(job.id, job)?;
                transaction.remove_names(job.id)?;
            }
        }
        Ok(transaction.commit()?)
    }

    // Queued builds start in turns by project, so one project's imports do
    // not hold every builder while another project waits.
    pub(crate) fn jobs(&self) -> Result<Vec<Preparation>> {
        Ok(in_turns(
            self.catalog.preparations::<Preparation>()?,
            |job| job.project,
        ))
    }

    // A local import queues a build; a project other than `default` holds at
    // most its share of the queue, as with the controller's shared queues.
    fn admit_build(&self, project: ProjectId) -> Result<()> {
        let queued: Vec<Preparation> = self
            .catalog
            .preparations::<Preparation>()?
            .into_iter()
            .filter(|job| matches!(job.state, State::Queued))
            .collect();
        let share = queue_share(MAX_QUEUED_BUILDS as u64);
        if project != ProjectId::DEFAULT
            && queued.iter().filter(|job| job.project == project).count() as u64 >= share
        {
            return Err(Error::busy(format!(
                "the project holds {share} entries of the image build queue, its share"
            )));
        }

        if queued.len() >= MAX_QUEUED_BUILDS {
            return Err(Error::busy("the image build queue is full"));
        }
        Ok(())
    }

    pub(crate) fn save(&self, job: &Preparation) -> Result<()> {
        Ok(self.catalog.update_preparation(job.id, job)?)
    }
}

fn validate_local(request: &ImportRequest) -> Result<()> {
    if IMAGE_ALIAS.validate(&request.name).is_err()
        || request.reference.as_ref().is_some_and(|value| {
            value.is_empty() || value.len() > MAX_REFERENCE_BYTES || value.contains(['\0', '\n'])
        })
    {
        return Err(Error::invalid("invalid local image name or OCI reference"));
    }
    Ok(())
}

// The size of a source archive, checked against the image source limit.
pub(crate) fn check_source(source: &Path) -> Result<u64> {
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
            format!("source archive exceeds {} MiB", MAX_SOURCE_BYTES / MIB),
        )));
    }
    Ok(metadata.len())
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
mod tests;
