mod names;

use std::{collections::HashMap, fs, io, path::Path, process::Child, time::Instant};

use capsid_artifact::{ArtifactCache, Roots, WriterKind};
use capsid_core::{IgnoreNotFound, files, units::MIB};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_image::ImageLimits;
use capsid_image_catalog::{ImageCatalog, ImageTransaction};
use capsid_model::{
    AttemptId, IMAGE_ALIAS, PreparationId, ProjectId, RegistryReference, RequestId, Runtime,
    RuntimeMode, TransferId,
    image::{
        AssetImage, Availability, CatalogEntry, ImageInspection, ImportRequest, ObjectSpec,
        Preparation, State,
    },
    project::{Lineage, Share},
    time::{BootId, UnixMillis},
    versions,
    worker::CleanupState,
};
use capsid_protocol::{
    ContentDigest,
    image::{FailureCategory, ImageFailure},
};
use capsid_runtime::Drivers;

use crate::{
    assets::Assets,
    builds::BuilderConcurrency,
    catalog::names::NameSync,
    executor::Config,
    inspection, pull,
    turns::{admit, in_turns},
};

const MAX_REFERENCE_BYTES: usize = 128;

// Local imports waiting for a builder on this host.
const MAX_QUEUED_BUILDS: u64 = 64;

// The image catalog and the builders that fill it; the builder lifecycle is in `builds`.
pub struct Controller {
    pub(crate) root: StateRoot,

    pub(crate) catalog: ImageCatalog,

    pub(crate) assets: Option<Assets>,

    pub(crate) drivers: Drivers,

    pub(crate) mode: RuntimeMode,

    pub(crate) boot: BootId,

    pub(crate) children: Vec<Child>,

    pub(crate) launches: HashMap<PreparationId, Instant>,

    pub(crate) concurrency: BuilderConcurrency,

    names: NameSync,
}

impl Controller {
    pub fn open(
        root: &StateRoot,
        mode: RuntimeMode,
        drivers: Drivers,
        assets: Option<&Path>,
        concurrency: BuilderConcurrency,
    ) -> Result<Self> {
        files::private_directory(&root.preparations())?;
        files::private_directory(&root.conversions())?;
        files::private_directory(&root.jails())?;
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
            names: NameSync::default(),
        })
    }

    // The guest assets, which `user` can't do without.
    pub(crate) fn assets(&self, user: &str) -> Result<&Assets> {
        self.assets.as_ref().ok_or_else(|| {
            Error::unsupported(format!(
                "{user} needs a guest asset bundle; configure the daemon with --guest-assets"
            ))
        })
    }

    pub fn import(&mut self, project: ProjectId, request: ImportRequest) -> Result<Preparation> {
        self.import_inner(request, Some(project), project)
    }

    // The preparation of an image in the daemon's assets, imported into
    // `project` on first use. The build image is named in the project, since
    // `capsid build` launches it by name, and the name follows the host's
    // current assets. The script host's image has no name, so no project runs
    // it by name.
    pub fn asset_image(
        &mut self,
        image: AssetImage,
        project: ProjectId,
        runtime: Runtime,
        request_id: RequestId,
    ) -> Result<Preparation> {
        let assets = self.assets(image.user())?;
        let archive = match image {
            AssetImage::ScriptHost => assets.script_host.clone(),
            AssetImage::Build => assets.build.clone(),
        };
        let object = ObjectSpec {
            digest: archive.digest.clone(),
            bytes: archive.size_bytes,
        };
        if !self.root.artifact(&object.digest).is_file() {
            let cache = ArtifactCache::open(&self.root);
            let transfer = TransferId::new();
            let writer =
                cache.reserve(transfer, vec![object.clone()], None, WriterKind::Transfer)?;
            writer.publish(&object, &archive.path)?;
            writer.finish()?;
            cache.lock()?.consume(transfer)?;
        }

        let request = ImportRequest {
            request_id,
            archive: object.digest,
            name: image.name().to_owned(),
            reference: None,
            manifest: None,
            runtime,
        };
        let name = (image == AssetImage::Build).then(|| request.clone());
        let job = self.import_inner(request, None, project)?;
        if let Some(request) = name {
            let transaction = self.catalog.transaction()?;
            claim_name(&transaction, project, &request, &job)?;
            transaction.commit()?;
        }
        Ok(job)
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

    // A local import claims its name in `alias`; a registry preparation's names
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

        let assets = self.assets("image import")?.clone();
        check_source(&self.root.artifact(&request.archive), request.runtime)?;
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
        let reusable = self.catalog.get_reusable_preparation(&cache_key)?;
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
        if created {
            let directory = self.root.preparation(job.id);
            files::private_directory(&directory)?;
            capsid_host::atomic_json(
                &directory.config(),
                &Config {
                    id: job.id,
                    attempt: job.attempt,
                    request: request.clone(),
                    assets,
                    mode: self.mode,
                    firecracker: self.drivers.firecracker.clone(),
                    host_boot_id: self.boot,
                    schema_version: versions::PREPARATION_STORAGE,
                },
            )?;
            transaction.insert_preparation(job.id, &cache_key, &job)?;
        }

        transaction.insert_import(request.request_id, &(alias, &request), job.id)?;
        if let Some(project) = alias {
            claim_name(&transaction, project, &request, &job)?;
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
            .get_import::<(Option<ProjectId>, ImportRequest)>(request.request_id)?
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

    // Sets who else sees a name of the project.
    pub fn share(&self, project: ProjectId, name: &str, share: Share) -> Result<()> {
        if self.catalog.share_name(project, name, share)? {
            Ok(())
        } else {
            Err(Error::not_found(format!(
                "image {name} is not named in the project"
            )))
        }
    }

    // Whether the project sees a preparation: through a name, or since it
    // imported the image itself, whose name may be another's by now.
    pub fn holds(&self, lineage: &Lineage, id: PreparationId) -> Result<bool> {
        Ok(self.catalog.has_visible_name(lineage, id)?
            || self
                .catalog
                .get_preparation::<Preparation>(id)?
                .is_some_and(|preparation| imported_by(&preparation, lineage.project())))
    }

    // The ready preparations of an image, the one that the project's names
    // lead to first, and then its own.
    fn preparations_of(
        &self,
        lineage: &Lineage,
        image: &ContentDigest,
    ) -> Result<Vec<Preparation>> {
        let mut found = Vec::new();
        for job in self.catalog.list_preparations::<Preparation>()? {
            if job.availability == Availability::Available
                && matches!(&job.state, State::Ready { image: ready, .. } if ready.id == *image)
            {
                let named = self.catalog.has_visible_name(lineage, job.id)?;
                found.push((!named, !imported_by(&job, lineage.project()), job));
            }
        }

        found.sort_by_key(|(unnamed, foreign, _)| (*unnamed, *foreign));
        Ok(found.into_iter().map(|(.., job)| job).collect())
    }

    // Whether the project may start this prepared image by its digest.
    pub fn grants(&self, lineage: &Lineage, image: &ContentDigest) -> Result<bool> {
        match self.preparations_of(lineage, image)?.first() {
            Some(preparation) => self.holds(lineage, preparation.id),
            None => Ok(false),
        }
    }

    // The preparation of the image that a sandbox of the project runs, whose
    // source archive a commit extends.
    pub fn source(&self, lineage: &Lineage, image: &ContentDigest) -> Result<Preparation> {
        self.preparations_of(lineage, image)?
            .into_iter()
            .next()
            .ok_or_else(|| Error::not_found("the sandbox's image is not in the catalog any more"))
    }

    pub fn find(&self, id: PreparationId) -> Result<Preparation> {
        self.catalog
            .get_preparation(id)?
            .ok_or_else(|| Error::not_found("image preparation not found"))
    }

    // The names a project sees, or every name without a lineage.
    pub fn list(&self, lineage: Option<&Lineage>) -> Result<Vec<CatalogEntry>> {
        Ok(self
            .catalog
            .list_visible_names(lineage)?
            .into_iter()
            .map(|name| CatalogEntry {
                project: name.project,
                name: name.name,
                shared: name.shared,
                preparation: name.record,
            })
            .collect())
    }

    pub(crate) fn inspect(
        &self,
        lineage: &Lineage,
        name: &str,
        runtime: Option<Runtime>,
    ) -> Result<CatalogEntry> {
        let found = self
            .catalog
            .get_visible_name(lineage, name, runtime)?
            .ok_or_else(|| Error::not_found("image is not imported"))?;
        Ok(CatalogEntry {
            project: found.project,
            name: found.name,
            shared: found.shared,
            preparation: found.record,
        })
    }

    pub(crate) fn lookup(
        &self,
        lineage: &Lineage,
        name: &str,
        runtime: Option<Runtime>,
    ) -> Result<CatalogEntry> {
        match self.inspect(lineage, name, runtime) {
            Ok(entry) => Ok(entry),
            Err(error) if error.is_not_found() => {
                let reference = name.parse::<RegistryReference>()?;
                self.inspect(lineage, &reference.to_string(), runtime)
            }
            Err(error) => Err(error),
        }
    }

    pub fn inspection(&self, lineage: &Lineage, name: &str) -> Result<ImageInspection> {
        let entry = match self.lookup(lineage, name, None) {
            Ok(entry) => entry,
            Err(error) if error.is_not_found() => {
                // no-slop-allow: no-discarded-error -- a name that is no ID keeps the error of the lookup
                let id = name.parse::<PreparationId>().map_err(|_| error)?;
                if !self.holds(lineage, id)? {
                    return Err(Error::not_found("image is not imported"));
                }

                let preparation = self.find(id)?;
                CatalogEntry {
                    project: lineage.project(),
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
                transaction.delete_names(job.id)?;
            }
        }
        Ok(transaction.commit()?)
    }

    pub(crate) fn sweep(&mut self, now: UnixMillis) -> Result<()> {
        for id in self.catalog.sweep(now)? {
            fs::remove_dir_all(self.root.preparation(id)).ignore_not_found()?;
            self.catalog.delete_preparation(id)?;
        }
        Ok(())
    }

    // Queued builds start in turns by project, so one project's imports do
    // not hold every builder while another project waits.
    pub(crate) fn jobs(&self) -> Result<Vec<Preparation>> {
        Ok(in_turns(
            self.catalog.list_preparations::<Preparation>()?,
            |job| job.project,
        ))
    }

    fn admit_build(&self, project: ProjectId) -> Result<()> {
        let queued: Vec<Preparation> = self
            .catalog
            .list_preparations::<Preparation>()?
            .into_iter()
            .filter(|job| matches!(job.state, State::Queued))
            .collect();
        admit(
            "image build queue",
            MAX_QUEUED_BUILDS,
            project,
            &queued,
            |job| job.project,
        )
    }

    pub(crate) fn save(&self, job: &Preparation) -> Result<()> {
        Ok(self.catalog.update_preparation(job.id, job)?)
    }
}

fn validate_local(request: &ImportRequest) -> Result<()> {
    if AssetImage::reserves(&request.name) {
        return Err(Error::invalid(format!(
            "image name {} is reserved for Capsid's own image",
            request.name
        )));
    }

    if IMAGE_ALIAS.validate(&request.name).is_err()
        || request.reference.as_ref().is_some_and(|value| {
            value.is_empty() || value.len() > MAX_REFERENCE_BYTES || value.contains(['\0', '\n'])
        })
    {
        return Err(Error::invalid("invalid local image name or OCI reference"));
    }
    Ok(())
}

// A VM boots from a disk of a fixed size; the others unpack a directory.
pub(crate) fn image_limits(runtime: Runtime) -> &'static ImageLimits {
    match runtime {
        Runtime::Firecracker => &ImageLimits::DISK,
        Runtime::Gvisor | Runtime::Docker | Runtime::Host => &ImageLimits::DIRECTORY,
    }
}

// The size of a source archive, checked against the image source limit.
pub(crate) fn check_source(source: &Path, runtime: Runtime) -> Result<u64> {
    let limit = image_limits(runtime).source_bytes;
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

    if metadata.len() > limit {
        return Err(Error::from(ImageFailure::new(
            FailureCategory::ResourceLimit,
            format!(
                "source archive exceeds the {} MiB that the {runtime} runtime takes",
                limit / MIB
            ),
        )));
    }
    Ok(metadata.len())
}

// Whether the project asked for the preparation of an image that it may run,
// which one of Capsid's own images isn't.
fn imported_by(preparation: &Preparation, project: ProjectId) -> bool {
    preparation.project == project && !AssetImage::reserves(&preparation.request.name)
}

// Gives an image its name: at once if it is ready or nothing else has the name,
// and otherwise when it is ready, so that the earlier image serves until then
// and stays if this one fails. The latest import wins.
fn claim_name(
    transaction: &ImageTransaction<'_>,
    project: ProjectId,
    request: &ImportRequest,
    job: &Preparation,
) -> Result<()> {
    let (name, runtime) = (&request.name, request.runtime);
    let free = transaction
        .get_name_owner::<Preparation>(project, name, runtime)?
        .is_none_or(|(owner, current)| {
            owner == job.id || matches!(current.state, State::Failed { .. })
        });
    if free || matches!(job.state, State::Ready { .. }) {
        transaction.put_name(project, name, runtime, job.id)?;
    } else {
        transaction.put_next(project, name, runtime, job.id)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
