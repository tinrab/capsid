use std::collections::BTreeSet;

use capsid_core::units::{MIB, mib};
use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    DatasetId, Instance, Name, ProjectId, RequestId,
    access::Principal,
    dataset::{
        Content, Dataset, Inspection, MAX_FILE_BYTES, MAX_VERSIONS, Manifest, Missing, Mount,
        Pinned, Selected, Version,
    },
    project::{Limit, Usage},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore,
        bindings::{self, Bound},
        projects::{path_to, quota, terms_for},
    },
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_projects, in_scope},
};

const INSERT_DATASET: &str = "
    INSERT INTO datasets (id, project, name, record) VALUES (?1, ?2, ?3, ?4)";

const UPDATE_DATASET: &str = "UPDATE datasets SET record = ?2 WHERE id = ?1";

const DELETE_DATASET: &str = "DELETE FROM datasets WHERE id = ?1";

const LIST_DATASETS: &str = concat!(
    "SELECT record FROM datasets WHERE ",
    in_scope!("?1"),
    " ORDER BY name"
);

const INSERT_VERSION: &str = "
    INSERT INTO dataset_versions (dataset, number, project, manifest, record)
    VALUES (?1, ?2, ?3, ?4, ?5)";

const VERSION_BY_NUMBER: &str =
    "SELECT record FROM dataset_versions WHERE dataset = ?1 AND number = ?2";

const LIST_VERSIONS: &str =
    "SELECT record FROM dataset_versions WHERE dataset = ?1 ORDER BY number DESC";

const LIST_ALL_VERSIONS: &str = "SELECT record FROM dataset_versions";

const DELETE_VERSION: &str = "DELETE FROM dataset_versions WHERE dataset = ?1 AND number = ?2";

const COUNT_VERSIONS: &str = "SELECT COUNT(*) FROM dataset_versions WHERE dataset = ?1";

const INSERT_FILE: &str = "
    INSERT INTO dataset_files (dataset, number, project, digest, bytes)
    VALUES (?1, ?2, ?3, ?4, ?5)";

const LIST_FILES: &str = "
    SELECT dataset, project, digest, bytes FROM dataset_files ORDER BY dataset, number";

const DELETE_FILES: &str = "DELETE FROM dataset_files WHERE dataset = ?1 AND number = ?2";

const HAS_FILE: &str = "
    SELECT EXISTS(SELECT 1 FROM dataset_files f
        JOIN dataset_versions v ON v.dataset = f.dataset AND v.number = f.number
        WHERE v.project = ?1 AND v.manifest = ?2 AND f.digest = ?3)";

const PROJECT_HAS_FILE: &str =
    "SELECT EXISTS(SELECT 1 FROM dataset_files WHERE project = ?1 AND digest = ?2)";

// A project's versions share equal files, so each counts once for it.
const STORED_BYTES: &str = concat!(
    "SELECT COALESCE(SUM(bytes), 0) FROM (
        SELECT DISTINCT project, digest, bytes FROM dataset_files WHERE ",
    in_projects!("?1"),
    ")"
);

named::named!(Dataset {
    id: DatasetId,
    resource: Dataset,
    table: "datasets"
});

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Receipt {
    Create {
        name: String,
        dataset: DatasetId,
    },
    Publish {
        dataset: DatasetId,
        manifest: ContentDigest,
        number: u32,
    },
}

// A dataset of the project, or the nearest one that a project above shares.
fn find_mountable(connection: &Connection, project: ProjectId, name: &Name) -> Result<Dataset> {
    for level in path_to(connection, project)?.iter().rev() {
        let found: Option<Dataset> = named::get_in(connection, level.id, name)?;
        if let Some(dataset) = found.filter(|dataset| dataset.shared || level.id == project) {
            return Ok(dataset);
        }
    }
    Err(StoreError::missing(Resource::Dataset, name.to_string()))
}

fn find_version(connection: &Connection, dataset: &Dataset, number: u32) -> Result<Version> {
    records::find(
        connection,
        VERSION_BY_NUMBER,
        params![dataset.id, number],
        Resource::Dataset,
        format!("{}:{number}", dataset.name),
    )
}

fn update(connection: &Connection, dataset: &Dataset) -> Result<()> {
    records::update(
        connection,
        UPDATE_DATASET,
        params![dataset.id, records::encode(dataset)?],
        Resource::Dataset,
        &dataset.name,
    )
}

fn versions(connection: &Connection, dataset: DatasetId) -> Result<Vec<Version>> {
    records::list(connection, LIST_VERSIONS, [dataset])
}

// Finds what each mount stands for. One that names no version keeps the one that
// is the newest now.
pub(crate) fn pin(connection: &Connection, project: ProjectId, mounts: &mut [Mount]) -> Result<()> {
    for mount in mounts {
        // A revision deployed before keeps its version as long as that exists.
        let dataset = match &mount.pinned {
            Some(pinned) => named::find_id::<Dataset>(connection, &pinned.dataset)?,
            None => find_mountable(connection, project, &mount.dataset)?,
        };
        let allowed = dataset.project == project
            || dataset.shared
                && path_to(connection, project)?
                    .iter()
                    .any(|level| level.id == dataset.project);
        if !allowed || dataset.name != mount.dataset {
            return Err(StoreError::missing(
                Resource::Dataset,
                mount.dataset.to_string(),
            ));
        }

        let number = match mount.version {
            Selected::New if dataset.project != project => {
                return Err(StoreError::denied(format!(
                    "dataset {} belongs to a project above, which alone writes it",
                    dataset.name
                )));
            }
            Selected::New => None,
            Selected::Version(number) => Some(number),
            Selected::Newest => {
                let newest = versions(connection, dataset.id)?
                    .first()
                    .map(|version| version.number)
                    .ok_or_else(|| {
                        StoreError::conflict(format!("dataset {} has no version yet", dataset.name))
                    })?;
                mount.version = Selected::Version(newest);
                Some(newest)
            }
        };
        let content = number
            .map(|number| find_version(connection, &dataset, number))
            .transpose()?
            .map(|version| Content {
                number: version.number,
                manifest: version.manifest,
                mib: version.bytes.div_ceil(MIB),
            });
        mount.pinned = Some(Pinned {
            dataset: dataset.id,
            project: dataset.project,
            content,
        });
    }
    Ok(())
}

// What the project and those below it keep in datasets.
pub(crate) fn stored_mib(connection: &Connection, scope: Scope) -> Result<u64> {
    quota::stored_mib(connection, STORED_BYTES, scope)
}

// Every dataset's size, for the meter. A file that several datasets of a project
// have counts for the first of them.
pub(crate) fn sizes(connection: &Connection) -> Result<Vec<(Dataset, u64)>> {
    let rows = records::rows(connection, LIST_FILES, [], |row| {
        Ok((
            row.get::<_, DatasetId>(0)?,
            (row.get::<_, ProjectId>(1)?, row.get::<_, String>(2)?),
            row.get::<_, u64>(3)?,
        ))
    })?;
    let mut counted = BTreeSet::new();
    let mut sizes: Vec<(Dataset, u64)> =
        records::list(connection, LIST_DATASETS, [Scope::All.glob()])?
            .into_iter()
            .map(|dataset| (dataset, 0))
            .collect();
    for (id, file, bytes) in rows {
        if counted.insert(file)
            && let Some((_, size)) = sizes.iter_mut().find(|(dataset, _)| dataset.id == id)
        {
            *size += bytes;
        }
    }
    Ok(sizes)
}

fn admit(
    connection: &Connection,
    home: Option<ProjectId>,
    dataset: &Dataset,
    manifest: &Manifest,
) -> Result<()> {
    records::ensure_capacity(
        connection,
        COUNT_VERSIONS,
        [dataset.id],
        MAX_VERSIONS,
        || {
            StoreError::quota_exceeded(format!(
                "a dataset has at most {MAX_VERSIONS} versions; remove old ones"
            ))
        },
    )?;
    terms_for(connection, dataset.project, home)?.check_dataset(manifest.bytes().div_ceil(MIB))?;
    let mut new = 0;
    for (file, bytes) in manifest.objects() {
        if !records::exists(connection, PROJECT_HAS_FILE, params![dataset.project, file])? {
            new += bytes;
        }
    }

    let needed = Usage::from([(Limit::DatasetMib, new.div_ceil(MIB))]);
    quota::admit(connection, home, dataset.project, &needed)
}

fn insert_version(connection: &Connection, version: &Version, manifest: &Manifest) -> Result<()> {
    records::execute(
        connection,
        INSERT_VERSION,
        params![
            version.dataset,
            version.number,
            version.project,
            version.manifest,
            records::encode(version)?
        ],
    )?;
    for (file, bytes) in manifest.objects() {
        records::execute(
            connection,
            INSERT_FILE,
            params![
                version.dataset,
                version.number,
                version.project,
                file,
                bytes
            ],
        )?;
    }
    Ok(())
}

impl ControllerStore {
    pub fn create_dataset(
        &mut self,
        request: RequestId,
        name: &Name,
        now: UnixMillis,
    ) -> Result<Dataset> {
        self.create_dataset_with(request, name, now, |_, _| Ok(()))
    }

    // The same, with what `keep` records of it.
    pub(crate) fn create_dataset_with(
        &mut self,
        request: RequestId,
        name: &Name,
        now: UnixMillis,
        keep: impl FnOnce(&Connection, &Dataset) -> Result<()>,
    ) -> Result<Dataset> {
        let project = self.project();
        let tx = self.connection.write()?;
        if let Some(dataset) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Dataset,
            request,
            |old: Receipt| match old {
                Receipt::Create { name: old, dataset } if old == name.as_str() => Some(dataset),
                _ => None,
            },
        )? {
            return named::find_id(&tx, &dataset);
        }

        named::ensure_free::<Dataset>(&tx, project, name.as_str())?;
        quota::admit_record(&tx, self.home, project, Limit::Datasets)?;
        let dataset = Dataset {
            id: DatasetId::new(),
            project,
            name: name.clone(),
            created_by: self.actor.clone(),
            created_at: now,
            shared: false,
            newest: 0,
        };
        records::execute(
            &tx,
            INSERT_DATASET,
            params![dataset.id, project, name, records::encode(&dataset)?],
        )?;
        let receipt = Receipt::Create {
            name: name.to_string(),
            dataset: dataset.id,
        };
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Dataset,
            request,
            &receipt,
            now,
        )?;
        keep(&tx, &dataset)?;
        tx.commit()?;
        Ok(dataset)
    }

    pub fn list_datasets(&self) -> Result<Vec<Dataset>> {
        records::list(&self.connection, LIST_DATASETS, [self.scope.glob()])
    }

    pub fn find_dataset(&self, target: impl Into<Target<DatasetId>>) -> Result<Dataset> {
        named::find_named(&self.connection, self.scope, target)
    }

    pub fn inspect_dataset(&self, target: impl Into<Target<DatasetId>>) -> Result<Inspection> {
        let tx = self.connection.snapshot()?;
        let dataset: Dataset = named::find_named(&tx, self.scope, target)?;
        Ok(Inspection {
            versions: versions(&tx, dataset.id)?,
            dataset,
        })
    }

    pub fn share_dataset(
        &mut self,
        target: impl Into<Target<DatasetId>>,
        shared: bool,
    ) -> Result<Dataset> {
        let tx = self.connection.write()?;
        let mut dataset: Dataset = named::find_named(&tx, self.scope, target)?;
        dataset.shared = shared;
        update(&tx, &dataset)?;
        tx.commit()?;
        Ok(dataset)
    }

    // Whether the dataset may get a version of these files, which are not sent
    // yet.
    pub fn check_dataset_version(&self, dataset: &Dataset, manifest: &Manifest) -> Result<()> {
        admit(&self.connection, self.home, dataset, manifest)
    }

    // Whether the project may send a file, and the most that it may have on a
    // controller: files that no version names are there too for a while.
    pub fn admit_dataset_file(&self, dataset: &Dataset, file: &Missing) -> Result<Option<u64>> {
        if file.bytes > MAX_FILE_BYTES {
            return Err(StoreError::invalid(format!(
                "a file of a dataset has at most {MAX_FILE_BYTES} bytes"
            )));
        }

        let project = dataset.project;
        if !records::exists(
            &self.connection,
            PROJECT_HAS_FILE,
            params![project, file.digest],
        )? {
            let needed = Usage::from([(Limit::DatasetMib, file.bytes.div_ceil(MIB))]);
            quota::admit(&self.connection, self.home, project, &needed)?;
        }

        let terms = terms_for(&self.connection, project, self.home)?;
        Ok(terms
            .limit_from(Limit::DatasetMib)
            .map(|limit| mib(limit.value).saturating_mul(2)))
    }

    // Records a version whose files this controller has. The same files as the
    // newest version's make no new one, except for a guest: who waits for its
    // output finds the version by the instance that wrote it.
    pub fn publish_dataset(
        &mut self,
        request: RequestId,
        dataset: DatasetId,
        manifest: &Manifest,
        now: UnixMillis,
    ) -> Result<Version> {
        let digest = manifest.digest()?;
        let tx = self.connection.write()?;
        let mut dataset: Dataset = named::find_named(&tx, self.scope, dataset)?;
        let scope = Scope::Project(dataset.project);
        let replayed = receipts::replay(
            &tx,
            scope,
            RequestKind::Dataset,
            request,
            |old: Receipt| match old {
                Receipt::Publish {
                    dataset: published,
                    manifest,
                    number,
                } if manifest == digest && published == dataset.id => Some(number),
                _ => None,
            },
        )?;
        if let Some(number) = replayed {
            return find_version(&tx, &dataset, number);
        }

        let newest = versions(&tx, dataset.id)?.into_iter().next();
        let reused = newest.filter(|newest| {
            newest.manifest == digest && !matches!(self.actor, Some(Principal::Guest { .. }))
        });
        let version = if let Some(newest) = reused {
            newest
        } else {
            admit(&tx, self.home, &dataset, manifest)?;
            dataset.newest = dataset
                .newest
                .checked_add(1)
                .ok_or_else(|| StoreError::conflict("the dataset has too many versions"))?;
            let version = Version {
                dataset: dataset.id,
                project: dataset.project,
                number: dataset.newest,
                manifest: digest.clone(),
                files: manifest.files(),
                bytes: manifest.bytes(),
                created_at: now,
                created_by: self.actor.clone(),
            };
            insert_version(&tx, &version, manifest)?;
            update(&tx, &dataset)?;
            version
        };
        let receipt = Receipt::Publish {
            dataset: dataset.id,
            manifest: digest,
            number: version.number,
        };
        receipts::insert(&tx, scope, RequestKind::Dataset, request, &receipt, now)?;
        tx.commit()?;
        Ok(version)
    }

    // Removes one version, or the dataset with all of them, unless something
    // that runs or is deployed mounts it.
    pub fn remove_dataset(
        &mut self,
        target: impl Into<Target<DatasetId>>,
        version: Option<u32>,
    ) -> Result<Dataset> {
        let tx = self.connection.write()?;
        let dataset: Dataset = named::find_named(&tx, self.scope, target)?;
        if let Some(number) = version {
            find_version(&tx, &dataset, number)?;
        }

        bindings::ensure_unused(&tx, dataset.project, Bound::Dataset(dataset.id, version))?;
        for old in versions(&tx, dataset.id)? {
            if version.is_none_or(|number| number == old.number) {
                records::execute(&tx, DELETE_FILES, params![dataset.id, old.number])?;
                records::execute(&tx, DELETE_VERSION, params![dataset.id, old.number])?;
            }
        }

        if version.is_none() {
            records::execute(&tx, DELETE_DATASET, [dataset.id])?;
        }

        tx.commit()?;
        Ok(dataset)
    }

    // Every recorded version, whose files each controller keeps.
    pub fn list_dataset_versions(&self) -> Result<Vec<Version>> {
        records::list(&self.connection, LIST_ALL_VERSIONS, [])
    }

    // Whether a file belongs to the version that an instance mounts.
    pub fn dataset_has_file(
        &self,
        project: ProjectId,
        manifest: &ContentDigest,
        file: &ContentDigest,
    ) -> Result<bool> {
        records::exists(&self.connection, HAS_FILE, params![project, manifest, file])
    }

    // The dataset that an instance writes a new version of, if it mounts one.
    pub fn written_dataset(&self, instance: &Instance, id: DatasetId) -> Result<Dataset> {
        let writes = instance.spec.datasets.iter().any(|mount| {
            mount.writes()
                && mount
                    .pinned
                    .as_ref()
                    .is_some_and(|pinned| pinned.dataset == id)
        });
        if !writes {
            return Err(StoreError::denied(
                "the instance does not write this dataset",
            ));
        }
        named::find_id(&self.connection, &id)
    }
}

#[cfg(test)]
mod tests;
