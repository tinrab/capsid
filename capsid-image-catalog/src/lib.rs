mod prunes;
mod pulls;
#[cfg(test)]
mod testing;

use std::path::Path;

use capsid_database::{Result, StoreError, records, schema, sql::Transactions};
use capsid_host::StateLayout;
use capsid_model::{PreparationId, ProjectId, RequestId, Runtime};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Serialize, de::DeserializeOwned};

pub use prunes::PruneJournal;
pub use pulls::PullJournal;

const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS preparations (
        id TEXT PRIMARY KEY,
        cache_key TEXT NOT NULL,
        record TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS preparation_cache ON preparations(cache_key);
    CREATE TABLE IF NOT EXISTS imports (
        request TEXT PRIMARY KEY,
        spec TEXT NOT NULL,
        preparation TEXT NOT NULL REFERENCES preparations(id)
    );
    CREATE TABLE IF NOT EXISTS image_names (
        project TEXT NOT NULL,
        name TEXT NOT NULL,
        runtime TEXT NOT NULL,
        preparation TEXT NOT NULL REFERENCES preparations(id),
        shared INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(project, name, runtime)
    );
    CREATE INDEX IF NOT EXISTS image_names_preparation ON image_names(preparation);";

const PREPARATION: &str = "SELECT record FROM preparations WHERE id=?1";

const PREPARATIONS: &str = "SELECT record FROM preparations ORDER BY rowid";

const REUSABLE: &str = "SELECT record FROM preparations WHERE cache_key=?1 AND
    json_extract(record,'$.state.kind')!='failed' AND
    COALESCE(json_extract(record,'$.availability'),'available')='available'
    ORDER BY rowid LIMIT 1";

const INSERT_PREPARATION: &str = "INSERT INTO preparations(id,cache_key,record) VALUES(?1,?2,?3)";

const UPDATE_PREPARATION: &str = "UPDATE preparations SET record=?1 WHERE id=?2";

const IMPORT: &str = "SELECT spec,preparation FROM imports WHERE request=?1";

const INSERT_IMPORT: &str = "INSERT INTO imports(request,spec,preparation) VALUES(?1,?2,?3)";

const PUT_NAME: &str = "INSERT INTO image_names(project,name,runtime,preparation)
    VALUES(?1,?2,?3,?4) ON CONFLICT(project,name,runtime)
    DO UPDATE SET preparation=excluded.preparation";

const NAME_OWNER: &str = "SELECT preparation FROM image_names
    WHERE project=?1 AND name=?2 AND runtime=?3";

const REMOVE_NAMES: &str = "DELETE FROM image_names WHERE preparation=?1";

// A project sees its own names and the names `default` shares.
const CATALOG: &str = "SELECT image_names.name,image_names.project!=?1,preparations.record
    FROM image_names JOIN preparations ON preparations.id=image_names.preparation
    WHERE ?1 IS NULL OR (image_names.project=?1
        OR (image_names.project=?2 AND image_names.shared=1))
    ORDER BY image_names.name, image_names.runtime";

const SHARE: &str = "UPDATE image_names SET shared=?3 WHERE project=?1 AND name=?2";

// The project's own name comes before a shared one.
const RESOLVE: &str = "SELECT image_names.project!=?1,preparations.record
    FROM image_names JOIN preparations ON preparations.id=image_names.preparation
    WHERE (image_names.project=?1 OR (image_names.project=?2 AND image_names.shared=1))
    AND image_names.name=?3 AND (?4 IS NULL OR image_names.runtime=?4)
    ORDER BY image_names.project!=?1, image_names.runtime!='firecracker' LIMIT 1";

const HOLDS: &str = "SELECT EXISTS(SELECT 1 FROM image_names
    WHERE (image_names.project=?1 OR (image_names.project=?2 AND image_names.shared=1))
    AND image_names.preparation=?3)";

pub struct CatalogName<T> {
    pub name: String,

    // Shared from `default` rather than the project's own.
    pub shared: bool,

    pub record: T,
}

pub struct ImageCatalog {
    connection: Connection,
}

impl ImageCatalog {
    pub fn open(root: &Path) -> Result<Self> {
        Ok(Self {
            connection: schema::open(&root.images_db(), SCHEMA)?,
        })
    }

    pub fn transaction(&mut self) -> Result<ImageTransaction<'_>> {
        Ok(ImageTransaction(self.connection.write()?))
    }

    pub fn preparation<T: DeserializeOwned>(&self, id: PreparationId) -> Result<Option<T>> {
        records::get(&self.connection, PREPARATION, [id])
    }

    pub fn preparations<T: DeserializeOwned>(&self) -> Result<Vec<T>> {
        records::list(&self.connection, PREPARATIONS, [])
    }

    pub fn reusable<T: DeserializeOwned>(&self, cache_key: &ContentDigest) -> Result<Option<T>> {
        records::get(&self.connection, REUSABLE, [cache_key.hex()])
    }

    pub fn update_preparation<T: Serialize>(&self, id: PreparationId, record: &T) -> Result<()> {
        update_preparation(&self.connection, id, record)
    }

    pub fn import<T: DeserializeOwned>(
        &self,
        request: RequestId,
    ) -> Result<Option<(T, PreparationId)>> {
        let row: Option<(String, PreparationId)> = self
            .connection
            .prepare_cached(IMPORT)?
            .query_row([request], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()?;
        row.map(|(spec, preparation)| Ok((records::decode(&spec)?, preparation)))
            .transpose()
    }

    pub fn put_name(
        &self,
        project: ProjectId,
        name: &str,
        runtime: Runtime,
        preparation: PreparationId,
    ) -> Result<()> {
        put_name(&self.connection, project, name, runtime, preparation)
    }

    // The names a project sees, or every name when `project` is `None`.
    pub fn catalog<T: DeserializeOwned>(
        &self,
        project: Option<ProjectId>,
    ) -> Result<Vec<CatalogName<T>>> {
        let rows = self
            .connection
            .prepare_cached(CATALOG)?
            .query_map(params![project, ProjectId::DEFAULT], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<bool>>(1)?.unwrap_or(false),
                    row.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|(name, shared, record)| {
                Ok(CatalogName {
                    name,
                    shared,
                    record: records::decode(&record)?,
                })
            })
            .collect()
    }

    pub fn resolve<T: DeserializeOwned>(
        &self,
        project: ProjectId,
        name: &str,
        runtime: Option<Runtime>,
    ) -> Result<Option<CatalogName<T>>> {
        let row: Option<(bool, String)> = self
            .connection
            .prepare_cached(RESOLVE)?
            .query_row(params![project, ProjectId::DEFAULT, name, runtime], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .optional()?;
        row.map(|(shared, record)| {
            Ok(CatalogName {
                name: name.to_owned(),
                shared,
                record: records::decode(&record)?,
            })
        })
        .transpose()
    }

    // Whether the project, or a shared name, names this preparation.
    pub fn holds(&self, project: ProjectId, preparation: PreparationId) -> Result<bool> {
        records::exists(
            &self.connection,
            HOLDS,
            params![project, ProjectId::DEFAULT, preparation],
        )
    }

    // Shares a name of `default` with every project, or stops sharing it.
    pub fn share(&self, name: &str, shared: bool) -> Result<bool> {
        let changed = self
            .connection
            .execute(SHARE, params![ProjectId::DEFAULT, name, shared])?;
        Ok(changed > 0)
    }
}

pub struct ImageTransaction<'a>(rusqlite::Transaction<'a>);

impl ImageTransaction<'_> {
    pub fn name_owner<T: DeserializeOwned>(
        &self,
        project: ProjectId,
        name: &str,
        runtime: Runtime,
    ) -> Result<Option<(PreparationId, T)>> {
        let owner: Option<PreparationId> =
            records::value(&self.0, NAME_OWNER, params![project, name, runtime])?;
        let Some(owner) = owner else {
            return Ok(None);
        };
        let record = records::get(&self.0, PREPARATION, [owner])?.ok_or(StoreError::corrupt(
            "image name refers to a missing preparation",
        ))?;
        Ok(Some((owner, record)))
    }

    pub fn insert_preparation<T: Serialize>(
        &self,
        id: PreparationId,
        cache_key: &ContentDigest,
        record: &T,
    ) -> Result<()> {
        self.0.execute(
            INSERT_PREPARATION,
            params![id, cache_key.hex(), records::encode(record)?],
        )?;
        Ok(())
    }

    pub fn update_preparation<T: Serialize>(&self, id: PreparationId, record: &T) -> Result<()> {
        update_preparation(&self.0, id, record)
    }

    pub fn insert_import<T: Serialize>(
        &self,
        request: RequestId,
        spec: &T,
        preparation: PreparationId,
    ) -> Result<()> {
        self.0.execute(
            INSERT_IMPORT,
            params![request, records::encode(spec)?, preparation],
        )?;
        Ok(())
    }

    pub fn put_name(
        &self,
        project: ProjectId,
        name: &str,
        runtime: Runtime,
        preparation: PreparationId,
    ) -> Result<()> {
        put_name(&self.0, project, name, runtime, preparation)
    }

    pub fn remove_names(&self, preparation: PreparationId) -> Result<()> {
        self.0.execute(REMOVE_NAMES, [preparation])?;
        Ok(())
    }

    pub fn commit(self) -> Result<()> {
        Ok(self.0.commit()?)
    }
}

fn update_preparation<T: Serialize>(
    connection: &Connection,
    id: PreparationId,
    record: &T,
) -> Result<()> {
    connection
        .prepare_cached(UPDATE_PREPARATION)?
        .execute(params![records::encode(record)?, id])?;
    Ok(())
}

fn put_name(
    connection: &Connection,
    project: ProjectId,
    name: &str,
    runtime: Runtime,
    preparation: PreparationId,
) -> Result<()> {
    connection
        .prepare_cached(PUT_NAME)?
        .execute(params![project, name, runtime, preparation])?;
    Ok(())
}
