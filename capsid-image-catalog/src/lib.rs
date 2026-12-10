mod prunes;
mod pulls;

use std::fmt::Display;

use capsid_database::{Result, StoreError, records, schema, sql::Transactions};
use capsid_host::StateRoot;
use capsid_model::{
    PreparationId, ProjectId, RequestId, Runtime,
    image::{NameKey, NamedImage},
    project::{Lineage, Share},
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, Row, params};
use serde::{Serialize, de::DeserializeOwned};

pub use prunes::PruneJournal;
pub use pulls::PullJournal;

const SCHEMA: &str = include_str!("images.sql");

const PREPARATION_BY_ID: &str = "SELECT record FROM preparations WHERE id = ?1";

const LIST_PREPARATIONS: &str = "SELECT record FROM preparations ORDER BY rowid";

const KEYED_PREPARATIONS: &str = "SELECT id, record FROM preparations";

const REUSABLE: &str = "
    SELECT record FROM preparations
    WHERE cache_key = ?1
        AND json_extract(record, '$.state.kind') != 'failed'
        AND COALESCE(json_extract(record, '$.availability'), 'available') = 'available'
    ORDER BY rowid LIMIT 1";

const INSERT_PREPARATION: &str =
    "INSERT INTO preparations (id, cache_key, record) VALUES (?1, ?2, ?3)";

const UPDATE_PREPARATION: &str = "UPDATE preparations SET record = ?1 WHERE id = ?2";

const IMPORT_BY_REQUEST: &str = "SELECT spec, preparation FROM imports WHERE request = ?1";

const INSERT_IMPORT: &str = "INSERT INTO imports (request, spec, preparation) VALUES (?1, ?2, ?3)";

const PUT_NAME: &str = "
    INSERT INTO image_names (project, name, runtime, preparation) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(project, name, runtime) DO UPDATE SET preparation = excluded.preparation, published = 0";

const NAME_OWNER: &str = "
    SELECT preparation FROM image_names
    WHERE project = ?1 AND name = ?2 AND runtime = ?3";

const LIST_NAMES: &str = "
    SELECT n.project, n.name, n.runtime, n.share, n.published, p.cache_key, p.record
    FROM image_names n JOIN preparations p ON p.id = n.preparation";

const PUBLISHED: &str = "
    UPDATE image_names SET published = 1
    WHERE project = ?1 AND name = ?2 AND runtime = ?3";

const DELETE_NAME: &str = "
    DELETE FROM image_names WHERE project = ?1 AND name = ?2 AND runtime = ?3";

const ADOPT_PREPARATION: &str = "
    INSERT INTO preparations (id, cache_key, record) VALUES (?1, ?2, ?3)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const ADOPT_NAME: &str = "
    INSERT INTO image_names (project, name, runtime, preparation, share, published)
    VALUES (?1, ?2, ?3, ?4, ?5, 1)
    ON CONFLICT(project, name, runtime) DO UPDATE SET
        preparation = excluded.preparation, share = excluded.share, published = 1";

const DELETE_NAMES: &str = "DELETE FROM image_names WHERE preparation = ?1";

// Prefixes `$query` with `seen`, the names a project sees: its own (?1),
// those its ancestors, listed nearest first as a JSON array in ?2, share with
// their subtrees, and those shared with every project. `rank` orders them: 0
// for its own, then one per level up, then the cluster's.
macro_rules! with_seen {
    ($query:literal) => {
        concat!(
            "
    WITH seen AS (
        SELECT n.project, n.name, n.runtime, n.preparation, CASE
            WHEN n.project = ?1 THEN 0
            WHEN a.key IS NOT NULL AND n.share = 'subtree' THEN a.key + 1
            ELSE 1000 END AS rank
        FROM image_names n LEFT JOIN json_each(?2) a ON a.value = n.project
        WHERE n.project = ?1 OR (a.key IS NOT NULL AND n.share = 'subtree')
            OR n.share = 'cluster')",
            $query
        )
    };
}

// Every project's names, for a caller across every project.
const CATALOG_ALL: &str = "
    SELECT image_names.project, image_names.name, 0, preparations.record
    FROM image_names JOIN preparations ON preparations.id = image_names.preparation
    ORDER BY image_names.name, image_names.runtime";

const CATALOG: &str = with_seen!(
    "
    SELECT best.project, best.name, best.rank > 0, preparations.record
    FROM (SELECT project, name, runtime, preparation, MIN(rank) AS rank
        FROM seen GROUP BY name, runtime) best
    JOIN preparations ON preparations.id = best.preparation
    ORDER BY best.name, best.runtime"
);

const UPDATE_SHARE: &str = "
    UPDATE image_names SET share = ?3, published = 0 WHERE project = ?1 AND name = ?2";

// The project's own name comes before a shared one, and a nearer project's
// before a farther one's.
const RESOLVE: &str = with_seen!(
    "
    SELECT seen.project, seen.rank > 0, preparations.record
    FROM seen JOIN preparations ON preparations.id = seen.preparation
    WHERE seen.name = ?3 AND (?4 IS NULL OR seen.runtime = ?4)
    ORDER BY seen.rank, seen.runtime != 'firecracker' LIMIT 1"
);

const HOLDS: &str = with_seen!(
    "
    SELECT EXISTS(SELECT 1 FROM seen WHERE seen.preparation = ?3)"
);

// A name in this controller's catalog.
pub struct LocalName<T> {
    pub key: NameKey,

    pub share: Share,

    // The cluster's store has had it, so if it is gone there, it was removed.
    pub published: bool,

    pub cache_key: String,

    pub record: T,
}

pub struct CatalogName<T> {
    // The project that holds the name.
    pub project: ProjectId,

    pub name: String,

    // Shared by another project rather than the project's own.
    pub shared: bool,

    pub record: T,
}

// The catalog stores capsid-preparation's records (preparations, import
// specs, pulls, and prunes) as JSON and stays generic over them: their state
// machines and validation belong with the code that drives them, a layer up.
pub struct ImageCatalog {
    connection: Connection,
}

impl ImageCatalog {
    pub fn open(root: &StateRoot) -> Result<Self> {
        Ok(Self {
            connection: schema::open(&root.images_db(), SCHEMA)?,
        })
    }

    pub fn transaction(&mut self) -> Result<ImageTransaction<'_>> {
        Ok(ImageTransaction(self.connection.write()?))
    }

    pub fn preparation<T: DeserializeOwned>(&self, id: PreparationId) -> Result<Option<T>> {
        records::get(&self.connection, PREPARATION_BY_ID, [id])
    }

    pub fn preparations<T: DeserializeOwned>(&self) -> Result<Vec<T>> {
        records::list(&self.connection, LIST_PREPARATIONS, [])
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
        records::row(&self.connection, IMPORT_BY_REQUEST, [request], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, PreparationId>(1)?))
        })?
        .map(|(spec, preparation)| Ok((records::decode(&spec)?, preparation)))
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

    pub fn names<T: DeserializeOwned>(&self) -> Result<Vec<LocalName<T>>> {
        records::rows(&self.connection, LIST_NAMES, [], |row| {
            Ok((
                NameKey {
                    project: row.get(0)?,
                    name: row.get(1)?,
                    runtime: row.get(2)?,
                },
                row.get::<_, Share>(3)?,
                row.get::<_, bool>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, String>(6)?,
            ))
        })?
        .into_iter()
        .map(|(key, share, published, cache_key, record)| {
            Ok(LocalName {
                key,
                share,
                published,
                cache_key,
                record: records::decode(&record)?,
            })
        })
        .collect()
    }

    pub fn mark_published(&self, key: &NameKey) -> Result<()> {
        records::execute(
            &self.connection,
            PUBLISHED,
            params![key.project, key.name, key.runtime],
        )?;
        Ok(())
    }

    pub fn remove_name(&self, key: &NameKey) -> Result<()> {
        records::execute(
            &self.connection,
            DELETE_NAME,
            params![key.project, key.name, key.runtime],
        )?;
        Ok(())
    }

    // Takes over a name that another controller published.
    pub fn adopt(&mut self, named: &NamedImage) -> Result<()> {
        let (key, preparation) = (&named.key, &named.preparation);
        let tx = self.connection.write()?;
        records::execute(
            &tx,
            ADOPT_PREPARATION,
            params![
                preparation.id,
                named.cache_key,
                records::encode(preparation)?
            ],
        )?;
        records::execute(
            &tx,
            ADOPT_NAME,
            params![
                key.project,
                key.name,
                key.runtime,
                preparation.id,
                named.share.as_str()
            ],
        )?;
        Ok(tx.commit()?)
    }

    // The names a project sees, or every name without a lineage.
    pub fn catalog<T: DeserializeOwned>(
        &self,
        lineage: Option<&Lineage>,
    ) -> Result<Vec<CatalogName<T>>> {
        let row = |row: &Row<'_>| {
            Ok((
                row.get::<_, ProjectId>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<bool>>(2)?.unwrap_or(false),
                row.get::<_, String>(3)?,
            ))
        };
        let rows = match lineage {
            Some(lineage) => records::rows(
                &self.connection,
                CATALOG,
                params![lineage.project(), ancestors(lineage)?],
                row,
            )?,
            None => records::rows(&self.connection, CATALOG_ALL, [], row)?,
        };
        rows.into_iter()
            .map(|(project, name, shared, record)| {
                Ok(CatalogName {
                    project,
                    name,
                    shared,
                    record: records::decode(&record)?,
                })
            })
            .collect()
    }

    pub fn resolve<T: DeserializeOwned>(
        &self,
        lineage: &Lineage,
        name: &str,
        runtime: Option<Runtime>,
    ) -> Result<Option<CatalogName<T>>> {
        records::row(
            &self.connection,
            RESOLVE,
            params![lineage.project(), ancestors(lineage)?, name, runtime],
            |row| {
                Ok((
                    row.get::<_, ProjectId>(0)?,
                    row.get::<_, bool>(1)?,
                    row.get::<_, String>(2)?,
                ))
            },
        )?
        .map(|(project, shared, record)| {
            Ok(CatalogName {
                project,
                name: name.to_owned(),
                shared,
                record: records::decode(&record)?,
            })
        })
        .transpose()
    }

    // Whether a name the project sees names this preparation.
    pub fn holds(&self, lineage: &Lineage, preparation: PreparationId) -> Result<bool> {
        records::exists(
            &self.connection,
            HOLDS,
            params![lineage.project(), ancestors(lineage)?, preparation],
        )
    }

    // Sets who else sees a name of the project.
    pub fn share(&self, project: ProjectId, name: &str, share: Share) -> Result<bool> {
        let changed = records::execute(
            &self.connection,
            UPDATE_SHARE,
            params![project, name, share.as_str()],
        )?;
        Ok(changed > 0)
    }
}

// The preparations of a stopped host, for recovery.
pub fn offline_preparations<T: DeserializeOwned, K: Display>(
    root: &StateRoot,
    key: impl Fn(&T) -> K,
) -> Result<Vec<T>> {
    let connection = schema::open_offline(&root.images_db())?;
    records::keyed(&connection, KEYED_PREPARATIONS, key)
}

// The ancestors of a lineage, nearest first, as the JSON array `seen` reads.
fn ancestors(lineage: &Lineage) -> Result<String> {
    let ids: Vec<String> = lineage.ancestors().map(|id| id.to_string()).collect();
    records::encode(&ids)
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
        let record = records::get(&self.0, PREPARATION_BY_ID, [owner])?
            .ok_or_else(|| StoreError::corrupt("image name refers to a missing preparation"))?;
        Ok(Some((owner, record)))
    }

    pub fn insert_preparation<T: Serialize>(
        &self,
        id: PreparationId,
        cache_key: &ContentDigest,
        record: &T,
    ) -> Result<()> {
        records::execute(
            &self.0,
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
        records::execute(
            &self.0,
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
        records::execute(&self.0, DELETE_NAMES, [preparation])?;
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
    records::execute(
        connection,
        UPDATE_PREPARATION,
        params![records::encode(record)?, id],
    )?;
    Ok(())
}

fn put_name(
    connection: &Connection,
    project: ProjectId,
    name: &str,
    runtime: Runtime,
    preparation: PreparationId,
) -> Result<()> {
    records::execute(
        connection,
        PUT_NAME,
        params![project, name, runtime, preparation],
    )?;
    Ok(())
}
