use std::path::Path;

use cell_model::{PreparationId, RequestId, Runtime};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Serialize, de::DeserializeOwned};

use super::{
    StoreError, Transactions, records,
    schema::{self, Database},
};
use crate::host::StateLayout;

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

const PUT_NAME: &str = "INSERT INTO image_names(name,runtime,preparation) VALUES(?1,?2,?3) ON
    CONFLICT(name,runtime) DO UPDATE SET preparation=excluded.preparation";

const NAME_OWNER: &str = "SELECT preparation FROM image_names WHERE name=?1 AND runtime=?2";

const REMOVE_NAMES: &str = "DELETE FROM image_names WHERE preparation=?1";

const CATALOG: &str = "SELECT image_names.name,preparations.record FROM image_names JOIN
    preparations ON preparations.id=image_names.preparation ORDER BY
    image_names.name, image_names.runtime";

const RESOLVE: &str = "SELECT preparations.record FROM image_names JOIN preparations ON
    preparations.id=image_names.preparation WHERE image_names.name=?1 AND
    (?2 IS NULL OR image_names.runtime=?2) ORDER BY
    image_names.runtime!='firecracker' LIMIT 1";

pub(crate) struct ImageCatalog {
    connection: Connection,
}

impl ImageCatalog {
    pub(crate) fn open(root: &Path) -> Result<Self, StoreError> {
        Ok(Self {
            connection: schema::open(&root.images_db(), Database::Images)?,
        })
    }

    pub(crate) fn transaction(&mut self) -> Result<ImageTransaction<'_>, StoreError> {
        Ok(ImageTransaction(self.connection.write()?))
    }

    pub(crate) fn preparation<T: DeserializeOwned>(
        &self,
        id: PreparationId,
    ) -> Result<Option<T>, StoreError> {
        records::get(&self.connection, PREPARATION, [id])
    }

    pub(crate) fn preparations<T: DeserializeOwned>(&self) -> Result<Vec<T>, StoreError> {
        records::list(&self.connection, PREPARATIONS, [])
    }

    pub(crate) fn reusable<T: DeserializeOwned>(
        &self,
        cache_key: &str,
    ) -> Result<Option<T>, StoreError> {
        records::get(&self.connection, REUSABLE, [cache_key])
    }

    pub(crate) fn put_preparation<T: Serialize>(
        &self,
        id: PreparationId,
        record: &T,
    ) -> Result<(), StoreError> {
        put_preparation(&self.connection, id, record)
    }

    pub(crate) fn import<T: DeserializeOwned>(
        &self,
        request: RequestId,
    ) -> Result<Option<(T, PreparationId)>, StoreError> {
        let row: Option<(String, PreparationId)> = self
            .connection
            .prepare_cached(IMPORT)?
            .query_row([request], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()?;
        row.map(|(spec, preparation)| Ok((records::decode(&spec)?, preparation)))
            .transpose()
    }

    pub(crate) fn put_name(
        &self,
        name: &str,
        runtime: Runtime,
        preparation: PreparationId,
    ) -> Result<(), StoreError> {
        put_name(&self.connection, name, runtime, preparation)
    }

    pub(crate) fn catalog<T: DeserializeOwned>(&self) -> Result<Vec<(String, T)>, StoreError> {
        let rows = self
            .connection
            .prepare_cached(CATALOG)?
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|(name, record)| Ok((name, records::decode(&record)?)))
            .collect()
    }

    pub(crate) fn resolve<T: DeserializeOwned>(
        &self,
        name: &str,
        runtime: Option<Runtime>,
    ) -> Result<Option<T>, StoreError> {
        records::get(
            &self.connection,
            RESOLVE,
            params![name, runtime.map(|runtime| runtime.to_string())],
        )
    }
}

pub(crate) struct ImageTransaction<'a>(rusqlite::Transaction<'a>);

impl ImageTransaction<'_> {
    pub(crate) fn name_owner<T: DeserializeOwned>(
        &self,
        name: &str,
        runtime: Runtime,
    ) -> Result<Option<(PreparationId, T)>, StoreError> {
        let owner: Option<PreparationId> = self
            .0
            .prepare_cached(NAME_OWNER)?
            .query_row(params![name, runtime.to_string()], |row| row.get(0))
            .optional()?;
        let Some(owner) = owner else {
            return Ok(None);
        };
        let record = records::get(&self.0, PREPARATION, [owner])?.ok_or(StoreError::corrupt(
            "image name refers to a missing preparation",
        ))?;
        Ok(Some((owner, record)))
    }

    pub(crate) fn insert_preparation<T: Serialize>(
        &self,
        id: PreparationId,
        cache_key: &str,
        record: &T,
    ) -> Result<(), StoreError> {
        self.0.execute(
            INSERT_PREPARATION,
            params![id, cache_key, records::encode(record)?],
        )?;
        Ok(())
    }

    pub(crate) fn put_preparation<T: Serialize>(
        &self,
        id: PreparationId,
        record: &T,
    ) -> Result<(), StoreError> {
        put_preparation(&self.0, id, record)
    }

    pub(crate) fn insert_import<T: Serialize>(
        &self,
        request: RequestId,
        spec: &T,
        preparation: PreparationId,
    ) -> Result<(), StoreError> {
        self.0.execute(
            INSERT_IMPORT,
            params![request, records::encode(spec)?, preparation],
        )?;
        Ok(())
    }

    pub(crate) fn put_name(
        &self,
        name: &str,
        runtime: Runtime,
        preparation: PreparationId,
    ) -> Result<(), StoreError> {
        put_name(&self.0, name, runtime, preparation)
    }

    pub(crate) fn remove_names(&self, preparation: PreparationId) -> Result<(), StoreError> {
        self.0.execute(REMOVE_NAMES, [preparation])?;
        Ok(())
    }

    pub(crate) fn commit(self) -> Result<(), StoreError> {
        Ok(self.0.commit()?)
    }
}

fn put_preparation<T: Serialize>(
    connection: &Connection,
    id: PreparationId,
    record: &T,
) -> Result<(), StoreError> {
    connection
        .prepare_cached(UPDATE_PREPARATION)?
        .execute(params![records::encode(record)?, id])?;
    Ok(())
}

fn put_name(
    connection: &Connection,
    name: &str,
    runtime: Runtime,
    preparation: PreparationId,
) -> Result<(), StoreError> {
    connection.prepare_cached(PUT_NAME)?.execute(params![
        name,
        runtime.to_string(),
        preparation
    ])?;
    Ok(())
}
