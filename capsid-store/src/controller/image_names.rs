use capsid_database::{Result, records};
use capsid_model::image::{NameKey, NamedImage};
use rusqlite::params;

use crate::controller::ControllerStore;

const LIST: &str = "SELECT record FROM image_names ORDER BY project, name, runtime";

const PUT: &str = "
    INSERT INTO image_names (project, name, runtime, image, record)
    VALUES (?1, ?2, ?3, ?4, ?5)
    ON CONFLICT(project, name, runtime) DO UPDATE SET
        image = excluded.image, record = excluded.record";

const DELETE: &str = "
    DELETE FROM image_names WHERE project = ?1 AND name = ?2 AND runtime = ?3";

impl ControllerStore {
    pub fn named_images(&self) -> Result<Vec<NamedImage>> {
        records::list(&self.connection, LIST, [])
    }

    pub fn update_named_images(&mut self, put: &[NamedImage], removed: &[NameKey]) -> Result<()> {
        if put.is_empty() && removed.is_empty() {
            return Ok(());
        }

        let tx = self.connection.write()?;
        for named in put {
            let key = &named.key;
            records::execute(
                &tx,
                PUT,
                params![
                    key.project,
                    key.name,
                    key.runtime,
                    named.image.to_string(),
                    records::encode(named)?
                ],
            )?;
        }

        for key in removed {
            records::execute(&tx, DELETE, params![key.project, key.name, key.runtime])?;
        }
        Ok(tx.commit()?)
    }
}
