use capsid_core::len_u64;
use capsid_database::{Result, StoreError, records};
use capsid_host::secret::{Context, SealingKey};
use capsid_model::ProjectId;
use rusqlite::{Connection, params};
use uuid::Uuid;

use crate::controller::keyring::{current_project_key, project_key};

// Revisions sealed under an older key of their project than its newest.
const LIST_STALE_REVISIONS: &str = "
    SELECT s.project, r.secret, r.revision, r.generation, r.envelope
    FROM managed_secret_revisions r JOIN managed_secrets s ON s.id = r.secret
    WHERE r.generation < (SELECT MAX(generation) FROM project_keys k WHERE k.project = s.project)
    LIMIT ?1";

const COUNT_STALE_REVISIONS: &str = "
    SELECT COUNT(*) FROM managed_secret_revisions r JOIN managed_secrets s ON s.id = r.secret
    WHERE r.generation < (SELECT MAX(generation) FROM project_keys k WHERE k.project = s.project)";

const REWRAP_REVISION: &str = "
    UPDATE managed_secret_revisions SET generation = ?3, envelope = ?4
    WHERE secret = ?1 AND revision = ?2";

struct Stored {
    project: ProjectId,

    secret: String,

    revision: u64,

    generation: u64,

    envelope: Vec<u8>,
}

pub(crate) fn count_stale(connection: &Connection) -> Result<u64> {
    records::count(connection, COUNT_STALE_REVISIONS, [])
}

// Moves a batch of revisions to their projects' newest keys, and returns how
// many it moved.
pub(crate) fn rewrap(
    connection: &Connection,
    root: &SealingKey,
    authority: Uuid,
    batch: u32,
) -> Result<u64> {
    let stale = records::rows(connection, LIST_STALE_REVISIONS, [batch], |row| {
        Ok(Stored {
            project: row.get(0)?,
            secret: row.get(1)?,
            revision: row.get(2)?,
            generation: row.get(3)?,
            envelope: row.get(4)?,
        })
    })?;
    let moved = len_u64(stale.len());
    for stored in stale {
        let project = stored.project;
        let secret = Uuid::parse_str(&stored.secret).map_err(|error| {
            StoreError::corrupt("stored secret identity is corrupt").with_source(error)
        })?;
        let context = |generation| {
            Context::value(
                authority,
                project.as_uuid(),
                secret,
                stored.revision,
                generation,
            )
        };
        let value = project_key(connection, root, authority, project, stored.generation)?
            .open(context(stored.generation)?, &stored.envelope)?;
        let (newest, key) = current_project_key(connection, root, authority, project)?;
        let envelope = key.seal(context(newest)?, value.expose())?;
        records::execute(
            connection,
            REWRAP_REVISION,
            params![stored.secret, stored.revision, newest, envelope],
        )?;
    }
    Ok(moved)
}
