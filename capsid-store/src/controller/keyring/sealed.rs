use capsid_core::len_u64;
use capsid_database::{Result, StoreError, records};
use capsid_host::secret::{Context, SealingKey, Value};
use capsid_model::{AuthorityEpoch, ProjectId};
use rusqlite::{
    Connection, params,
    types::{FromSql, ToSql},
};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::controller::keyring::{current_project_key, project_key};

const HAS_KEYRING: &str = "SELECT EXISTS(SELECT 1 FROM keyring_terms)";

// The generation of a key stored plain, by a cluster without a keyring.
const PLAIN: u64 = 0;

// Data keys that the controller keeps in a table of their own, each sealed
// under its project's newest key. `sealed_keys!` writes the statements.
pub(crate) struct SealedKeys<I> {
    pub(crate) by_id: &'static str,

    pub(crate) insert: &'static str,

    pub(crate) rewrap: &'static str,

    pub(crate) delete: &'static str,

    pub(crate) list_stale: &'static str,

    pub(crate) count_stale: &'static str,

    // What binds an envelope to the cluster, to its slot, and to the
    // generation of the project's key.
    pub(crate) context: fn(Uuid, Slot<I>, u64) -> capsid_host::Result<Context>,
}

// Which key of a table: its ID, its version where a key has several, and the
// project whose key seals it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Slot<I> {
    pub(crate) id: I,

    pub(crate) version: u64,

    pub(crate) project: ProjectId,
}

impl<I> Slot<I> {
    // The one version of a key whose table has no versions.
    pub(crate) fn only(id: I, project: ProjectId) -> Self {
        Self {
            id,
            version: 0,
            project,
        }
    }
}

struct Stored<I> {
    slot: Slot<I>,

    generation: u64,

    envelope: Vec<u8>,
}

// The rows of `$table` stored plain or under an older key of their project
// than its newest.
macro_rules! stale {
    ($table:literal) => {
        concat!(
            "generation < COALESCE(
                (SELECT MAX(k.generation) FROM project_keys k WHERE k.project = ",
            $table,
            ".project), 1)"
        )
    };
}

// The keys of `$table`, which `$id` names, together with `$version` in a
// table that keeps several versions of a key.
macro_rules! sealed_keys {
    (@ $table:literal, $id:literal, $version:literal, $insert:expr, $context:expr) => {
        $crate::controller::keyring::SealedKeys {
            by_id: concat!(
                "SELECT project, generation, envelope FROM ",
                $table,
                " WHERE ",
                $id,
                " = ?1 AND ",
                $version,
                " = ?2"
            ),
            insert: $insert,
            rewrap: concat!(
                "UPDATE ",
                $table,
                " SET generation = ?3, envelope = ?4 WHERE ",
                $id,
                " = ?1 AND ",
                $version,
                " = ?2"
            ),
            delete: concat!("DELETE FROM ", $table, " WHERE ", $id, " = ?1"),
            list_stale: concat!(
                "SELECT ",
                $id,
                ", ",
                $version,
                ", project, generation, envelope FROM ",
                $table,
                " WHERE ",
                $crate::controller::keyring::stale!($table),
                " LIMIT ?1"
            ),
            count_stale: concat!(
                "SELECT COUNT(*) FROM ",
                $table,
                " WHERE ",
                $crate::controller::keyring::stale!($table)
            ),
            context: $context,
        }
    };
    ($table:literal, $id:literal, $context:expr) => {
        $crate::controller::keyring::sealed_keys!(
            @ $table,
            $id,
            "0",
            concat!(
                "INSERT INTO ",
                $table,
                " (",
                $id,
                ", project, generation, envelope) VALUES (?1, ?3, ?4, ?5)"
            ),
            $context
        )
    };
    ($table:literal, $id:literal, $version:literal, $context:expr) => {
        $crate::controller::keyring::sealed_keys!(
            @ $table,
            $id,
            $version,
            concat!(
                "INSERT INTO ",
                $table,
                " (",
                $id,
                ", ",
                $version,
                ", project, generation, envelope) VALUES (?1, ?2, ?3, ?4, ?5)"
            ),
            $context
        )
    };
}

pub(crate) use sealed_keys;
pub(crate) use stale;

impl<I: Copy + ToSql + FromSql> SealedKeys<I> {
    // The key with the project it is sealed for. Only one stored plain opens
    // without `root`.
    pub(crate) fn get(
        &self,
        connection: &Connection,
        root: Option<&SealingKey>,
        authority: AuthorityEpoch,
        id: I,
        version: u64,
    ) -> Result<Option<(ProjectId, Value)>> {
        let stored = records::row(connection, self.by_id, params![id, version], |row| {
            Ok(Stored {
                slot: Slot {
                    id,
                    version,
                    project: row.get(0)?,
                },
                generation: row.get(1)?,
                envelope: row.get(2)?,
            })
        })?;
        stored
            .map(|stored| {
                let project = stored.slot.project;
                Ok((project, self.open(connection, root, authority, stored)?))
            })
            .transpose()
    }

    // Stores a new key: sealed under its project's newest key, or plain in a
    // cluster without a keyring.
    pub(crate) fn insert(
        &self,
        connection: &Connection,
        root: Option<&SealingKey>,
        authority: AuthorityEpoch,
        slot: Slot<I>,
        material: &[u8],
    ) -> Result<()> {
        let (generation, envelope) = if records::exists(connection, HAS_KEYRING, [])? {
            self.seal(connection, unsealed(root)?, authority, slot, material)?
        } else {
            (PLAIN, material.to_vec())
        };
        records::execute(
            connection,
            self.insert,
            params![slot.id, slot.version, slot.project, generation, envelope],
        )?;
        Ok(())
    }

    // Deletes every version of the key.
    pub(crate) fn delete(&self, connection: &Connection, id: I) -> Result<()> {
        records::execute(connection, self.delete, [id])?;
        Ok(())
    }

    pub(crate) fn count_stale(&self, connection: &Connection) -> Result<u64> {
        records::count(connection, self.count_stale, [])
    }

    // Moves a batch of keys to their projects' newest keys, and returns how
    // many it moved.
    pub(crate) fn rewrap(
        &self,
        connection: &Connection,
        root: &SealingKey,
        authority: AuthorityEpoch,
        batch: u32,
    ) -> Result<u64> {
        let stale = records::rows(connection, self.list_stale, [batch], |row| {
            Ok(Stored {
                slot: Slot {
                    id: row.get(0)?,
                    version: row.get(1)?,
                    project: row.get(2)?,
                },
                generation: row.get(3)?,
                envelope: row.get(4)?,
            })
        })?;
        let moved = len_u64(stale.len());
        for stored in stale {
            let slot = stored.slot;
            let key = self.open(connection, Some(root), authority, stored)?;
            let (generation, envelope) =
                self.seal(connection, root, authority, slot, key.expose())?;
            // This transaction just read the row.
            records::execute(
                connection,
                self.rewrap,
                params![slot.id, slot.version, generation, envelope],
            )?;
        }
        Ok(moved)
    }

    fn open(
        &self,
        connection: &Connection,
        root: Option<&SealingKey>,
        authority: AuthorityEpoch,
        stored: Stored<I>,
    ) -> Result<Value> {
        if stored.generation == PLAIN {
            return Ok(Value::new(Zeroizing::new(stored.envelope)));
        }

        let key = project_key(
            connection,
            unsealed(root)?,
            authority,
            stored.slot.project,
            stored.generation,
        )?;
        let context = (self.context)(authority, stored.slot, stored.generation)?;
        Ok(key.open(context, &stored.envelope)?)
    }

    fn seal(
        &self,
        connection: &Connection,
        root: &SealingKey,
        authority: AuthorityEpoch,
        slot: Slot<I>,
        material: &[u8],
    ) -> Result<(u64, Vec<u8>)> {
        let (generation, key) = current_project_key(connection, root, authority, slot.project)?;
        let context = (self.context)(authority, slot, generation)?;
        Ok((generation, key.seal(context, material)?))
    }
}

fn unsealed(root: Option<&SealingKey>) -> Result<&SealingKey> {
    root.ok_or_else(|| StoreError::busy("the keyring is sealed; see capsid keyring"))
}
