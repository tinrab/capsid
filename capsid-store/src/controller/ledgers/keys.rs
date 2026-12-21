use capsid_database::{Resource, Result, StoreError, records};
use capsid_host::secret::{Context, Keyring, SealingKey};
use capsid_model::{LedgerId, NodeId, ProjectId, ledger::State};
use rusqlite::{Connection, params};
use uuid::Uuid;

use crate::controller::{
    ControllerStore,
    keyring::{current_project_key, project_key},
};

const KEY: &str = "SELECT project, generation, envelope FROM ledger_keys WHERE ledger = ?1";

const PUT_KEY: &str = "
    INSERT INTO ledger_keys (ledger, project, generation, envelope)
    VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(ledger) DO UPDATE SET
        project = excluded.project, generation = excluded.generation,
        envelope = excluded.envelope";

const HAS_KEYRING: &str = "SELECT EXISTS(SELECT 1 FROM keyring_terms)";

// Keys stored plain or under an older project key, as volume keys are.
const STALE: &str = "
    SELECT ledger, project, generation, envelope FROM ledger_keys l
    WHERE generation < COALESCE(
        (SELECT MAX(generation) FROM project_keys k WHERE k.project = l.project), 1)
    LIMIT ?1";

pub(crate) const COUNT_STALE: &str = "
    SELECT COUNT(*) FROM ledger_keys l
    WHERE generation < COALESCE(
        (SELECT MAX(generation) FROM project_keys k WHERE k.project = l.project), 1)";

// The generation of a key stored plain, by a cluster without a keyring.
const PLAIN: u64 = 0;

fn context(
    authority: Uuid,
    ledger: LedgerId,
    project: ProjectId,
    generation: u64,
) -> Result<Context> {
    Ok(Context::ledger_key(
        authority,
        project.as_uuid(),
        ledger.as_uuid(),
        generation,
    )?)
}

// Opens a stored key; only a plain one opens without `root`.
fn open(
    connection: &Connection,
    root: Option<&SealingKey>,
    authority: Uuid,
    ledger: LedgerId,
    project: ProjectId,
    generation: u64,
    envelope: &[u8],
) -> Result<SealingKey> {
    if generation == PLAIN {
        return Ok(SealingKey::from_bytes(envelope)?);
    }

    let root = root.ok_or_else(|| StoreError::busy("the keyring is sealed; see capsid keyring"))?;
    Ok(
        project_key(connection, root, authority, project, generation)?
            .open_key(context(authority, ledger, project, generation)?, envelope)?,
    )
}

// Stores `key` for `ledger`: sealed under its project's newest data key, or
// plain in a cluster without a keyring.
fn store(
    connection: &Connection,
    root: Option<&SealingKey>,
    authority: Uuid,
    ledger: LedgerId,
    project: ProjectId,
    key: &SealingKey,
) -> Result<()> {
    if !records::exists(connection, HAS_KEYRING, [])? {
        records::execute(
            connection,
            PUT_KEY,
            params![ledger, project, PLAIN, key.expose()],
        )?;
        return Ok(());
    }

    let root = root.ok_or_else(|| StoreError::busy("the keyring is sealed; see capsid keyring"))?;
    let (generation, sealer) = current_project_key(connection, root, authority, project)?;
    let envelope = sealer.seal_key(context(authority, ledger, project, generation)?, key)?;
    records::execute(
        connection,
        PUT_KEY,
        params![ledger, project, generation, envelope],
    )?;
    Ok(())
}

pub(crate) fn rewrap(
    connection: &Connection,
    root: &SealingKey,
    authority: Uuid,
    batch: u32,
) -> Result<u64> {
    let stale: Vec<(LedgerId, ProjectId, u64, Vec<u8>)> =
        records::rows(connection, STALE, [batch], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })?;
    let mut moved = 0;
    for (ledger, project, generation, envelope) in stale {
        let key = open(
            connection,
            Some(root),
            authority,
            ledger,
            project,
            generation,
            &envelope,
        )?;
        store(connection, Some(root), authority, ledger, project, &key)?;
        moved += 1;
    }
    Ok(moved)
}

impl ControllerStore {
    // The data key that a ledger's replicas encrypt its entries and
    // snapshots with on their workers' disks, for a worker that keeps one.
    // The first ask makes it.
    pub fn ledger_key(
        &mut self,
        keyring: &Keyring,
        node: NodeId,
        ledger: LedgerId,
    ) -> Result<SealingKey> {
        let record = super::get(&self.connection, ledger)?
            .ok_or_else(|| StoreError::missing(Resource::Ledger, ledger))?;
        if record.state == State::Removed || !record.keeps(node) {
            return Err(StoreError::denied(
                "the worker keeps no replica of the ledger",
            ));
        }

        let authority = self.authority_epoch()?.uuid();
        let root = keyring.root().ok();
        let stored = records::row(&self.connection, KEY, [ledger], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get::<_, Vec<u8>>(2)?))
        })?;
        if let Some((project, generation, envelope)) = stored {
            return open(
                &self.connection,
                root.as_ref(),
                authority,
                ledger,
                project,
                generation,
                &envelope,
            );
        }

        let tx = self.connection.write()?;
        let key = SealingKey::random()?;
        store(&tx, root.as_ref(), authority, ledger, record.project, &key)?;
        tx.commit()?;
        Ok(key)
    }
}
