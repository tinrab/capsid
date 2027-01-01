mod sealed;

pub(crate) use sealed::{SealedKeys, Slot, sealed_keys, stale};

use capsid_database::{Result, StoreError, records};
use capsid_host::secret::{self, Context, Keyring, SealingKey, Share};
use capsid_model::{
    AuthorityEpoch, ProjectId,
    keyring::{Seal, SealKind, Status, Term},
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, authorities::AUTHORITY_KEYS, checkpoints::keys::CHECKPOINT_KEYS,
        kms::KMS_KEY_VERSIONS, ledgers::keys::LEDGER_KEYS, secrets::rewrap,
        volumes::keys::VOLUME_KEYS,
    },
    conversion::to_u8,
};

// The most project keys, secret values, checkpoint, volume, and ledger keys,
// KMS key versions, and authority root keys one pass rewraps of each, so that
// no pass holds the controller database for long after a rotation.
const REWRAP_BATCH: u32 = 64;

const NEWEST_TERM: &str = "SELECT MAX(number) FROM keyring_terms";

const TERM_BY_NUMBER: &str = "SELECT envelope FROM keyring_terms WHERE number = ?1";

const INSERT_TERM: &str =
    "INSERT INTO keyring_terms (number, envelope, created_at) VALUES (?1, ?2, ?3)";

const LIST_TERMS: &str = "
    SELECT t.number, t.created_at,
        (SELECT COUNT(*) FROM project_keys k WHERE k.term = t.number)
    FROM keyring_terms t ORDER BY t.number";

const LIST_SEALS: &str =
    "SELECT kind, threshold, shares, created_at FROM keyring_seals ORDER BY kind";

const COUNT_SEALS: &str = "SELECT COUNT(*) FROM keyring_seals";

const SEAL_ENVELOPE_BY_KIND: &str = "SELECT envelope FROM keyring_seals WHERE kind = ?1";

const SEAL_THRESHOLD_BY_KIND: &str = "SELECT threshold FROM keyring_seals WHERE kind = ?1";

const DELETE_SEAL: &str = "DELETE FROM keyring_seals WHERE kind = ?1";

const PUT_SEAL: &str = "
    INSERT INTO keyring_seals (kind, threshold, shares, envelope, created_at)
    VALUES (?1, ?2, ?3, ?4, ?5)
    ON CONFLICT(kind) DO UPDATE SET threshold = excluded.threshold, shares = excluded.shares,
        envelope = excluded.envelope, created_at = excluded.created_at";

const PROJECT_KEY_BY_GENERATION: &str =
    "SELECT term, envelope FROM project_keys WHERE project = ?1 AND generation = ?2";

const NEWEST_GENERATION: &str = "SELECT MAX(generation) FROM project_keys WHERE project = ?1";

const INSERT_PROJECT_KEY: &str =
    "INSERT INTO project_keys (project, generation, term, envelope) VALUES (?1, ?2, ?3, ?4)";

// Whether a rewrap pass has anything to do, read before it takes a write.
// A value under an older key implies that older key, so the last clause
// covers values too.
const REWRAP_PENDING: &str = "
    SELECT EXISTS(SELECT 1 FROM project_keys
            WHERE term < (SELECT MAX(number) FROM keyring_terms))
        OR EXISTS(SELECT 1 FROM keyring_terms t
            WHERE t.number < (SELECT MAX(number) FROM keyring_terms)
                AND NOT EXISTS (SELECT 1 FROM project_keys k WHERE k.term = t.number))
        OR EXISTS(SELECT 1 FROM checkpoint_keys WHERE generation = 0)
        OR EXISTS(SELECT 1 FROM volume_keys WHERE generation = 0)
        OR EXISTS(SELECT 1 FROM ledger_keys WHERE generation = 0)
        OR EXISTS(SELECT 1 FROM project_keys k
            WHERE k.generation < (SELECT MAX(generation) FROM project_keys newer
                WHERE newer.project = k.project))";

const LIST_STALE_PROJECT_KEYS: &str = "
    SELECT project, generation, term, envelope FROM project_keys
    WHERE term < ?1 LIMIT ?2";

const UPDATE_PROJECT_KEY: &str =
    "UPDATE project_keys SET term = ?3, envelope = ?4 WHERE project = ?1 AND generation = ?2";

// A project key older than the project's newest that no value still needs.
const DELETE_UNUSED_PROJECT_KEYS: &str = "
    DELETE FROM project_keys
    WHERE generation < (SELECT MAX(generation) FROM project_keys newer
            WHERE newer.project = project_keys.project)
        AND NOT EXISTS (
            SELECT 1 FROM managed_secret_revisions r JOIN managed_secrets s ON s.id = r.secret
            WHERE s.project = project_keys.project AND r.generation = project_keys.generation)
        AND NOT EXISTS (
            SELECT 1 FROM credentials c
            WHERE c.project = project_keys.project AND c.generation = project_keys.generation)
        AND NOT EXISTS (
            SELECT 1 FROM checkpoint_keys c
            WHERE c.project = project_keys.project AND c.generation = project_keys.generation)
        AND NOT EXISTS (
            SELECT 1 FROM volume_keys v
            WHERE v.project = project_keys.project AND v.generation = project_keys.generation)
        AND NOT EXISTS (
            SELECT 1 FROM ledger_keys l
            WHERE l.project = project_keys.project AND l.generation = project_keys.generation)
        AND NOT EXISTS (
            SELECT 1 FROM kms_key_versions v
            WHERE v.project = project_keys.project AND v.generation = project_keys.generation)
        AND NOT EXISTS (
            SELECT 1 FROM authority_keys a
            WHERE a.project = project_keys.project AND a.generation = project_keys.generation)";

const DELETE_UNUSED_TERMS: &str = "
    DELETE FROM keyring_terms
    WHERE number < (SELECT MAX(number) FROM keyring_terms)
        AND NOT EXISTS (SELECT 1 FROM project_keys k WHERE k.term = keyring_terms.number)";

struct StaleProjectKey {
    project: ProjectId,

    generation: u64,

    term: u64,

    envelope: Vec<u8>,
}

// A seal to add to the keyring.
pub enum NewSeal<'a> {
    File(&'a SealingKey),
    Shamir { shares: u8, threshold: u8 },
}

impl NewSeal<'_> {
    pub fn kind(&self) -> SealKind {
        match self {
            Self::File(_) => SealKind::File,
            Self::Shamir { .. } => SealKind::Shamir,
        }
    }
}

fn newest_term(connection: &Connection) -> Result<Option<u64>> {
    Ok(records::value::<Option<u64>>(connection, NEWEST_TERM, [])?.flatten())
}

fn term_key(
    connection: &Connection,
    root: &SealingKey,
    authority: AuthorityEpoch,
    term: u64,
) -> Result<SealingKey> {
    let envelope = records::value::<Vec<u8>>(connection, TERM_BY_NUMBER, [term])?
        .ok_or_else(|| StoreError::corrupt("stored keyring term is corrupt"))?;
    root.open_key(Context::term(authority, term)?, &envelope)
        .map_err(|error| {
            StoreError::denied("the key does not open this cluster's keyring").with_source(error)
        })
}

// The newest term's key, which every new project key is sealed under.
fn newest_term_key(
    connection: &Connection,
    root: &SealingKey,
    authority: AuthorityEpoch,
) -> Result<(u64, SealingKey)> {
    let term = newest_term(connection)?
        .ok_or_else(|| StoreError::busy("the keyring is not initialized"))?;
    Ok((term, term_key(connection, root, authority, term)?))
}

// The key of one generation of a project's data keys.
pub(crate) fn project_key(
    connection: &Connection,
    root: &SealingKey,
    authority: AuthorityEpoch,
    project: ProjectId,
    generation: u64,
) -> Result<SealingKey> {
    let (term, envelope) = records::row(
        connection,
        PROJECT_KEY_BY_GENERATION,
        params![project, generation],
        |row| Ok((row.get::<_, u64>(0)?, row.get::<_, Vec<u8>>(1)?)),
    )?
    .ok_or_else(|| StoreError::corrupt("stored project key is corrupt"))?;
    Ok(term_key(connection, root, authority, term)?.open_key(
        Context::project_key(authority, project, generation, term)?,
        &envelope,
    )?)
}

// The project's newest data key, made with its first secret.
pub(crate) fn current_project_key(
    connection: &Connection,
    root: &SealingKey,
    authority: AuthorityEpoch,
    project: ProjectId,
) -> Result<(u64, SealingKey)> {
    if let Some(generation) = newest_generation(connection, project)? {
        return Ok((
            generation,
            project_key(connection, root, authority, project, generation)?,
        ));
    }

    Ok((
        1,
        insert_project_key(connection, root, authority, project, 1)?,
    ))
}

fn newest_generation(connection: &Connection, project: ProjectId) -> Result<Option<u64>> {
    Ok(records::value::<Option<u64>>(connection, NEWEST_GENERATION, [project])?.flatten())
}

fn insert_project_key(
    connection: &Connection,
    root: &SealingKey,
    authority: AuthorityEpoch,
    project: ProjectId,
    generation: u64,
) -> Result<SealingKey> {
    let (term, sealer) = newest_term_key(connection, root, authority)?;
    let key = SealingKey::random()?;
    let envelope = sealer.seal_key(
        Context::project_key(authority, project, generation, term)?,
        &key,
    )?;
    records::execute(
        connection,
        INSERT_PROJECT_KEY,
        params![project, generation, term, envelope],
    )?;
    Ok(key)
}

// Seals the root key for `seal`, and returns the shares a Shamir seal splits
// it into.
fn write_seal(
    connection: &Connection,
    authority: AuthorityEpoch,
    root: &SealingKey,
    seal: &NewSeal<'_>,
    now: UnixMillis,
) -> Result<Vec<Share>> {
    let (threshold, shares, envelope, split) = match seal {
        NewSeal::File(file) => (
            None,
            None,
            Some(file.seal_key(Context::root(authority)?, root)?),
            Vec::new(),
        ),
        NewSeal::Shamir { shares, threshold } => (
            Some(*threshold),
            Some(*shares),
            None,
            secret::split(root.expose(), *shares, *threshold)?,
        ),
    };
    records::execute(
        connection,
        PUT_SEAL,
        params![seal.kind(), threshold, shares, envelope, now],
    )?;
    Ok(split)
}

impl ControllerStore {
    pub fn keyring_initialized(&self) -> Result<bool> {
        Ok(newest_term(&self.connection)?.is_some())
    }

    // The keyring as this controller sees it, with `keyring` its own handle.
    pub fn keyring_status(&self, keyring: &Keyring) -> Result<Status> {
        let tx = self.connection.snapshot()?;
        let seals = records::rows(&tx, LIST_SEALS, [], |row| {
            Ok(Seal {
                kind: row.get(0)?,
                threshold: row.get(1)?,
                shares: row.get(2)?,
                created_at: row.get(3)?,
            })
        })?;
        let terms = records::rows(&tx, LIST_TERMS, [], |row| {
            Ok(Term {
                number: row.get(0)?,
                created_at: row.get(1)?,
                project_keys: row.get(2)?,
            })
        })?;
        Ok(Status {
            sealed: keyring.is_sealed(),
            shares_held: to_u8(keyring.shares_held(), "keyring shares held")?,
            seals,
            terms,
            values_to_rewrap: rewrap::count_stale(&tx)?,
            checkpoint_keys_to_rewrap: CHECKPOINT_KEYS.count_stale(&tx)?,
            volume_keys_to_rewrap: VOLUME_KEYS.count_stale(&tx)?,
            ledger_keys_to_rewrap: LEDGER_KEYS.count_stale(&tx)?,
            kms_versions_to_rewrap: KMS_KEY_VERSIONS.count_stale(&tx)?,
            authority_keys_to_rewrap: AUTHORITY_KEYS.count_stale(&tx)?,
        })
    }

    // Creates the keyring under a new root key, sealed by its first seal.
    pub fn create_keyring(
        &mut self,
        root: &SealingKey,
        seal: &NewSeal<'_>,
        now: UnixMillis,
    ) -> Result<Vec<Share>> {
        let authority = self.authority_epoch();
        let tx = self.connection.write()?;
        if newest_term(&tx)?.is_some() {
            return Err(StoreError::conflict("the keyring already exists"));
        }

        let term = SealingKey::random()?;
        records::execute(
            &tx,
            INSERT_TERM,
            params![1, root.seal_key(Context::term(authority, 1)?, &term)?, now],
        )?;
        let shares = write_seal(&tx, authority, root, seal, now)?;
        tx.commit()?;
        Ok(shares)
    }

    // Adds a seal, or replaces the one of its kind.
    pub fn add_seal(
        &mut self,
        root: &SealingKey,
        seal: &NewSeal<'_>,
        now: UnixMillis,
    ) -> Result<Vec<Share>> {
        let authority = self.authority_epoch();
        let tx = self.connection.write()?;
        newest_term_key(&tx, root, authority)?;
        let shares = write_seal(&tx, authority, root, seal, now)?;
        tx.commit()?;
        Ok(shares)
    }

    pub fn remove_seal(&mut self, kind: SealKind) -> Result<()> {
        let tx = self.connection.write()?;
        let seals = records::count(&tx, COUNT_SEALS, [])?;
        if records::execute(&tx, DELETE_SEAL, [kind])? == 0 {
            return Err(StoreError::conflict(format!(
                "the keyring has no {kind} seal"
            )));
        }

        if seals == 1 {
            return Err(StoreError::conflict(
                "the keyring's last seal cannot be removed; add another first",
            ));
        }

        tx.commit()
    }

    // Opens the root key with a seal file, if the keyring has a file seal.
    pub fn open_file_seal(&self, file: &SealingKey) -> Result<Option<SealingKey>> {
        let Some(envelope) = records::value::<Option<Vec<u8>>>(
            &self.connection,
            SEAL_ENVELOPE_BY_KIND,
            [SealKind::File],
        )?
        .flatten() else {
            return Ok(None);
        };
        let root = file
            .open_key(Context::root(self.authority_epoch())?, &envelope)
            .map_err(|error| {
                StoreError::denied("the seal file does not open this cluster's keyring")
                    .with_source(error)
            })?;
        self.verify_root(&root)?;
        Ok(Some(root))
    }

    // The root key sealed by the seal file, as a snapshot carries it.
    pub fn file_seal_envelope(&self) -> Result<Option<Vec<u8>>> {
        Ok(records::value::<Option<Vec<u8>>>(
            &self.connection,
            SEAL_ENVELOPE_BY_KIND,
            [SealKind::File],
        )?
        .flatten())
    }

    pub fn shamir_threshold(&self) -> Result<Option<u8>> {
        Ok(records::value::<Option<u8>>(
            &self.connection,
            SEAL_THRESHOLD_BY_KIND,
            [SealKind::Shamir],
        )?
        .flatten())
    }

    // Checks that a candidate root key, from shares or a peer, opens the
    // keyring.
    pub fn verify_root(&self, root: &SealingKey) -> Result<()> {
        newest_term_key(&self.connection, root, self.authority_epoch()).map(drop)
    }

    // Adds a term that new project keys are sealed under; the rewrap moves
    // the others to it.
    pub fn rotate_keyring(&mut self, root: &SealingKey, now: UnixMillis) -> Result<u64> {
        let authority = self.authority_epoch();
        let tx = self.connection.write()?;
        let (newest, _) = newest_term_key(&tx, root, authority)?;
        let term = newest + 1;
        records::execute(
            &tx,
            INSERT_TERM,
            params![
                term,
                root.seal_key(Context::term(authority, term)?, &SealingKey::random()?)?,
                now
            ],
        )?;
        tx.commit()?;
        Ok(term)
    }

    // Gives a project a new data key; the rewrap moves its values to it.
    pub fn rotate_project_key(&mut self, root: &SealingKey, project: ProjectId) -> Result<u64> {
        let authority = self.authority_epoch();
        let tx = self.connection.write()?;
        let generation = newest_generation(&tx, project)?.map_or(1, |newest| newest + 1);
        insert_project_key(&tx, root, authority, project, generation)?;
        tx.commit()?;
        Ok(generation)
    }

    // Moves a batch of project keys to the newest term and of secret values
    // to their project's newest key, then drops the keys and terms nothing
    // needs. Returns how many it moved.
    pub fn rewrap_keyring(&mut self, root: &SealingKey) -> Result<u64> {
        if !records::exists(&self.connection, REWRAP_PENDING, [])? {
            return Ok(0);
        }

        let authority = self.authority_epoch();
        let tx = self.connection.write()?;
        let Some(newest) = newest_term(&tx)? else {
            return Ok(0);
        };
        let mut moved = 0;
        let stale = records::rows(
            &tx,
            LIST_STALE_PROJECT_KEYS,
            params![newest, REWRAP_BATCH],
            |row| {
                Ok(StaleProjectKey {
                    project: row.get(0)?,
                    generation: row.get(1)?,
                    term: row.get(2)?,
                    envelope: row.get(3)?,
                })
            },
        )?;
        if !stale.is_empty() {
            let sealer = term_key(&tx, root, authority, newest)?;
            for StaleProjectKey {
                project,
                generation,
                term,
                envelope,
            } in stale
            {
                let key = term_key(&tx, root, authority, term)?.open_key(
                    Context::project_key(authority, project, generation, term)?,
                    &envelope,
                )?;
                let envelope = sealer.seal_key(
                    Context::project_key(authority, project, generation, newest)?,
                    &key,
                )?;
                records::execute(
                    &tx,
                    UPDATE_PROJECT_KEY,
                    params![project, generation, newest, envelope],
                )?;
                moved += 1;
            }
        }

        moved += rewrap::rewrap(&tx, root, authority, REWRAP_BATCH)?;
        moved += CHECKPOINT_KEYS.rewrap(&tx, root, authority, REWRAP_BATCH)?;
        moved += VOLUME_KEYS.rewrap(&tx, root, authority, REWRAP_BATCH)?;
        moved += LEDGER_KEYS.rewrap(&tx, root, authority, REWRAP_BATCH)?;
        moved += KMS_KEY_VERSIONS.rewrap(&tx, root, authority, REWRAP_BATCH)?;
        moved += AUTHORITY_KEYS.rewrap(&tx, root, authority, REWRAP_BATCH)?;
        records::execute(&tx, DELETE_UNUSED_PROJECT_KEYS, [])?;
        records::execute(&tx, DELETE_UNUSED_TERMS, [])?;
        tx.commit()?;
        Ok(moved)
    }
}

#[cfg(test)]
mod tests;
