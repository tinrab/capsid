use std::{path::Path, result};

use capsid_authority::OffsiteSource;
use capsid_core::units::MINUTE_MS;
use capsid_database::{Result, StoreError, records};
use capsid_host::secret::{Context, Keyring, SealingKey};
use capsid_model::{
    AuthorityEpoch, ProjectId, Runtime, Valid,
    event::{Detail, Kind},
    job::schedule::Schedule,
    offsite::{Backup, BackupName, Credentials, Failure, Location, Offsite, Spec},
    time::UnixMillis,
    volume::{Volume, backup::Policy},
};
use rusqlite::{Connection, OpenFlags, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use uuid::Uuid;

use crate::controller::{
    ControllerStore,
    events::{self, Evented},
    projects,
};

const KEY: &str = "SELECT envelope FROM offsite_key WHERE id = 1";

const INSERT_KEY: &str = "INSERT INTO offsite_key (id, envelope) VALUES (1, ?1)";

const RECORD: &str = "SELECT record, envelope FROM offsite WHERE id = 1";

const PUT_RECORD: &str = "
    INSERT INTO offsite (id, record, envelope) VALUES (1, ?1, ?2)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record, envelope = excluded.envelope";

const UPDATE_RECORD: &str = "UPDATE offsite SET record = ?1 WHERE id = 1";

const DELETE_RECORD: &str = "DELETE FROM offsite";

const SOURCE: &str = "SELECT record, envelope FROM offsite_source WHERE id = 1";

const DELETE_SOURCE: &str = "DELETE FROM offsite_source";

// What builds keep between them can be made again.
const LIST_VOLUMES: &str = "
    SELECT record FROM volumes
    WHERE state = 'ready' AND name IS NOT NULL
        AND id NOT IN (SELECT id FROM build_storage WHERE kind = 'volume')
    ORDER BY rowid";

// How long after one that failed the next one starts.
const RETRY_AFTER_MS: u64 = 5 * MINUTE_MS;

const NOT_SET: &str =
    "the cluster has no backups in a bucket; `capsid cluster backup set` starts them";

// What the operator set, without the secret key, and how the backups went.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    location: Location,

    access_key: String,

    schedule: String,

    keep: u16,

    keep_days: u16,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    volumes: Option<Policy>,

    // The identity that the secret key is sealed for.
    key: Uuid,

    // Somebody asked for a backup outside the schedule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    requested_at: Option<UnixMillis>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    last: Option<Backup>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    failure: Option<Failure>,
}

impl Stored {
    fn due(&self, now: UnixMillis) -> Result<bool> {
        if self.requested_at.is_some() {
            return Ok(true);
        }

        match (&self.failure, &self.last) {
            (Some(failure), _) => Ok(failure.at.after(RETRY_AFTER_MS).reached_by(now)),
            // The first one doesn't wait for the schedule.
            (None, None) => Ok(true),
            (None, Some(last)) => {
                let schedule = Schedule::create(&self.schedule, None)?;
                Ok(schedule.due(last.name.at, now).is_some())
            }
        }
    }
}

// The cluster belongs to the operator, whose project is the default one.
impl Evented for Stored {
    const KIND: Kind = Kind::ClusterBackup;

    fn project(&self) -> ProjectId {
        ProjectId::DEFAULT
    }

    fn object(&self) -> String {
        self.location.address.to_string()
    }

    fn name(&self) -> Option<String> {
        None
    }

    fn state(&self) -> String {
        let state = match (&self.failure, &self.last) {
            (Some(_), _) => "failed",
            (None, None) => "waiting",
            (None, Some(last)) if last.missing > 0 => "incomplete",
            (None, Some(_)) => "ready",
        };
        state.to_owned()
    }

    fn details(_: Option<&Self>, after: &Self) -> Vec<Detail> {
        let reason = match (&after.failure, &after.last) {
            (Some(failure), _) => failure.reason.clone(),
            (None, Some(last)) if last.missing > 0 => {
                format!("files that no host has: {}", last.missing)
            }
            (None, _) => return Vec::new(),
        };
        vec![Detail::Reason { reason }]
    }
}

// The bucket that a cluster was restored from.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredSource {
    location: Location,

    access_key: String,

    key: Uuid,

    backup: BackupName,
}

// A bucket, with what it takes to read and write it.
pub struct OffsiteAccess {
    pub location: Location,

    pub credentials: Credentials,

    // What the names and the seals of the pieces derive from.
    pub key: SealingKey,
}

// What the leader needs to make a backup.
pub struct OffsitePlan {
    pub access: OffsiteAccess,

    pub keep: u16,

    pub keep_days: u16,

    // The backup that the cluster's state follows from, which the next one
    // starts from: not a later one than it was restored from.
    pub base: Option<BackupName>,
}

pub struct OffsiteStatus {
    pub last: Option<Backup>,

    // The last try gave no backup.
    pub failed: bool,
}

// The bucket that a cluster is being restored from, for the daemon that serves
// it. `root` is the cluster's root key, and `authority` its epoch.
pub fn seal_source(
    root: &SealingKey,
    authority: AuthorityEpoch,
    location: Location,
    credentials: &Credentials,
    backup: BackupName,
) -> Result<OffsiteSource> {
    let source = StoredSource {
        location,
        access_key: credentials.access_key.clone(),
        key: Uuid::new_v4(),
        backup,
    };
    Ok(OffsiteSource {
        record: records::encode(&source)?,
        envelope: root.seal(
            Context::offsite_credentials(authority, source.key)?,
            credentials.secret_key.as_bytes(),
        )?,
    })
}

fn get(connection: &Connection) -> Result<Option<(Stored, Vec<u8>)>> {
    with_envelope(connection, RECORD)
}

fn source(connection: &Connection) -> Result<Option<(StoredSource, Vec<u8>)>> {
    with_envelope(connection, SOURCE)
}

fn with_envelope<T: DeserializeOwned>(
    connection: &Connection,
    statement: &str,
) -> Result<Option<(T, Vec<u8>)>> {
    let row: Option<(String, Vec<u8>)> = records::row(connection, statement, [], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?;
    row.map(|(record, envelope)| Ok((records::decode(&record)?, envelope)))
        .transpose()
}

// Two services may each have a bucket of the same name.
fn same_bucket(one: &Location, other: &Location) -> bool {
    one.address == other.address && one.endpoint == other.endpoint
}

fn update(connection: &Connection, stored: &Stored) -> Result<()> {
    records::execute(connection, UPDATE_RECORD, [records::encode(stored)?])?;
    Ok(())
}

fn open_credentials(
    root: &SealingKey,
    authority: AuthorityEpoch,
    key: Uuid,
    access_key: String,
    envelope: &[u8],
) -> Result<Credentials> {
    let corrupt = || StoreError::corrupt("the stored credentials of the bucket are corrupt");
    let opened = root
        .open(Context::offsite_credentials(authority, key)?, envelope)
        .map_err(|error| corrupt().with_source(error))?;
    let secret_key = String::from_utf8(opened.expose().to_vec())
        .map_err(|error| corrupt().with_source(error))?;
    Ok(Credentials {
        access_key,
        secret_key,
    })
}

fn find_key(
    connection: &Connection,
    root: &SealingKey,
    authority: AuthorityEpoch,
) -> Result<Option<SealingKey>> {
    let envelope: Option<Vec<u8>> = records::value(connection, KEY, [])?;
    envelope
        .map(|envelope| Ok(root.open_key(Context::offsite_key(authority)?, &envelope)?))
        .transpose()
}

fn open_key(
    connection: &Connection,
    root: &SealingKey,
    authority: AuthorityEpoch,
) -> Result<SealingKey> {
    find_key(connection, root, authority)?
        .ok_or_else(|| StoreError::corrupt("the key of the cluster's backups is gone"))
}

// What the backups of a cluster that no daemon serves are sealed under, from its
// controller's database.
pub fn stored_offsite_key(
    controller: &Path,
    authority: AuthorityEpoch,
    root: &SealingKey,
) -> Result<Option<SealingKey>> {
    find_key(
        &Connection::open_with_flags(controller, OpenFlags::SQLITE_OPEN_READ_ONLY)?,
        root,
        authority,
    )
}

// Whether the last backup began after `at`, if the cluster has backups.
pub(crate) fn covers(connection: &Connection, at: UnixMillis) -> Result<bool> {
    Ok(get(connection)?
        .is_none_or(|(stored, _)| stored.last.is_some_and(|last| at.reached_by(last.name.at))))
}

// How a volume is backed up: by its own policy, or by that of the whole cluster.
pub(crate) fn volume_policy(connection: &Connection, volume: &Volume) -> Result<Option<Policy>> {
    if volume.backups.is_some() {
        return Ok(volume.backups.clone());
    }

    let covered = volume.spec.runtime != Runtime::Docker && !volume.spare;
    let volumes = get(connection)?.and_then(|(stored, _)| stored.volumes);
    Ok(volumes.filter(|_| covered))
}

// The volumes that are backed up on a schedule, each with its policy.
pub(crate) fn scheduled_volumes(connection: &Connection) -> Result<Vec<(Volume, Policy)>> {
    let mut scheduled = Vec::new();
    for volume in records::list::<Volume>(connection, LIST_VOLUMES, [])? {
        // One that is moving gets its next backup where it lands.
        if volume.moving.is_none()
            && let Some(policy) = volume_policy(connection, &volume)?
        {
            scheduled.push((volume, policy));
        }
    }
    Ok(scheduled)
}

// The volumes that no backup has, as `PROJECT/NAME`.
fn without_backup(connection: &Connection) -> Result<Vec<String>> {
    let mut without = Vec::new();
    for volume in records::list::<Volume>(connection, LIST_VOLUMES, [])? {
        if volume_policy(connection, &volume)?.is_some() {
            continue;
        }

        let path = projects::path_to(connection, volume.project)?
            .pop()
            .map_or_default(|project| project.path);
        without.push(format!("{path}/{}", volume.spec.name));
    }
    Ok(without)
}

impl ControllerStore {
    pub fn put_offsite(&mut self, keyring: &Keyring, spec: Valid<Spec>) -> Result<Offsite> {
        let root = keyring.root()?;
        let authority = self.authority_epoch();
        let spec = spec.into_inner();
        let key = Uuid::new_v4();
        let envelope = root.seal(
            Context::offsite_credentials(authority, key)?,
            spec.credentials.secret_key.as_bytes(),
        )?;
        let tx = self.connection.write()?;
        if find_key(&tx, &root, authority)?.is_none() {
            let sealed = root.seal_key(Context::offsite_key(authority)?, &SealingKey::random()?)?;
            records::execute(&tx, INSERT_KEY, [sealed])?;
        }

        // The backups of another bucket aren't in this one.
        let last = get(&tx)?
            .filter(|(old, _)| same_bucket(&old.location, &spec.location))
            .and_then(|(old, _)| old.last);
        let stored = Stored {
            location: spec.location,
            access_key: spec.credentials.access_key,
            schedule: spec.schedule,
            keep: spec.keep,
            keep_days: spec.keep_days,
            volumes: spec.volumes,
            key,
            requested_at: None,
            last,
            failure: None,
        };
        records::execute(
            &tx,
            PUT_RECORD,
            params![records::encode(&stored)?, envelope],
        )?;
        tx.commit()?;
        self.get_offsite(keyring)
    }

    pub fn get_offsite(&self, keyring: &Keyring) -> Result<Offsite> {
        let connection = &self.connection;
        let (stored, _) = get(connection)?.ok_or_else(|| StoreError::not_found(NOT_SET))?;
        let idle = if keyring.is_sealed() {
            Some("the keyring is sealed")
        } else if self.held_since()?.is_some() {
            Some("the controllers were restored, and nobody ran `capsid cluster snapshot accept`")
        } else {
            None
        };
        Ok(Offsite {
            location: stored.location,
            access_key: stored.access_key,
            schedule: stored.schedule,
            keep: stored.keep,
            keep_days: stored.keep_days,
            volumes: stored.volumes,
            requested_at: stored.requested_at,
            last: stored.last,
            failure: stored.failure,
            idle: idle.map(str::to_owned),
            without_backup: without_backup(connection)?,
        })
    }

    // How the backups go, for the metrics.
    pub fn offsite_status(&self) -> Result<Option<OffsiteStatus>> {
        Ok(get(&self.connection)?.map(|(stored, _)| OffsiteStatus {
            last: stored.last,
            failed: stored.failure.is_some(),
        }))
    }

    // What is in the bucket stays there. The key stays too, for the case that
    // backups to it go on later.
    pub fn remove_offsite(&mut self, keyring: &Keyring) -> Result<Offsite> {
        let removed = self.get_offsite(keyring)?;
        let tx = self.connection.write()?;
        records::execute(&tx, DELETE_RECORD, [])?;
        tx.commit()?;
        Ok(removed)
    }

    // Has the leader make a backup now.
    pub fn request_offsite(&mut self, keyring: &Keyring, now: UnixMillis) -> Result<Offsite> {
        let offsite = self.get_offsite(keyring)?;
        if let Some(idle) = offsite.idle {
            return Err(StoreError::precondition_failed(format!(
                "no backup can be made: {idle}"
            )));
        }

        let tx = self.connection.write()?;
        let (mut stored, _) = get(&tx)?.ok_or_else(|| StoreError::not_found(NOT_SET))?;
        stored.requested_at = Some(now);
        update(&tx, &stored)?;
        tx.commit()?;
        self.get_offsite(keyring)
    }

    // The backup to make now, if one is due and may be made.
    pub fn plan_offsite(&self, keyring: &Keyring, now: UnixMillis) -> Result<Option<OffsitePlan>> {
        if keyring.is_sealed() || self.held_since()?.is_some() {
            return Ok(None);
        }

        let connection = &self.connection;
        let Some((stored, envelope)) = get(connection)? else {
            return Ok(None);
        };
        if !stored.due(now)? {
            return Ok(None);
        }

        let restored = source(connection)?
            .filter(|(source, _)| same_bucket(&source.location, &stored.location))
            .map(|(source, _)| source.backup);
        let base = restored.or_else(|| stored.last.as_ref().map(|backup| backup.name));
        let (keep, keep_days) = (stored.keep, stored.keep_days);
        Ok(Some(OffsitePlan {
            access: self.offsite_access(keyring, stored, &envelope)?,
            keep,
            keep_days,
            base,
        }))
    }

    // The bucket whose backup has files that a controller lost: the one that the
    // cluster was restored from, until it made a backup of its own.
    pub fn offsite_source(&self, keyring: &Keyring) -> Result<Option<(OffsiteAccess, BackupName)>> {
        if keyring.is_sealed() {
            return Ok(None);
        }

        let connection = &self.connection;
        if let Some((source, envelope)) = source(connection)? {
            let root = keyring.root()?;
            let authority = self.authority_epoch();
            let access = OffsiteAccess {
                location: source.location,
                credentials: open_credentials(
                    &root,
                    authority,
                    source.key,
                    source.access_key,
                    &envelope,
                )?,
                key: open_key(connection, &root, authority)?,
            };
            return Ok(Some((access, source.backup)));
        }

        let Some((stored, envelope)) = get(connection)? else {
            return Ok(None);
        };
        let Some(last) = stored.last.as_ref().map(|backup| backup.name) else {
            return Ok(None);
        };
        Ok(Some((
            self.offsite_access(keyring, stored, &envelope)?,
            last,
        )))
    }

    pub fn open_offsite(&self, keyring: &Keyring) -> Result<OffsiteAccess> {
        let (stored, envelope) =
            get(&self.connection)?.ok_or_else(|| StoreError::not_found(NOT_SET))?;
        self.offsite_access(keyring, stored, &envelope)
    }

    fn offsite_access(
        &self,
        keyring: &Keyring,
        stored: Stored,
        envelope: &[u8],
    ) -> Result<OffsiteAccess> {
        let root = keyring.root()?;
        let authority = self.authority_epoch();
        Ok(OffsiteAccess {
            location: stored.location,
            credentials: open_credentials(
                &root,
                authority,
                stored.key,
                stored.access_key,
                envelope,
            )?,
            key: open_key(&self.connection, &root, authority)?,
        })
    }

    // Records how a backup went that was started at `started` with the bucket of
    // `location`.
    pub fn record_offsite(
        &mut self,
        location: &Location,
        outcome: result::Result<Backup, String>,
        started: UnixMillis,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let Some((mut stored, _)) = get(&tx)? else {
            return Ok(());
        };
        if stored.location != *location {
            return Ok(());
        }

        let before = stored.clone();
        stored.requested_at = stored.requested_at.filter(|requested| *requested > started);
        match outcome {
            Ok(backup) => {
                // What the cluster was restored from isn't needed any more once a
                // backup has all that the state names. In the same bucket, one that
                // lacks something still has all that the source had.
                let follows =
                    source(&tx)?.is_some_and(|(source, _)| same_bucket(&source.location, location));
                if follows || backup.missing == 0 {
                    records::execute(&tx, DELETE_SOURCE, [])?;
                }

                stored.last = Some(backup);
                stored.failure = None;
            }
            Err(reason) => stored.failure = Some(Failure { at: now, reason }),
        }

        update(&tx, &stored)?;
        // One event for a row of backups that went the same way.
        if before.state() != stored.state() {
            events::record(&tx, Some(&before), &stored, now)?;
        }

        tx.commit()
    }
}
