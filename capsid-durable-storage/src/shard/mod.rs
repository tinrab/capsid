use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::Write as _,
    os::unix::fs::FileExt as _,
    path::Path,
};

use capsid_core::{IgnoreNotFound as _, files};
use capsid_error::{Error, Result};
use capsid_host::{DurableShardDir, StateRoot};
use capsid_model::{DurableClassId, durable::StoredState, private_network::Fencing};
use capsid_protocol::{
    ContentDigest,
    durable::{Commit, StoredAlarm},
};
use serde::{Deserialize, Serialize};

// What a shard remembers across restarts: the newest generation it accepted,
// below which it refuses every commit, claim, and copy, and, in a key-fenced
// shard, the newest generation of each object's key that a claim brought,
// below which that object refuses commits.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    generation: u64,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    keys: BTreeMap<String, u64>,
}

// Which commit an object's file holds: the generation of the writer that
// wrote it (the shard's owner, or the key's sandbox in a key-fenced shard),
// and the object's sequence. Within a generation one writer writes an
// object, so a version names one content; a newer generation's writer
// started from every acknowledged version before it, so versions order by
// generation first.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(deny_unknown_fields)]
pub struct Version {
    pub generation: u64,

    pub sequence: u64,
}

// The last commit applied to an object's file, with the key it belongs to
// and its alarm after that commit.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    generation: u64,

    sequence: u64,

    page_size: u32,

    key: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    alarm: Option<u64>,
}

impl Record {
    fn version(&self) -> Version {
        Version {
            generation: self.generation,
            sequence: self.sequence,
        }
    }
}

// An object's database file as of its last commit.
#[derive(Debug)]
pub struct Stored {
    pub file: File,

    pub length: u64,

    pub sequence: u64,
}

// A whole copy of an object's database, as one replica sends it to another.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectFile {
    pub version: Version,

    pub page_size: u32,

    pub key: String,

    pub alarm: Option<u64>,

    pub data: Vec<u8>,
}

// The alarms of a shard's objects, by object name.
type AlarmIndex = BTreeMap<String, StoredAlarm>;

// How a commit's generation compares with the shard's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fence {
    Accepted,

    // The shard accepted or is routed at a newer generation.
    Refused { generation: u64 },

    // The worker's routes are older than the generation, so it can't tell
    // whether the sender owns the shard yet.
    Stale { generation: u64 },
}

// What applying a commit came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Applied {
    Applied,

    // The object here is not the version the commit follows; the sender
    // copies the whole file instead.
    Behind,
}

// One shard of a script durable class on this worker: the objects' database
// files, written from the pages of each commit, and the generation the shard
// accepted last. The worker never opens these files with SQLite.
//
// A commit is applied in this order, so that a crash at any point leaves the
// object at its previous commit or its new one:
// 1. the whole commit is written to `<object>.commit` and synced;
// 2. its pages are written to `<object>.db`, which is cut to the database's
//    length and synced;
// 3. `<object>.json` records the commit's version, replaced atomically;
// 4. `<object>.commit` is removed.
// Before an object is read or written, a `<object>.commit` that follows the
// recorded version is applied again, which writes the same bytes to the same
// places; any other is removed.
//
// A whole copy from another replica first removes the record, so an object
// without one is empty whatever its file holds, then replaces the file and
// records the copy's version.
//
// `alarms.json` indexes the objects whose alarm is set. It changes before
// the record of the commit or copy that changed the alarm, so after a crash
// it may name an alarm the object no longer has, which its owner skips when
// it fires, but never misses one the object has.
#[derive(Debug)]
pub struct ShardStore {
    directory: DurableShardDir,

    class: DurableClassId,

    shard: u16,

    state: State,
}

impl ShardStore {
    pub fn open(root: &StateRoot, class: DurableClassId, shard: u16) -> Result<Self> {
        let directory = root.durable_shard(class, shard);
        let state: Option<State> = capsid_host::read_json_optional(&directory.state())?;
        Ok(Self {
            directory,
            class,
            shard,
            state: state.unwrap_or_default(),
        })
    }

    pub fn generation(&self) -> u64 {
        self.state.generation
    }

    // Takes a request at `generation` while `current` is the shard's
    // generation in the worker's routes. An older generation than the one
    // the shard accepted is refused, so an owner that lost the shard can't
    // write after its successor claimed it; a newer one is accepted from
    // then on.
    pub fn fence(&mut self, generation: u64, current: u64) -> Result<Fence> {
        if generation < self.state.generation || generation < current {
            return Ok(Fence::Refused {
                generation: self.state.generation.max(current),
            });
        }

        if generation > current {
            return Ok(Fence::Stale {
                generation: current,
            });
        }

        if generation > self.state.generation {
            self.state.generation = generation;
            self.save_state()?;
        }
        Ok(Fence::Accepted)
    }

    // Takes a writer of the object `name` of a key-fenced shard at its key's
    // `generation`: answers the newer generation the object accepted, or
    // records this one when it is newer. A version the object holds counts
    // as accepted, so a copy carries its fence with it.
    pub fn fence_key(&mut self, name: &str, generation: u64) -> Result<Option<u64>> {
        let recorded = self.state.keys.get(name).copied().unwrap_or_default();
        let held = self
            .version(name)?
            .map_or(0, |version| version.generation)
            .max(recorded);
        if generation < held {
            return Ok(Some(held));
        }

        if generation > recorded {
            self.state.keys.insert(name.to_owned(), generation);
            self.save_state()?;
        }
        Ok(None)
    }

    fn save_state(&self) -> Result<()> {
        self.prepare()?;
        capsid_host::atomic_json(&self.directory.state(), &self.state)?;
        Ok(())
    }

    // Like `fence`, for the owner's own requests, as an error.
    pub fn claim(&mut self, generation: u64, current: u64) -> Result<()> {
        match self.fence(generation, current)? {
            Fence::Accepted => Ok(()),
            Fence::Refused { generation: newer } => Err(Error::conflict(format!(
                "shard {} of durable class {} is at generation {newer}, after {generation}",
                self.shard, self.class
            ))),
            Fence::Stale { generation: routed } => Err(Error::conflict(format!(
                "shard {} of durable class {} is at generation {routed}, not {generation}",
                self.shard, self.class
            ))),
        }
    }

    // The version of the object `name` holds, if it holds one.
    pub fn version(&self, name: &str) -> Result<Option<Version>> {
        Ok(self.recover(name)?.as_ref().map(Record::version))
    }

    // The objects whose alarm is set, with their keys.
    pub fn alarms(&self) -> Result<Vec<StoredAlarm>> {
        Ok(self.alarm_index()?.into_values().collect())
    }

    // Applies a commit that came at the shard's accepted `generation` to the
    // object, whose version here must be `base`. `limit_bytes` is the most
    // one object's database may hold.
    pub fn apply(
        &mut self,
        commit: &Commit,
        generation: u64,
        base: Option<Version>,
        limit_bytes: u64,
    ) -> Result<Applied> {
        if commit.class != self.class || commit.shard != self.shard {
            return Err(Error::invalid(format!(
                "a commit to shard {} of durable class {} reached shard {} of {}",
                commit.shard, commit.class, self.shard, self.class
            )));
        }

        commit.validate()?;
        if generation != self.state.generation {
            return Err(Error::conflict(format!(
                "shard {} of durable class {} accepted generation {}, not {generation}",
                self.shard, self.class, self.state.generation
            )));
        }

        if base.map_or(0, |base| base.sequence) + 1 != commit.sequence {
            return Err(Error::invalid(format!(
                "commit {} of durable {}/{} does not follow its base",
                commit.sequence, self.class, commit.key
            )));
        }

        let name = object_name(&commit.key);
        let held = self.recover(&name)?;
        let version = Version {
            generation: commit.generation,
            sequence: commit.sequence,
        };
        // A commit that arrived again, or after a newer one of its owner.
        if let Some(record) = &held
            && record.generation == version.generation
            && record.sequence >= version.sequence
        {
            return Ok(Applied::Applied);
        }

        if held.as_ref().map(Record::version) != base {
            return Ok(Applied::Behind);
        }

        if let Some(record) = &held
            && record.page_size != commit.page_size
        {
            return Err(Error::invalid(format!(
                "durable {}/{} has pages of {} bytes, not {}",
                self.class, commit.key, record.page_size, commit.page_size
            )));
        }

        let size = u64::from(commit.size_pages) * u64::from(commit.page_size);
        if size > limit_bytes {
            return Err(Error::storage_full(format!(
                "durable {}/{} would hold {size} bytes, more than its class's {limit_bytes}",
                self.class, commit.key
            )));
        }

        self.prepare()?;
        let encoded = commit.encode()?;
        let pending = self.directory.object_pending(&name);
        files::atomic_write(&pending, |file| file.write_all(&encoded))?;
        self.write(&name, commit, held.as_ref())?;
        fs::remove_file(&pending)?;
        Ok(Applied::Applied)
    }

    // The version of every object the shard holds, by object name.
    pub fn inventory(&self) -> Result<BTreeMap<String, Version>> {
        let mut names = Vec::new();
        let Some(entries) = fs::read_dir(self.directory.objects()).ignore_not_found()? else {
            return Ok(BTreeMap::new());
        };
        for entry in entries {
            let path = entry?.path();
            let named = path.file_stem().and_then(|stem| stem.to_str());
            let extension = path.extension().and_then(|extension| extension.to_str());
            if let (Some(name), Some("json" | "commit")) = (named, extension)
                && valid_name(name)
            {
                names.push(name.to_owned());
            }
        }

        names.sort();
        names.dedup();
        let mut inventory = BTreeMap::new();
        for name in names {
            if let Some(record) = self.recover(&name)? {
                inventory.insert(name, record.version());
            }
        }
        Ok(inventory)
    }

    // A whole copy of the object `name`, if the shard holds it.
    pub fn export(&self, name: &str) -> Result<Option<ObjectFile>> {
        check_name(name)?;
        let Some(record) = self.recover(name)? else {
            return Ok(None);
        };

        let data = fs::read(self.directory.object(name)).map_err(|error| {
            Error::corrupt(format!(
                "durable object {name} of class {} records commit {} without its database",
                self.class, record.sequence
            ))
            .with_source(error)
        })?;
        Ok(Some(ObjectFile {
            version: record.version(),
            page_size: record.page_size,
            key: record.key,
            alarm: record.alarm,
            data,
        }))
    }

    // Takes a whole copy of the object `name` that is newer than the one
    // here; an older or equal one changes nothing. In a shard fenced by its
    // owner, no version is newer than the shard's generation; in a
    // key-fenced one a version's generation is its key's.
    pub fn install(
        &mut self,
        name: &str,
        copy: &ObjectFile,
        limit_bytes: u64,
        fencing: Fencing,
    ) -> Result<()> {
        check_name(name)?;
        if fencing == Fencing::Shard && copy.version.generation > self.state.generation {
            return Err(Error::conflict(format!(
                "a copy of generation {} reached shard {} of durable class {} at generation {}",
                copy.version.generation, self.shard, self.class, self.state.generation
            )));
        }

        let page_size = u64::from(copy.page_size);
        let length = capsid_core::len_u64(copy.data.len());
        if copy.version.sequence == 0
            || !copy.page_size.is_power_of_two()
            || length == 0
            || !length.is_multiple_of(page_size)
        {
            return Err(Error::invalid(format!(
                "a copy of durable object {name} is not a whole database"
            )));
        }

        if length > limit_bytes {
            return Err(Error::storage_full(format!(
                "a copy of durable object {name} holds {length} bytes, more than its class's {limit_bytes}"
            )));
        }

        if object_name(&copy.key) != name {
            return Err(Error::invalid(format!(
                "a copy of durable object {name} names another key"
            )));
        }

        let held = self.recover(name)?;
        if held
            .as_ref()
            .is_some_and(|record| record.version() >= copy.version)
        {
            return Ok(());
        }

        self.prepare()?;
        if held.as_ref().and_then(|record| record.alarm) != copy.alarm {
            self.index_alarm(name, &copy.key, copy.alarm)?;
        }

        fs::remove_file(self.directory.object_record(name)).ignore_not_found()?;
        capsid_host::sync_directory(self.directory.objects())?;
        files::atomic_write(&self.directory.object(name), |file| {
            file.write_all(&copy.data)
        })?;
        let record = Record {
            generation: copy.version.generation,
            sequence: copy.version.sequence,
            page_size: copy.page_size,
            key: copy.key.clone(),
            alarm: copy.alarm,
        };
        capsid_host::atomic_json(&self.directory.object_record(name), &record)?;
        Ok(())
    }

    // The object's database file and the sequence of the commit it holds, or
    // none when the object has stored nothing.
    pub fn read(&self, key: &str) -> Result<Option<Stored>> {
        let name = object_name(key);
        let Some(record) = self.recover(&name)? else {
            return Ok(None);
        };

        let file = File::open(self.directory.object(&name)).map_err(|error| {
            Error::corrupt(format!(
                "durable {}/{key} records commit {} without its database",
                self.class, record.sequence
            ))
            .with_source(error)
        })?;
        let length = file.metadata()?.len();
        Ok(Some(Stored {
            file,
            length,
            sequence: record.sequence,
        }))
    }

    // What the shard keeps of the object `key`: the size of its database,
    // the version of its last commit, and its alarm; none before its first
    // commit.
    pub fn describe(&self, key: &str) -> Result<Option<StoredState>> {
        let name = object_name(key);
        let Some(record) = self.recover(&name)? else {
            return Ok(None);
        };
        Ok(Some(StoredState {
            bytes: self.object_bytes(&name)?,
            generation: record.generation,
            sequence: record.sequence,
            alarm: record.alarm,
        }))
    }

    // What the database of the object `name` holds now; nothing when it has
    // no file.
    pub fn object_bytes(&self, name: &str) -> Result<u64> {
        Ok(fs::metadata(self.directory.object(name))
            .ignore_not_found()?
            .map_or(0, |metadata| metadata.len()))
    }

    // What every object of the shard holds together.
    pub fn stored_bytes(&self) -> Result<u64> {
        let mut total = 0;
        for name in self.inventory()?.into_keys() {
            total += self.object_bytes(&name)?;
        }
        Ok(total)
    }

    // The record goes first: an object without one is empty, whatever is
    // left of its file.
    pub fn remove_object(&mut self, key: &str) -> Result<()> {
        let name = object_name(key);
        for path in [
            self.directory.object_record(&name),
            self.directory.object_pending(&name),
            self.directory.object(&name),
        ] {
            fs::remove_file(&path).ignore_not_found()?;
        }

        if self.directory.objects().exists() {
            capsid_host::sync_directory(self.directory.objects())?;
        }

        // After the record: a crash in between leaves an alarm that fires
        // for an empty object, never an object whose alarm is lost.
        if self.alarm_index()?.contains_key(&name) {
            self.index_alarm(&name, key, None)?;
        }
        Ok(())
    }

    pub fn remove_shard(self) -> Result<()> {
        remove_tree(&self.directory)
    }

    // The objects directory and its parents, each synced into the one above
    // it when it is new.
    fn prepare(&self) -> Result<()> {
        let objects = self.directory.objects();
        if objects.exists() {
            return Ok(());
        }

        files::private_directory(&objects)?;
        // The shard, class, and durables directories, and the state root,
        // may each hold a new entry.
        let mut directory: Option<&Path> = Some(&self.directory);
        for _ in 0..4 {
            let Some(path) = directory else {
                break;
            };
            capsid_host::sync_directory(path)?;
            directory = path.parent();
        }
        Ok(())
    }

    // The object's last applied commit, after finishing one that a crash
    // interrupted.
    fn recover(&self, name: &str) -> Result<Option<Record>> {
        let record: Option<Record> =
            capsid_host::read_json_optional(&self.directory.object_record(name))?;
        let pending = self.directory.object_pending(name);
        let Some(encoded) = fs::read(&pending).ignore_not_found()? else {
            return Ok(record);
        };

        // The pending file was written atomically, so it is whole.
        let commit = Commit::decode(&encoded).map_err(|error| {
            Error::corrupt(format!("{} does not hold a commit", pending.display()))
                .with_source(error)
        })?;
        let follows = commit.sequence == record.as_ref().map_or(0, |record| record.sequence) + 1;
        let record = if follows {
            Some(self.write(name, &commit, record.as_ref())?)
        } else {
            record
        };
        fs::remove_file(&pending)?;
        Ok(record)
    }

    // Writes each page at its place, cuts the file to the database's length,
    // syncs it, indexes the alarm when the commit changed it, and then
    // records the commit. The first commit starts from an empty file, so
    // nothing of an object removed before is left in it.
    fn write(&self, name: &str, commit: &Commit, held: Option<&Record>) -> Result<Record> {
        let first = held.is_none();
        let path = self.directory.object(name);
        let created = !path.exists();
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)?;
        if first {
            file.set_len(0)?;
        }

        let page_size = u64::from(commit.page_size);
        for page in &commit.pages {
            file.write_all_at(&page.data, u64::from(page.number - 1) * page_size)?;
        }

        file.set_len(u64::from(commit.size_pages) * page_size)?;
        file.sync_all()?;
        if created {
            capsid_host::sync_directory(self.directory.objects())?;
        }

        if held.and_then(|record| record.alarm) != commit.alarm {
            self.index_alarm(name, &commit.key, commit.alarm)?;
        }

        let record = Record {
            generation: commit.generation,
            sequence: commit.sequence,
            page_size: commit.page_size,
            key: commit.key.clone(),
            alarm: commit.alarm,
        };
        capsid_host::atomic_json(&self.directory.object_record(name), &record)?;
        Ok(record)
    }

    fn alarm_index(&self) -> Result<AlarmIndex> {
        Ok(capsid_host::read_json_optional(&self.directory.alarms())?.unwrap_or_default())
    }

    // Records the alarm of the object `name`, or that it has none.
    fn index_alarm(&self, name: &str, key: &str, alarm: Option<u64>) -> Result<()> {
        let mut index = self.alarm_index()?;
        let changed = match alarm {
            Some(at) => {
                let entry = StoredAlarm {
                    key: key.to_owned(),
                    at,
                };
                index.insert(name.to_owned(), entry.clone()) != Some(entry)
            }
            None => index.remove(name).is_some(),
        };
        if changed {
            capsid_host::atomic_json(&self.directory.alarms(), &index)?;
        }
        Ok(())
    }
}

// Removes every shard of a class on this worker.
pub fn remove_class(root: &StateRoot, class: DurableClassId) -> Result<()> {
    remove_tree(&root.durable_class(class))
}

// Removes the shards on this worker that `keep` does not name, and the
// classes left without any.
pub fn remove_others(root: &StateRoot, keep: impl Fn(DurableClassId, u16) -> bool) -> Result<()> {
    let Some(classes) = fs::read_dir(root.durables()).ignore_not_found()? else {
        return Ok(());
    };
    for class in classes {
        let class = class?.path();
        let Some(id) = class
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.parse::<DurableClassId>().ok())
        else {
            continue;
        };
        let mut left = false;
        for shard in fs::read_dir(&class)? {
            let shard = shard?.path();
            let index = shard
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(|name| name.parse::<u16>().ok());
            match index {
                Some(index) if !keep(id, index) => remove_tree(&shard)?,
                _ => left = true,
            }
        }

        if !left {
            remove_tree(&class)?;
        }
    }
    Ok(())
}

fn remove_tree(path: &Path) -> Result<()> {
    if fs::remove_dir_all(path).ignore_not_found()?.is_some()
        && let Some(parent) = path.parent()
    {
        capsid_host::sync_directory(parent)?;
    }
    Ok(())
}

// Keys may hold any character, so files are named by the key's hash.
pub fn object_name(key: &str) -> String {
    ContentDigest::of(key.as_bytes()).hex().to_owned()
}

fn valid_name(name: &str) -> bool {
    name.len() == 64
        && name
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

// Another worker names objects; a name is only ever a key's hash.
fn check_name(name: &str) -> Result<()> {
    if !valid_name(name) {
        return Err(Error::invalid(
            "a durable object is named by the hex SHA-256 of its key",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
