use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind, Read as _, Seek as _, Write as _},
    os::unix::fs::FileExt as _,
    path::Path,
};

use capsid_core::{IgnoreNotFound as _, files, len_u64};
use capsid_error::{Error, Result};
use capsid_host::{DurableShardDir, Entries, StateRoot};
use capsid_model::{
    DurableClassId, durable::StoredState, private_network::Fencing, time::UnixMillis,
};
use capsid_protocol::{
    ContentDigest,
    durable::{Commit, StoredAlarm},
};
use serde::{Deserialize, Serialize};

// What a shard remembers across restarts: the newest generation it accepted,
// below which it refuses every commit, claim, and copy, and, in a key-fenced
// shard, the newest writer of each object that a claim or commit brought,
// before which that object refuses commits.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    generation: u64,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    keys: BTreeMap<String, Writer>,
}

// Who writes an object, in the order in which they claimed it: the generation
// of the shard's owner, or in a key-fenced shard that of the key, with the
// number of its sandbox's claim. A sandbox whose commit failed claims its
// object again at the same generation, and goes on from what the claim found,
// so another commit may then follow in the place of the failed one, which a
// replica may still hold. An owner's claim is always number 0: its own replica
// holds each of its commits, so it goes on from a failed one.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(deny_unknown_fields)]
pub struct Writer {
    pub generation: u64,

    pub claim: u64,
}

// Which commit an object's file holds: its writer, and the object's
// sequence. One writer writes an object's versions one after another, so a
// version names one content; a newer writer started from every acknowledged
// version before it, so versions order by their writer first.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(deny_unknown_fields)]
pub struct Version {
    pub generation: u64,

    pub claim: u64,

    pub sequence: u64,
}

// The last commit applied to an object's file, with the key it belongs to
// and its alarm after that commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Object {
    pub version: Version,

    pub page_size: u32,

    pub key: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alarm_at: Option<UnixMillis>,
}

impl Version {
    pub(crate) fn of(commit: &Commit, claim: u64) -> Self {
        Self {
            generation: commit.generation,
            claim,
            sequence: commit.sequence,
        }
    }

    pub(crate) fn writer(&self) -> Writer {
        Writer {
            generation: self.generation,
            claim: self.claim,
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

// A whole copy of an object's database, as one replica sends it to another;
// its bytes follow the message's header.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectFile {
    pub object: Object,

    #[serde(skip)]
    pub data: Vec<u8>,
}

// The alarms of a shard's objects, by object name.
type AlarmIndex = BTreeMap<String, StoredAlarm>;

// What applying a commit came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Applied {
    Applied,

    // The object here is not the version the commit follows; the sender
    // copies the whole file instead.
    Behind,
}

// One shard of a durable class on this worker: the objects' database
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
pub(crate) struct ShardStore {
    directory: DurableShardDir,

    class: DurableClassId,

    shard: u16,

    state: State,
}

impl ShardStore {
    pub(crate) fn open(root: &StateRoot, class: DurableClassId, shard: u16) -> Result<Self> {
        let directory = root.durable_shard(class, shard);
        let state: Option<State> = capsid_host::read_json_optional(&directory.state())?;
        Ok(Self {
            directory,
            class,
            shard,
            state: state.unwrap_or_default(),
        })
    }

    // The newest generation this replica took a request at.
    pub(crate) fn accepted(&self) -> u64 {
        self.state.generation
    }

    // Refuses requests of generations older than `generation` from now on.
    pub(crate) fn accept(&mut self, generation: u64) -> Result<()> {
        if generation > self.state.generation {
            self.save(State {
                generation,
                keys: self.state.keys.clone(),
            })?;
        }
        Ok(())
    }

    // The newest writer that the object `name` of a key-fenced shard accepted.
    pub(crate) fn writer(&self, name: &str) -> Result<Writer> {
        let recorded = self.state.keys.get(name).copied().unwrap_or_default();
        Ok(self
            .version(name)?
            .map_or(recorded, |version| version.writer().max(recorded)))
    }

    // Takes a writer of the object `name` of a key-fenced shard: answers the
    // newer writer the object accepted, or records this one when it is newer.
    // The writer of the version the object holds counts as accepted, so a
    // copy carries its fence with it.
    pub(crate) fn fence_key(&mut self, name: &str, writer: Writer) -> Result<Option<Writer>> {
        let held = self.writer(name)?;
        if writer < held {
            return Ok(Some(held));
        }

        if self
            .state
            .keys
            .get(name)
            .is_none_or(|recorded| writer > *recorded)
        {
            let mut state = self.state.clone();
            state.keys.insert(name.to_owned(), writer);
            self.save(state)?;
        }
        Ok(None)
    }

    // Takes a new state once it is stored, so that a fence whose save failed
    // is not answered as accepted.
    fn save(&mut self, state: State) -> Result<()> {
        self.prepare()?;
        capsid_host::atomic_json(&self.directory.state(), &state)?;
        self.state = state;
        Ok(())
    }

    // Accepts the generation the owner itself writes at, unless a newer one
    // took the shard.
    pub(crate) fn claim(&mut self, generation: u64) -> Result<()> {
        let accepted = self.accepted();
        if generation < accepted {
            return Err(Error::conflict(format!(
                "shard {} of durable class {} is at generation {accepted}, after {generation}",
                self.shard, self.class
            )));
        }
        self.accept(generation)
    }

    // The version of the object `name` holds, if it holds one.
    pub(crate) fn version(&self, name: &str) -> Result<Option<Version>> {
        Ok(self.recover(name)?.map(|object| object.version))
    }

    // The objects whose alarm is set, with their keys.
    pub(crate) fn alarms(&self) -> Result<Vec<StoredAlarm>> {
        Ok(self.alarm_index()?.into_values().collect())
    }

    // Applies a commit that came at the shard's accepted `generation` to the
    // object, whose version here must be `base`. `claim` is the writer's, and
    // `limit_bytes` the most one object's database may hold.
    pub(crate) fn apply(
        &self,
        commit: &Commit,
        claim: u64,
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
        let version = Version::of(commit, claim);
        // A commit that arrived again, or after a newer one of its writer.
        if let Some(record) = &held
            && record.version.writer() == version.writer()
            && record.version.sequence >= version.sequence
        {
            return Ok(Applied::Applied);
        }

        if held.as_ref().map(|object| object.version) != base {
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

        let size = commit.bytes();
        if size > limit_bytes {
            return Err(Error::storage_full(format!(
                "durable {}/{} would hold {size} bytes, more than its class's {limit_bytes}",
                self.class, commit.key
            )));
        }

        self.prepare()?;
        let encoded = encode_pending(claim, commit)?;
        let pending = self.directory.object_pending(&name);
        files::atomic_write(&pending, |file| file.write_all(&encoded))?;
        self.write(&name, commit, claim, held.as_ref())?;
        fs::remove_file(&pending)?;
        Ok(Applied::Applied)
    }

    // The version of every object the shard holds, by object name.
    pub(crate) fn inventory(&self) -> Result<BTreeMap<String, Version>> {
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
                inventory.insert(name, record.version);
            }
        }
        Ok(inventory)
    }

    // A whole copy of the object `name`, if the shard holds it.
    pub(crate) fn export(&self, name: &str) -> Result<Option<ObjectFile>> {
        check_name(name)?;
        let Some(record) = self.recover(name)? else {
            return Ok(None);
        };

        let mut data = Vec::new();
        self.open_object(name, &record)?.read_to_end(&mut data)?;
        Ok(Some(ObjectFile {
            object: record,
            data,
        }))
    }

    // A copy of the object `name` in a file without a name on the state
    // directory's disk, if the shard holds it.
    pub(crate) fn copy(&self, root: &StateRoot, name: &str) -> Result<Option<(Object, File)>> {
        check_name(name)?;
        let Some(record) = self.recover(name)? else {
            return Ok(None);
        };
        let mut copy = tempfile::tempfile_in(&**root)?;
        io::copy(&mut self.open_object(name, &record)?, &mut copy)?;
        Ok(Some((record, copy)))
    }

    fn open_object(&self, name: &str, record: &Object) -> Result<File> {
        File::open(self.directory.object(name)).map_err(|error| {
            Error::corrupt(format!(
                "durable {}/{} records commit {} without its database",
                self.class, record.key, record.version.sequence
            ))
            .with_source(error)
        })
    }

    // Takes a whole copy of the object `name` that is newer than the one
    // here; an older or equal one changes nothing. In a shard fenced by its
    // owner, no version is newer than the shard's generation; in a
    // key-fenced one a version's generation is its key's.
    pub(crate) fn install(
        &self,
        name: &str,
        copy: &ObjectFile,
        limit_bytes: u64,
        fencing: Fencing,
    ) -> Result<()> {
        let length = len_u64(copy.data.len());
        self.replace(name, &copy.object, length, limit_bytes, fencing, |file| {
            file.write_all(&copy.data)
        })
    }

    // The same with the content in a file.
    pub(crate) fn install_file(
        &self,
        name: &str,
        object: &Object,
        content: &mut File,
        limit_bytes: u64,
        fencing: Fencing,
    ) -> Result<()> {
        let length = content.metadata()?.len();
        content.rewind()?;
        self.replace(name, object, length, limit_bytes, fencing, |file| {
            io::copy(content, file).map(drop)
        })
    }

    fn replace(
        &self,
        name: &str,
        copy: &Object,
        length: u64,
        limit_bytes: u64,
        fencing: Fencing,
        write: impl FnOnce(&mut File) -> io::Result<()>,
    ) -> Result<()> {
        check_name(name)?;
        if fencing == Fencing::Shard && copy.version.generation > self.state.generation {
            return Err(Error::conflict(format!(
                "a copy of generation {} reached shard {} of durable class {} at generation {}",
                copy.version.generation, self.shard, self.class, self.state.generation
            )));
        }

        let page_size = u64::from(copy.page_size);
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
            .is_some_and(|record| record.version >= copy.version)
        {
            return Ok(());
        }

        self.prepare()?;
        if held.as_ref().and_then(|record| record.alarm_at) != copy.alarm_at {
            self.index_alarm(name, &copy.key, copy.alarm_at)?;
        }

        fs::remove_file(self.directory.object_record(name)).ignore_not_found()?;
        capsid_host::sync_directory(self.directory.objects())?;
        files::atomic_write(&self.directory.object(name), write)?;
        capsid_host::atomic_json(&self.directory.object_record(name), copy)?;
        Ok(())
    }

    // The object's database file and the sequence of the commit it holds, or
    // none when the object has stored nothing.
    pub(crate) fn read(&self, key: &str) -> Result<Option<Stored>> {
        let name = object_name(key);
        let Some(record) = self.recover(&name)? else {
            return Ok(None);
        };

        let file = self.open_object(&name, &record)?;
        let length = file.metadata()?.len();
        Ok(Some(Stored {
            file,
            length,
            sequence: record.version.sequence,
        }))
    }

    // What the shard keeps of the object `key`: the size of its database,
    // the version of its last commit, and its alarm; none before its first
    // commit.
    pub(crate) fn describe(&self, key: &str) -> Result<Option<StoredState>> {
        let name = object_name(key);
        let Some(record) = self.recover(&name)? else {
            return Ok(None);
        };
        Ok(Some(StoredState {
            bytes: self.object_bytes(&name)?,
            generation: record.version.generation,
            sequence: record.version.sequence,
            alarm_at: record.alarm_at,
        }))
    }

    // What the database of the object `name` holds now; nothing when it has
    // no file.
    pub(crate) fn object_bytes(&self, name: &str) -> Result<u64> {
        Ok(fs::metadata(self.directory.object(name))
            .ignore_not_found()?
            .map_or(0, |metadata| metadata.len()))
    }

    // What every object of the shard holds together.
    pub(crate) fn stored_bytes(&self) -> Result<u64> {
        let mut total = 0;
        for name in self.inventory()?.into_keys() {
            total += self.object_bytes(&name)?;
        }
        Ok(total)
    }

    // The objects directory and its parents, each synced into the one above
    // it when it is new.
    fn prepare(&self) -> Result<()> {
        let objects = self.directory.objects();
        if objects.try_exists()? {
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
    fn recover(&self, name: &str) -> Result<Option<Object>> {
        let record: Option<Object> =
            capsid_host::read_json_optional(&self.directory.object_record(name))?;
        let pending = self.directory.object_pending(name);
        let Some(encoded) = fs::read(&pending).ignore_not_found()? else {
            return Ok(record);
        };

        // The pending file was written atomically, so it is whole.
        let (claim, commit) = decode_pending(&encoded).map_err(|error| {
            Error::corrupt(format!("{} does not hold a commit", pending.display()))
                .with_source(error)
        })?;
        let follows =
            commit.sequence == record.as_ref().map_or(0, |record| record.version.sequence) + 1;
        let record = if follows {
            Some(self.write(name, &commit, claim, record.as_ref())?)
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
    fn write(
        &self,
        name: &str,
        commit: &Commit,
        claim: u64,
        held: Option<&Object>,
    ) -> Result<Object> {
        let first = held.is_none();
        let path = self.directory.object(name);
        let created = !path.try_exists()?;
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

        file.set_len(commit.bytes())?;
        file.sync_all()?;
        if created {
            capsid_host::sync_directory(self.directory.objects())?;
        }

        if held.and_then(|record| record.alarm_at) != commit.alarm_at {
            self.index_alarm(name, &commit.key, commit.alarm_at)?;
        }

        let record = Object {
            version: Version::of(commit, claim),
            page_size: commit.page_size,
            key: commit.key.clone(),
            alarm_at: commit.alarm_at,
        };
        capsid_host::atomic_json(&self.directory.object_record(name), &record)?;
        Ok(record)
    }

    fn alarm_index(&self) -> Result<AlarmIndex> {
        Ok(capsid_host::read_json_optional(&self.directory.alarms())?.unwrap_or_default())
    }

    // Records the alarm of the object `name`, or that it has none.
    fn index_alarm(&self, name: &str, key: &str, alarm_at: Option<UnixMillis>) -> Result<()> {
        let mut index = self.alarm_index()?;
        let changed = match alarm_at {
            Some(due_at) => {
                let entry = StoredAlarm {
                    key: key.to_owned(),
                    due_at,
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

// A commit kept until its pages are written: the number of its writer's
// claim, and the commit.
fn encode_pending(claim: u64, commit: &Commit) -> Result<Vec<u8>> {
    let mut encoded = claim.to_be_bytes().to_vec();
    encoded.extend(commit.encode()?);
    Ok(encoded)
}

fn decode_pending(encoded: &[u8]) -> Result<(u64, Commit)> {
    let (claim, commit) = encoded
        .split_first_chunk()
        .ok_or_else(|| Error::corrupt("a pending commit starts with its claim"))?;
    Ok((u64::from_be_bytes(*claim), Commit::decode(commit)?))
}

// Removes the shards on this worker that `keep` does not name, and the
// classes left without any.
pub(crate) fn remove_others(
    root: &StateRoot,
    keep: impl Fn(DurableClassId, u16) -> bool,
) -> Result<()> {
    let classes = capsid_host::named_entries::<DurableClassId>(&root.durables(), Entries::Skip)?;
    for (class, directory) in classes {
        for (shard, path) in capsid_host::named_entries::<u16>(&directory, Entries::Skip)? {
            if !keep(class, shard) {
                capsid_host::remove_tree(&path)?;
            }
        }

        match fs::remove_dir(&directory) {
            Ok(()) => capsid_host::sync_parent(&directory)?,
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::DirectoryNotEmpty | ErrorKind::NotFound
                ) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

// Keys may hold any character, so files are named by the key's hash.
pub(crate) fn object_name(key: &str) -> String {
    ContentDigest::of(key.as_bytes()).hex().to_owned()
}

fn valid_name(name: &str) -> bool {
    ContentDigest::from_hex(name).is_ok()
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
