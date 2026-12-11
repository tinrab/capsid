use std::{
    fs::{self, File, OpenOptions},
    io::Write as _,
    os::unix::fs::FileExt as _,
    path::Path,
};

use capsid_core::{IgnoreNotFound as _, files};
use capsid_error::{Error, Result};
use capsid_host::{DurableShardDir, StateRoot};
use capsid_model::DurableClassId;
use capsid_protocol::{
    ContentDigest,
    durable::{Acknowledged, Commit},
};
use serde::{Deserialize, Serialize};

// What a shard remembers across restarts: the newest generation it accepted,
// below which it refuses every commit and read.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    generation: u64,
}

// The last commit applied to an object's file.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    sequence: u64,

    page_size: u32,
}

// An object's database file as of its last commit.
#[derive(Debug)]
pub struct Stored {
    pub file: File,

    pub length: u64,

    pub sequence: u64,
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
// 3. `<object>.json` records the commit's sequence, replaced atomically;
// 4. `<object>.commit` is removed.
// Before an object is read or written, a `<object>.commit` that follows the
// recorded sequence is applied again, which writes the same bytes to the same
// places; one at or below it is removed.
#[derive(Debug)]
pub struct ShardStore {
    directory: DurableShardDir,

    class: DurableClassId,

    shard: u16,

    generation: u64,
}

impl ShardStore {
    pub fn open(root: &StateRoot, class: DurableClassId, shard: u16) -> Result<Self> {
        let directory = root.durable_shard(class, shard);
        let state: Option<State> = capsid_host::read_json_optional(&directory.state())?;
        Ok(Self {
            directory,
            class,
            shard,
            generation: state.unwrap_or_default().generation,
        })
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    // Takes a request at `generation` while `current` is the shard's
    // generation in the worker's routes. An older generation than the one
    // the shard accepted is refused, so an owner that lost the shard can't
    // write after its successor started; a newer one is accepted from then
    // on.
    pub fn claim(&mut self, generation: u64, current: u64) -> Result<()> {
        if generation < self.generation {
            return Err(Error::conflict(format!(
                "shard {} of durable class {} accepted generation {}, after {generation}",
                self.shard, self.class, self.generation
            )));
        }

        if generation != current {
            return Err(Error::conflict(format!(
                "shard {} of durable class {} is at generation {current}, not {generation}",
                self.shard, self.class
            )));
        }

        if generation > self.generation {
            self.prepare()?;
            capsid_host::atomic_json(&self.directory.state(), &State { generation })?;
            self.generation = generation;
        }
        Ok(())
    }

    // Applies a commit of the shard's owner at generation `current`, or
    // acknowledges again one that is already applied. `limit_bytes` is the
    // most one object's database may hold.
    pub fn commit(
        &mut self,
        commit: &Commit,
        current: u64,
        limit_bytes: u64,
    ) -> Result<Acknowledged> {
        if commit.class != self.class || commit.shard != self.shard {
            return Err(Error::invalid(format!(
                "a commit to shard {} of durable class {} reached shard {} of {}",
                commit.shard, commit.class, self.shard, self.class
            )));
        }

        commit.validate()?;
        self.claim(commit.generation, current)?;
        let name = object_name(&commit.key);
        let applied = self.recover(&name)?;
        let sequence = commit.sequence;
        let last = applied.map_or(0, |record| record.sequence);
        if sequence <= last {
            return Ok(Acknowledged { sequence });
        }

        if sequence != last + 1 {
            return Err(Error::conflict(format!(
                "commit {sequence} of durable {}/{} follows commit {last} here",
                self.class, commit.key
            )));
        }

        if let Some(record) = applied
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
        self.apply(&name, commit, last)?;
        fs::remove_file(&pending)?;
        Ok(Acknowledged { sequence })
    }

    // The object's database file and the sequence of the commit it holds, or
    // none when the object has stored nothing.
    pub fn read(&mut self, key: &str) -> Result<Option<Stored>> {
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
        let last = record.map_or(0, |record| record.sequence);
        let record = if commit.sequence == last + 1 {
            Some(self.apply(name, &commit, last)?)
        } else {
            record
        };
        fs::remove_file(&pending)?;
        Ok(record)
    }

    // Writes each page at its place, cuts the file to the database's length,
    // syncs it, and then records the commit. The first commit starts from an
    // empty file, so nothing of an object removed before is left in it.
    fn apply(&self, name: &str, commit: &Commit, last: u64) -> Result<Record> {
        let path = self.directory.object(name);
        let created = !path.exists();
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)?;
        if last == 0 {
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

        let record = Record {
            sequence: commit.sequence,
            page_size: commit.page_size,
        };
        capsid_host::atomic_json(&self.directory.object_record(name), &record)?;
        Ok(record)
    }
}

// Removes every shard of a class on this worker.
pub fn remove_class(root: &StateRoot, class: DurableClassId) -> Result<()> {
    remove_tree(&root.durable_class(class))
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
fn object_name(key: &str) -> String {
    ContentDigest::of(key.as_bytes()).hex().to_owned()
}

#[cfg(test)]
mod tests;
