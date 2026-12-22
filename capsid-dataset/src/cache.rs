use std::{
    collections::BTreeSet,
    fs,
    os::unix::fs::MetadataExt,
    path::Path,
    time::{Duration, SystemTime},
};

use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::{Entries, StateRoot};
use capsid_model::{ProjectId, dataset::Manifest};
use capsid_protocol::{ContentDigest, HexDigest};
use rustix::fs::statvfs;
use serde::{Deserialize, Serialize};

use crate::{Key, disk::remove_disk, files};

// A file that no version names yet may belong to an upload that goes on.
const UPLOAD_GRACE: Duration = Duration::from_hours(24);

const BLOCK_BYTES: u64 = 512;

// Datasets take a quarter of the filesystem unless a limit was set.
const DEFAULT_LIMIT_SHARE: u64 = 4;

struct Stored {
    key: Key,

    used: SystemTime,
}

fn projects(root: &StateRoot) -> Result<Vec<ProjectId>> {
    Ok(
        capsid_host::named_entries::<ProjectId>(&root.datasets(), Entries::Skip)?
            .into_iter()
            .map(|(project, _)| project)
            .collect(),
    )
}

fn versions(root: &StateRoot) -> Result<Vec<Stored>> {
    let mut stored = Vec::new();
    for project in projects(root)? {
        let manifests = root.datasets_of(project).manifests();
        for (HexDigest(manifest), path) in capsid_host::named_entries(&manifests, Entries::Skip)? {
            let key = Key { project, manifest };
            // A version is used through its tree or its disk.
            let mut used = fs::metadata(path)?.modified()?;
            for copy in [
                files::checked_out(root, &key),
                root.dataset_disk(project, &key.manifest),
            ] {
                if let Some(metadata) = fs::metadata(copy).ignore_not_found()? {
                    used = used.max(metadata.modified()?);
                }
            }

            stored.push(Stored { key, used });
        }
    }
    Ok(stored)
}

// The files that a version lists.
fn listed(root: &StateRoot, key: &Key) -> Result<BTreeSet<ContentDigest>> {
    let manifest = Manifest::decode(&files::read_manifest(root, key)?)?;
    Ok(manifest.objects().into_keys().cloned().collect())
}

// The files that the stored versions of a project list.
fn named(root: &StateRoot, project: ProjectId) -> Result<BTreeSet<ContentDigest>> {
    let mut named = BTreeSet::new();
    for stored in versions(root)? {
        if stored.key.project == project {
            named.extend(listed(root, &stored.key)?);
        }
    }
    Ok(named)
}

fn remove_version(root: &StateRoot, key: &Key) -> Result<()> {
    let directory = key.directory(root);
    fs::remove_file(directory.manifests().join(key.manifest.hex())).ignore_not_found()?;
    fs::remove_dir_all(files::checked_out(root, key)).ignore_not_found()?;
    remove_disk(root, key)
}

// Removes a version with the files that no other version lists. What another
// transfer has written so far stays, since that names its files last.
fn evict(root: &StateRoot, key: &Key) -> Result<()> {
    let files = listed(root, key)?;
    remove_version(root, key)?;
    for digest in files.difference(&named(root, key.project)?) {
        fs::remove_file(files::object(root, key.project, digest)).ignore_not_found()?;
        fs::remove_file(files::executable(root, key.project, digest)).ignore_not_found()?;
    }
    Ok(())
}

// Removes the files that no stored version names and that were last written
// before `before`.
fn remove_unnamed(root: &StateRoot, before: SystemTime) -> Result<()> {
    for project in projects(root)? {
        let named = named(root, project)?;
        let Some(entries) = fs::read_dir(root.datasets_of(project).objects()).ignore_not_found()?
        else {
            continue;
        };
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            let digest = name
                .to_str()
                .and_then(|name| name.split('.').next())
                .and_then(|name| ContentDigest::from_hex(name).ok());
            if digest.is_some_and(|digest| named.contains(&digest))
                || entry.metadata()?.modified()? >= before
            {
                continue;
            }

            fs::remove_file(entry.path()).ignore_not_found()?;
        }
    }
    Ok(())
}

// Removes the versions on a controller that no record names any more, and the
// files of uploads that were given up.
pub fn sweep(root: &StateRoot, recorded: &BTreeSet<Key>) -> Result<()> {
    let before = SystemTime::now() - UPLOAD_GRACE;
    for stored in versions(root)? {
        // A version is stored a moment before it is recorded.
        if !recorded.contains(&stored.key) && stored.used < before {
            remove_version(root, &stored.key)?;
        }
    }
    remove_unnamed(root, before)
}

// The room that stored files take, each counted once.
pub(crate) fn size(directory: &Path) -> Result<u64> {
    let Some(entries) = fs::read_dir(directory).ignore_not_found()? else {
        return Ok(0);
    };
    let mut bytes = 0;
    for entry in entries {
        // One may be finished, and renamed, while this counts.
        if let Some(metadata) = entry?.metadata().ignore_not_found()? {
            bytes += metadata.blocks() * BLOCK_BYTES;
        }
    }
    Ok(bytes)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Options {
    limit_bytes: u64,
}

// Sets what datasets may take on a worker, or reads what was set before.
pub fn limit(root: &StateRoot, bytes: Option<u64>) -> Result<u64> {
    let path = root.dataset_options();
    if let Some(limit_bytes) = bytes {
        capsid_host::atomic_json(&path, &Options { limit_bytes })?;
        return Ok(limit_bytes);
    }

    if let Some(options) = capsid_host::read_json_optional::<Options>(&path)? {
        return Ok(options.limit_bytes);
    }

    let space = statvfs(&**root)?;
    Ok(space.f_blocks.saturating_mul(space.f_frsize) / DEFAULT_LIMIT_SHARE)
}

// Makes room on a worker for `needed` more bytes. Versions that no sandbox here
// uses go, the one that was used longest ago first.
pub fn make_room(root: &StateRoot, used: &BTreeSet<Key>, needed: u64) -> Result<()> {
    let limit = limit(root, None)?;
    let total = || -> Result<u64> {
        projects(root)?
            .into_iter()
            .map(|project| size(&root.datasets_of(project).objects()))
            .sum()
    };
    if total()?.saturating_add(needed) > limit {
        remove_unnamed(root, SystemTime::now() - UPLOAD_GRACE)?;
    }

    let mut unused: Vec<Stored> = versions(root)?
        .into_iter()
        .filter(|stored| !used.contains(&stored.key))
        .collect();
    unused.sort_by_key(|stored| stored.used);
    let mut unused = unused.into_iter();
    while total()?.saturating_add(needed) > limit {
        let Some(oldest) = unused.next() else {
            return Err(Error::quota_exceeded(format!(
                "a dataset of {needed} bytes does not fit in the {limit} bytes that this worker keeps for datasets"
            )));
        };
        evict(root, &oldest.key)?;
    }
    Ok(())
}
