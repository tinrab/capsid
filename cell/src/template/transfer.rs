use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::{Read as _, Write as _},
    os::unix::fs::{FileExt as _, OpenOptionsExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use cell_host::IgnoreNotFound;
use cell_model::{
    TemplateId,
    template::{Disk, Manifest, STORAGE_BUDGET},
    versions,
};
use cell_protocol::{ContentDigest, Hasher};
use serde::{Deserialize, Serialize};

use super::files::{Lock, directory};
use crate::{
    error::{Error, Result},
    supervisor::checkpoint::open_file,
};

// A reply is a marker byte and its extent, within the 1 MiB that the cluster
// artifact route allows a response (dispatch::CHUNK_BYTES).
pub(crate) const EXTENT_BYTES: usize = 1024 * 1024 - 1;

const MAX_MANIFEST_BYTES: u64 = 64 * 1024;

// A template a worker fetched is removed this long after no instance names it.
const SWEEP_GRACE: Duration = Duration::from_secs(10 * 60);

// Marks a template directory that a worker fetched from its controller, which
// only the worker's sweep may remove.
const FETCHED: &str = "fetched";

const DATA: u8 = 0;

const HOLE: u8 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Part {
    Manifest,
    Disk,
}

pub(crate) fn read_manifest(root: &Path, id: TemplateId) -> Result<Vec<u8>> {
    let _lock = Lock::read(root, id)?;
    let mut bytes = Vec::new();
    open_file(&directory(root, id).join("manifest.json"))?
        .take(MAX_MANIFEST_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_MANIFEST_BYTES {
        return Err(Error::invalid("template manifest exceeds its bound"));
    }
    Ok(bytes)
}

// Answers a disk request at offset with one data extent of at most
// EXTENT_BYTES, or with the length of the hole there, so a sparse disk
// travels as its data.
pub(crate) fn read_extent(root: &Path, id: TemplateId, offset: u64) -> Result<Vec<u8>> {
    let _lock = Lock::read(root, id)?;
    let file = open_file(&directory(root, id).join("private.ext4"))?;
    let size = file.metadata()?.len();
    if offset >= size {
        return Err(Error::invalid("template disk offset is past its end"));
    }

    let data = match rustix::fs::seek(&file, rustix::fs::SeekFrom::Data(offset)) {
        Ok(data) => data.min(size),
        Err(rustix::io::Errno::NXIO) => size,
        Err(error) => return Err(std::io::Error::from(error).into()),
    };
    if data > offset {
        let mut reply = vec![HOLE];
        reply.extend_from_slice(&(data - offset).to_le_bytes());
        return Ok(reply);
    }

    let end = rustix::fs::seek(&file, rustix::fs::SeekFrom::Hole(offset))
        .map_err(std::io::Error::from)?
        .min(size)
        .min(offset + EXTENT_BYTES as u64);
    let mut reply = vec![DATA; 1 + usize::try_from(end - offset)?];
    file.read_exact_at(&mut reply[1..], offset)?;
    Ok(reply)
}

// What a fetched manifest must match: the digest an instance's spec names on
// a worker, or the manifest a template record holds on a controller.
pub(crate) enum Expected<'a> {
    Instance(&'a Disk),

    Record(TemplateId, &'a Manifest),
}

// Writes a fetched template into a staging directory and publishes it once
// its disk matches the expected manifest.
pub(crate) struct Receiver {
    staging: PathBuf,
    published: PathBuf,
    manifest: Manifest,
    manifest_bytes: Vec<u8>,
    disk: File,
}

impl Receiver {
    pub(crate) fn create(
        root: &Path,
        expected: &Expected<'_>,
        manifest_bytes: Vec<u8>,
    ) -> Result<Self> {
        let manifest: Manifest = serde_json::from_slice(&manifest_bytes)?;
        let id = match expected {
            Expected::Instance(disk) if ContentDigest::of(&manifest_bytes) == disk.manifest => {
                disk.id
            }
            Expected::Record(id, record) if manifest == **record => *id,
            _ => {
                return Err(Error::invalid(
                    "fetched template manifest does not match what names it",
                ));
            }
        };
        if manifest.version != versions::STATE_RECORD
            || manifest.id != id
            || manifest.private_disk.size_bytes > STORAGE_BUDGET
        {
            return Err(Error::invalid(
                "fetched template manifest is not acceptable",
            ));
        }

        let templates = root.join("templates");
        cell_host::private_directory(&templates)?;
        let staging = templates.join(format!(".{id}.fetch"));
        fs::remove_dir_all(&staging).ignore_not_found()?;

        cell_host::private_directory(&staging)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(staging.join("private.ext4"))?;
        file.set_len(manifest.private_disk.size_bytes)?;
        Ok(Self {
            published: directory(root, id),
            staging,
            manifest,
            manifest_bytes,
            disk: file,
        })
    }

    pub(crate) fn size(&self) -> u64 {
        self.manifest.private_disk.size_bytes
    }

    // Applies one reply from read_extent and returns the next offset.
    pub(crate) fn write(&mut self, offset: u64, reply: &[u8]) -> Result<u64> {
        let (next, data) = match reply.split_first() {
            Some((&DATA, data)) if !data.is_empty() && data.len() <= EXTENT_BYTES => {
                (offset + data.len() as u64, Some(data))
            }
            Some((&HOLE, length)) => {
                let length = u64::from_le_bytes(
                    length
                        .try_into()
                        .map_err(|_| Error::invalid("invalid template hole reply"))?,
                );
                if length == 0 {
                    return Err(Error::invalid("invalid template hole reply"));
                }
                (offset.saturating_add(length), None)
            }
            _ => return Err(Error::invalid("invalid template disk reply")),
        };
        if next > self.size() {
            return Err(Error::invalid("template disk reply runs past its end"));
        }

        if let Some(data) = data {
            self.disk.write_all_at(data, offset)?;
        }
        Ok(next)
    }

    pub(crate) fn finish(self) -> Result<()> {
        let mut hasher = Hasher::default();
        let mut buffer = vec![0; EXTENT_BYTES];
        let mut offset = 0;
        let size = self.size();
        while offset < size {
            let count = usize::try_from((size - offset).min(EXTENT_BYTES as u64))?;
            self.disk.read_exact_at(&mut buffer[..count], offset)?;
            hasher.update(&buffer[..count]);
            offset += count as u64;
        }

        if hasher.digest() != self.manifest.private_disk.digest {
            return Err(Error::invalid(
                "fetched template disk does not match its manifest",
            ));
        }

        self.disk.sync_all()?;
        fs::set_permissions(
            self.staging.join("private.ext4"),
            fs::Permissions::from_mode(0o400),
        )?;
        let bytes = &self.manifest_bytes;
        cell_host::atomic_write(&self.staging.join("manifest.json"), |file| {
            file.write_all(bytes)
        })?;
        cell_host::atomic_write(&self.staging.join(FETCHED), |_| Ok(()))?;
        cell_host::sync_directory(&self.staging)?;
        if self.published.try_exists()? {
            fs::remove_dir_all(&self.staging)?;
            return Ok(());
        }

        fs::rename(&self.staging, &self.published)?;
        cell_host::sync_parent(&self.published)?;
        Ok(())
    }
}

pub(crate) fn present(root: &Path, id: TemplateId) -> bool {
    directory(root, id).join("manifest.json").is_file()
}

// Removes fetched templates that no execution instance names once SWEEP_GRACE
// has passed since the fetch, and staging that a failed fetch left.
pub(crate) fn sweep(root: &Path, referenced: &BTreeSet<TemplateId>) -> Result<usize> {
    let templates = root.join("templates");
    let entries = match fs::read_dir(&templates) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    let now = SystemTime::now();
    let old = |path: &Path| -> Result<bool> {
        Ok(now
            .duration_since(fs::symlink_metadata(path)?.modified()?)
            .unwrap_or_default()
            >= SWEEP_GRACE)
    };
    let mut removed = 0;
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.') {
            if name.ends_with(".fetch") && old(&entry.path())? {
                fs::remove_dir_all(entry.path()).ignore_not_found()?;
            }

            continue;
        }

        let Ok(id) = name.parse::<TemplateId>() else {
            continue;
        };
        let marker = entry.path().join(FETCHED);
        if referenced.contains(&id) || !marker.is_file() || !old(&marker)? {
            continue;
        }

        // An instance cloning the disk holds a shared lock.
        let Ok(_lock) = Lock::acquire(root, id) else {
            continue;
        };
        fs::remove_dir_all(entry.path()).ignore_not_found()?;
        removed += 1;
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use std::io::{Seek, SeekFrom};

    use cell_model::checkpoint::Artifact;

    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_a_template_disk_travels_as_its_data_extents_and_is_verified() -> Result {
        let (source, target) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let id = TemplateId::new();
        let folder = directory(source.path(), id);
        fs::create_dir_all(&folder)?;
        let size = 8 * EXTENT_BYTES as u64;
        let mut disk = File::create(folder.join("private.ext4"))?;
        disk.write_all(b"superblock")?;
        disk.seek(SeekFrom::Start(5 * EXTENT_BYTES as u64))?;
        disk.write_all(b"inode table")?;
        disk.set_len(size)?;
        let bytes = fs::read(folder.join("private.ext4"))?;
        let artifact = |bytes: &[u8]| Artifact {
            size_bytes: bytes.len() as u64,
            digest: ContentDigest::of(bytes),
        };
        let manifest = Manifest {
            version: versions::STATE_RECORD,
            id,
            image: ContentDigest::of(b"image"),
            private_disk: artifact(&bytes),
            kernel: artifact(b"kernel"),
            runtime: artifact(b"runtime"),
            application: artifact(b"application"),
        };
        let manifest_bytes = serde_json::to_vec(&manifest)?;
        fs::write(folder.join("manifest.json"), &manifest_bytes)?;
        let reference = Disk {
            id,
            manifest: ContentDigest::of(&manifest_bytes),
        };

        let fetched = read_manifest(source.path(), id)?;
        let mut receiver =
            Receiver::create(target.path(), &Expected::Instance(&reference), fetched)?;
        let (mut offset, mut requests, mut carried) = (0, 0, 0);
        while offset < receiver.size() {
            let reply = read_extent(source.path(), id, offset)?;
            carried += reply.len();
            offset = receiver.write(offset, &reply)?;
            requests += 1;
        }
        receiver.finish()?;
        assert!(requests <= 8 && carried < 3 * EXTENT_BYTES);
        assert_eq!(
            fs::read(directory(target.path(), id).join("private.ext4"))?,
            bytes
        );
        assert!(present(target.path(), id));

        let wrong = Disk {
            id,
            manifest: ContentDigest::of(b"another manifest"),
        };
        assert!(
            Receiver::create(
                target.path(),
                &Expected::Instance(&wrong),
                manifest_bytes.clone()
            )
            .is_err()
        );
        let mut other = manifest.clone();
        other.image = ContentDigest::of(b"another image");
        assert!(
            Receiver::create(target.path(), &Expected::Record(id, &other), manifest_bytes).is_err()
        );
        assert_eq!(sweep(target.path(), &BTreeSet::from([id]))?, 0);
        Ok(())
    }
}
