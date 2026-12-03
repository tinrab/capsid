use std::{
    collections::BTreeSet,
    fs,
    io::Read as _,
    path::Path,
    time::{Duration, SystemTime},
};

use cell_host::IgnoreNotFound;
use cell_model::{
    TemplateId,
    template::{Disk, Manifest, STORAGE_BUDGET, Template},
    versions,
};
use cell_protocol::ContentDigest;

use super::files::{Lock, directory};
use crate::{
    error::{Error, Result},
    supervisor::checkpoint::open_file,
    transfer::{
        self, Part, Staging, Step, receive as receive_upload, upload as send_upload,
    },
};

pub(crate) const DISK: &str = "private.ext4";

const MAX_MANIFEST_BYTES: u64 = 64 * 1024;

// A template a worker fetched is removed this long after no instance names it.
const SWEEP_GRACE: Duration = Duration::from_secs(10 * 60);

// Marks a template directory that a worker fetched from its controller, which
// only the worker's sweep may remove.
const FETCHED: &str = "fetched";

// Answers one transfer request for a template held under root.
pub(crate) fn read(root: &Path, id: TemplateId, part: &Part, offset: u64) -> Result<Vec<u8>> {
    let _lock = Lock::read(root, id)?;
    let folder = directory(root, id);
    match part {
        Part::Manifest => {
            let mut bytes = Vec::new();
            open_file(&folder.join("manifest.json"))?
                .take(MAX_MANIFEST_BYTES + 1)
                .read_to_end(&mut bytes)?;
            if bytes.len() as u64 > MAX_MANIFEST_BYTES {
                return Err(Error::invalid("template manifest exceeds its bound"));
            }
            Ok(bytes)
        }
        Part::File { name } if name == DISK => transfer::read_extent(&folder.join(DISK), offset),
        Part::File { .. } => Err(Error::invalid("a template has no such file")),
    }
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
    staging: Staging,
    published: std::path::PathBuf,
    manifest_bytes: Vec<u8>,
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

        let staging = Staging::create(
            root.join("templates").join(format!(".{id}.fetch")),
            vec![(DISK.to_owned(), manifest.private_disk)],
        )?;
        Ok(Self {
            published: directory(root, id),
            staging,
            manifest_bytes,
        })
    }

    pub(crate) async fn pull<F, Fut>(self, fetch: F) -> Result<()>
    where
        F: FnMut(Part, u64) -> Fut,
        Fut: std::future::Future<Output = Result<Vec<u8>>>,
    {
        transfer::pull(&self.staging, fetch).await?;
        tokio::task::block_in_place(|| {
            self.staging.publish(
                &self.published,
                &[("manifest.json", &self.manifest_bytes), (FETCHED, b"")],
            )
        })
    }

    #[cfg(test)]
    fn staging(&self) -> &Staging {
        &self.staging
    }
}

// Checks the manifest a worker uploads for a template it captured.
fn accept(record: &Template, bytes: &[u8]) -> Result<Manifest> {
    let manifest: Manifest = serde_json::from_slice(bytes)?;
    if manifest.version != versions::STATE_RECORD
        || manifest.id != record.id
        || manifest.image != record.image
        || manifest.private_disk.size_bytes != u64::from(record.writable_mib) * 1024 * 1024
    {
        return Err(Error::invalid(
            "uploaded template manifest does not match its record",
        ));
    }
    Ok(manifest)
}

// Applies one step of a worker's upload on the controller and returns the
// manifest once the template is published there.
pub(crate) fn receive(root: &Path, record: &Template, step: Step) -> Result<Option<Manifest>> {
    if present(root, record.id) {
        let bytes = read(root, record.id, &Part::Manifest, 0)?;
        return accept(record, &bytes).map(Some);
    }

    let published = receive_upload(
        root.join("templates").join(format!(".{}.receive", record.id)),
        &directory(root, record.id),
        step,
        |bytes| Ok(vec![(DISK.to_owned(), accept(record, bytes)?.private_disk)]),
    )?;
    published.map(|bytes| accept(record, &bytes)).transpose()
}

// Sends a template this worker captured to its controller. The worker's
// copy then counts as fetched, so its sweep removes it once no instance
// names it.
pub(crate) async fn upload<F, Fut>(root: &Path, id: TemplateId, send: F) -> Result<()>
where
    F: FnMut(Step) -> Fut,
    Fut: std::future::Future<Output = Result<bool>>,
{
    let bytes = tokio::task::block_in_place(|| read(root, id, &Part::Manifest, 0))?;
    let manifest: Manifest = serde_json::from_slice(&bytes)?;
    let files = vec![(DISK.to_owned(), manifest.private_disk)];
    send_upload(&directory(root, id), bytes, files, send).await?;
    tokio::task::block_in_place(|| {
        cell_host::atomic_write(&directory(root, id).join(FETCHED), |_| Ok(()))
    })?;
    Ok(())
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
            if (name.ends_with(".fetch") || name.ends_with(".receive")) && old(&entry.path())? {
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
    use std::{
        fs::File,
        io::{Seek, SeekFrom, Write as _},
    };

    use cell_model::checkpoint::Artifact;

    use super::*;
    use crate::{testing::Result, transfer::EXTENT_BYTES};

    #[test]
    fn test_a_template_disk_travels_as_its_data_extents_and_is_verified() -> Result {
        let (source, target) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let id = TemplateId::new();
        let folder = directory(source.path(), id);
        fs::create_dir_all(&folder)?;
        let size = 8 * EXTENT_BYTES as u64;
        let mut disk = File::create(folder.join(DISK))?;
        disk.write_all(b"superblock")?;
        disk.seek(SeekFrom::Start(5 * EXTENT_BYTES as u64))?;
        disk.write_all(b"inode table")?;
        disk.set_len(size)?;
        let bytes = fs::read(folder.join(DISK))?;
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

        let fetched = read(source.path(), id, &Part::Manifest, 0)?;
        let receiver = Receiver::create(target.path(), &Expected::Instance(&reference), fetched)?;
        let mut offset = 0;
        while offset < size {
            let part = Part::File {
                name: DISK.to_owned(),
            };
            let reply = read(source.path(), id, &part, offset)?;
            offset = receiver.staging().write(DISK, offset, &reply)?;
        }
        receiver
            .staging
            .publish(&receiver.published, &[("manifest.json", &manifest_bytes)])?;
        assert_eq!(fs::read(directory(target.path(), id).join(DISK))?, bytes);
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
