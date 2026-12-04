use std::{
    collections::BTreeSet,
    future::Future,
    path::{Path, PathBuf},
};

use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::{
    TemplateId, mib,
    template::{Disk, Manifest, STORAGE_BUDGET, Template},
    versions,
};
use capsid_protocol::ContentDigest;
use capsid_runtime::firecracker::PRIVATE_DISK;
use capsid_transfer::{
    FETCHED, MANIFEST, Part, Purpose, Staging, Step, pull, read_extent, read_manifest,
    receive_upload, send_upload, staging_path, sweep_fetched,
};

use crate::files::Lock;

const MAX_MANIFEST_BYTES: u64 = 64 * 1024;

// Answers one transfer request for a template held under root.
pub fn read(root: &Path, id: TemplateId, part: &Part, offset: u64) -> Result<Vec<u8>> {
    let _lock = Lock::read(root, id)?;
    let folder = root.template(id);
    match part {
        Part::Manifest => read_manifest(&folder, MAX_MANIFEST_BYTES),
        Part::File { name } if name == PRIVATE_DISK => {
            read_extent(&folder.join(PRIVATE_DISK), offset)
        }
        Part::File { .. } => Err(Error::invalid("a template has no such file")),
    }
}

// What a fetched manifest must match: the digest an instance's spec names on
// a worker, or the manifest a template record holds on a controller.
pub enum Expected<'a> {
    Instance(&'a Disk),

    Record(TemplateId, &'a Manifest),
}

// Writes a fetched template into a staging directory and publishes it once
// its disk matches the expected manifest.
pub struct Receiver {
    staging: Staging,
    published: PathBuf,
    manifest_bytes: Vec<u8>,
}

impl Receiver {
    pub fn create(root: &Path, expected: &Expected<'_>, manifest_bytes: Vec<u8>) -> Result<Self> {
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
            staging_path(&root.templates(), id, Purpose::Fetch),
            vec![(PRIVATE_DISK.to_owned(), manifest.private_disk)],
        )?;
        Ok(Self {
            published: root.template(id),
            staging,
            manifest_bytes,
        })
    }

    pub async fn pull<F, Fut>(self, fetch: F) -> Result<()>
    where
        F: FnMut(Part, u64) -> Fut,
        Fut: Future<Output = Result<Vec<u8>>>,
    {
        pull(&self.staging, fetch).await?;
        tokio::task::block_in_place(|| {
            self.staging.publish(
                &self.published,
                &[(MANIFEST, &self.manifest_bytes), (FETCHED, b"")],
            )
        })
    }
}

// Checks the manifest a worker uploads for a template it captured.
fn accept(record: &Template, bytes: &[u8]) -> Result<Manifest> {
    let manifest: Manifest = serde_json::from_slice(bytes)?;
    if manifest.version != versions::STATE_RECORD
        || manifest.id != record.id
        || manifest.image != record.image
        || manifest.private_disk.size_bytes != mib(u64::from(record.writable_mib))
    {
        return Err(Error::invalid(
            "uploaded template manifest does not match its record",
        ));
    }
    Ok(manifest)
}

// Applies one step of a worker's upload on the controller and returns the
// manifest once the template is published there.
pub fn receive(root: &Path, record: &Template, step: Step) -> Result<Option<Manifest>> {
    if present(root, record.id) {
        let bytes = read(root, record.id, &Part::Manifest, 0)?;
        return accept(record, &bytes).map(Some);
    }

    let published = receive_upload(
        staging_path(&root.templates(), record.id, Purpose::Receive),
        &root.template(record.id),
        step,
        |bytes| {
            Ok(vec![(
                PRIVATE_DISK.to_owned(),
                accept(record, bytes)?.private_disk,
            )])
        },
    )?;
    published.map(|bytes| accept(record, &bytes)).transpose()
}

// Sends a template this worker captured to its controller. The worker's
// copy then counts as fetched, so its sweep removes it once no instance
// names it.
pub async fn upload<F, Fut>(root: &Path, id: TemplateId, send: F) -> Result<()>
where
    F: FnMut(Step) -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    let bytes = tokio::task::block_in_place(|| read(root, id, &Part::Manifest, 0))?;
    let manifest: Manifest = serde_json::from_slice(&bytes)?;
    let files = vec![(PRIVATE_DISK.to_owned(), manifest.private_disk)];
    send_upload(&root.template(id), bytes, files, send).await?;
    tokio::task::block_in_place(|| {
        capsid_host::atomic_write(&root.template(id).join(FETCHED), |_| Ok(()))
    })?;
    Ok(())
}

pub fn present(root: &Path, id: TemplateId) -> bool {
    root.template(id).join(MANIFEST).is_file()
}

// Removes fetched templates that no execution instance names, and staging
// that a failed fetch left. An instance cloning the disk holds a shared lock,
// which keeps its template.
pub fn sweep(root: &Path, referenced: &BTreeSet<TemplateId>) -> Result<usize> {
    sweep_fetched(&root.templates(), referenced, |id| {
        Lock::try_acquire(root, id)
    })
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeSet,
        fs::{self, File},
        io::{Seek, SeekFrom, Write},
    };

    use capsid_host::StateLayout;
    use capsid_model::{
        TemplateId,
        checkpoint::Artifact,
        template::{Disk, Manifest},
        versions,
    };
    use capsid_protocol::ContentDigest;
    use capsid_runtime::firecracker::PRIVATE_DISK;
    use capsid_transfer::{EXTENT_BYTES, MANIFEST, Part};

    use crate::{
        testing::Result,
        transfer::{Expected, Receiver, present, read, sweep},
    };

    #[test]
    fn test_a_template_disk_travels_as_its_data_extents_and_is_verified() -> Result {
        let (source, target) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let id = TemplateId::new();
        let folder = source.path().template(id);
        fs::create_dir_all(&folder)?;
        let size = 8 * EXTENT_BYTES as u64;
        let mut disk = File::create(folder.join(PRIVATE_DISK))?;
        disk.write_all(b"superblock")?;
        disk.seek(SeekFrom::Start(5 * EXTENT_BYTES as u64))?;
        disk.write_all(b"inode table")?;
        disk.set_len(size)?;
        let bytes = fs::read(folder.join(PRIVATE_DISK))?;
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
        fs::write(folder.join(MANIFEST), &manifest_bytes)?;
        let reference = Disk {
            id,
            manifest: ContentDigest::of(&manifest_bytes),
        };

        let fetched = read(source.path(), id, &Part::Manifest, 0)?;
        let receiver = Receiver::create(target.path(), &Expected::Instance(&reference), fetched)?;
        let mut offset = 0;
        while offset < size {
            let part = Part::File {
                name: PRIVATE_DISK.to_owned(),
            };
            let reply = read(source.path(), id, &part, offset)?;
            offset = receiver.staging.write(PRIVATE_DISK, offset, &reply)?;
        }
        receiver
            .staging
            .publish(&receiver.published, &[(MANIFEST, &manifest_bytes)])?;
        assert_eq!(
            fs::read(target.path().template(id).join(PRIVATE_DISK))?,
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
