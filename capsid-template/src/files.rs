use std::{
    fs::{self, File},
    os::unix::fs::PermissionsExt,
    path::Path,
    time::Duration,
};

use capsid_artifact::{ArtifactCache, image::PreparedImage};
use capsid_disk::{Disk, DiskLease, allocated_bytes};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{FileLock, IgnoreNotFound, StateLayout};
use capsid_model::{
    InstanceSpec, RunSpec, TemplateId,
    checkpoint::Artifact,
    mib,
    template::{self, Manifest, State, Template},
    versions,
};
use capsid_placement::reservation::Reservations;
use capsid_protocol::{ContentDigest, Hasher};
use capsid_runtime::firecracker::PRIVATE_DISK;
use capsid_store::ControllerStore;
use capsid_transfer::{MANIFEST, open_file, verify_artifact};
use rustix::fs::{FallocateFlags, fallocate};

use crate::resolve;

const TIMEOUT: Duration = Duration::from_secs(120);

// The private disk while a capture copies it, before it is published.
const DISK_STAGING: &str = "disk.tmp";

pub fn select(
    root: &Path,
    record: &Template,
    run: &RunSpec,
) -> Result<(ContentDigest, InstanceSpec)> {
    if record.state != State::Ready {
        return Err(Error::conflict("template is not ready or is being deleted"));
    }

    let image = PreparedImage::open(root, &record.image)?;
    let mut spec = resolve(record, run, &image)?;
    let manifest = ContentDigest::read(open_file(&root.template(record.id).join(MANIFEST))?)?;
    spec.template = Some(template::Disk {
        id: record.id,
        manifest: manifest.clone(),
    });
    Ok((manifest, spec))
}

// A template's lock: a capture or removal holds it exclusively, and an
// instance cloning the disk or a transfer reading it holds it shared.
pub(crate) struct Lock {
    _guard: FileLock,
}

impl Lock {
    pub(crate) fn acquire(root: &Path, id: TemplateId) -> Result<Self> {
        Self::try_acquire(root, id)?.ok_or_else(busy)
    }

    pub(crate) fn read(root: &Path, id: TemplateId) -> Result<Self> {
        capsid_host::private_directory(&root.template_locks())?;
        let lock = capsid_host::try_lock_file_shared(&root.template_lock(id))?.ok_or_else(busy)?;
        Ok(Self { _guard: lock })
    }

    // The exclusive lock, or None while another operation holds the template.
    pub(crate) fn try_acquire(root: &Path, id: TemplateId) -> Result<Option<Self>> {
        capsid_host::private_directory(&root.template_locks())?;
        Ok(capsid_host::try_lock_file(&root.template_lock(id))?.map(|lock| Self { _guard: lock }))
    }
}

fn busy() -> Error {
    Error::busy("template artifacts are owned by another operation")
}

fn artifact(image: &capsid_runtime::Artifact) -> Result<Artifact> {
    Ok(Artifact {
        size_bytes: open_file(&image.path)?.metadata()?.len(),
        digest: image.digest.clone(),
    })
}

pub fn reservation(root: &Path, spec: &InstanceSpec) -> Result<u64> {
    let image = PreparedImage::open(root, &spec.image)?;
    let mut bytes = mib(u64::from(spec.resources.writable_mib)).saturating_mul(2);
    for path in [
        &image.kernel.path,
        &image.runtime.path,
        &image.application.path,
    ] {
        bytes = bytes.saturating_add(open_file(path)?.metadata()?.len());
    }
    Ok(bytes)
}

pub fn headroom(root: &Path, bytes: u64) -> Result<()> {
    if !capsid_host::keeps_disk_headroom(root, bytes)? {
        return Err(Error::busy(
            "template capture is waiting for host disk headroom",
        ));
    }
    Ok(())
}

pub fn reservations(root: &Path, store: &ControllerStore) -> Result<Reservations> {
    let mut disk_bytes = 0_u64;
    for record in store.list_template_operations()? {
        if record.state != State::Creating
            && !(record.state == State::Deleting && record.manifest.is_none())
        {
            continue;
        }

        let directory = root.template(record.id);
        let allocated =
            allocated_bytes(&[directory.join(DISK_STAGING), directory.join(PRIVATE_DISK)])?;
        disk_bytes = disk_bytes.saturating_add(
            mib(u64::from(record.writable_mib))
                .saturating_mul(2)
                .saturating_sub(allocated),
        );
    }
    Ok(Reservations {
        memory_mib: 0,
        disk_bytes,
    })
}

pub fn capture(root: &Path, record: &Template) -> Result<Manifest> {
    let _lock = Lock::acquire(root, record.id)?;
    let _cache = ArtifactCache::open(root).try_lock()?;
    let mut source =
        DiskLease::acquire(root, Disk::Instance(record.instance), record.source_attempt)?;
    let result = (|| {
        let image = PreparedImage::open(root, &record.image)?;
        let destination = root.template(record.id);
        let size = mib(u64::from(record.writable_mib));
        capsid_host::private_directory(&root.templates())?;
        capsid_host::private_directory(&destination)?;
        let published = destination.join(MANIFEST);
        if published.try_exists()? {
            let manifest: Manifest = capsid_host::read_json(&published)?;
            if manifest.image != record.image || manifest.private_disk.size_bytes != size {
                return Err(Error::internal(
                    "published template differs from accepted capture ownership",
                ));
            }

            verify(root, record.id, &manifest)?;
            return Ok(manifest);
        }

        headroom(root, size)?;
        let input = open_file(&root.instance(record.instance).private_disk())?;
        if input.metadata()?.len() != size {
            return Err(Error::internal(
                "template source private disk does not match accepted capacity",
            ));
        }

        let disk = destination.join(PRIVATE_DISK);
        let private_disk = copy(input, &destination.join(DISK_STAGING), &disk)?;
        fs::set_permissions(&disk, fs::Permissions::from_mode(0o400))?;
        File::open(&disk)?.sync_all()?;
        let manifest = Manifest {
            version: versions::STATE_RECORD,
            id: record.id,
            image: record.image.clone(),
            private_disk,
            kernel: artifact(&image.kernel)?,
            runtime: artifact(&image.runtime)?,
            application: artifact(&image.application)?,
        };
        capsid_host::atomic_json(&published, &manifest)?;
        capsid_host::sync_directory(root.templates())?;
        fault::point(root, "template_published", record.source_attempt)?;
        Ok(manifest)
    })();
    // No native child can outlive this copy. Release only after all input handles close.
    source.release()?;
    result
}

fn verify(root: &Path, id: TemplateId, manifest: &Manifest) -> Result<()> {
    if manifest.version != versions::STATE_RECORD || manifest.id != id {
        return Err(Error::internal(
            "template manifest identity or version mismatch",
        ));
    }

    let image = PreparedImage::open(root, &manifest.image)?;
    verify_artifact(&manifest.kernel, &image.kernel.path)?;
    verify_artifact(&manifest.runtime, &image.runtime.path)?;
    verify_artifact(&manifest.application, &image.application.path)?;
    verify_artifact(
        &manifest.private_disk,
        &root.template(id).join(PRIVATE_DISK),
    )
}

pub fn instantiate(
    root: &Path,
    id: TemplateId,
    spec: &InstanceSpec,
    destination: &Path,
) -> Result<()> {
    let _lock = Lock::read(root, id)?;
    let manifest: Manifest = capsid_host::read_json(&root.template(id).join(MANIFEST))?;
    if manifest.version != versions::STATE_RECORD
        || manifest.id != id
        || manifest.image != spec.image
        || manifest.private_disk.size_bytes != mib(u64::from(spec.resources.writable_mib))
    {
        return Err(Error::internal(
            "template clone configuration differs from its accepted image or private disk",
        ));
    }

    // The digests were verified when the template was published, and its files
    // are read-only; a start checks sizes instead of hashing every byte again.
    let image = PreparedImage::open(root, &manifest.image)?;
    for (expected, path) in [
        (&manifest.kernel, &image.kernel.path),
        (&manifest.runtime, &image.runtime.path),
        (&manifest.application, &image.application.path),
    ] {
        if open_file(path)?.metadata()?.len() != expected.size_bytes {
            return Err(Error::invalid("template boot file size does not match"));
        }
    }

    let source = open_file(&root.template(id).join(PRIVATE_DISK))?;
    if source.metadata()?.len() != manifest.private_disk.size_bytes {
        return Err(Error::invalid("template disk size does not match"));
    }

    let staging = destination.with_extension("template.tmp");
    fs::remove_file(&staging).ignore_not_found()?;

    let output = capsid_host::create_private(&staging)?;
    capsid_host::clone_file(&source, &output)?;
    output.sync_all()?;
    capsid_host::rename_durable(&staging, destination)?;
    Ok(())
}

// Copies the source into staging, hashing it on the way, and publishes the
// copy at destination.
fn copy(mut source: File, staging: &Path, destination: &Path) -> Result<Artifact> {
    fs::remove_file(staging).ignore_not_found()?;
    let size = source.metadata()?.len();
    let mut output = capsid_host::create_private(staging)?;
    fallocate(&output, FallocateFlags::empty(), 0, size)?;
    let mut hasher = Hasher::default();
    capsid_host::copy_exact(
        &mut source,
        &mut output,
        size,
        TIMEOUT,
        "template disk",
        |chunk| hasher.update(chunk),
    )?;
    output.sync_all()?;
    capsid_host::rename_durable(staging, destination)?;
    Ok(Artifact {
        size_bytes: size,
        digest: hasher.digest(),
    })
}

pub fn remove(root: &Path, id: TemplateId) -> Result<()> {
    let _lock = Lock::acquire(root, id)?;
    fs::remove_dir_all(root.template(id)).ignore_not_found()?;

    if root.templates().try_exists()? {
        capsid_host::sync_directory(root.templates())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs::{self, File};

    use capsid_model::TemplateId;

    use crate::{
        files::{Lock, copy, remove},
        testing::Result,
    };

    #[test]
    fn test_template_copy_is_independent_and_locks_fence_collection() -> Result {
        let root = tempfile::tempdir()?;
        let source = root.path().join("source");
        fs::write(&source, b"immutable environment")?;
        let first = root.path().join("first");
        let expected = copy(File::open(&source)?, &root.path().join("first.tmp"), &first)?;
        let second = root.path().join("second");
        assert_eq!(
            copy(
                File::open(&source)?,
                &root.path().join("second.tmp"),
                &second,
            )?,
            expected
        );
        fs::write(&first, b"private change")?;
        assert_eq!(fs::read(&source)?, b"immutable environment");
        assert_eq!(fs::read(&second)?, b"immutable environment");
        let id = TemplateId::new();
        let lock = Lock::acquire(root.path(), id)?;
        assert!(remove(root.path(), id).is_err());
        drop(lock);
        let first_reader = Lock::read(root.path(), id)?;
        let second_reader = Lock::read(root.path(), id)?;
        assert!(Lock::acquire(root.path(), id).is_err());
        assert!(remove(root.path(), id).is_err());
        drop(first_reader);
        assert!(remove(root.path(), id).is_err());
        drop(second_reader);
        remove(root.path(), id)?;
        Ok(())
    }
}
