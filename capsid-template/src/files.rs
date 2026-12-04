use std::{
    fs::{self, File, OpenOptions},
    io::{Read as _, Write as _},
    os::unix::fs::{MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use capsid_artifact::{ArtifactCache, image::PreparedImage};
use capsid_checkpoint::{open_file, verify_artifact};
use capsid_disk::{Disk, DiskLease};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::IgnoreNotFound;
use capsid_model::{
    InstanceSpec, RunSpec, TemplateId,
    checkpoint::Artifact,
    template::{self, Manifest, State, Template},
    versions,
};
use capsid_placement::reservation::Reservations;
use capsid_protocol::{ContentDigest, Hasher};
use capsid_store::ControllerStore;

use super::DISK_HEADROOM;

const TIMEOUT: Duration = Duration::from_secs(120);

pub fn select(
    root: &Path,
    record: &Template,
    run: &RunSpec,
) -> Result<(ContentDigest, InstanceSpec)> {
    if record.state != State::Ready {
        return Err(Error::conflict("template is not ready or is being deleted"));
    }

    let image = PreparedImage::open(root, &record.image)?;
    let mut spec = super::resolve(record, run, &image)?;
    let manifest = ContentDigest::read(open_file(
        &directory(root, record.id).join("manifest.json"),
    )?)?;
    spec.template = Some(template::Disk {
        id: record.id,
        manifest: manifest.clone(),
    });
    Ok((manifest, spec))
}

pub fn directory(root: &Path, id: TemplateId) -> PathBuf {
    root.join("templates").join(id.to_string())
}

pub struct Lock(File);

impl Lock {
    pub fn acquire(root: &Path, id: TemplateId) -> Result<Self> {
        Self::open(root, id, false)
    }

    pub fn read(root: &Path, id: TemplateId) -> Result<Self> {
        Self::open(root, id, true)
    }

    fn open(root: &Path, id: TemplateId, shared: bool) -> Result<Self> {
        let locks = root.join("template-locks");
        capsid_host::private_directory(&locks)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
            .open(locks.join(format!("{id}.lock")))?;
        let result = if shared {
            file.try_lock_shared()
        } else {
            file.try_lock()
        };
        result.map_err(|error| match error {
            fs::TryLockError::WouldBlock => {
                Error::busy("template artifacts are owned by another operation")
            }
            fs::TryLockError::Error(error) => error.into(),
        })?;
        Ok(Self(file))
    }
}

impl Drop for Lock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

fn artifact(image: &capsid_runtime::Artifact) -> Result<Artifact> {
    Ok(Artifact {
        size_bytes: open_file(&image.path)?.metadata()?.len(),
        digest: image.digest.clone(),
    })
}

pub fn reservation(root: &Path, spec: &InstanceSpec) -> Result<u64> {
    let image = PreparedImage::open(root, &spec.image)?;
    Ok(2 * u64::from(spec.resources.writable_mib) * 1024 * 1024
        + open_file(&image.kernel.path)?.metadata()?.len()
        + open_file(&image.runtime.path)?.metadata()?.len()
        + open_file(&image.application.path)?.metadata()?.len())
}

pub fn headroom(root: &Path, bytes: u64) -> Result<()> {
    let space = rustix::fs::statvfs(root)?;
    if space
        .f_bavail
        .saturating_mul(space.f_frsize)
        .saturating_sub(bytes)
        < DISK_HEADROOM
    {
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

        let mut allocated = 0_u64;
        for name in ["disk.tmp", "private.ext4"] {
            match fs::symlink_metadata(directory(root, record.id).join(name)).ignore_not_found()? {
                Some(metadata) if metadata.is_file() => {
                    allocated = allocated.saturating_add(metadata.blocks().saturating_mul(512))
                }
                Some(_) => return Err(Error::internal("template staging is not a regular file")),
                None => {}
            }
        }

        disk_bytes = disk_bytes.saturating_add(
            (2 * u64::from(record.writable_mib) * 1024 * 1024).saturating_sub(allocated),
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
        let destination = directory(root, record.id);
        capsid_host::private_directory(&root.join("templates"))?;
        capsid_host::private_directory(&destination)?;
        let published = destination.join("manifest.json");
        if published.try_exists()? {
            let manifest: Manifest = capsid_host::read_json(&published)?;
            if manifest.image != record.image
                || manifest.private_disk.size_bytes != u64::from(record.writable_mib) * 1024 * 1024
            {
                return Err(Error::internal(
                    "published template differs from accepted capture ownership",
                ));
            }

            verify(root, record.id, &manifest)?;
            return Ok(manifest);
        }

        headroom(root, u64::from(record.writable_mib) * 1024 * 1024)?;
        let path = root
            .join("instances")
            .join(record.instance.to_string())
            .join("private.ext4");
        let input = open_file(&path)?;
        if input.metadata()?.len() != u64::from(record.writable_mib) * 1024 * 1024 {
            return Err(Error::internal(
                "template source private disk does not match accepted capacity",
            ));
        }

        let private_disk = copy(
            input,
            &destination.join("disk.tmp"),
            &destination.join("private.ext4"),
            None,
        )?;
        fs::set_permissions(
            destination.join("private.ext4"),
            fs::Permissions::from_mode(0o400),
        )?;
        File::open(destination.join("private.ext4"))?.sync_all()?;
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
        capsid_host::sync_directory(root.join("templates"))?;
        fault::point(root, "template_published", record.source_attempt)?;
        Ok(manifest)
    })();
    // No native child can outlive this copy. Release only after all input handles close.
    source.release()?;
    result
}

pub fn verify(root: &Path, id: TemplateId, manifest: &Manifest) -> Result<()> {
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
        &directory(root, id).join("private.ext4"),
    )
}

pub fn instantiate(
    root: &Path,
    id: TemplateId,
    spec: &InstanceSpec,
    destination: &Path,
) -> Result<()> {
    let _lock = Lock::read(root, id)?;
    let manifest: Manifest = capsid_host::read_json(&directory(root, id).join("manifest.json"))?;
    if manifest.version != versions::STATE_RECORD
        || manifest.id != id
        || manifest.image != spec.image
        || manifest.private_disk.size_bytes != u64::from(spec.resources.writable_mib) * 1024 * 1024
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

    let source = open_file(&directory(root, id).join("private.ext4"))?;
    if source.metadata()?.len() != manifest.private_disk.size_bytes {
        return Err(Error::invalid("template disk size does not match"));
    }

    let staging = destination.with_extension("template.tmp");
    fs::remove_file(&staging).ignore_not_found()?;

    let output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(&staging)?;
    capsid_host::clone_file(&source, &output)?;
    output.sync_all()?;
    capsid_host::rename_durable(&staging, destination)?;
    Ok(())
}

fn copy(
    mut source: File,
    staging: &Path,
    destination: &Path,
    expected: Option<&Artifact>,
) -> Result<Artifact> {
    fs::remove_file(staging).ignore_not_found()?;

    let size = source.metadata()?.len();
    let mut output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(staging)?;
    rustix::fs::fallocate(&output, rustix::fs::FallocateFlags::empty(), 0, size)?;
    let started = Instant::now();
    let mut total = 0_u64;
    let mut hasher = Hasher::default();
    let mut buffer = [0; 64 * 1024];
    loop {
        if started.elapsed() > TIMEOUT {
            return Err(Error::timed_out("template disk copy deadline expired"));
        }

        let count = source.read(&mut buffer)?;
        if count == 0 {
            break;
        }

        total = total
            .checked_add(count as u64)
            .ok_or_else(|| Error::internal("template disk size overflow"))?;
        if total > size {
            return Err(Error::internal("template source grew during copy"));
        }

        output.write_all(&buffer[..count])?;
        hasher.update(&buffer[..count]);
    }

    if total != size {
        return Err(Error::internal("template source changed during copy"));
    }

    let actual = Artifact {
        size_bytes: size,
        digest: hasher.digest(),
    };
    if expected.is_some_and(|expected| *expected != actual) {
        return Err(Error::internal(
            "template disk changed during clone preparation",
        ));
    }

    output.sync_all()?;
    capsid_host::rename_durable(staging, destination)?;
    Ok(actual)
}

pub fn remove(root: &Path, id: TemplateId) -> Result<()> {
    let _lock = Lock::acquire(root, id)?;
    fs::remove_dir_all(directory(root, id)).ignore_not_found()?;

    if root.join("templates").try_exists()? {
        capsid_host::sync_directory(root.join("templates"))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    type TestResult<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

    #[test]
    fn test_template_copy_never_publishes_a_digest_mismatch() -> TestResult {
        let root = tempfile::tempdir()?;
        let source = root.path().join("source");
        fs::write(&source, b"opaque guest disk bytes")?;
        let expected = Artifact {
            size_bytes: 22,
            digest: ContentDigest::of(b"different bytes"),
        };
        let destination = root.path().join("clone");
        assert!(
            copy(
                File::open(source)?,
                &root.path().join("staging"),
                &destination,
                Some(&expected)
            )
            .is_err()
        );
        assert!(!destination.exists());
        Ok(())
    }

    #[test]
    fn test_template_copy_is_independent_and_locks_fence_collection() -> TestResult {
        let root = tempfile::tempdir()?;
        let source = root.path().join("source");
        fs::write(&source, b"immutable environment")?;
        let first = root.path().join("first");
        let expected = copy(
            File::open(&source)?,
            &root.path().join("first.tmp"),
            &first,
            None,
        )?;
        let second = root.path().join("second");
        copy(
            File::open(&source)?,
            &root.path().join("second.tmp"),
            &second,
            Some(&expected),
        )?;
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
