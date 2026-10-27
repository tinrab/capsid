//! Copy opaque stopped disks under existing leases; never inspect guest files on the host.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read as _, Write as _},
    os::unix::fs::{MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::{DISK_HEADROOM, Manifest, Record, VERSION};
use crate::{
    checkpoint::{Artifact, open_file},
    disk::{Disk, DiskLease},
    host,
    image::PreparedImage,
    storage::ArtifactCache,
    supervisor,
};

const TIMEOUT: Duration = Duration::from_secs(120);

/// Select immutable boot input and defaults without accepting a consumer yet.
pub(crate) fn select(
    root: &Path,
    record: &Record,
    run: &crate::domain::RunSpec,
) -> io::Result<(cell_image::ContentDigest, crate::domain::InstanceSpec)> {
    if record.state != super::State::Ready {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "template is not ready or is being deleted",
        ));
    }
    let image = image(root, &record.image)?;
    let spec = record.resolve(run, &image)?;
    let manifest = cell_image::ContentDigest::read(open_file(
        &directory(root, record.id).join("manifest.json"),
    )?)?;
    Ok((manifest, spec))
}

pub(crate) fn directory(root: &Path, id: Uuid) -> PathBuf {
    root.join("templates").join(id.to_string())
}

/// Independent of the controller lifetime and outside the directory being collected.
pub(crate) struct Lock(File);
impl Lock {
    pub(crate) fn acquire(root: &Path, id: Uuid) -> io::Result<Self> {
        Self::open(root, id, false)
    }

    fn read(root: &Path, id: Uuid) -> io::Result<Self> {
        Self::open(root, id, true)
    }

    fn open(root: &Path, id: Uuid, shared: bool) -> io::Result<Self> {
        let locks = root.join("template-locks");
        supervisor::private_directory(&locks)?;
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
            fs::TryLockError::WouldBlock => io::Error::new(
                io::ErrorKind::WouldBlock,
                "template artifacts are owned by another operation",
            ),
            fs::TryLockError::Error(error) => error,
        })?;
        Ok(Self(file))
    }
}
impl Drop for Lock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

pub(crate) fn image(root: &Path, id: &str) -> io::Result<PreparedImage> {
    if !crate::image::valid_content_id(id) {
        return Err(io::Error::other("invalid template image content identity"));
    }
    PreparedImage::load(&root.join("images").join(id).join("prepared.json"))
        .map_err(io::Error::other)
}

fn artifact(path: &Path, sha256: &str) -> io::Result<Artifact> {
    Ok(Artifact {
        size_bytes: open_file(path)?.metadata()?.len(),
        sha256: sha256.into(),
    })
}

pub(crate) fn reservation(root: &Path, spec: &crate::domain::InstanceSpec) -> io::Result<u64> {
    let image = image(root, &spec.image)?;
    if image.filesystem_template_version != Some(cell_protocol::FILESYSTEM_TEMPLATE_VERSION) {
        return Err(io::Error::other(
            "template capture requires guest assets with fresh filesystem-template initialization; rebuild the application image with current assets",
        ));
    }
    Ok(2 * u64::from(spec.resources.writable_mib) * 1024 * 1024
        + open_file(image.kernel.path())?.metadata()?.len()
        + open_file(image.runtime.path())?.metadata()?.len()
        + open_file(image.application.path())?.metadata()?.len())
}

pub(crate) fn headroom(root: &Path, bytes: u64) -> io::Result<()> {
    let space = rustix::fs::statvfs(root)?;
    if space
        .f_bavail
        .saturating_mul(space.f_frsize)
        .saturating_sub(bytes)
        < DISK_HEADROOM
    {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "template capture is waiting for host disk headroom",
        ));
    }
    Ok(())
}

/// Capture staging shares the same admission budget as pending VM and builder disks.
pub(crate) fn reservations(
    root: &Path,
    store: &crate::store::ControllerStore,
) -> io::Result<crate::admission::Reservations> {
    let mut disk_bytes = 0_u64;
    for record in store.template_operations().map_err(io::Error::other)? {
        if record.state != super::State::Creating
            && !(record.state == super::State::Deleting && record.manifest.is_none())
        {
            continue;
        }
        let mut allocated = 0_u64;
        for name in ["disk.tmp", "private.ext4"] {
            match fs::symlink_metadata(directory(root, record.id).join(name)) {
                Ok(metadata) if metadata.is_file() => {
                    allocated = allocated.saturating_add(metadata.blocks().saturating_mul(512))
                }
                Ok(_) => return Err(io::Error::other("template staging is not a regular file")),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        disk_bytes = disk_bytes.saturating_add(
            (2 * u64::from(record.writable_mib) * 1024 * 1024).saturating_sub(allocated),
        );
    }
    Ok(crate::admission::Reservations {
        memory_mib: 0,
        disk_bytes,
    })
}

pub(crate) fn capture(root: &Path, record: &Record) -> io::Result<Manifest> {
    let _lock = Lock::acquire(root, record.id)?;
    let _cache = ArtifactCache::open(root).try_lock()?;
    let mut source =
        DiskLease::acquire(root, Disk::Instance(record.instance), record.source_attempt)?;
    let result = (|| {
        let image = image(root, &record.image)?;
        let destination = directory(root, record.id);
        supervisor::private_directory(&root.join("templates"))?;
        supervisor::private_directory(&destination)?;
        let published = destination.join("manifest.json");
        if published.try_exists()? {
            let manifest: Manifest = host::read_json(&published)?;
            if manifest.image != record.image
                || manifest.private_disk.size_bytes != u64::from(record.writable_mib) * 1024 * 1024
            {
                return Err(io::Error::other(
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
            return Err(io::Error::other(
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
            version: VERSION,
            id: record.id,
            image: record.image.clone(),
            private_disk,
            kernel: artifact(image.kernel.path(), image.kernel.sha256())?,
            runtime: artifact(image.runtime.path(), image.runtime.sha256())?,
            application: artifact(image.application.path(), image.application.sha256())?,
        };
        host::atomic_json(&published, &manifest)?;
        File::open(root.join("templates"))?.sync_all()?;
        crate::fault::checkpoint(root, "template_published", record.source_attempt)?;
        Ok(manifest)
    })();
    // No native child can outlive this copy. Release only after all input handles close.
    source.release()?;
    result
}

pub(crate) fn verify(root: &Path, id: Uuid, manifest: &Manifest) -> io::Result<()> {
    if manifest.version != VERSION || manifest.id != id {
        return Err(io::Error::other(
            "template manifest identity or version mismatch",
        ));
    }
    let image = image(root, &manifest.image)?;
    manifest.kernel.verify(image.kernel.path())?;
    manifest.runtime.verify(image.runtime.path())?;
    manifest.application.verify(image.application.path())?;
    manifest
        .private_disk
        .verify(&directory(root, id).join("private.ext4"))
}

/// Called by the ordinary supervisor while it owns the new instance's disk claim.
pub(crate) fn instantiate(
    root: &Path,
    id: Uuid,
    spec: &crate::domain::InstanceSpec,
    destination: &Path,
) -> io::Result<()> {
    let _lock = Lock::read(root, id)?;
    let manifest: Manifest = host::read_json(&directory(root, id).join("manifest.json"))?;
    verify(root, id, &manifest)?;
    if manifest.image != spec.image
        || manifest.private_disk.size_bytes != u64::from(spec.resources.writable_mib) * 1024 * 1024
    {
        return Err(io::Error::other(
            "template clone configuration differs from its accepted image or private disk",
        ));
    }
    copy(
        open_file(&directory(root, id).join("private.ext4"))?,
        &destination.with_extension("template.tmp"),
        destination,
        Some(&manifest.private_disk),
    )?;
    Ok(())
}

fn copy(
    mut source: File,
    staging: &Path,
    destination: &Path,
    expected: Option<&Artifact>,
) -> io::Result<Artifact> {
    match fs::remove_file(staging) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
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
    let mut hash = Sha256::new();
    let mut buffer = [0; 64 * 1024];
    loop {
        if started.elapsed() > TIMEOUT {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "template disk copy deadline expired",
            ));
        }
        let count = source.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        total = total
            .checked_add(count as u64)
            .ok_or_else(|| io::Error::other("template disk size overflow"))?;
        if total > size {
            return Err(io::Error::other("template source grew during copy"));
        }
        output.write_all(&buffer[..count])?;
        hash.update(&buffer[..count]);
    }
    if total != size {
        return Err(io::Error::other("template source changed during copy"));
    }
    let actual = Artifact {
        size_bytes: size,
        sha256: format!("{:x}", hash.finalize()),
    };
    if expected.is_some_and(|expected| *expected != actual) {
        return Err(io::Error::other(
            "template disk changed during clone preparation",
        ));
    }
    output.sync_all()?;
    fs::rename(staging, destination)?;
    File::open(
        destination
            .parent()
            .ok_or_else(|| io::Error::other("template copy has no destination directory"))?,
    )?
    .sync_all()?;
    Ok(actual)
}

pub(crate) fn remove(root: &Path, id: Uuid) -> io::Result<()> {
    let _lock = Lock::acquire(root, id)?;
    match fs::remove_dir_all(directory(root, id)) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    if root.join("templates").try_exists()? {
        File::open(root.join("templates"))?.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_template_copy_never_publishes_a_digest_mismatch() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let source = root.path().join("source");
        fs::write(&source, b"opaque guest disk bytes")?;
        let expected = Artifact {
            size_bytes: 22,
            sha256: "0".repeat(64),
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
    fn test_template_copy_is_independent_and_locks_fence_collection() -> io::Result<()> {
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
        let id = Uuid::new_v4();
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
