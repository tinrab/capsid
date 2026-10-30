//! Cache byte accounting and independent writer leases shared across processes.

use std::{
    collections::HashSet,
    fs::{self, File, OpenOptions, TryLockError},
    io,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};

use cell_image::{ContentDigest, builder::MAX_OBJECT_BYTES};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    domain::{ProcessIdentity, TransferId},
    host, image, supervisor,
};

const DEFAULT_LIMIT: u64 = 8 * 1024 * 1024 * 1024;
const TRANSFER_RETENTION_MS: u64 = 60_000;
const UPLOAD_DEADLINE_MS: u64 = 120_000;
const MAX_LEASES: usize = 4096;
const MAX_OBJECTS: usize = 65_536;

#[derive(Default)]
struct Reservation {
    bytes: u64,
    objects: usize,
}

fn charged(bytes: u64) -> u64 {
    bytes.div_ceil(4096).saturating_mul(4096)
}

/// One immutable object in the content store.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObjectSpec {
    /// SHA-256 identity of the exact file bytes.
    pub digest: ContentDigest,
    /// Expected file length, bounded by the artifact API.
    pub bytes: u64,
}

/// A prepared manifest published beside its content-addressed artifact links.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestSpec {
    /// SHA-256 identity of the prepared JSON bytes.
    pub digest: ContentDigest,
    /// Encoded JSON length.
    pub bytes: u64,
}

/// Writers have different recovery rules: uploads have an absolute deadline,
/// while an independent builder retains ownership for its actual lifetime.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriterKind {
    /// Bounded client upload or prepared-manifest import.
    Transfer,
    /// An image-pipeline publisher retained for its owning process's lifetime.
    Preparation,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum LeaseState {
    Writing {
        owner: ProcessIdentity,
        host_boot_id: String,
        deadline_ms: u64,
        writer: WriterKind,
    },
    Ready {
        expires_ms: u64,
    },
}

#[derive(Debug, Serialize, Deserialize)]
struct Lease {
    transfer: TransferId,
    objects: Vec<ObjectSpec>,
    manifest: Option<ManifestSpec>,
    state: LeaseState,
}

impl Lease {
    fn live(&self, boot: &str, now: u64) -> io::Result<bool> {
        Ok(match &self.state {
            LeaseState::Writing {
                owner,
                host_boot_id,
                deadline_ms,
                writer,
            } => {
                host_boot_id == boot
                    && host::process_is_live(owner)?
                    && (matches!(writer, WriterKind::Preparation) || now < *deadline_ms)
            }
            LeaseState::Ready { expires_ms } => now < *expires_ms,
        })
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Config {
    schema_version: u32,
    limit_bytes: u64,
}

/// File-data usage counts each inode once across CAS files and prepared links.
#[derive(Debug, Serialize, Deserialize)]
pub struct CacheUsage {
    /// Configured limit for completed cache files and reserved publication bytes.
    pub limit_bytes: u64,
    /// File lengths rounded up to 4 KiB, excluding duplicate links and staging.
    pub used_bytes: u64,
    /// Worst-case new publication bytes reserved by live writers.
    pub reserved_bytes: u64,
    /// Current writer and transfer receipts protecting cache objects.
    pub leases: usize,
    /// Stored file count, counting duplicate hard links once.
    pub objects: usize,
    /// New file slots reserved by live writers.
    pub reserved_objects: usize,
}

/// Receipt for a completed transfer whose pins have not been handed off yet.
#[derive(Debug, Serialize, Deserialize)]
pub struct TransferReceipt {
    /// Send this session identity with the following import or creation request.
    pub transfer: TransferId,
    /// Pins expire if no durable operation consumes them.
    pub expires_ms: u64,
}

/// One shared accounting authority for a node's content cache.
#[derive(Debug, Clone)]
pub struct ArtifactCache {
    root: PathBuf,
}

/// Exclusive accounting guard. Control-thread callers use try_lock rather than wait.
pub struct CacheLock {
    cache: ArtifactCache,
    _file: File,
}

impl ArtifactCache {
    /// Configure the cache before starting the API. Omitted limits preserve an
    /// existing setting, or use 8 GiB for a new state directory.
    pub fn configure(root: &Path, limit_bytes: Option<u64>) -> io::Result<Self> {
        let cache = Self {
            root: root.to_owned(),
        };
        supervisor::private_directory(&cache.directory())?;
        supervisor::private_directory(&cache.directory().join("leases"))?;
        let guard = cache.lock()?;
        let path = cache.directory().join("config.json");
        let existing = match host::read_json::<Config>(&path) {
            Ok(config) => Some(config),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        if existing
            .as_ref()
            .is_some_and(|config| config.schema_version != 1)
        {
            return Err(io::Error::other("unsupported artifact-cache schema"));
        }
        let limit = limit_bytes
            .or_else(|| existing.as_ref().map(|config| config.limit_bytes))
            .unwrap_or(DEFAULT_LIMIT);
        if limit == 0 || limit > 1024 * 1024 * 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cache limit must be between 1 byte and 1 TiB",
            ));
        }
        host::atomic_json(
            &path,
            &Config {
                schema_version: 1,
                limit_bytes: limit,
            },
        )?;
        drop(guard);
        Ok(cache)
    }

    /// Open accounting already configured by the daemon.
    pub fn open(root: &Path) -> Self {
        Self {
            root: root.to_owned(),
        }
    }

    fn directory(&self) -> PathBuf {
        self.root.join("cache")
    }

    /// Acquire an accounting lock outside the controller thread.
    pub fn lock(&self) -> io::Result<CacheLock> {
        let file = self.lock_file()?;
        file.lock()?;
        Ok(CacheLock {
            cache: self.clone(),
            _file: file,
        })
    }

    /// Acquire accounting without blocking lifecycle reconciliation.
    pub fn try_lock(&self) -> io::Result<CacheLock> {
        let file = self.lock_file()?;
        file.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => io::Error::new(
                io::ErrorKind::WouldBlock,
                "cache accounting is busy; retry the request",
            ),
            TryLockError::Error(error) => error,
        })?;
        Ok(CacheLock {
            cache: self.clone(),
            _file: file,
        })
    }

    fn lock_file(&self) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.directory().join("budget.lock"))
    }

    /// Reserve publication bytes and pin every object before filesystem writes.
    pub fn reserve(
        &self,
        transfer: TransferId,
        objects: Vec<ObjectSpec>,
        manifest: Option<ManifestSpec>,
        kind: WriterKind,
    ) -> io::Result<Writer> {
        self.lock()?
            .reserve_writer(transfer, objects, manifest, kind)
    }

    /// Pin cached content atomically with the GC lock, then verify it without
    /// blocking other cache users. Incoming bytes still require their own hash.
    pub(crate) fn reuse(
        &self,
        transfer: TransferId,
        object: &ObjectSpec,
    ) -> io::Result<Option<Writer>> {
        let mut guard = self.lock()?;
        let path = self.root.join("artifacts").join(object.digest.hex());
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.is_file() && metadata.len() == object.bytes => {}
            Ok(_) => return Err(io::Error::other("cached artifact type or size mismatch")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        }
        let writer =
            guard.reserve_writer(transfer, vec![object.clone()], None, WriterKind::Transfer)?;
        drop(guard);
        if ContentDigest::read(File::open(path)?)? != object.digest {
            return Err(io::Error::other("cached artifact checksum mismatch"));
        }
        Ok(Some(writer))
    }
}

impl CacheLock {
    fn reserve_writer(
        &mut self,
        transfer: TransferId,
        mut objects: Vec<ObjectSpec>,
        manifest: Option<ManifestSpec>,
        kind: WriterKind,
    ) -> io::Result<Writer> {
        self.reap()?;
        if self.leases()?.len() >= MAX_LEASES {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "cache transfer receipt limit reached",
            ));
        }
        objects.sort_by(|a, b| a.digest.hex().cmp(b.digest.hex()));
        if objects
            .windows(2)
            .any(|pair| pair[0].digest == pair[1].digest && pair[0].bytes != pair[1].bytes)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "one content ID has conflicting sizes",
            ));
        }
        objects.dedup_by(|a, b| a.digest == b.digest);
        let maximum_objects = if matches!(kind, WriterKind::Preparation) {
            385
        } else {
            4
        };
        if objects.len() > maximum_objects
            || objects
                .iter()
                .any(|object| object.bytes == 0 || object.bytes > MAX_OBJECT_BYTES)
            || manifest
                .as_ref()
                .is_some_and(|manifest| manifest.bytes == 0 || manifest.bytes > 64 * 1024)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid cache reservation sizes",
            ));
        }
        let lease = Lease {
            transfer,
            objects,
            manifest,
            state: LeaseState::Writing {
                owner: host::process_identity(std::process::id())?,
                host_boot_id: host::boot_id()?,
                deadline_ms: host::unix_millis()? + UPLOAD_DEADLINE_MS,
                writer: kind,
            },
        };
        let usage = self.usage()?;
        let added = self.remaining(&lease)?;
        if (added.bytes > 0
            && usage
                .used_bytes
                .saturating_add(usage.reserved_bytes)
                .saturating_add(added.bytes)
                > usage.limit_bytes)
            || (added.objects > 0
                && usage
                    .objects
                    .saturating_add(usage.reserved_objects)
                    .saturating_add(added.objects)
                    > MAX_OBJECTS)
        {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                format!(
                    "cache quota exhausted: {} bytes stored, {} reserved, {} requested, limit {}",
                    usage.used_bytes, usage.reserved_bytes, added.bytes, usage.limit_bytes
                ),
            ));
        }
        let id = Uuid::new_v4();
        let directory = self.cache.directory().join("leases").join(id.to_string());
        supervisor::private_directory(&directory)?;
        host::atomic_json(&directory.join("record.json"), &lease)?;
        File::open(self.cache.directory().join("leases"))?.sync_all()?;
        Ok(Writer {
            cache: self.cache.clone(),
            active: Some(directory),
        })
    }
    /// Protect objects and prepared manifests promised to live writers/receipts.
    pub(crate) fn protect(&mut self, roots: &mut crate::pruning::Roots) -> io::Result<()> {
        self.reap()?;
        for (_, lease) in self.leases()? {
            for object in lease.objects {
                roots.objects.insert(object.digest.hex().to_owned());
            }
            if let Some(manifest) = lease.manifest {
                roots.images.insert(manifest.digest.hex().to_owned());
            }
        }
        Ok(())
    }

    fn leases(&self) -> io::Result<Vec<(PathBuf, Lease)>> {
        let mut leases = Vec::new();
        for entry in fs::read_dir(self.cache.directory().join("leases"))? {
            let entry = entry?;
            if !entry
                .file_name()
                .to_str()
                .is_some_and(|name| Uuid::parse_str(name).is_ok())
            {
                return Err(io::Error::other("unexpected cache lease directory"));
            }
            let directory = entry.path();
            match host::read_json(&directory.join("record.json")) {
                Ok(lease) => leases.push((directory, lease)),
                // Reservation records are committed under this lock before a writer
                // receives its staging directory. Missing records cannot own data.
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    fs::remove_dir_all(directory)?
                }
                Err(error) => return Err(error),
            }
        }
        Ok(leases)
    }

    fn reap(&mut self) -> io::Result<()> {
        let boot = host::boot_id()?;
        let now = host::unix_millis()?;
        for (directory, lease) in self.leases()? {
            if !lease.live(&boot, now)? {
                fs::remove_dir_all(directory)?;
            }
        }
        Ok(())
    }

    fn remaining(&self, lease: &Lease) -> io::Result<Reservation> {
        if !matches!(lease.state, LeaseState::Writing { .. }) {
            return Ok(Reservation::default());
        }
        let mut bytes = 0u64;
        let mut objects = 0usize;
        for object in &lease.objects {
            if !self
                .cache
                .root
                .join("artifacts")
                .join(object.digest.hex())
                .exists()
            {
                bytes = bytes.saturating_add(charged(object.bytes));
                objects += 1;
            }
        }
        if let Some(manifest) = &lease.manifest
            && !self
                .cache
                .root
                .join("images")
                .join(manifest.digest.hex())
                .join("prepared.json")
                .exists()
        {
            bytes = bytes.saturating_add(charged(manifest.bytes));
            objects += 1;
        }
        Ok(Reservation { bytes, objects })
    }

    /// Inspect usage while accounting and reservations are stable.
    pub fn usage(&self) -> io::Result<CacheUsage> {
        let config: Config = host::read_json(&self.cache.directory().join("config.json"))?;
        let mut inodes = HashSet::new();
        let mut used = 0u64;
        for parent in ["artifacts", "images"] {
            for entry in fs::read_dir(self.cache.root.join(parent))? {
                let entry = entry?;
                if !entry
                    .file_name()
                    .to_str()
                    .is_some_and(image::valid_content_id)
                {
                    continue;
                }
                let files = if parent == "images" {
                    fs::read_dir(entry.path())?
                        .map(|entry| entry.map(|entry| entry.path()))
                        .collect::<io::Result<Vec<_>>>()?
                } else {
                    vec![entry.path()]
                };
                for path in files {
                    let metadata = fs::symlink_metadata(path)?;
                    if !metadata.is_file() {
                        return Err(io::Error::other("cache contains an unexpected file type"));
                    }
                    if inodes.insert((metadata.dev(), metadata.ino())) {
                        used = used.saturating_add(charged(metadata.len()));
                    }
                }
            }
        }
        let boot = host::boot_id()?;
        let now = host::unix_millis()?;
        let leases = self
            .leases()?
            .into_iter()
            .map(|entry| entry.1.live(&boot, now).map(|live| live.then_some(entry)))
            .collect::<io::Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        let reserved = leases
            .iter()
            .try_fold(Reservation::default(), |total, (_, lease)| {
                self.remaining(lease).map(|item| Reservation {
                    bytes: total.bytes.saturating_add(item.bytes),
                    objects: total.objects.saturating_add(item.objects),
                })
            })?;
        Ok(CacheUsage {
            limit_bytes: config.limit_bytes,
            used_bytes: used,
            reserved_bytes: reserved.bytes,
            leases: leases.len(),
            objects: inodes.len(),
            reserved_objects: reserved.objects,
        })
    }

    /// Hand completed transfer pins over to a durable import or creation intent.
    pub fn consume(&mut self, transfer: TransferId) -> io::Result<()> {
        for (directory, lease) in self.leases()? {
            if lease.transfer == transfer && matches!(lease.state, LeaseState::Ready { .. }) {
                fs::remove_dir_all(directory)?;
            }
        }
        Ok(())
    }
}

/// A private staging directory and an active reservation owned by one writer.
pub struct Writer {
    cache: ArtifactCache,
    active: Option<PathBuf>,
}

impl Writer {
    pub(crate) fn publish_manifest(&self, id: &str, staging: &Path) -> io::Result<()> {
        let directory = self
            .active
            .as_ref()
            .ok_or_else(|| io::Error::other("cache writer is complete"))?;
        let _guard = self.cache.lock()?;
        let lease: Lease = host::read_json(&directory.join("record.json"))?;
        if !lease.live(&host::boot_id()?, host::unix_millis()?)?
            || !lease.manifest.as_ref().is_some_and(|manifest| {
                manifest.digest.hex() == id
                    && fs::metadata(staging.join("prepared.json"))
                        .is_ok_and(|metadata| metadata.len() == manifest.bytes)
            })
            || staging != directory.join("image")
        {
            return Err(io::Error::other(
                "cache publication lease does not cover this manifest",
            ));
        }
        let target = self.cache.root.join("images").join(id);
        if target.exists() {
            use std::io::Read;
            if ContentDigest::read(File::open(target.join("prepared.json"))?.take(64 * 1024 + 1))?
                .hex()
                != id
            {
                return Err(io::Error::other(
                    "cached prepared manifest checksum mismatch",
                ));
            }
            fs::remove_dir_all(staging)?;
        } else {
            fs::rename(staging, target)?;
        }
        File::open(self.cache.root.join("images"))?.sync_all()?;
        File::open(directory)?.sync_all()
    }

    /// Attempt-owned staging path; no caller-selected host path is accepted by the API.
    pub fn staging(&self) -> io::Result<&Path> {
        self.active
            .as_deref()
            .ok_or_else(|| io::Error::other("cache writer is complete"))
    }

    /// Publish an already staged, checksum-verified object without replacing an
    /// existing inode that prepared images may have hard-linked.
    pub fn publish(&self, object: &ObjectSpec, source: &Path) -> io::Result<()> {
        let directory = self
            .active
            .as_ref()
            .ok_or_else(|| io::Error::other("cache writer is complete"))?;
        let mut input = File::open(source)?;
        if input.metadata()?.len() != object.bytes
            || ContentDigest::read(&mut input)? != object.digest
        {
            return Err(io::Error::other("cache publication checksum mismatch"));
        }
        let temporary = directory.join(format!("{}.tmp", object.digest.hex()));
        if source != temporary {
            fs::copy(source, &temporary)?;
            File::open(&temporary)?.sync_all()?;
        }
        fs::set_permissions(&temporary, fs::Permissions::from_mode(0o444))?;
        let _guard = self.cache.lock()?;
        let lease: Lease = host::read_json(&directory.join("record.json"))?;
        if !lease.live(&host::boot_id()?, host::unix_millis()?)?
            || !lease
                .objects
                .iter()
                .any(|item| item.digest == object.digest && item.bytes == object.bytes)
        {
            return Err(io::Error::other(
                "cache publication lease expired or does not cover this object",
            ));
        }
        let target = self.cache.root.join("artifacts").join(object.digest.hex());
        match fs::hard_link(&temporary, &target) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                let mut existing = File::open(&target)?;
                if existing.metadata()?.len() != object.bytes
                    || ContentDigest::read(&mut existing)? != object.digest
                {
                    return Err(io::Error::other("existing cache artifact is corrupt"));
                }
            }
            Err(error) => return Err(error),
        }
        File::open(self.cache.root.join("artifacts"))?.sync_all()?;
        fs::remove_file(temporary)?;
        Ok(())
    }

    /// Keep published objects pinned while the client submits the next durable request.
    pub fn finish(mut self) -> io::Result<TransferReceipt> {
        let directory = self
            .active
            .as_ref()
            .ok_or_else(|| io::Error::other("cache writer is complete"))?;
        let _guard = self.cache.lock()?;
        let mut lease: Lease = host::read_json(&directory.join("record.json"))?;
        if !lease.live(&host::boot_id()?, host::unix_millis()?)? {
            return Err(io::Error::other("cache publication lease expired"));
        }
        let expires_ms = host::unix_millis()? + TRANSFER_RETENTION_MS;
        lease.state = LeaseState::Ready { expires_ms };
        host::atomic_json(&directory.join("record.json"), &lease)?;
        self.active.take();
        Ok(TransferReceipt {
            transfer: lease.transfer,
            expires_ms,
        })
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        if let Some(directory) = self.active.take() {
            let cache = self.cache.clone();
            // Aborting an async upload must not block a Tokio worker on a GC lock.
            std::thread::spawn(move || {
                if let Ok(_guard) = cache.lock() {
                    let _ = fs::remove_dir_all(directory);
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cached_reuse_holds_its_own_gc_pin_without_a_staging_copy() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        for name in ["artifacts", "images"] {
            supervisor::private_directory(&root.path().join(name))?;
        }
        let cache = ArtifactCache::configure(root.path(), Some(8192))?;
        let object = ObjectSpec {
            digest: ContentDigest::read(b"content".as_slice())?,
            bytes: 7,
        };
        let initial = TransferId::new();
        let writer = cache.reserve(initial, vec![object.clone()], None, WriterKind::Transfer)?;
        let source = writer.staging()?.join("input");
        fs::write(&source, b"content")?;
        writer.publish(&object, &source)?;
        writer.finish()?;
        cache.lock()?.consume(initial)?;
        let reused = cache
            .reuse(TransferId::new(), &object)?
            .ok_or_else(|| io::Error::other("published artifact was not reusable"))?;
        assert!(
            !reused
                .staging()?
                .join(format!("{}.tmp", object.digest.hex()))
                .exists()
        );
        let mut guard = cache.lock()?;
        assert_eq!(guard.usage()?.reserved_bytes, 0);
        let mut roots = crate::pruning::Roots::default();
        guard.protect(&mut roots)?;
        assert!(roots.objects.contains(object.digest.hex()));
        Ok(())
    }

    #[test]
    fn registry_batch_reserves_every_object_and_keeps_upload_limits() -> io::Result<()> {
        let temporary = tempfile::tempdir()?;
        fs::create_dir(temporary.path().join("artifacts"))?;
        fs::create_dir(temporary.path().join("images"))?;
        let cache = ArtifactCache::configure(temporary.path(), Some(2 * 1024 * 1024))?;
        let objects = (0..386)
            .map(|index| {
                let bytes = format!("source-object-{index}");
                Ok(ObjectSpec {
                    digest: ContentDigest::read(bytes.as_bytes())?,
                    bytes: bytes.len() as u64,
                })
            })
            .collect::<io::Result<Vec<_>>>()?;
        assert!(
            cache
                .reserve(
                    TransferId::new(),
                    objects.clone(),
                    None,
                    WriterKind::Preparation
                )
                .is_err()
        );
        assert!(
            cache
                .reserve(
                    TransferId::new(),
                    objects[..5].to_vec(),
                    None,
                    WriterKind::Transfer
                )
                .is_err()
        );
        let writer = cache.reserve(
            TransferId::new(),
            objects[..385].to_vec(),
            None,
            WriterKind::Preparation,
        )?;
        let usage = cache.lock()?.usage()?;
        assert_eq!(usage.reserved_objects, 385);
        assert_eq!(usage.reserved_bytes, 385 * 4096);
        let path = writer.staging()?.join("source");
        fs::write(&path, "source-object-0")?;
        writer.publish(&objects[0], &path)?;
        let usage = cache.lock()?.usage()?;
        assert_eq!(usage.objects, 1);
        assert_eq!(usage.reserved_objects, 384);
        assert_eq!(usage.used_bytes + usage.reserved_bytes, 385 * 4096);
        assert!(
            cache
                .reserve(
                    TransferId::new(),
                    vec![ObjectSpec {
                        digest: ContentDigest::read(b"another".as_slice())?,
                        bytes: 1024 * 1024
                    }],
                    None,
                    WriterKind::Transfer
                )
                .is_err_and(|error| error.kind() == io::ErrorKind::StorageFull)
        );
        Ok(())
    }

    #[test]
    fn receipt_expiry_and_dead_owners_release_reservations_without_reaping_live_builders()
    -> io::Result<()> {
        let root = tempfile::tempdir()?;
        for name in ["artifacts", "images"] {
            supervisor::private_directory(&root.path().join(name))?;
        }
        let cache = ArtifactCache::configure(root.path(), Some(8192))?;
        let object = ObjectSpec {
            digest: ContentDigest::read(b"one".as_slice())?,
            bytes: 3,
        };
        let writer = cache.reserve(
            TransferId::new(),
            vec![object.clone()],
            None,
            WriterKind::Preparation,
        )?;
        let directory = writer.staging()?.to_owned();
        let path = directory.join("record.json");
        let mut lease: Lease = host::read_json(&path)?;
        if let LeaseState::Writing { deadline_ms, .. } = &mut lease.state {
            *deadline_ms = 0;
        }
        {
            let mut guard = cache.lock()?;
            host::atomic_json(&path, &lease)?;
            guard.reap()?;
            assert_eq!(guard.usage()?.reserved_bytes, 4096);
            assert!(directory.exists());
            if let LeaseState::Writing { owner, .. } = &mut lease.state {
                owner.start_ticks += 1;
            }
            host::atomic_json(&path, &lease)?;
            guard.reap()?;
            assert_eq!(guard.usage()?.reserved_bytes, 0);
            assert!(!directory.exists());
        }
        drop(writer);
        let writer = cache.reserve(TransferId::new(), vec![object], None, WriterKind::Transfer)?;
        let directory = writer.staging()?.to_owned();
        let receipt = writer.finish()?;
        let mut guard = cache.lock()?;
        let mut lease: Lease = host::read_json(&directory.join("record.json"))?;
        lease.state = LeaseState::Ready { expires_ms: 0 };
        host::atomic_json(&directory.join("record.json"), &lease)?;
        let orphan = cache
            .directory()
            .join("leases")
            .join(Uuid::new_v4().to_string());
        supervisor::private_directory(&orphan)?;
        guard.reap()?;
        assert!(!directory.exists() && !orphan.exists());
        assert_eq!(guard.usage()?.leases, 0);
        guard.consume(receipt.transfer)?;
        Ok(())
    }

    #[test]
    fn reservations_bound_concurrent_writers_and_publication_preserves_existing_inodes()
    -> io::Result<()> {
        let root = tempfile::tempdir()?;
        for name in ["artifacts", "images"] {
            supervisor::private_directory(&root.path().join(name))?;
        }
        let cache = ArtifactCache::configure(root.path(), Some(16 * 1024))?;
        let transfer = TransferId::new();
        let object = ObjectSpec {
            digest: ContentDigest::read(b"one".as_slice())?,
            bytes: 3,
        };
        let first = cache.reserve(transfer, vec![object.clone()], None, WriterKind::Transfer)?;
        assert_eq!(cache.lock()?.usage()?.reserved_bytes, 4096);
        assert!(
            cache
                .reserve(
                    TransferId::new(),
                    vec![ObjectSpec {
                        digest: ContentDigest::read(b"another".as_slice())?,
                        bytes: 14 * 1024
                    }],
                    None,
                    WriterKind::Transfer
                )
                .is_err()
        );
        let source = root.path().join("source");
        fs::write(&source, b"one")?;
        first.publish(&object, &source)?;
        let target = root.path().join("artifacts").join(object.digest.hex());
        let inode = target.metadata()?.ino();
        first.finish()?;
        assert_eq!(cache.lock()?.usage()?.used_bytes, 4096);
        assert_eq!(cache.lock()?.usage()?.reserved_bytes, 0);
        let second = cache.reserve(
            TransferId::new(),
            vec![object.clone()],
            None,
            WriterKind::Transfer,
        )?;
        second.publish(&object, &source)?;
        assert_eq!(target.metadata()?.ino(), inode);
        second.finish()?;
        let linked = root.path().join("images").join("a".repeat(64));
        supervisor::private_directory(&linked)?;
        fs::hard_link(target, linked.join(object.digest.hex()))?;
        assert_eq!(cache.lock()?.usage()?.used_bytes, 4096);
        cache.lock()?.consume(transfer)?;
        assert_eq!(cache.lock()?.usage()?.leases, 1);
        Ok(())
    }
}
