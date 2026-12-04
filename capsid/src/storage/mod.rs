mod upload;

use std::{
    collections::HashSet,
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    process, thread,
};

use capsid_host::{IMAGE_MANIFEST, IgnoreNotFound, StateLayout};
use capsid_model::{
    AttemptId, Category, PreparationId, ProcessIdentity, TransferId,
    api::CacheUsage,
    time::{BootId, UnixMillis},
    versions,
};
use capsid_protocol::{ContentDigest, builder::MAX_OUTPUT_BYTES};
use serde::{Deserialize, Serialize};
pub(crate) use upload::Upload;
use uuid::Uuid;

use crate::{
    error::{Error, Result},
    image::{self, MAX_MANIFEST_BYTES},
};

const DEFAULT_LIMIT: u64 = 8 * 1024 * 1024 * 1024;
const MAX_LIMIT_BYTES: u64 = 1024 * 1024 * 1024 * 1024;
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

// What a cache prune must keep: prepared images, artifact objects, and the
// preparations whose snapshots may still name an image.
#[derive(Default)]
pub(crate) struct Roots {
    pub images: HashSet<ContentDigest>,

    pub objects: HashSet<ContentDigest>,

    pub preparations: Vec<(PreparationId, AttemptId)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObjectSpec {
    pub digest: ContentDigest,

    pub bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestSpec {
    pub digest: ContentDigest,

    pub bytes: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriterKind {
    Transfer,

    Preparation,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum LeaseState {
    Writing {
        owner: ProcessIdentity,
        host_boot_id: BootId,
        deadline_ms: u64,
        writer: WriterKind,
    },
    Ready {
        expires_ms: u64,
    },
}

#[derive(Debug, Serialize, Deserialize)]
struct CacheLease {
    transfer: TransferId,
    objects: Vec<ObjectSpec>,
    manifest: Option<ManifestSpec>,
    state: LeaseState,
}

impl CacheLease {
    fn live(&self, boot: &BootId, now: UnixMillis) -> Result<bool> {
        Ok(match &self.state {
            LeaseState::Writing {
                owner,
                host_boot_id,
                deadline_ms,
                writer,
            } => {
                host_boot_id == boot
                    && capsid_host::process_is_live(owner)?
                    && (matches!(writer, WriterKind::Preparation) || !now.reached(*deadline_ms))
            }
            LeaseState::Ready { expires_ms } => !now.reached(*expires_ms),
        })
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Config {
    schema_version: u32,
    limit_bytes: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TransferReceipt {
    pub transfer: TransferId,

    pub expires_ms: u64,
}

#[derive(Debug, Clone)]
pub struct ArtifactCache {
    root: PathBuf,
}

pub struct CacheLock {
    cache: ArtifactCache,
    _file: File,
}

impl ArtifactCache {
    pub fn configure(root: &Path, limit_bytes: Option<u64>) -> Result<Self> {
        let cache = Self {
            root: root.to_owned(),
        };
        capsid_host::private_directory(&cache.directory())?;
        capsid_host::private_directory(&cache.directory().join("leases"))?;
        let guard = cache.lock()?;
        let path = cache.directory().join("config.json");
        let existing = capsid_host::read_json_optional::<Config>(&path)?;
        if existing
            .as_ref()
            .is_some_and(|config| config.schema_version != versions::ARTIFACT_CACHE)
        {
            return Err(Error::internal("unsupported artifact-cache schema"));
        }

        let limit = limit_bytes
            .or_else(|| existing.as_ref().map(|config| config.limit_bytes))
            .unwrap_or(DEFAULT_LIMIT);
        if limit == 0 || limit > MAX_LIMIT_BYTES {
            return Err(Error::invalid(
                "cache limit must be between 1 byte and 1 TiB",
            ));
        }

        capsid_host::atomic_json(
            &path,
            &Config {
                schema_version: versions::ARTIFACT_CACHE,
                limit_bytes: limit,
            },
        )?;
        drop(guard);
        Ok(cache)
    }

    pub fn open(root: &Path) -> Self {
        Self {
            root: root.to_owned(),
        }
    }

    fn directory(&self) -> PathBuf {
        self.root.join("cache")
    }

    pub fn lock(&self) -> Result<CacheLock> {
        let file = self.lock_file()?;
        file.lock()?;
        Ok(CacheLock {
            cache: self.clone(),
            _file: file,
        })
    }

    pub fn try_lock(&self) -> Result<CacheLock> {
        let file = capsid_host::try_lock_file(&self.directory().join("budget.lock"))?
            .ok_or_else(|| Error::busy("cache accounting is busy; retry the request"))?;
        Ok(CacheLock {
            cache: self.clone(),
            _file: file,
        })
    }

    fn lock_file(&self) -> Result<File> {
        Ok(OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.directory().join("budget.lock"))?)
    }

    pub fn reserve(
        &self,
        transfer: TransferId,
        objects: Vec<ObjectSpec>,
        manifest: Option<ManifestSpec>,
        kind: WriterKind,
    ) -> Result<Writer> {
        self.lock()?
            .reserve_writer(transfer, objects, manifest, kind)
    }

    // Whether this transfer finished uploading every object. An upload reads and
    // hashes its whole body even when the content is cached, so holding the
    // objects proves the caller has their bytes.
    pub(crate) fn transfer_holds(
        &self,
        transfer: TransferId,
        objects: &[ObjectSpec],
    ) -> Result<bool> {
        let mut guard = self.lock()?;
        guard.reap()?;
        let uploaded: Vec<ObjectSpec> = guard
            .leases()?
            .into_iter()
            .filter(|(_, lease)| {
                lease.transfer == transfer && matches!(lease.state, LeaseState::Ready { .. })
            })
            .flat_map(|(_, lease)| lease.objects)
            .collect();
        Ok(objects.iter().all(|object| {
            uploaded
                .iter()
                .any(|held| held.digest == object.digest && held.bytes == object.bytes)
        }))
    }

    pub(crate) fn reuse(
        &self,
        transfer: TransferId,
        object: &ObjectSpec,
    ) -> Result<Option<Writer>> {
        let mut guard = self.lock()?;
        let path = self.root.artifact(&object.digest);
        match fs::symlink_metadata(&path).ignore_not_found()? {
            Some(metadata) if metadata.is_file() && metadata.len() == object.bytes => {}
            Some(_) => return Err(Error::internal("cached artifact type or size mismatch")),
            None => return Ok(None),
        }

        let writer =
            guard.reserve_writer(transfer, vec![object.clone()], None, WriterKind::Transfer)?;
        drop(guard);
        if ContentDigest::read(File::open(path)?)? != object.digest {
            return Err(Error::internal("cached artifact checksum mismatch"));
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
    ) -> Result<Writer> {
        self.reap()?;
        if self.leases()?.len() >= MAX_LEASES {
            return Err(Error::new(
                Category::StorageFull,
                "cache transfer receipt limit reached",
            ));
        }

        objects.sort_by(|a, b| a.digest.hex().cmp(b.digest.hex()));
        if objects
            .windows(2)
            .any(|pair| pair[0].digest == pair[1].digest && pair[0].bytes != pair[1].bytes)
        {
            return Err(Error::invalid("one content ID has conflicting sizes"));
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
                .any(|object| object.bytes == 0 || object.bytes > MAX_OUTPUT_BYTES)
            || manifest
                .as_ref()
                .is_some_and(|manifest| manifest.bytes == 0 || manifest.bytes > MAX_MANIFEST_BYTES)
        {
            return Err(Error::invalid("invalid cache reservation sizes"));
        }

        let lease = CacheLease {
            transfer,
            objects,
            manifest,
            state: LeaseState::Writing {
                owner: capsid_host::process_identity(process::id())?,
                host_boot_id: capsid_host::boot_id()?,
                deadline_ms: UnixMillis::now().after(UPLOAD_DEADLINE_MS).as_ms(),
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
            return Err(Error::new(
                Category::StorageFull,
                format!(
                    "cache quota exhausted: {} bytes stored, {} reserved, {} requested, limit {}",
                    usage.used_bytes, usage.reserved_bytes, added.bytes, usage.limit_bytes
                ),
            ));
        }

        let id = Uuid::new_v4();
        let directory = self.cache.directory().join("leases").join(id.to_string());
        capsid_host::private_directory(&directory)?;
        capsid_host::atomic_json(&directory.join("record.json"), &lease)?;
        capsid_host::sync_directory(self.cache.directory().join("leases"))?;
        Ok(Writer {
            cache: self.cache.clone(),
            active: Some(directory),
        })
    }

    pub(crate) fn protect(&mut self, roots: &mut Roots) -> Result<()> {
        self.reap()?;
        for (_, lease) in self.leases()? {
            roots
                .objects
                .extend(lease.objects.into_iter().map(|object| object.digest));
            if let Some(manifest) = lease.manifest {
                roots.images.insert(manifest.digest);
            }
        }
        Ok(())
    }

    fn leases(&self) -> Result<Vec<(PathBuf, CacheLease)>> {
        let mut leases = Vec::new();
        for entry in fs::read_dir(self.cache.directory().join("leases"))? {
            let entry = entry?;
            if !entry
                .file_name()
                .to_str()
                .is_some_and(|name| Uuid::parse_str(name).is_ok())
            {
                return Err(Error::internal("unexpected cache lease directory"));
            }

            let directory = entry.path();
            match capsid_host::read_json_optional(&directory.join("record.json"))? {
                Some(lease) => leases.push((directory, lease)),
                // Reservation records are committed under this lock before a writer
                // receives its staging directory. Missing records cannot own data.
                None => fs::remove_dir_all(directory)?,
            }
        }
        Ok(leases)
    }

    fn reap(&mut self) -> Result<()> {
        let boot = capsid_host::boot_id()?;
        let now = UnixMillis::now();
        for (directory, lease) in self.leases()? {
            if !lease.live(&boot, now)? {
                fs::remove_dir_all(directory)?;
            }
        }
        Ok(())
    }

    fn remaining(&self, lease: &CacheLease) -> Result<Reservation> {
        if !matches!(lease.state, LeaseState::Writing { .. }) {
            return Ok(Reservation::default());
        }

        let mut bytes = 0u64;
        let mut objects = 0usize;
        for object in &lease.objects {
            if !self.cache.root.artifact(&object.digest).exists() {
                bytes = bytes.saturating_add(charged(object.bytes));
                objects += 1;
            }
        }

        if let Some(manifest) = &lease.manifest
            && !self.cache.root.image(&manifest.digest).manifest().exists()
        {
            bytes = bytes.saturating_add(charged(manifest.bytes));
            objects += 1;
        }
        Ok(Reservation { bytes, objects })
    }

    pub fn usage(&self) -> Result<CacheUsage> {
        let config: Config = capsid_host::read_json(&self.cache.directory().join("config.json"))?;
        let mut inodes = HashSet::new();
        let mut used = 0u64;
        for parent in ["artifacts", "images"] {
            for entry in fs::read_dir(self.cache.root.join(parent))? {
                let entry = entry?;
                if !entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| ContentDigest::from_hex(name).is_ok())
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
                        return Err(Error::internal("cache contains an unexpected file type"));
                    }
                    if inodes.insert((metadata.dev(), metadata.ino())) {
                        used = used.saturating_add(charged(metadata.len()));
                    }
                }
            }
        }

        let boot = capsid_host::boot_id()?;
        let now = UnixMillis::now();
        let leases = self
            .leases()?
            .into_iter()
            .map(|entry| entry.1.live(&boot, now).map(|live| live.then_some(entry)))
            .collect::<Result<Vec<_>>>()?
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
            snapshots: 0,
            snapshot_bytes: 0,
        })
    }

    pub fn consume(&mut self, transfer: TransferId) -> Result<()> {
        for (directory, lease) in self.leases()? {
            if lease.transfer == transfer && matches!(lease.state, LeaseState::Ready { .. }) {
                fs::remove_dir_all(directory)?;
            }
        }
        Ok(())
    }
}

pub struct Writer {
    cache: ArtifactCache,
    active: Option<PathBuf>,
}

impl Writer {
    pub(crate) fn publish_manifest(&self, id: &ContentDigest, staging: &Path) -> Result<()> {
        let directory = self
            .active
            .as_ref()
            .ok_or_else(|| Error::internal("cache writer is complete"))?;
        let _guard = self.cache.lock()?;
        let lease: CacheLease = capsid_host::read_json(&directory.join("record.json"))?;
        if !lease.live(&capsid_host::boot_id()?, UnixMillis::now())?
            || !lease.manifest.as_ref().is_some_and(|manifest| {
                manifest.digest == *id
                    && fs::metadata(staging.join(IMAGE_MANIFEST))
                        .is_ok_and(|metadata| metadata.len() == manifest.bytes)
            })
            || staging != directory.join("image")
        {
            return Err(Error::internal(
                "cache publication lease does not cover this manifest",
            ));
        }

        let target = self.cache.root.image(id);
        if target.exists() {
            if ContentDigest::of(&image::read_manifest(&target.manifest())?) != *id {
                return Err(Error::internal(
                    "cached prepared manifest checksum mismatch",
                ));
            }

            fs::remove_dir_all(staging)?;
        } else {
            fs::rename(staging, &target)?;
        }

        capsid_host::sync_directory(self.cache.root.images())?;
        Ok(capsid_host::sync_directory(directory)?)
    }

    pub fn staging(&self) -> Result<&Path> {
        self.active
            .as_deref()
            .ok_or_else(|| Error::internal("cache writer is complete"))
    }

    pub fn publish(&self, object: &ObjectSpec, source: &Path) -> Result<()> {
        let directory = self
            .active
            .as_ref()
            .ok_or_else(|| Error::internal("cache writer is complete"))?;
        let mut input = File::open(source)?;
        if input.metadata()?.len() != object.bytes
            || ContentDigest::read(&mut input)? != object.digest
        {
            return Err(Error::internal("cache publication checksum mismatch"));
        }

        let temporary = directory.join(format!("{}.tmp", object.digest.hex()));
        if source != temporary {
            fs::copy(source, &temporary)?;
            File::open(&temporary)?.sync_all()?;
        }

        fs::set_permissions(&temporary, fs::Permissions::from_mode(0o444))?;
        let _guard = self.cache.lock()?;
        let lease: CacheLease = capsid_host::read_json(&directory.join("record.json"))?;
        if !lease.live(&capsid_host::boot_id()?, UnixMillis::now())?
            || !lease
                .objects
                .iter()
                .any(|item| item.digest == object.digest && item.bytes == object.bytes)
        {
            return Err(Error::internal(
                "cache publication lease expired or does not cover this object",
            ));
        }

        let target = self.cache.root.artifact(&object.digest);
        match fs::hard_link(&temporary, &target) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                let mut existing = File::open(&target)?;
                if existing.metadata()?.len() != object.bytes
                    || ContentDigest::read(&mut existing)? != object.digest
                {
                    return Err(Error::internal("existing cache artifact is corrupt"));
                }
            }
            Err(error) => return Err(error.into()),
        }

        capsid_host::sync_directory(self.cache.root.artifacts())?;
        fs::remove_file(temporary)?;
        Ok(())
    }

    pub fn finish(mut self) -> Result<TransferReceipt> {
        let directory = self
            .active
            .as_ref()
            .ok_or_else(|| Error::internal("cache writer is complete"))?;
        let _guard = self.cache.lock()?;
        let mut lease: CacheLease = capsid_host::read_json(&directory.join("record.json"))?;
        if !lease.live(&capsid_host::boot_id()?, UnixMillis::now())? {
            return Err(Error::internal("cache publication lease expired"));
        }

        let expires_ms = UnixMillis::now().after(TRANSFER_RETENTION_MS).as_ms();
        lease.state = LeaseState::Ready { expires_ms };
        capsid_host::atomic_json(&directory.join("record.json"), &lease)?;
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
            thread::spawn(move || {
                if let Ok(_guard) = cache.lock() {
                    let _ = fs::remove_dir_all(directory);
                }
            });
        }
    }
}

#[cfg(test)]
mod tests;
