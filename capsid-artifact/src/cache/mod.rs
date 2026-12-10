use std::{
    collections::{HashSet, VecDeque},
    ffi::OsStr,
    fs::{self, File, Metadata},
    io::{self, Write},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    process, thread,
    time::{Duration, SystemTime},
};

use capsid_core::{
    Category, IgnoreNotFound, files,
    units::{GIB, MINUTE_MS},
};
use capsid_error::{Error, Result};
use capsid_host::{FileLock, IMAGE_MANIFEST, StateRoot};
use capsid_model::{
    AttemptId, PreparationId, ProcessIdentity, TransferId,
    image::ObjectSpec,
    time::{BootId, UnixMillis},
    versions,
};
use capsid_protocol::ContentDigest;
use rustix::fs::statvfs;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::image::{self, MAX_MANIFEST_BYTES};

// The default limit is half of the filesystem, and at least this.
const MIN_DEFAULT_LIMIT_BYTES: u64 = 8 * GIB;

const MAX_LIMIT_BYTES: u64 = 1024 * 1024 * GIB;

// An unpacked image of a VM or the archive of a container image.
const MAX_OBJECT_BYTES: u64 = 64 * GIB;

// How long an interrupted copy waits to be resumed.
const PARTIAL_RETENTION: Duration = Duration::from_hours(24);

// A writer that makes progress renews its lease this often.
pub const RENEW_INTERVAL: Duration = Duration::from_secs(20);

const TRANSFER_RETENTION_MS: u64 = MINUTE_MS;

const UPLOAD_DEADLINE_MS: u64 = 120_000;

const MAX_LEASES: usize = 4096;

const MAX_OBJECTS: usize = 65_536;

// A registry preparation reserves its plan and every source object at once.
const MAX_PREPARATION_OBJECTS: usize = 385;

const MAX_TRANSFER_OBJECTS: usize = 4;

const BLOCK_BYTES: u64 = 4096;

const LEASE_RECORD: &str = "record.json";

const IMAGE_STAGING: &str = "image";

#[derive(Default)]
struct Reservation {
    bytes: u64,
    objects: usize,
}

// The bytes an object takes in the cache budget: its size in whole blocks.
pub fn charged(bytes: u64) -> u64 {
    bytes.div_ceil(BLOCK_BYTES).saturating_mul(BLOCK_BYTES)
}

// Sorts objects by digest and drops repeats; one digest with two sizes is invalid.
pub fn dedup_objects(objects: &mut Vec<ObjectSpec>) -> Result<()> {
    objects.sort_by(|a, b| a.digest.cmp(&b.digest));
    if objects
        .windows(2)
        .any(|pair| pair[0].digest == pair[1].digest && pair[0].bytes != pair[1].bytes)
    {
        return Err(Error::invalid("one content ID has conflicting sizes"));
    }

    objects.dedup_by(|a, b| a.digest == b.digest);
    Ok(())
}

// What a cache prune must keep: prepared images, artifact objects, and the
// preparations whose snapshots may still name an image.
#[derive(Default)]
pub struct Roots {
    pub images: HashSet<ContentDigest>,

    pub objects: HashSet<ContentDigest>,

    pub preparations: Vec<(PreparationId, AttemptId)>,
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

impl WriterKind {
    fn max_objects(self) -> usize {
        match self {
            Self::Transfer => MAX_TRANSFER_OBJECTS,
            Self::Preparation => MAX_PREPARATION_OBJECTS,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum LeaseState {
    Writing {
        owner: ProcessIdentity,
        host_boot_id: BootId,
        deadline: UnixMillis,
        writer: WriterKind,
    },

    Ready {
        expires_at: UnixMillis,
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
                deadline,
                writer,
            } => {
                host_boot_id == boot
                    && capsid_host::process_is_live(owner)?
                    && (matches!(writer, WriterKind::Preparation) || now < *deadline)
            }
            LeaseState::Ready { expires_at } => now < *expires_at,
        })
    }

    fn holds(&self, object: &ObjectSpec) -> bool {
        self.objects.iter().any(|held| held == object)
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Config {
    schema_version: u32,
    limit_bytes: u64,
}

capsid_host::versioned!(Config => versions::ARTIFACT_CACHE);

#[derive(Debug, Serialize, Deserialize)]
pub struct TransferReceipt {
    pub transfer: TransferId,

    pub expires_at: UnixMillis,
}

// The cache's own accounting; boot snapshots are counted elsewhere.
#[derive(Debug, Clone, Copy)]
pub struct Usage {
    pub limit_bytes: u64,

    pub used_bytes: u64,

    pub reserved_bytes: u64,

    pub leases: usize,

    pub objects: usize,

    pub reserved_objects: usize,
}

#[derive(Debug, Clone)]
pub struct ArtifactCache {
    root: StateRoot,
}

pub struct CacheLock {
    cache: ArtifactCache,
    _file: FileLock,
}

impl ArtifactCache {
    pub fn create(root: &StateRoot, limit_bytes: Option<u64>) -> Result<Self> {
        let cache = Self {
            root: root.to_owned(),
        };
        files::private_directory(&root.cache())?;
        files::private_directory(&root.cache().leases())?;
        files::private_directory(&root.cache().partial())?;
        for directory in [root.artifacts(), root.imports(), root.images()] {
            files::private_directory(&directory)?;
        }

        let guard = cache.lock()?;
        let path = root.cache().config();
        let existing = capsid_host::read_record_optional::<Config>(&path)?;

        let limit = limit_bytes
            .or_else(|| existing.as_ref().map(|config| config.limit_bytes))
            .map_or_else(|| default_limit(root), Ok)?;
        if limit == 0 || limit > MAX_LIMIT_BYTES {
            return Err(Error::invalid(
                "cache limit must be between 1 byte and 1 PiB",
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

    pub fn open(root: &StateRoot) -> Self {
        Self {
            root: root.to_owned(),
        }
    }

    pub fn lock(&self) -> Result<CacheLock> {
        let file = capsid_host::lock_file(&self.root.cache().lock())?;
        Ok(CacheLock {
            cache: self.clone(),
            _file: file,
        })
    }

    // `None` while another process holds the cache accounting lock.
    pub fn lock_if_free(&self) -> Result<Option<CacheLock>> {
        Ok(
            capsid_host::try_lock_file(&self.root.cache().lock())?.map(|file| CacheLock {
                cache: self.clone(),
                _file: file,
            }),
        )
    }

    pub fn try_lock(&self) -> Result<CacheLock> {
        self.lock_if_free()?
            .ok_or_else(|| Error::busy("cache accounting is busy; retry the request"))
    }

    pub fn mark_used(&self, image: &ContentDigest) -> Result<()> {
        let manifest = File::open(self.root.image(image).manifest())?;
        Ok(manifest.set_modified(SystemTime::now())?)
    }

    // Removes images outside `keep`, the ones unused for the longest first,
    // until the cache has room for what `objects` adds.
    pub fn make_room(&self, keep: &HashSet<ContentDigest>, objects: &[ObjectSpec]) -> Result<()> {
        let mut guard = self.lock()?;
        let mut roots = Roots {
            images: keep.clone(),
            ..Roots::default()
        };
        guard.protect(&mut roots)?;
        let needed: u64 = objects
            .iter()
            .filter(|object| !self.root.artifact(&object.digest).exists())
            .map(|object| charged(object.bytes))
            .sum();
        let full = |guard: &CacheLock| -> Result<bool> {
            let usage = guard.usage()?;
            Ok(usage
                .used_bytes
                .saturating_add(usage.reserved_bytes)
                .saturating_add(needed)
                > usage.limit_bytes)
        };
        if !full(&guard)? {
            return Ok(());
        }

        let mut images = self.cached_images()?;
        images.sort_by_key(|image| image.used);
        let (kept, unused): (Vec<_>, Vec<_>) = images
            .into_iter()
            .partition(|image| roots.images.contains(&image.id));
        roots
            .objects
            .extend(objects.iter().map(|object| object.digest.clone()));
        roots.objects.extend(
            kept.into_iter()
                .flat_map(|image| image.objects)
                .map(|object| object.digest),
        );
        let mut unused = VecDeque::from(unused);
        while let Some(image) = unused.pop_front() {
            fs::remove_dir_all(image.path)?;
            for object in image.objects {
                let shared = unused.iter().any(|other| other.objects.contains(&object));
                if !shared && !roots.objects.contains(&object.digest) {
                    fs::remove_file(self.root.artifact(&object.digest)).ignore_not_found()?;
                }
            }

            if !full(&guard)? {
                break;
            }
        }
        Ok(())
    }

    fn cached_images(&self) -> Result<Vec<CachedImage>> {
        let mut images = Vec::new();
        for entry in fs::read_dir(self.root.images())? {
            let path = entry?.path();
            let Some(id) = path
                .file_name()
                .and_then(OsStr::to_str)
                .and_then(|name| ContentDigest::from_hex(name).ok())
            else {
                continue;
            };
            let manifest = image::read_manifest(&path.join(IMAGE_MANIFEST))?;
            images.push(CachedImage {
                used: fs::metadata(path.join(IMAGE_MANIFEST))?.modified()?,
                objects: image::transfer_objects(&id, &manifest)?,
                id,
                path,
            });
        }
        Ok(images)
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
    pub fn transfer_holds(&self, transfer: TransferId, objects: &[ObjectSpec]) -> Result<bool> {
        let guard = self.lock()?;
        guard.reap()?;
        let uploaded: Vec<CacheLease> = guard
            .leases()?
            .into_iter()
            .map(|(_, lease)| lease)
            .filter(|lease| {
                lease.transfer == transfer && matches!(lease.state, LeaseState::Ready { .. })
            })
            .collect();
        Ok(objects
            .iter()
            .all(|object| uploaded.iter().any(|lease| lease.holds(object))))
    }

    pub fn reuse(&self, transfer: TransferId, object: &ObjectSpec) -> Result<Option<Writer>> {
        let guard = self.lock()?;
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
        &self,
        transfer: TransferId,
        mut objects: Vec<ObjectSpec>,
        manifest: Option<ManifestSpec>,
        kind: WriterKind,
    ) -> Result<Writer> {
        self.reap()?;
        if self.leases()?.len() >= MAX_LEASES {
            return Err(Error::failure(
                Category::StorageFull,
                "cache transfer receipt limit reached",
            ));
        }

        dedup_objects(&mut objects)?;
        if objects.len() > kind.max_objects()
            || objects
                .iter()
                .any(|object| object.bytes == 0 || object.bytes > MAX_OBJECT_BYTES)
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
                deadline: UnixMillis::now().after(UPLOAD_DEADLINE_MS),
                writer: kind,
            },
        };
        let usage = self.usage()?;
        let added = self.remaining(&lease);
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
            return Err(Error::failure(
                Category::StorageFull,
                format!(
                    "cache quota exhausted: {} bytes stored, {} reserved, {} requested, limit {}",
                    usage.used_bytes, usage.reserved_bytes, added.bytes, usage.limit_bytes
                ),
            ));
        }

        let leases = self.cache.root.cache().leases();
        let directory = leases.join(Uuid::new_v4().to_string());
        files::private_directory(&directory)?;
        capsid_host::atomic_json(&directory.join(LEASE_RECORD), &lease)?;
        capsid_host::sync_directory(leases)?;
        Ok(Writer {
            cache: self.cache.clone(),
            active: Some(directory),
        })
    }

    pub fn protect(&mut self, roots: &mut Roots) -> Result<()> {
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
        for entry in fs::read_dir(self.cache.root.cache().leases())? {
            let entry = entry?;
            if entry
                .file_name()
                .to_str()
                .is_none_or(|name| Uuid::parse_str(name).is_err())
            {
                return Err(Error::internal("unexpected cache lease directory"));
            }

            let directory = entry.path();
            match capsid_host::read_json_optional(&directory.join(LEASE_RECORD))? {
                Some(lease) => leases.push((directory, lease)),
                // Reservation records are committed under this lock before a writer
                // receives its staging directory. Missing records cannot own data.
                None => fs::remove_dir_all(directory)?,
            }
        }
        Ok(leases)
    }

    fn reap(&self) -> Result<()> {
        let boot = capsid_host::boot_id()?;
        let now = UnixMillis::now();
        for (directory, lease) in self.leases()? {
            if !lease.live(&boot, now)? {
                fs::remove_dir_all(directory)?;
            }
        }

        for (_, path, metadata) in self.partials()? {
            let idle = metadata.modified()?.elapsed().unwrap_or_default();
            if idle > PARTIAL_RETENTION && capsid_host::try_lock_file(&path)?.is_some() {
                fs::remove_file(path).ignore_not_found()?;
            }
        }
        Ok(())
    }

    fn partials(&self) -> Result<Vec<(ContentDigest, PathBuf, Metadata)>> {
        let mut partials = Vec::new();
        for entry in fs::read_dir(self.cache.root.cache().partial())? {
            let entry = entry?;
            let digest = entry
                .file_name()
                .to_str()
                .and_then(|name| ContentDigest::from_hex(name).ok())
                .ok_or_else(|| Error::internal("unexpected file among partial cache objects"))?;
            // A copy that ends now takes its file away.
            if let Some(metadata) = entry.metadata().ignore_not_found()? {
                partials.push((digest, entry.path(), metadata));
            }
        }
        Ok(partials)
    }

    fn remaining(&self, lease: &CacheLease) -> Reservation {
        if !matches!(lease.state, LeaseState::Writing { .. }) {
            return Reservation::default();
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
        Reservation { bytes, objects }
    }

    pub fn usage(&self) -> Result<Usage> {
        let root = &self.cache.root;
        let config: Config = capsid_host::read_record(&root.cache().config())?;
        let mut inodes = HashSet::new();
        let mut used = 0u64;
        for (parent, nested) in [(root.artifacts(), false), (root.images(), true)] {
            for entry in fs::read_dir(parent)? {
                let entry = entry?;
                if entry
                    .file_name()
                    .to_str()
                    .is_none_or(|name| ContentDigest::from_hex(name).is_err())
                {
                    continue;
                }

                // An image is a directory of hard links to artifacts and its manifest.
                let files = if nested {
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
        // A live writer already reserved the whole object.
        for (digest, _, metadata) in self.partials()? {
            let reserved = leases.iter().any(|(_, lease)| {
                matches!(lease.state, LeaseState::Writing { .. })
                    && lease.objects.iter().any(|object| object.digest == digest)
            });
            if !reserved {
                used = used.saturating_add(charged(metadata.len()));
            }
        }

        let reserved = leases
            .iter()
            .fold(Reservation::default(), |total, (_, lease)| {
                let item = self.remaining(lease);
                Reservation {
                    bytes: total.bytes.saturating_add(item.bytes),
                    objects: total.objects.saturating_add(item.objects),
                }
            });
        Ok(Usage {
            limit_bytes: config.limit_bytes,
            used_bytes: used,
            reserved_bytes: reserved.bytes,
            leases: leases.len(),
            objects: inodes.len(),
            reserved_objects: reserved.objects,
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

fn default_limit(root: &StateRoot) -> Result<u64> {
    let space = statvfs(&**root)?;
    let half = space.f_blocks.saturating_mul(space.f_frsize) / 2;
    Ok(half.clamp(MIN_DEFAULT_LIMIT_BYTES, MAX_LIMIT_BYTES))
}

// A prepared image, with when an instance last used it and the objects it holds.
struct CachedImage {
    id: ContentDigest,
    path: PathBuf,
    used: SystemTime,
    objects: Vec<ObjectSpec>,
}

// An object that is being copied, which a later copy resumes after a failure.
pub struct Partial {
    path: PathBuf,
    _lock: Option<FileLock>,
}

impl Partial {
    pub fn path(&self) -> &Path {
        &self.path
    }
}

pub struct Writer {
    cache: ArtifactCache,
    active: Option<PathBuf>,
}

impl Writer {
    pub fn staging(&self) -> Result<&Path> {
        self.active
            .as_deref()
            .ok_or_else(|| Error::internal("cache writer is complete"))
    }

    // Where a prepared image is assembled before `publish_manifest`.
    pub fn image_staging(&self) -> Result<PathBuf> {
        Ok(self.staging()?.join(IMAGE_STAGING))
    }

    // Where an object's bytes are written before `publish`; publishing from
    // here links the file instead of copying it.
    pub fn staging_file(&self, object: &ObjectSpec) -> Result<PathBuf> {
        Ok(self.staging()?.join(format!("{}.tmp", object.digest.hex())))
    }

    // Where to copy an object to, after what an earlier copy left there. While
    // another copy of it runs, this one starts in the writer's own staging.
    pub fn partial(&self, object: &ObjectSpec) -> Result<Partial> {
        let path = self.cache.root.cache().partial().join(object.digest.hex());
        Ok(match capsid_host::try_lock_file(&path)? {
            Some(lock) => Partial {
                path,
                _lock: Some(lock),
            },
            None => Partial {
                path: self.staging_file(object)?,
                _lock: None,
            },
        })
    }

    pub fn publish_partial(&self, object: &ObjectSpec, partial: &Partial) -> Result<()> {
        let staged = self.staging_file(object)?;
        if partial.path != staged {
            fs::rename(&partial.path, &staged)?;
        }
        self.publish(object, &staged)
    }

    // Keeps the lease for a writer that still makes progress.
    pub fn renew(&self) -> Result<()> {
        let record = self.staging()?.join(LEASE_RECORD);
        let (_guard, mut lease) = self.live_lease()?;
        if let LeaseState::Writing { deadline, .. } = &mut lease.state {
            *deadline = UnixMillis::now().after(UPLOAD_DEADLINE_MS);
        }
        Ok(capsid_host::atomic_json(&record, &lease)?)
    }

    pub fn write(&self, object: &ObjectSpec, bytes: &[u8]) -> Result<()> {
        let path = self.staging_file(object)?;
        let mut file = File::create(&path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        self.publish(object, &path)
    }

    // Takes the cache lock and returns it with this writer's lease, if the lease is still live.
    fn live_lease(&self) -> Result<(CacheLock, CacheLease)> {
        let directory = self.staging()?;
        let guard = self.cache.lock()?;
        let lease: CacheLease = capsid_host::read_json(&directory.join(LEASE_RECORD))?;
        if !lease.live(&capsid_host::boot_id()?, UnixMillis::now())? {
            return Err(Error::internal("cache publication lease expired"));
        }
        Ok((guard, lease))
    }

    pub fn publish_manifest(&self, id: &ContentDigest, staging: &Path) -> Result<()> {
        let directory = self.staging()?;
        let (_guard, lease) = self.live_lease()?;
        if !lease.manifest.as_ref().is_some_and(|manifest| {
            manifest.digest == *id
                && fs::metadata(staging.join(IMAGE_MANIFEST))
                    .is_ok_and(|metadata| metadata.len() == manifest.bytes)
        }) || staging != directory.join(IMAGE_STAGING)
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

    pub fn publish(&self, object: &ObjectSpec, source: &Path) -> Result<()> {
        let mut input = File::open(source)?;
        if input.metadata()?.len() != object.bytes
            || ContentDigest::read(&mut input)? != object.digest
        {
            return Err(Error::internal("cache publication checksum mismatch"));
        }

        let temporary = self.staging_file(object)?;
        if source != temporary {
            fs::copy(source, &temporary)?;
            File::open(&temporary)?.sync_all()?;
        }

        fs::set_permissions(&temporary, fs::Permissions::from_mode(0o444))?;
        let (_guard, lease) = self.live_lease()?;
        if !lease.holds(object) {
            return Err(Error::internal(
                "cache publication lease does not cover this object",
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
        let record = self.staging()?.join(LEASE_RECORD);
        let (_guard, mut lease) = self.live_lease()?;
        let expires_at = UnixMillis::now().after(TRANSFER_RETENTION_MS);
        lease.state = LeaseState::Ready { expires_at };
        capsid_host::atomic_json(&record, &lease)?;
        self.active.take();
        Ok(TransferReceipt {
            transfer: lease.transfer,
            expires_at,
        })
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        if let Some(directory) = self.active.take() {
            let cache = self.cache.clone();
            // Aborting an async upload must not block a Tokio worker on a GC lock.
            // A directory left behind has no live lease and the next reap removes it.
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
