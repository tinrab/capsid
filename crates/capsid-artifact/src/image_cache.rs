use std::{
    cmp::Reverse,
    collections::BTreeSet,
    fs::{self, File},
    io::ErrorKind,
    path::Path,
    time::{Duration, SystemTime},
};

use capsid_core::{
    IgnoreNotFound, files, range,
    units::{GIB, MIB},
};
use capsid_error::{Error, Result};
use capsid_host::{DiskSpace, Entries, FileLock, StateRoot};
use capsid_model::{
    image::{Image, ObjectSpec},
    versions,
};
use capsid_protocol::{ContentDigest, HexDigest};
use capsid_runtime::Artifact;
use serde::{Deserialize, Serialize};

use crate::Pieces;

// The default limit is half of the filesystem, and at least this.
const MIN_DEFAULT_LIMIT_BYTES: u64 = 8 * GIB;

// 1 PiB.
const MAX_LIMIT_BYTES: u64 = MIB * GIB;

// What the images leave free of the filesystem.
const HEADROOM_BYTES: u64 = GIB;

// A file is here before what names it, and stays this long without a name.
const UNNAMED_GRACE: Duration = Duration::from_hours(1);

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Options {
    schema_version: u32,

    limit_bytes: u64,
}

// The disk that a builder made of an image.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Disk {
    schema_version: u32,

    builder: ContentDigest,

    disk: ObjectSpec,
}

capsid_host::versioned!(
    Options => versions::ARTIFACT_CACHE,
    Disk => versions::ARTIFACT_CACHE
);

#[derive(Debug, Clone, Copy)]
pub struct Usage {
    pub limit_bytes: u64,

    pub used_bytes: u64,

    pub images: usize,
}

// What a worker must keep, however full it is.
#[derive(Debug, Default)]
pub struct Kept {
    // The images that something on the worker uses.
    pub images: BTreeSet<ContentDigest>,

    // Those whose blobs are still to be read. Once a disk or a directory is
    // made of an image, nothing reads them again.
    pub reading: BTreeSet<ContentDigest>,

    // The kernels and disks that a checkpoint or the worker itself names.
    pub objects: BTreeSet<ContentDigest>,
}

struct CachedImage {
    image: Image,

    disk: Option<ObjectSpec>,

    used: SystemTime,
}

impl CachedImage {
    fn id(&self) -> &ContentDigest {
        self.image.id()
    }

    fn blobs(&self) -> impl Iterator<Item = ContentDigest> {
        self.image.blobs().into_iter().map(|blob| blob.digest)
    }

    fn disk(&self) -> impl Iterator<Item = ContentDigest> {
        self.disk.iter().map(|disk| disk.digest.clone())
    }
}

// What a worker keeps of images. All of it can be fetched or made again.
#[derive(Debug, Clone)]
pub struct ImageCache {
    root: StateRoot,
}

impl ImageCache {
    // `limit_bytes` holds until somebody sets another one.
    pub fn create(root: &StateRoot, limit_bytes: Option<u64>) -> Result<Self> {
        for directory in [root.artifacts(), root.images()] {
            files::private_directory(&directory)?;
        }

        let path = root.image_options();
        let limit = match limit_bytes {
            Some(limit) => limit,
            None => match capsid_host::read_record_optional::<Options>(&path)? {
                Some(options) => options.limit_bytes,
                None => (DiskSpace::of(root)?.total_bytes / 2)
                    .clamp(MIN_DEFAULT_LIMIT_BYTES, MAX_LIMIT_BYTES),
            },
        };
        range::check("image storage in bytes", limit, 1..=MAX_LIMIT_BYTES)?;
        capsid_host::atomic_json(
            &path,
            &Options {
                schema_version: versions::ARTIFACT_CACHE,
                limit_bytes: limit,
            },
        )?;
        Ok(Self::open(root))
    }

    pub fn open(root: &StateRoot) -> Self {
        Self { root: root.clone() }
    }

    fn lock(&self) -> Result<FileLock> {
        Ok(capsid_host::lock_file(&self.root.images_lock())?)
    }

    pub fn pieces(&self) -> Pieces {
        Pieces::new(self.root.artifacts())
    }

    pub fn find(&self, id: &ContentDigest) -> Result<Option<Image>> {
        Ok(capsid_host::read_json_optional(
            &self.root.image(id).record(),
        )?)
    }

    // Notes an image whose blobs are about to arrive.
    pub fn add(&self, image: &Image) -> Result<()> {
        let directory = self.root.image(image.id());
        files::private_directory(&directory)?;
        Ok(capsid_host::atomic_json(&directory.record(), image)?)
    }

    pub fn missing_blobs(&self, image: &Image) -> Vec<ObjectSpec> {
        let pieces = self.pieces();
        let mut blobs = image.blobs();
        blobs.retain(|blob| !pieces.holds(&blob.digest));
        blobs
    }

    // Takes a blob that the controller on this host has, as the same file.
    pub fn link_blob(&self, digest: &ContentDigest) -> Result<bool> {
        let source = self.root.image_blobs().join(digest.hex());
        match fs::hard_link(source, self.root.artifact(digest)) {
            Ok(()) => Ok(true),
            Err(error) => match error.kind() {
                ErrorKind::AlreadyExists => Ok(true),
                ErrorKind::NotFound => Ok(false),
                _ => Err(error.into()),
            },
        }
    }

    // The disk that `builder` made of the image, if it's here.
    pub fn disk(&self, id: &ContentDigest, builder: &ContentDigest) -> Result<Option<Artifact>> {
        let disk = capsid_host::read_record_optional::<Disk>(&self.root.image(id).disk())?;
        Ok(disk
            .filter(|disk| disk.builder == *builder)
            .map(|disk| self.artifact(&disk.disk))
            .filter(|disk| disk.path.is_file()))
    }

    pub fn artifact(&self, object: &ObjectSpec) -> Artifact {
        Artifact {
            path: self.root.artifact(&object.digest),
            digest: object.digest.clone(),
            size_bytes: object.bytes,
        }
    }

    // Takes in the disk at `path` that `builder` made of the image.
    pub fn publish_disk(
        &self,
        id: &ContentDigest,
        builder: &ContentDigest,
        disk: &ObjectSpec,
        path: &Path,
    ) -> Result<()> {
        self.pieces().publish(path, &disk.digest)?;
        Ok(capsid_host::atomic_json(
            &self.root.image(id).disk(),
            &Disk {
                schema_version: versions::ARTIFACT_CACHE,
                builder: builder.clone(),
                disk: disk.clone(),
            },
        )?)
    }

    // Copies one of the worker's own kernels and disks here, where a checkpoint
    // that names it keeps it after an upgrade.
    pub fn install(&self, artifact: &Artifact) -> Result<Artifact> {
        let installed = self.artifact(&ObjectSpec {
            digest: artifact.digest.clone(),
            bytes: artifact.size_bytes,
        });
        if installed.path.is_file() {
            installed.verify()?;
            return Ok(installed);
        }

        let copy = installed.path.with_extension("copy");
        fs::remove_file(&copy).ignore_not_found()?;
        fs::copy(&artifact.path, &copy)?;
        File::open(&copy)?.sync_all()?;
        Artifact {
            path: copy.clone(),
            ..artifact.clone()
        }
        .verify()?;
        self.pieces().publish(&copy, &artifact.digest)?;
        Ok(installed)
    }

    pub fn mark_used(&self, id: &ContentDigest) -> Result<()> {
        let directory = File::open(self.root.image(id))?;
        Ok(directory.set_modified(SystemTime::now())?)
    }

    fn list(&self) -> Result<Vec<CachedImage>> {
        let mut images = Vec::new();
        for (HexDigest(id), path) in capsid_host::named_entries(&self.root.images(), Entries::Skip)?
        {
            // An image without its record was only half removed.
            if let Some(image) = self.find(&id)? {
                let disk = self.root.image(&id).disk();
                images.push(CachedImage {
                    image,
                    disk: capsid_host::read_record_optional::<Disk>(&disk)?.map(|disk| disk.disk),
                    used: path.metadata()?.modified()?,
                });
            }
        }
        Ok(images)
    }

    pub fn usage(&self) -> Result<Usage> {
        let options: Options = capsid_host::read_record(&self.root.image_options())?;
        let mut used_bytes = capsid_host::allocated_in(&self.root.artifacts())?;
        let images = self.list()?;
        for cached in &images {
            let unpacked = self.root.gvisor_images().join(cached.id().hex());
            if unpacked.try_exists()? {
                used_bytes += cached.image.expanded_bytes();
            }
        }
        Ok(Usage {
            limit_bytes: options.limit_bytes,
            used_bytes,
            images: images.len(),
        })
    }

    // How much is too much, once `needed` more bytes are here.
    fn excess(&self, needed: u64) -> Result<u64> {
        let usage = self.usage()?;
        let available = capsid_host::available_disk_bytes(&self.root.artifacts())?;
        let over_limit = (usage.used_bytes + needed).saturating_sub(usage.limit_bytes);
        Ok(over_limit.max((needed + HEADROOM_BYTES).saturating_sub(available)))
    }

    // Makes room for `needed` bytes: first the layers go that nothing reads
    // again, then the images that nothing uses, each time those unused for the
    // longest first.
    pub fn make_room(&self, needed: u64, kept: &Kept) -> Result<()> {
        let _lock = self.lock()?;
        if self.excess(needed)? == 0 {
            return Ok(());
        }

        let mut images = self.list()?;
        images.sort_by_key(|image| Reverse(image.used));
        let mut named = kept.objects.clone();
        for image in &images {
            named.extend(image.disk());
            if kept.reading.contains(image.id()) {
                named.extend(image.blobs());
            }
        }

        for image in images.iter().rev() {
            for blob in image.blobs().filter(|blob| !named.contains(blob)) {
                fs::remove_file(self.root.artifact(&blob)).ignore_not_found()?;
            }

            if self.excess(needed)? == 0 {
                return Ok(());
            }
        }

        let (used, mut unused): (Vec<_>, Vec<_>) = images
            .into_iter()
            .partition(|image| kept.images.contains(image.id()));
        named.clone_from(&kept.objects);
        named.extend(used.iter().flat_map(CachedImage::disk));
        while let Some(image) = unused.pop() {
            // The record goes first, so that a disk is never named without its
            // image.
            capsid_host::remove_tree(&self.root.image(image.id()))?;
            let shared: BTreeSet<_> = unused.iter().flat_map(CachedImage::disk).collect();
            for disk in image.disk() {
                if !named.contains(&disk) && !shared.contains(&disk) {
                    fs::remove_file(self.root.artifact(&disk)).ignore_not_found()?;
                }
            }

            if self.excess(needed)? == 0 {
                return Ok(());
            }
        }

        let missing = self.excess(needed)?;
        Err(Error::storage_full(format!(
            "this worker's images need {} MiB more than it has for them",
            missing.div_ceil(MIB)
        )))
    }

    // Removes the files that no image and nothing in `kept` names.
    pub fn sweep(&self, kept: &Kept) -> Result<()> {
        let _lock = self.lock()?;
        let mut named = kept.objects.clone();
        for image in self.list()? {
            named.extend(image.disk());
            named.extend(image.blobs());
        }
        self.pieces().sweep(&named, UNNAMED_GRACE)
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_model::testing;

    use super::*;

    #[test]
    fn test_making_room_keeps_what_instances_and_checkpoints_use() -> Result {
        let directory = tempfile::tempdir()?;
        let root = StateRoot::new(directory.path());
        let cache = ImageCache::create(&root, Some(1))?;
        let builder = ContentDigest::of(b"builder");
        // They share their first layer.
        let images = ['a', 'b', 'c'].map(|digit| testing::image(digit, 'd'));
        let mut disks = Vec::new();
        for image in &images {
            cache.add(image)?;
            for blob in image.blobs() {
                fs::write(root.artifact(&blob.digest), b"blob")?;
            }

            let content = image.id().to_string();
            let disk = ObjectSpec {
                digest: ContentDigest::of(content.as_bytes()),
                bytes: 1,
            };
            let made = directory.path().join("made");
            fs::write(&made, content)?;
            cache.publish_disk(image.id(), &builder, &disk, &made)?;
            disks.push(disk.digest);
        }

        let [running, starting, unused] = images;
        let kept = Kept {
            images: [&running, &starting].map(|image| image.id().clone()).into(),
            reading: [starting.id().clone()].into(),
            objects: [disks[2].clone()].into(),
        };
        assert!(cache.make_room(1, &kept).is_err(), "the rest is in use");
        assert!(cache.disk(running.id(), &builder)?.is_some());
        assert_eq!(cache.missing_blobs(&starting), []);
        assert_ne!(cache.missing_blobs(&running), []);
        assert!(cache.find(unused.id())?.is_none());
        assert!(root.artifact(&disks[2]).try_exists()?);
        Ok(())
    }
}
