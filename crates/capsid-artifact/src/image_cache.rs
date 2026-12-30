use std::{
    cmp::Reverse,
    collections::BTreeSet,
    fs::{self, File},
    io::ErrorKind,
    path::Path,
    time::SystemTime,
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

use crate::{Pieces, pieces::UNNAMED_GRACE};

// The default limit is half of the filesystem, and at least this.
const MIN_DEFAULT_LIMIT_BYTES: u64 = 8 * GIB;

// 1 PiB.
const MAX_LIMIT_BYTES: u64 = MIB * GIB;

// What the images leave free of the filesystem.
const HEADROOM_BYTES: u64 = GIB;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Options {
    schema_version: u32,

    limit_bytes: u64,
}

// An image whose blobs are here or about to arrive.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Added {
    schema_version: u32,

    image: Image,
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
    Added => versions::ARTIFACT_CACHE,
    Disk => versions::ARTIFACT_CACHE
);

#[derive(Debug, Clone, Copy)]
pub struct Usage {
    pub limit_bytes: u64,

    pub used_bytes: u64,

    pub images: usize,
}

// What a new image takes of the host.
#[derive(Debug, Clone, Copy)]
pub struct Needed {
    // What stays here, for which the images have a limit.
    pub kept_bytes: u64,

    // What it takes to make that.
    pub scratch_bytes: u64,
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

    // What its directory for gVisor takes, if there is one.
    unpacked_bytes: u64,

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
        let added = capsid_host::read_record_optional::<Added>(&self.root.image(id).record())?;
        Ok(added.map(|added| added.image))
    }

    // Notes an image whose blobs are about to arrive.
    pub fn add(&self, image: &Image) -> Result<()> {
        let _lock = self.lock()?;
        let directory = self.root.image(image.id());
        files::private_directory(&directory)?;
        Ok(capsid_host::atomic_json(
            &directory.record(),
            &Added {
                schema_version: versions::ARTIFACT_CACHE,
                image: image.clone(),
            },
        )?)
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
                let unpacked = self.root.gvisor_images().join(id.hex()).try_exists()?;
                images.push(CachedImage {
                    unpacked_bytes: if unpacked { image.expanded_bytes() } else { 0 },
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
        let images = self.list()?;
        let unpacked: u64 = images.iter().map(|image| image.unpacked_bytes).sum();
        Ok(Usage {
            limit_bytes: options.limit_bytes,
            used_bytes: capsid_host::allocated_in(&self.root.artifacts())? + unpacked,
            images: images.len(),
        })
    }

    // How much is too much once there is what's `needed`. The disk gets
    // `leaving_bytes` back in a while.
    fn excess(&self, needed: Needed, leaving_bytes: u64) -> Result<u64> {
        let Needed {
            kept_bytes,
            scratch_bytes,
        } = needed;
        let usage = self.usage()?;
        let available = capsid_host::available_disk_bytes(&self.root.artifacts())? + leaving_bytes;
        let over_limit = (usage.used_bytes + kept_bytes).saturating_sub(usage.limit_bytes);
        let over_disk = (kept_bytes + scratch_bytes + HEADROOM_BYTES).saturating_sub(available);
        Ok(over_limit.max(over_disk))
    }

    // Makes room: first the layers are removed that nothing reads again, then
    // the images that nothing uses, each time those unused for the longest
    // first. `kept` is asked once nothing else can change the cache.
    pub fn make_room(&self, needed: Needed, kept: impl FnOnce() -> Result<Kept>) -> Result<()> {
        let _lock = self.lock()?;
        if self.excess(needed, 0)? == 0 {
            return Ok(());
        }

        let kept = kept()?;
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

            if self.excess(needed, 0)? == 0 {
                return Ok(());
            }
        }

        let (used, mut unused): (Vec<_>, Vec<_>) = images
            .into_iter()
            .partition(|image| kept.images.contains(image.id()));
        named.clone_from(&kept.objects);
        named.extend(used.iter().flat_map(CachedImage::disk));
        let mut leaving_bytes = 0;
        while let Some(image) = unused.pop() {
            // The record is removed first, so that a disk is never named without
            // its image. The worker then removes the directory for gVisor.
            capsid_host::remove_tree(&self.root.image(image.id()))?;
            let shared: BTreeSet<_> = unused.iter().flat_map(CachedImage::disk).collect();
            for disk in image.disk() {
                if !named.contains(&disk) && !shared.contains(&disk) {
                    fs::remove_file(self.root.artifact(&disk)).ignore_not_found()?;
                }
            }

            leaving_bytes += image.unpacked_bytes;
            if self.excess(needed, leaving_bytes)? == 0 {
                return Ok(());
            }
        }

        let missing = self.excess(needed, leaving_bytes)?;
        Err(Error::storage_full(format!(
            "this worker's images need {} MiB more than it has for them",
            missing.div_ceil(MIB)
        )))
    }

    // Removes the files that no image and nothing in `kept` names.
    pub fn sweep(&self, kept: impl FnOnce() -> Result<Kept>) -> Result<()> {
        let _lock = self.lock()?;
        let mut named = kept()?.objects;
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
        let needed = Needed {
            kept_bytes: 1,
            scratch_bytes: 0,
        };
        let made = cache.make_room(needed, || {
            Ok(Kept {
                images: [&running, &starting].map(|image| image.id().clone()).into(),
                reading: [starting.id().clone()].into(),
                objects: [disks[2].clone()].into(),
            })
        });
        assert!(made.is_err(), "the rest is in use");
        assert!(cache.disk(running.id(), &builder)?.is_some());
        assert_eq!(cache.pieces().missing(&starting), []);
        assert_ne!(cache.pieces().missing(&running), []);
        assert!(cache.find(unused.id())?.is_none());
        assert!(root.artifact(&disks[2]).try_exists()?);
        Ok(())
    }
}
