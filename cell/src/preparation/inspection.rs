//! Bounded image inspection without reading application disk contents.

use std::{collections::HashMap, fs, io, os::unix::fs::MetadataExt, path::Path};

use serde::Serialize;

use super::{CatalogEntry, PreparationState};
use crate::image;

/// Catalog history and current, per-image cache observations.
#[derive(Debug, Serialize)]
pub struct ImageInspection {
    /// Existing name and preparation fields retain their JSON locations.
    #[serde(flatten)]
    pub entry: CatalogEntry,
    /// Normalized registry input or selected OCI layout annotation, when known.
    pub source_reference: Option<String>,
    /// Supported backend selection; pending input may not match it.
    pub target_platform: &'static str,
    /// Platform established by guest-side image resolution, absent before it.
    pub platform: Option<&'static str>,
    /// Cache file lengths, separate from instance writable disks and quota headroom.
    pub cache: ImageCacheInspection,
}

/// File presence and referenced usage observed without checking disk hashes.
#[derive(Debug, Serialize)]
pub struct ImageCacheInspection {
    /// Uploaded source archive on the selected node.
    pub source_archive: CachedSource,
    /// Prepared result referenced by this catalog operation.
    pub prepared: CachedPreparation,
    /// Present referenced files, deduplicated by inode; absent if metadata is incomplete.
    pub footprint: Option<CacheFootprint>,
}

/// Source transfer cache observation, independent of historical preparation success.
#[derive(Debug, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum CachedSource {
    /// A regular source archive is present.
    Present {
        /// File length in bytes.
        bytes: u64,
    },
    /// Collection or external removal left no source archive.
    Missing,
    /// Inspection cannot safely establish the source file's usage.
    Unavailable {
        /// Metadata diagnostic.
        reason: String,
    },
}

/// Prepared metadata and file presence, separate from catalog history.
#[derive(Debug, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum CachedPreparation {
    /// This operation has no completed prepared result in its catalog record.
    NoResult,
    /// All declared regular files are present with their declared lengths.
    Present {
        /// Prepared manifest and artifact usage, excluding the source archive.
        footprint: CacheFootprint,
    },
    /// The prepared result directory is absent.
    Missing,
    /// Metadata is invalid, incomplete, or unreadable.
    Unavailable {
        /// Metadata diagnostic.
        reason: String,
    },
}

/// File lengths use the same 4 KiB rounding as node cache accounting.
#[derive(Debug, Serialize)]
pub struct CacheFootprint {
    /// Total logical lengths of distinct file inodes.
    pub bytes: u64,
    /// Logical file lengths rounded individually to 4 KiB.
    pub charged_bytes: u64,
    /// Distinct regular file inodes.
    pub objects: usize,
}

#[derive(Default)]
struct Files(HashMap<(u64, u64), u64>);

impl Files {
    fn observe(&mut self, path: &Path) -> io::Result<u64> {
        let metadata = fs::symlink_metadata(path)?;
        if !metadata.is_file() {
            return Err(io::Error::other("cached object is not a regular file"));
        }
        self.0
            .insert((metadata.dev(), metadata.ino()), metadata.len());
        Ok(metadata.len())
    }

    fn footprint(&self) -> CacheFootprint {
        CacheFootprint {
            bytes: self
                .0
                .values()
                .fold(0_u64, |sum, bytes| sum.saturating_add(*bytes)),
            charged_bytes: self.0.values().fold(0_u64, |sum, bytes| {
                sum.saturating_add(bytes.div_ceil(4096).saturating_mul(4096))
            }),
            objects: self.0.len(),
        }
    }
}

pub(super) fn inspect(root: &Path, entry: CatalogEntry) -> ImageInspection {
    let job = &entry.preparation;
    let source_reference = [&entry.name, &job.request.name]
        .into_iter()
        .filter_map(|name| name.parse::<cell_registry::RegistryReference>().ok())
        .find(|reference| {
            reference.to_string() == entry.name || reference.to_string() == job.request.name
        })
        .map(|reference| reference.to_string())
        .or_else(|| job.request.reference.clone());
    let mut files = Files::default();
    let source_archive =
        match files.observe(&root.join("artifacts").join(job.request.archive.hex())) {
            Ok(bytes) => CachedSource::Present { bytes },
            Err(error) if error.kind() == io::ErrorKind::NotFound => CachedSource::Missing,
            Err(error) => CachedSource::Unavailable {
                reason: error.to_string(),
            },
        };
    let prepared = match &job.state {
        PreparationState::Ready { image, .. } => prepared(root, &image.id, &mut files),
        _ => CachedPreparation::NoResult,
    };
    let complete = !matches!(source_archive, CachedSource::Unavailable { .. })
        && !matches!(prepared, CachedPreparation::Unavailable { .. });
    ImageInspection {
        source_reference,
        target_platform: "linux/amd64",
        platform: (job.resolution.is_some() || matches!(job.state, PreparationState::Ready { .. }))
            .then_some("linux/amd64"),
        cache: ImageCacheInspection {
            source_archive,
            prepared,
            footprint: complete.then(|| files.footprint()),
        },
        entry,
    }
}

fn prepared(root: &Path, id: &str, files: &mut Files) -> CachedPreparation {
    if !image::valid_content_id(id) {
        return CachedPreparation::Unavailable {
            reason: "invalid prepared image identity".to_owned(),
        };
    }
    let directory = root.join("images").join(id);
    match fs::symlink_metadata(&directory) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return CachedPreparation::Missing,
        Err(error) => {
            return CachedPreparation::Unavailable {
                reason: error.to_string(),
            };
        }
        Ok(metadata) if !metadata.is_dir() => {
            return CachedPreparation::Unavailable {
                reason: "prepared cache path is not a directory".to_owned(),
            };
        }
        Ok(_) => {}
    }
    let mut prepared = Files::default();
    let result = (|| -> io::Result<()> {
        let manifest = directory.join("prepared.json");
        prepared.observe(&manifest)?;
        for object in image::cache_objects(&manifest).map_err(io::Error::other)? {
            if prepared.observe(&directory.join(object.digest.hex()))? != object.bytes {
                return Err(io::Error::other(
                    "cached artifact length does not match its manifest",
                ));
            }
        }
        Ok(())
    })();
    match result {
        Ok(()) => {
            let footprint = prepared.footprint();
            files.0.extend(prepared.0);
            CachedPreparation::Present { footprint }
        }
        Err(error) => CachedPreparation::Unavailable {
            reason: error.to_string(),
        },
    }
}
