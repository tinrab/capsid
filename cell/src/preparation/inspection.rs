use std::{collections::HashMap, fs, io, os::unix::fs::MetadataExt, path::Path};

use cell_protocol::ErrorReport;
use serde::{Deserialize, Serialize};

use super::{CatalogEntry, PreparationState};
use crate::{
    error::{Error, Result},
    image,
};

const PLATFORM: &str = "linux/amd64";

#[derive(Debug, Serialize, Deserialize)]
pub struct ImageInspection {
    #[serde(flatten)]
    pub entry: CatalogEntry,

    pub source_reference: Option<String>,

    pub target_platform: String,

    pub platform: Option<String>,

    pub cache: ImageCacheInspection,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ImageCacheInspection {
    pub source_archive: CachedSource,

    pub prepared: CachedPreparation,

    pub footprint: Option<CacheFootprint>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum CachedSource {
    Present { bytes: u64 },

    Missing,

    Unavailable { reason: String },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum CachedPreparation {
    NoResult,

    Present { footprint: CacheFootprint },

    Missing,

    Unavailable { reason: String },
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CacheFootprint {
    pub bytes: u64,

    pub charged_bytes: u64,

    pub objects: usize,
}

#[derive(Default)]
struct Files(HashMap<(u64, u64), u64>);

impl Files {
    fn observe(&mut self, path: &Path) -> Result<u64> {
        let metadata = fs::symlink_metadata(path)?;
        if !metadata.is_file() {
            return Err(Error::internal("cached object is not a regular file"));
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

pub(crate) fn inspect(root: &Path, entry: CatalogEntry) -> ImageInspection {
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
            Err(error) if error.is_not_found() => CachedSource::Missing,
            Err(error) => CachedSource::Unavailable {
                reason: error.report().to_string(),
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
        target_platform: PLATFORM.to_owned(),
        platform: (job.resolution.is_some() || matches!(job.state, PreparationState::Ready { .. }))
            .then(|| PLATFORM.to_owned()),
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
                reason: error.report().to_string(),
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
    let result = (|| -> Result<()> {
        let manifest = directory.join("prepared.json");
        prepared.observe(&manifest)?;
        for object in image::cache_objects(&manifest)? {
            if prepared.observe(&directory.join(object.digest.hex()))? != object.bytes {
                return Err(Error::internal(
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
            reason: error.report().to_string(),
        },
    }
}
