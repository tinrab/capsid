use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::{Path, PathBuf},
};

use capsid_core::{IgnoreNotFound as _, files};
use capsid_error::Result;
use capsid_host::{
    StateRoot,
    secret::{Block, Earlier, SealedHeader, SealingKey},
};
use capsid_model::{AttemptId, CheckpointId, checkpoint::Manifest};
use capsid_transfer::MANIFEST;

use crate::{keys, manifest::names};

// The checkpoint that a sandbox was last captured into or restored from. What
// didn't change since then shares its blocks in the next one, if this host still
// has its files.
pub struct Baseline {
    directory: PathBuf,

    headers: BTreeMap<String, SealedHeader>,
}

impl Baseline {
    // From the headers of the checkpoint's files, which `root` has or will have.
    pub(crate) fn new(
        root: &StateRoot,
        checkpoint: CheckpointId,
        headers: BTreeMap<String, SealedHeader>,
    ) -> Self {
        Self {
            directory: root.checkpoint(checkpoint).into(),
            headers,
        }
    }

    // From the sealed files in `directory`. It has no manifest yet if the checkpoint
    // is still being sealed.
    pub(crate) fn open(
        root: &StateRoot,
        directory: &Path,
        key: &SealingKey,
    ) -> Result<Option<Self>> {
        let manifest: Option<Manifest> =
            capsid_host::read_json_optional(&directory.join(MANIFEST))?;
        let Some(manifest) = manifest else {
            return Ok(None);
        };
        let headers = names(&manifest)
            .map(|name| {
                let file = File::open(directory.join(&name))?;
                let header = SealedHeader::open(key, keys::binding(manifest.id, &name)?, &file)?;
                Ok((name, header))
            })
            .collect::<Result<_>>()?;
        Ok(Some(Self::new(root, manifest.id, headers)))
    }

    // Keeps the files until the attempt ends, also when the checkpoint is removed
    // before that. Those of a checkpoint that is still arriving aren't kept.
    pub(crate) fn keep(mut self, root: &StateRoot, attempt: AttemptId) -> Result<Self> {
        if !self.directory.join(MANIFEST).try_exists()? {
            return Ok(self);
        }

        let kept = root.attempt(attempt).baseline();
        fs::remove_dir_all(&kept).ignore_not_found()?;
        files::private_directory(&kept)?;
        for name in self.headers.keys() {
            fs::hard_link(self.directory.join(name), kept.join(name))?;
        }

        self.directory = kept;
        Ok(self)
    }

    // The file `name` of the checkpoint for the next one to share with, if it is
    // still here.
    pub(crate) fn file(&self, name: &str) -> Result<Option<BaselineFile<'_>>> {
        let Some(header) = self.headers.get(name) else {
            return Ok(None);
        };
        Ok(File::open(self.directory.join(name))
            .ignore_not_found()?
            .map(|file| BaselineFile { header, file }))
    }
}

pub(crate) struct BaselineFile<'a> {
    header: &'a SealedHeader,

    file: File,
}

impl BaselineFile<'_> {
    // `unchanged` is what the source holds for blocks that are as they were here,
    // if it leaves those out.
    pub(crate) fn earlier<'a>(&'a self, unchanged: Option<&'a Block>) -> Earlier<'a> {
        Earlier {
            header: self.header,
            file: &self.file,
            unchanged,
        }
    }
}
