use std::{collections::BTreeMap, fs::File, path::Path};

use capsid_core::IgnoreNotFound as _;
use capsid_error::Result;
use capsid_host::{
    StateRoot,
    secret::{Earlier, SealedHeader, SealingKey},
};
use capsid_model::{CheckpointId, checkpoint::Manifest};

use crate::{keys, manifest::names};

// The checkpoint that a sandbox was last captured into or restored from. What
// didn't change since then shares its blocks in the next one, if this host still
// has its files.
pub struct Baseline {
    checkpoint: CheckpointId,

    headers: BTreeMap<String, SealedHeader>,
}

impl Baseline {
    pub(crate) fn new(checkpoint: CheckpointId, headers: BTreeMap<String, SealedHeader>) -> Self {
        Self {
            checkpoint,
            headers,
        }
    }

    // From the sealed files of a checkpoint in `directory`, which are not there
    // yet for one that is still being sealed.
    pub(crate) fn open(
        directory: &Path,
        manifest: &Manifest,
        key: &SealingKey,
    ) -> Result<Option<Self>> {
        if manifest.sealed.is_none() {
            return Ok(None);
        }

        let headers = names(manifest)
            .map(|name| {
                let file = File::open(directory.join(&name))?;
                let header = SealedHeader::open(key, keys::binding(manifest.id, &name)?, &file)?;
                Ok((name, header))
            })
            .collect::<Result<_>>()?;
        Ok(Some(Self::new(manifest.id, headers)))
    }

    // The file `name` of the checkpoint for the next one to share with, if it is
    // still here.
    pub(crate) fn file(&self, root: &StateRoot, name: &str) -> Result<Option<BaselineFile<'_>>> {
        let Some(header) = self.headers.get(name) else {
            return Ok(None);
        };
        let path = root.checkpoint(self.checkpoint).join(name);
        Ok(File::open(path)
            .ignore_not_found()?
            .map(|file| BaselineFile { header, file }))
    }
}

pub(crate) struct BaselineFile<'a> {
    header: &'a SealedHeader,

    file: File,
}

impl BaselineFile<'_> {
    pub(crate) fn earlier(&self) -> Earlier<'_> {
        Earlier {
            header: self.header,
            file: &self.file,
        }
    }
}
