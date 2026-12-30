mod archive;
mod cache;
mod conversion;
mod disk;
mod erofs;
mod files;
mod outputs;
mod scan;

use capsid_host::{DatasetsDir, StateRoot};
use capsid_model::{ProjectId, dataset::Mount};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

pub use cache::{limit, make_room, sweep};
pub use disk::disk;
pub use files::{
    check_out, complete, fetch, holds, missing, open, read, receive, store_manifest, stored_path,
    upload, versions,
};
pub use outputs::{
    Output, Writer, collect, collect_archive, discard, expired, outputs, retain, settle,
};
pub use scan::{Scanned, scan};

// A version's files: their project and the digest of their manifest. Projects
// share no files, so none can tell what another has.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Key {
    pub project: ProjectId,

    pub manifest: ContentDigest,
}

impl Key {
    // What a mount reads; nothing for one that writes a new version.
    pub fn of(mount: &Mount) -> Option<Self> {
        mount.content().map(|(project, content)| Self {
            project,
            manifest: content.manifest.clone(),
        })
    }

    fn directory(&self, root: &StateRoot) -> DatasetsDir {
        root.datasets_of(self.project)
    }
}

#[cfg(test)]
mod tests;
