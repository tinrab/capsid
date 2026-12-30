mod hold;
mod send;

use std::{
    collections::BTreeMap,
    fs::File,
    future::Future,
    os::unix::fs::{FileExt, OpenOptionsExt},
    time::Duration,
};

use capsid_artifact::{Incoming, Listing, Pieces, Versions, fetch_listing};
use capsid_core::{
    files, len_u64,
    units::{MIB, bytes_usize, mib},
};
use capsid_error::{Error, Result};
use capsid_host::{Entries, StateRoot};
use capsid_model::{
    ProjectId,
    dataset::Missing,
    versions,
    volume::{
        Volume,
        backup::{Backup, Content, State},
    },
};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};
use tokio::task;

pub use send::{Receiver, send};

use crate::provision;

// A volume is backed up in pieces of this size, which the project's backups
// share.
pub const PIECE_BYTES: u64 = 4 * MIB;

// The JSON of a volume of 1 TiB, which has 262,144 pieces.
const MAX_MANIFEST_BYTES: usize = bytes_usize(32 * MIB);

// Pieces arrive before the backup that names them.
const UNNAMED_GRACE: Duration = Duration::from_hours(1);

// The content of a volume at one moment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    schema_version: u32,

    bytes: u64,

    // `None` for one that has only zeros.
    pieces: Vec<Option<ContentDigest>>,
}

impl Manifest {
    fn new(bytes: u64, pieces: Vec<Option<ContentDigest>>) -> Self {
        Self {
            schema_version: versions::STATE_RECORD,
            bytes,
            pieces,
        }
    }

    // What the record of the backup says of it.
    pub fn content(&self, manifest: ContentDigest) -> Content {
        let written = self
            .sizes()
            .filter_map(|(piece, bytes)| piece.map(|_| bytes));
        Content {
            manifest,
            bytes: self.bytes,
            written_bytes: written.sum(),
        }
    }

    fn sizes(&self) -> impl Iterator<Item = (Option<&ContentDigest>, u64)> {
        self.pieces
            .iter()
            .zip(piece_sizes(self.bytes))
            .map(|(piece, (_, bytes))| (piece.as_ref(), bytes))
    }
}

impl Listing for Manifest {
    const MAX_BYTES: usize = MAX_MANIFEST_BYTES;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let manifest: Self = serde_json::from_slice(bytes)?;
        if manifest.schema_version != versions::STATE_RECORD
            || len_u64(manifest.pieces.len()) != manifest.bytes.div_ceil(PIECE_BYTES)
        {
            return Err(Error::invalid("the manifest of a backup is malformed"));
        }
        Ok(manifest)
    }

    fn objects(&self) -> BTreeMap<&ContentDigest, u64> {
        self.sizes()
            .filter_map(|(piece, bytes)| Some((piece?, bytes)))
            .collect()
    }
}

// Where each piece of a file of `bytes` starts, and its size.
fn piece_sizes(bytes: u64) -> impl Iterator<Item = (u64, u64)> {
    (0..bytes.div_ceil(PIECE_BYTES)).map(move |index| {
        let offset = index * PIECE_BYTES;
        (offset, PIECE_BYTES.min(bytes - offset))
    })
}

fn read_piece(file: &File, offset: u64, bytes: u64) -> Result<Vec<u8>> {
    let mut piece = vec![0; bytes_usize(bytes)];
    file.read_exact_at(&mut piece, offset)?;
    Ok(piece)
}

fn digest(piece: &[u8]) -> Option<ContentDigest> {
    piece
        .iter()
        .any(|byte| *byte != 0)
        .then(|| ContentDigest::of(piece))
}

// The backups of a project's volumes on this controller.
pub fn stored(root: &StateRoot, project: ProjectId) -> Versions<Manifest> {
    let directory = root.volume_backups_of(project);
    Versions::new(
        root,
        Pieces::new(directory.objects()),
        directory.manifests(),
    )
}

pub fn present(root: &StateRoot, backup: &Backup) -> bool {
    backup
        .content
        .as_ref()
        .is_some_and(|content| stored(root, backup.project).holds(&content.manifest))
}

// Removes the files that no backup names any more. A project with a backup
// under way keeps all of its files, which that one may count on.
pub fn sweep(root: &StateRoot, records: &[Backup]) -> Result<()> {
    for (project, _) in
        capsid_host::named_entries::<ProjectId>(&root.volume_backups(), Entries::Skip)?
    {
        let records = records.iter().filter(|record| record.project == project);
        if records
            .clone()
            .any(|record| record.state == State::Creating)
        {
            continue;
        }

        let kept = records
            .filter_map(|record| Some(record.content.as_ref()?.manifest.clone()))
            .collect();
        stored(root, project).sweep(&kept, UNNAMED_GRACE)?;
    }
    Ok(())
}

// Fills a volume that this worker makes from a backup, and publishes it. A
// piece that an earlier try wrote stays. `request` reads the manifest without a
// digest, or a piece, from an offset.
pub async fn import<F, Fut>(
    root: &StateRoot,
    volume: &Volume,
    manifest: &ContentDigest,
    mut request: F,
) -> Result<()>
where
    F: FnMut(Option<ContentDigest>, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    let folder = root.volume(volume.id);
    let data = folder.data();
    if !task::block_in_place(|| data.try_exists())? {
        let manifest: Manifest = fetch_listing(manifest, |offset| request(None, offset)).await?;
        if manifest.bytes > mib(volume.spec.size_mib) {
            return Err(Error::invalid("the backup is larger than the volume"));
        }

        let stage = folder.staging();
        let file = task::block_in_place(|| -> Result<_> {
            files::private_directory(&folder)?;
            let file = File::options()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .open(&stage)?;
            file.set_len(manifest.bytes)?;
            Ok(file)
        })?;
        for ((offset, bytes), wanted) in piece_sizes(manifest.bytes).zip(&manifest.pieces) {
            if task::block_in_place(|| read_piece(&file, offset, bytes))
                .map(|piece| digest(&piece) == *wanted)?
            {
                continue;
            }

            let piece = match wanted {
                Some(piece) => fetch_piece(piece, bytes, &mut request).await?,
                None => vec![0; bytes_usize(bytes)],
            };
            task::block_in_place(|| file.write_all_at(&piece, offset))?;
        }

        task::block_in_place(|| -> Result<()> {
            file.sync_all()?;
            Ok(capsid_host::rename_durable(&stage, &data)?)
        })?;
    }

    task::block_in_place(|| provision::publish_import(root, volume))
}

async fn fetch_piece<F, Fut>(digest: &ContentDigest, bytes: u64, request: &mut F) -> Result<Vec<u8>>
where
    F: FnMut(Option<ContentDigest>, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    let mut piece = Vec::with_capacity(bytes_usize(bytes));
    while len_u64(piece.len()) < bytes {
        let chunk = request(Some(digest.clone()), len_u64(piece.len())).await?;
        if chunk.is_empty() {
            return Err(Error::busy("a piece of the backup ended before its size"));
        }

        piece.extend(chunk);
    }

    if ContentDigest::of(&piece) != *digest {
        return Err(Error::invalid(
            "a piece of the backup differs from its digest",
        ));
    }
    Ok(piece)
}

// Adds to a file of a backup that a worker sends, and answers where the next part
// goes, if one is left.
pub fn receive(
    root: &StateRoot,
    project: ProjectId,
    mut file: Missing,
    data: &[u8],
) -> Result<Option<Missing>> {
    if file.bytes > len_u64(MAX_MANIFEST_BYTES) {
        return Err(Error::invalid("a file of a backup is too large"));
    }

    let stored = stored(root, project);
    let incoming = Incoming::from(&file);
    file.offset = stored.objects().receive(incoming, data, |_| Ok(()))?;
    Ok((!stored.objects().holds(&file.digest)).then_some(file))
}

// Which of the files this controller lacks, and from which offset on.
pub fn lacking(root: &StateRoot, project: ProjectId, files: Vec<Missing>) -> Result<Vec<Missing>> {
    let stored = stored(root, project);
    let mut lacking = Vec::new();
    for mut file in files {
        if !stored.objects().holds(&file.digest) {
            file.offset = stored.objects().held(&file.digest, file.bytes)?;
            lacking.push(file);
        }
    }
    Ok(lacking)
}

// Completes a backup whose manifest was received as a file, once all of its
// pieces are here.
pub fn complete(root: &StateRoot, project: ProjectId, manifest: &ContentDigest) -> Result<Content> {
    let stored = stored(root, project);
    let listing = stored.received(manifest)?;
    stored.store(&listing)?;
    Ok(listing.content(manifest.clone()))
}

#[cfg(test)]
mod tests;
