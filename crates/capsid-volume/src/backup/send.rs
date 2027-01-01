use std::{
    collections::BTreeMap,
    fs::{self, File},
    future::Future,
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

use capsid_artifact::Listing;
use capsid_core::{IgnoreNotFound, Scratch, files, len_u64, units::bytes_usize};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{dataset::Missing, volume::Volume};
use capsid_protocol::{ContentDigest, reason};
use tokio::task;

use crate::backup::{Manifest, digest, hold::hold, piece_sizes, read_piece};

// The pieces that one question to the controller names.
const WINDOW: usize = 64;

// The controller that a worker sends a backup to.
pub trait Receiver {
    // Which of these files it lacks, and from which offset on.
    fn lacking(&self, files: Vec<Missing>) -> impl Future<Output = Result<Vec<Missing>>> + Send;

    // Adds to a file, and answers where the next part goes, if one is left.
    fn send(
        &self,
        file: Missing,
        data: Vec<u8>,
    ) -> impl Future<Output = Result<Option<Missing>>> + Send;

    // Gives the backup up.
    fn fail(&self, reason: String) -> impl Future<Output = Result<()>> + Send;
}

// Sends the content that a volume has at one moment, in requests of up to
// `chunk` bytes, and returns the digest of its manifest.
//
// Where the filesystem can't clone the file, it is sent once while its sandbox
// goes on, and then only read once more while nothing writes to it, which takes
// less time than a copy. Only the pieces that changed meanwhile are put aside.
pub async fn send(
    root: &StateRoot,
    volume: &Volume,
    chunk: usize,
    receiver: &impl Receiver,
) -> Result<ContentDigest> {
    // One backup is taken at a time, so what is there is of one that was cut off.
    let directory = root.backup_capture();
    task::block_in_place(|| {
        fs::remove_dir_all(&directory).ignore_not_found()?;
        files::private_directory(&directory)
    })?;
    let directory = Scratch::new(directory);

    let sender = Sender { chunk, receiver };
    let data = task::block_in_place(|| File::open(root.volume(volume.id).data()));
    let data = sender.unless_failed(data.map_err(Error::from)).await?;
    let clone = private(&directory.path().join("clone"))?;
    // The volume may grow until it is held, when an instance starts, so its length
    // is read then.
    let (bytes, pieces) = if capsid_host::share_extents(&data, &clone)? {
        let cloned = task::block_in_place(|| {
            hold(root, volume, || {
                capsid_host::clone_file(&data, &clone)?;
                Ok(clone.metadata()?.len())
            })
        });
        let bytes = sender.unless_failed(cloned).await?;
        (bytes, sender.send_file(&clone, bytes).await?)
    } else {
        let sent = sender.send_file(&data, data.metadata()?.len()).await?;
        let aside = directory.path();
        let held = task::block_in_place(|| hold(root, volume, || put_aside(&data, &sent, aside)));
        let (bytes, pieces) = sender.unless_failed(held).await?;
        sender.send_aside(&pieces, bytes, aside).await?;
        (bytes, pieces)
    };

    let manifest = Manifest::new(bytes, pieces).encode()?;
    let digest = ContentDigest::of(&manifest);
    let file = Missing {
        digest: digest.clone(),
        bytes: len_u64(manifest.len()),
        offset: 0,
    };
    sender.send_rest(file, &manifest).await?;
    Ok(digest)
}

fn private(path: &Path) -> Result<File> {
    Ok(File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?)
}

// Returns the length and the digests of all pieces, and copies those that differ
// from what was sent before, each named by its offset.
fn put_aside(
    data: &File,
    sent: &[Option<ContentDigest>],
    directory: &Path,
) -> Result<(u64, Vec<Option<ContentDigest>>)> {
    let length = data.metadata()?.len();
    let mut pieces = Vec::with_capacity(sent.len());
    for (index, (offset, bytes)) in piece_sizes(length).enumerate() {
        let piece = read_piece(data, offset, bytes)?;
        let digest = digest(&piece);
        if digest.is_some() && sent.get(index) != Some(&digest) {
            fs::write(directory.join(offset.to_string()), &piece)?;
        }

        pieces.push(digest);
    }
    Ok((length, pieces))
}

struct Sender<'a, R> {
    chunk: usize,

    receiver: &'a R,
}

impl<R: Receiver> Sender<'_, R> {
    // A volume that can't be read fails its backup, unless it only has to wait
    // for an instance that starts or stops.
    async fn unless_failed<T>(&self, read: Result<T>) -> Result<T> {
        if let Err(error) = &read
            && !error.is_busy()
        {
            self.receiver.fail(reason::of(error)).await?;
        }
        read
    }

    // Sends the pieces of `file` that the receiver lacks, and returns the digests
    // of all of them. One that changes meanwhile is left out.
    async fn send_file(&self, file: &File, bytes: u64) -> Result<Vec<Option<ContentDigest>>> {
        let sizes: Vec<_> = piece_sizes(bytes).collect();
        let mut digests = Vec::with_capacity(sizes.len());
        for window in sizes.chunks(WINDOW) {
            let cut = task::block_in_place(|| -> Result<Vec<_>> {
                let piece = |(offset, bytes): &(u64, u64)| read_piece(file, *offset, *bytes);
                window
                    .iter()
                    .map(|place| Ok(digest(&piece(place)?)))
                    .collect()
            });
            let cut = self.unless_failed(cut).await?;
            // The same content may be in several places.
            let places: BTreeMap<_, _> = cut
                .iter()
                .zip(window)
                .filter_map(|(digest, place)| Some((digest.as_ref()?, *place)))
                .collect();
            for lacking in self.lacking(&places).await? {
                let Some((offset, bytes)) = places.get(&lacking.digest) else {
                    return Err(Error::unexpected_reply("the controller"));
                };
                let piece = task::block_in_place(|| read_piece(file, *offset, *bytes));
                let piece = self.unless_failed(piece).await?;
                if ContentDigest::of(&piece) == lacking.digest {
                    self.send_rest(lacking, &piece).await?;
                }
            }

            digests.extend(cut);
        }
        Ok(digests)
    }

    async fn send_aside(
        &self,
        pieces: &[Option<ContentDigest>],
        bytes: u64,
        directory: &Path,
    ) -> Result<()> {
        for (place, digest) in piece_sizes(bytes).zip(pieces) {
            let path = directory.join(place.0.to_string());
            if let Some(digest) = digest
                && let Some(piece) = task::block_in_place(|| fs::read(path).ignore_not_found())?
            {
                for lacking in self.lacking(&BTreeMap::from([(digest, place)])).await? {
                    self.send_rest(lacking, &piece).await?;
                }
            }
        }
        Ok(())
    }

    async fn lacking(&self, places: &BTreeMap<&ContentDigest, (u64, u64)>) -> Result<Vec<Missing>> {
        if places.is_empty() {
            return Ok(Vec::new());
        }

        let files = places.iter().map(|(digest, (_, bytes))| Missing {
            digest: (*digest).clone(),
            bytes: *bytes,
            offset: 0,
        });
        self.receiver.lacking(files.collect()).await
    }

    async fn send_rest(&self, file: Missing, content: &[u8]) -> Result<()> {
        let mut next = Some(file);
        while let Some(file) = next {
            let start = content.len().min(bytes_usize(file.offset));
            let end = content.len().min(start + self.chunk);
            next = self
                .receiver
                .send(file, content[start..end].to_vec())
                .await?;
        }
        Ok(())
    }
}
