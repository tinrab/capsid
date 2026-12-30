use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    future::Future,
    io::{self, ErrorKind, Write},
    marker::PhantomData,
    path::PathBuf,
    time::Duration,
};

use capsid_core::{IgnoreNotFound, files, len_u64};
use capsid_error::{Error, Result};
use capsid_host::{Entries, StateRoot};
use capsid_model::dataset::{self, Missing};
use capsid_protocol::{ContentDigest, HexDigest};
use tokio::task;

use crate::{Incoming, Pieces, read_piece, unheld};

// What a version is made of: files that are named by the digest of their
// content.
pub trait Listing: Sized {
    const MAX_BYTES: usize;

    fn encode(&self) -> Result<Vec<u8>>;

    fn decode(bytes: &[u8]) -> Result<Self>;

    // Each content once, with its size.
    fn objects(&self) -> BTreeMap<&ContentDigest, u64>;
}

impl Listing for dataset::Manifest {
    const MAX_BYTES: usize = dataset::MAX_MANIFEST_BYTES;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(self.encode()?)
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        Ok(Self::decode(bytes)?)
    }

    fn objects(&self) -> BTreeMap<&ContentDigest, u64> {
        self.objects()
    }
}

// The versions in one directory, each a manifest named by its digest, with the
// files that they share. A manifest is stored after all of its files.
#[derive(Debug, Clone)]
pub struct Versions<L> {
    root: StateRoot,

    objects: Pieces,

    manifests: PathBuf,

    listing: PhantomData<fn() -> L>,
}

impl<L: Listing> Versions<L> {
    pub fn new(root: &StateRoot, objects: Pieces, manifests: impl Into<PathBuf>) -> Self {
        Self {
            root: root.clone(),
            objects,
            manifests: manifests.into(),
            listing: PhantomData,
        }
    }

    pub fn objects(&self) -> &Pieces {
        &self.objects
    }

    pub fn manifest(&self, manifest: &ContentDigest) -> PathBuf {
        self.manifests.join(manifest.hex())
    }

    pub fn holds(&self, manifest: &ContentDigest) -> bool {
        self.manifest(manifest).is_file()
    }

    // The manifests that are here.
    pub fn stored(&self) -> Result<Vec<ContentDigest>> {
        Ok(
            capsid_host::named_entries::<HexDigest>(&self.manifests, Entries::Skip)?
                .into_iter()
                .map(|(HexDigest(manifest), _)| manifest)
                .collect(),
        )
    }

    pub fn read_manifest(&self, manifest: &ContentDigest) -> Result<Vec<u8>> {
        fs::read(self.manifest(manifest)).map_err(|error| self.absent(manifest, error))
    }

    pub fn listing(&self, manifest: &ContentDigest) -> Result<L> {
        L::decode(&self.read_manifest(manifest)?)
    }

    // The files of a version, with its manifest, and where they are.
    pub fn files(&self, manifest: &ContentDigest) -> Result<Vec<(ContentDigest, PathBuf)>> {
        let listing = self.listing(manifest)?;
        let mut files = vec![(manifest.clone(), self.manifest(manifest))];
        let objects = listing.objects().into_keys();
        files.extend(objects.map(|digest| (digest.clone(), self.objects.path(digest))));
        Ok(files)
    }

    pub fn open(&self, file: &ContentDigest) -> Result<File> {
        File::open(self.objects.path(file)).map_err(|error| self.absent(file, error))
    }

    // A piece of the manifest, or of a file, which the caller knows to be one of
    // the version's.
    pub fn read(
        &self,
        manifest: &ContentDigest,
        file: Option<&ContentDigest>,
        offset: u64,
        limit: usize,
    ) -> Result<Vec<u8>> {
        let file = match file {
            Some(digest) => self.open(digest)?,
            None => {
                File::open(self.manifest(manifest)).map_err(|error| self.absent(manifest, error))?
            }
        };
        read_piece(file, offset, limit)
    }

    // The files of `listing` that aren't here, with how much is here of each. The
    // sizes decide what a version costs, so they have to be those of the files.
    pub fn missing(&self, listing: &L) -> Result<Vec<Missing>> {
        let mut missing = Vec::new();
        for (digest, bytes) in listing.objects() {
            match fs::metadata(self.objects.path(digest)).ignore_not_found()? {
                Some(metadata) if metadata.len() == bytes => {}
                Some(metadata) => {
                    return Err(Error::invalid(format!(
                        "file {digest} has {} bytes, not {bytes}",
                        metadata.len()
                    )));
                }
                None => missing.push(Missing {
                    digest: digest.clone(),
                    bytes,
                    offset: self.objects.held(digest, bytes)?,
                }),
            }
        }
        Ok(missing)
    }

    // Stores the manifest once every file it names is here.
    pub fn store(&self, listing: &L) -> Result<ContentDigest> {
        let lacking = self.missing(listing)?;
        if let Some(first) = lacking.first() {
            return Err(Error::conflict(format!(
                "{} files of the version were not sent yet, such as {}",
                lacking.len(),
                first.digest
            )));
        }

        let bytes = listing.encode()?;
        let manifest = ContentDigest::of(&bytes);
        files::private_directory(&self.manifests)?;
        files::atomic_write(&self.manifest(&manifest), |file| file.write_all(&bytes))?;
        Ok(manifest)
    }

    // The version whose manifest was received as a file.
    pub fn received(&self, manifest: &ContentDigest) -> Result<L> {
        let path = if self.holds(manifest) {
            self.manifest(manifest)
        } else {
            self.objects.path(manifest)
        };
        L::decode(&fs::read(path).map_err(|error| self.absent(manifest, error))?)
    }

    fn absent(&self, file: &ContentDigest, error: io::Error) -> Error {
        if error.kind() == ErrorKind::NotFound {
            unheld::absent(&self.root, file, "the file")
        } else {
            error.into()
        }
    }

    // Copies a version from a holder. `request` reads the manifest without a
    // digest, or a file from an offset.
    pub async fn fetch<F, R>(&self, manifest: &ContentDigest, mut request: F) -> Result<()>
    where
        F: FnMut(Option<ContentDigest>, u64) -> R,
        R: Future<Output = Result<Vec<u8>>>,
    {
        if self.holds(manifest) {
            return Ok(());
        }

        let listing: L = fetch_listing(manifest, |offset| request(None, offset)).await?;
        for mut file in task::block_in_place(|| self.missing(&listing))? {
            loop {
                let piece = if file.offset < file.bytes {
                    request(Some(file.digest.clone()), file.offset).await?
                } else {
                    Vec::new()
                };
                if piece.is_empty() && file.offset < file.bytes {
                    return Err(Error::invalid("a file is shorter than its version says"));
                }

                file.offset = task::block_in_place(|| {
                    self.objects
                        .receive(Incoming::from(&file), &piece, |_| Ok(()))
                })?;
                if self.objects.holds(&file.digest) {
                    break;
                }
            }
        }

        task::block_in_place(|| self.store(&listing))?;
        Ok(())
    }

    // The files that the stored versions list.
    pub fn named(&self) -> Result<BTreeSet<ContentDigest>> {
        let mut named = BTreeSet::new();
        for manifest in self.stored()? {
            named.extend(self.listing(&manifest)?.objects().into_keys().cloned());
        }
        Ok(named)
    }

    // Removes the versions outside `kept`, and then the files that no version
    // lists. What is younger than `grace` stays, since a file is here before the
    // version that names it, and a version before its record.
    pub fn sweep(&self, kept: &BTreeSet<ContentDigest>, grace: Duration) -> Result<()> {
        for manifest in self.stored()? {
            let path = self.manifest(&manifest);
            if !kept.contains(&manifest) && capsid_host::older_than(&path, grace)? {
                fs::remove_file(path).ignore_not_found()?;
            }
        }
        self.objects.sweep(&self.named()?, grace)
    }
}

// Reads a manifest from a holder, from one offset after another.
pub async fn fetch_listing<L, F, R>(manifest: &ContentDigest, mut request: F) -> Result<L>
where
    L: Listing,
    F: FnMut(u64) -> R,
    R: Future<Output = Result<Vec<u8>>>,
{
    let mut bytes = Vec::new();
    while ContentDigest::of(&bytes) != *manifest {
        let piece = request(len_u64(bytes.len())).await?;
        if piece.is_empty() || bytes.len() + piece.len() > L::MAX_BYTES {
            return Err(Error::invalid("a manifest differs from its digest"));
        }

        bytes.extend(piece);
    }
    L::decode(&bytes)
}
