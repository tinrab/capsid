use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use capsid_core::{
    IgnoreNotFound, files, len_u64,
    units::{GIB, MIB},
};
use capsid_error::{Error, Result};
use capsid_model::{
    dataset::Missing,
    image::{Image, ObjectSpec},
};
use capsid_protocol::{ContentDigest, HexDigest};

// What arrives leaves this much of the disk to everything else.
const MIN_FREE_BYTES: u64 = GIB;

// Nothing changes a complete file, whose links may be in the directory of a VM.
const MODE: u32 = 0o444;

// A file is here before what names it, and stays this long without a name.
pub const UNNAMED_GRACE: Duration = Duration::from_hours(1);

const PARTIAL: &str = "partial";

// The files of one directory, named by the digest of their content, each with
// what an interrupted copy of it left beside it.
#[derive(Debug, Clone)]
pub struct Pieces {
    directory: PathBuf,

    mode: u32,
}

// A file that arrives in pieces, and where the next one starts.
#[derive(Debug, Clone, Copy)]
pub struct Incoming<'a> {
    pub digest: &'a ContentDigest,

    pub bytes: u64,

    pub offset: u64,
}

impl<'a> From<&'a Missing> for Incoming<'a> {
    fn from(file: &'a Missing) -> Self {
        Self {
            digest: &file.digest,
            bytes: file.bytes,
            offset: file.offset,
        }
    }
}

impl Pieces {
    pub fn new(directory: impl Into<PathBuf>) -> Self {
        Self {
            directory: directory.into(),
            mode: MODE,
        }
    }

    // Gives complete files another mode than 0444.
    pub fn with_mode(self, mode: u32) -> Self {
        Self { mode, ..self }
    }

    pub fn path(&self, digest: &ContentDigest) -> PathBuf {
        self.directory.join(digest.hex())
    }

    // What an interrupted copy left, which the next one goes on from.
    fn partial(&self, digest: &ContentDigest) -> PathBuf {
        self.directory.join(format!("{}.{PARTIAL}", digest.hex()))
    }

    pub fn holds(&self, digest: &ContentDigest) -> bool {
        self.path(digest).is_file()
    }

    // Keeps a file that nothing names yet from the next sweep, if it's here.
    pub fn touch(&self, digest: &ContentDigest) -> Result<bool> {
        let Some(file) = File::open(self.path(digest)).ignore_not_found()? else {
            return Ok(false);
        };
        file.set_modified(SystemTime::now())?;
        Ok(true)
    }

    // The blobs of an image that aren't here.
    pub fn missing(&self, image: &Image) -> Vec<ObjectSpec> {
        let mut blobs = image.blobs();
        blobs.retain(|blob| !self.holds(&blob.digest));
        blobs
    }

    // How much of a file of `bytes` a sender of its pieces finds here.
    pub fn held(&self, digest: &ContentDigest, bytes: u64) -> Result<u64> {
        if self.holds(digest) {
            return Ok(bytes);
        }

        let metadata = fs::metadata(self.partial(digest)).ignore_not_found()?;
        Ok(metadata.map_or(0, |metadata| metadata.len()).min(bytes))
    }

    // Adds a piece of a file and returns how much of it is here now. The file
    // counts once it is complete and its content matches its digest. `admit`
    // may refuse the bytes that a piece adds.
    pub fn receive(
        &self,
        file: Incoming<'_>,
        data: &[u8],
        admit: impl FnOnce(u64) -> Result<()>,
    ) -> Result<u64> {
        if self.holds(file.digest) {
            return Ok(file.bytes);
        }

        files::private_directory(&self.directory)?;
        let path = self.partial(file.digest);
        let mut partial = File::options()
            .append(true)
            .create(true)
            .mode(0o600)
            .open(&path)?;
        // A piece that is sent again waits for the first to be written.
        partial.lock()?;
        if self.holds(file.digest) {
            return Ok(file.bytes);
        }

        let held = partial.metadata()?.len();
        if held != file.offset {
            // The sender goes on from what is here.
            return Ok(held);
        }

        let added = len_u64(data.len());
        let now = held + added;
        if now > file.bytes {
            return Err(Error::invalid("a piece runs past the end of its file"));
        }

        if added > 0 {
            admit(added)?;
        }

        ensure_room(&self.directory, added)?;
        partial.write_all(data)?;
        if now < file.bytes {
            return Ok(now);
        }

        partial.sync_all()?;
        drop(partial);
        if ContentDigest::read(File::open(&path)?)? != *file.digest {
            fs::remove_file(&path)?;
            return Err(Error::invalid(
                "a file differs from its digest; send it again",
            ));
        }

        self.publish(&path, file.digest)?;
        Ok(file.bytes)
    }

    // Moves a complete copy of a file into place, where nothing changes it
    // again.
    pub fn publish(&self, copy: &Path, digest: &ContentDigest) -> Result<()> {
        fs::set_permissions(copy, fs::Permissions::from_mode(self.mode))?;
        Ok(capsid_host::rename_durable(copy, &self.path(digest))?)
    }

    // Removes the files outside `named`, whole or not, that nothing touched for
    // as long as `grace`.
    pub fn sweep(&self, named: &BTreeSet<ContentDigest>, grace: Duration) -> Result<()> {
        for path in capsid_host::sorted_entries(&self.directory)? {
            let digest = capsid_host::parsed_name::<HexDigest>(&path.with_extension(""));
            let kept = digest.is_some_and(|HexDigest(digest)| named.contains(&digest));
            if !kept && capsid_host::older_than(&path, grace)? {
                fs::remove_file(&path).ignore_not_found()?;
            }
        }
        Ok(())
    }
}

// Refuses `added` bytes that the disk under `directory` has no room for.
pub fn ensure_room(directory: &Path, added: u64) -> Result<()> {
    if added == 0 {
        return Ok(());
    }

    let available = capsid_host::available_disk_bytes(directory)?.saturating_sub(MIN_FREE_BYTES);
    if added > available {
        return Err(Error::storage_full(format!(
            "{} MiB more don't fit on the host's disk, which has {} MiB for them",
            added.div_ceil(MIB),
            available / MIB
        )));
    }
    Ok(())
}

pub fn read_piece(mut file: File, offset: u64, limit: usize) -> Result<Vec<u8>> {
    file.seek(SeekFrom::Start(offset))?;
    let mut bytes = Vec::with_capacity(limit);
    file.take(len_u64(limit)).read_to_end(&mut bytes)?;
    Ok(bytes)
}
