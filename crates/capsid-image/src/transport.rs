use std::{
    collections::VecDeque,
    ffi::OsStr,
    fs::{self, File},
    io::{self, Cursor, Read, Write},
    iter,
    os::unix::ffi::OsStrExt,
    path::{Component, Path, PathBuf},
    str,
};

use capsid_core::{
    len_u64,
    units::{KIB, bytes_usize},
};
use capsid_protocol::{ContentDigest, read_bounded};
use rustix::{
    fd::OwnedFd,
    fs::{self as rfs, Dir, Mode, OFlags},
};

use crate::{
    BLOBS_DIR, Blobs, Error, MAX_DOCUMENT_BYTES, MAX_SOURCE_BYTES, Result, archive,
    conversion::to_usize,
    error::Limit,
    layout::{INDEX_FILE, LAYOUT_FILE, layout_files},
    limits::MAX_TRANSPORT_ENTRIES,
};

const COPY_BUFFER_BYTES: usize = bytes_usize(64 * KIB);

const TAR_BLOCK_BYTES: u64 = 512;

// A tar ends with two empty blocks.
const TAR_END_BYTES: u64 = 2 * TAR_BLOCK_BYTES;

const DIRECTORY: OFlags = OFlags::RDONLY
    .union(OFlags::CLOEXEC)
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW);

// Where BuildKit writes blobs before they're whole, which it leaves empty.
const INGEST_DIR: &str = "ingest";

// An OCI layout as the tar that `unpack_transport` reads, written while it is
// read. The order and the headers are fixed, so equal layouts give equal bytes.
pub struct Archive {
    blobs: OwnedFd,

    parts: VecDeque<Part>,

    current: Box<dyn Read + Send>,

    length: u64,
}

enum Part {
    Bytes(Vec<u8>),

    Blob { name: String, bytes: u64 },
}

impl Archive {
    // Every blob of the layout at `root`, on the machine of whoever uploads it.
    pub fn of_layout(root: &Path) -> Result<Self> {
        let root = rfs::open(root, DIRECTORY, Mode::empty())?;
        // One component at a time, so `NOFOLLOW` covers every level of `BLOBS_DIR`.
        let blobs = rfs::openat(&root, "blobs", DIRECTORY, Mode::empty())?;
        let blobs = rfs::openat(&blobs, "sha256", DIRECTORY, Mode::empty())?;
        let mut names = Vec::new();
        for entry in Dir::read_from(&blobs)? {
            let entry = entry?;
            let name = entry.file_name().to_bytes();
            if matches!(name, b"." | b"..") {
                continue;
            }

            let name = str::from_utf8(name).map_err(|error| {
                Error::invalid("OCI layout blob name is not UTF-8").with_source(error)
            })?;
            names.push(ContentDigest::from_hex(name)?);
        }

        let mut documents = Vec::new();
        for name in [INDEX_FILE, LAYOUT_FILE] {
            let file = open_regular(&root, name)?;
            documents.push((name, read_bounded(file, MAX_DOCUMENT_BYTES)?));
        }
        Self::create(blobs, names, documents)
    }

    // One image, with only its own blobs.
    pub fn of_image(blobs: &Blobs, id: &ContentDigest) -> Result<Self> {
        let (manifest, descriptor) = blobs.manifest(id)?;
        let mut names = vec![id.clone()];
        for blob in iter::once(&manifest.config).chain(&manifest.layers) {
            names.push(ContentDigest::try_from(&blob.digest)?);
        }

        let directory = rfs::open(blobs.directory(), DIRECTORY, Mode::empty())?;
        Self::create(directory, names, layout_files(descriptor)?)
    }

    fn create(
        blobs: OwnedFd,
        mut names: Vec<ContentDigest>,
        documents: impl IntoIterator<Item = (&'static str, Vec<u8>)>,
    ) -> Result<Self> {
        names.sort_unstable();
        names.dedup();
        if len_u64(names.len()) > MAX_TRANSPORT_ENTRIES {
            return Err(Error::Limit(Limit::TransportEntries));
        }

        let mut archive = Self {
            blobs,
            parts: VecDeque::new(),
            current: Box::new(io::empty()),
            length: 0,
        };
        for name in names {
            let name = name.hex().to_owned();
            let bytes = open_regular(&archive.blobs, &name)?.metadata()?.len();
            archive.add(
                &format!("{BLOBS_DIR}/{name}"),
                bytes,
                Part::Blob { name, bytes },
            )?;
        }

        for (name, content) in documents {
            archive.add(name, len_u64(content.len()), Part::Bytes(content))?;
        }

        archive.zeros(TAR_END_BYTES)?;
        if archive.length > MAX_SOURCE_BYTES {
            return Err(Error::Limit(Limit::SourceBytes));
        }
        Ok(archive)
    }

    // The size of the whole archive.
    pub fn length(&self) -> u64 {
        self.length
    }

    // The whole archive in pieces, for a stream.
    pub fn into_chunks(mut self) -> impl Iterator<Item = io::Result<Vec<u8>>> + Send {
        iter::from_fn(move || {
            let mut chunk = vec![0; COPY_BUFFER_BYTES];
            match self.read(&mut chunk) {
                Ok(0) => None,
                Ok(count) => {
                    chunk.truncate(count);
                    Some(Ok(chunk))
                }
                Err(error) => Some(Err(error)),
            }
        })
    }

    fn add(&mut self, path: &str, bytes: u64, content: Part) -> Result<()> {
        let mut header = tar::Header::new_ustar();
        header.set_path(path)?;
        header.set_entry_type(tar::EntryType::Regular);
        header.set_size(bytes);
        header.set_mode(0o444);
        header.set_uid(0);
        header.set_gid(0);
        header.set_mtime(0);
        header.set_cksum();
        self.parts
            .push_back(Part::Bytes(header.as_bytes().to_vec()));
        self.parts.push_back(content);
        self.length = self
            .length
            .saturating_add(TAR_BLOCK_BYTES)
            .saturating_add(bytes);
        self.zeros(bytes.next_multiple_of(TAR_BLOCK_BYTES) - bytes)
    }

    fn zeros(&mut self, count: u64) -> Result<()> {
        self.parts
            .push_back(Part::Bytes(vec![0; to_usize(count, "tar padding")?]));
        self.length = self.length.saturating_add(count);
        Ok(())
    }

    fn open(&self, part: Part) -> io::Result<Box<dyn Read + Send>> {
        let (name, bytes) = match part {
            Part::Bytes(content) => return Ok(Box::new(Cursor::new(content))),
            Part::Blob { name, bytes } => (name, bytes),
        };
        let file = open_regular(&self.blobs, &name)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        if file.metadata()?.len() != bytes {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(Box::new(file.take(bytes)))
    }
}

impl Read for Archive {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }

        loop {
            let count = self.current.read(buffer)?;
            if count > 0 {
                return Ok(count);
            }

            let Some(part) = self.parts.pop_front() else {
                return Ok(0);
            };
            self.current = self.open(part)?;
        }
    }
}

fn open_regular(directory: &OwnedFd, name: &str) -> Result<File> {
    let file = File::from(rfs::openat(
        directory,
        name,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::NOCTTY,
        Mode::empty(),
    )?);
    if !file.metadata()?.is_file() {
        return Err(Error::invalid("OCI layout inputs must be regular files"));
    }
    Ok(file)
}

// Unpacks an archive of an OCI layout into the new directory `destination`.
pub fn unpack_transport(source: impl Read, destination: &Path) -> Result<()> {
    fs::create_dir(destination)?;
    let maximum = MAX_SOURCE_BYTES + 1;
    let mut source = source.take(maximum);
    let (mut total, mut files) = (0u64, 0u64);
    archive::visit(&mut source, |entry, body| {
        files += 1;
        if files > MAX_TRANSPORT_ENTRIES {
            return Err(Error::Limit(Limit::TransportEntries));
        }

        let path = normalized(Path::new(OsStr::from_bytes(&entry.path)))?;
        if path == Path::new("manifest.json") {
            return Err(Error::invalid(
                "Docker-save archives are unsupported; export an OCI layout archive",
            ));
        }

        if entry.header.entry_type().is_dir() {
            return match path.to_str() {
                Some("" | "blobs" | BLOBS_DIR | INGEST_DIR) => Ok(()),
                _ => Err(Error::invalid("unexpected transport directory")),
            };
        }

        if !entry.header.entry_type().is_file() {
            return Err(Error::invalid(
                "transport links and special files are unsupported",
            ));
        }

        let valid = matches!(path.to_str(), Some(LAYOUT_FILE | INDEX_FILE))
            || path
                .strip_prefix(BLOBS_DIR)
                .ok()
                .and_then(|path| path.to_str())
                .is_some_and(|hash| ContentDigest::from_hex(hash).is_ok());
        if !valid {
            return Err(Error::invalid("unexpected OCI transport path"));
        }

        total = total
            .checked_add(entry.size)
            .filter(|total| *total <= MAX_SOURCE_BYTES)
            .ok_or(Error::Limit(Limit::TransportBytes))?;

        let target = destination.join(path);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }

        let mut output = File::options().write(true).create_new(true).open(target)?;
        let mut buffer = vec![0; COPY_BUFFER_BYTES];
        loop {
            let count = match body.read(&mut buffer) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                result => result.map_err(Error::input)?,
            };
            if count == 0 {
                break;
            }

            output.write_all(&buffer[..count])?;
        }
        Ok(())
    })?;
    io::copy(&mut source, &mut io::sink()).map_err(Error::input)?;
    if maximum - source.limit() > MAX_SOURCE_BYTES {
        return Err(Error::Limit(Limit::TransportBytes));
    }
    Ok(())
}

fn normalized(path: &Path) -> Result<PathBuf> {
    let mut result = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(value) => result.push(value),
            Component::CurDir => {}
            _ => return Err(Error::invalid("transport path escapes its layout")),
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_pax_paths_cannot_escape_and_duplicate_files_cannot_overwrite() -> Result {
        for (path, count) in [("../outside", 1), ("/outside", 1), ("index.json", 2)] {
            let mut writer = tar::Builder::new(Vec::new());
            for _ in 0..count {
                writer.append_pax_extensions([("path", path.as_bytes())])?;
                let mut header = tar::Header::new_ustar();
                header.set_size(1);
                header.set_cksum();
                writer.append_data(&mut header, "index.json", &b"x"[..])?;
            }
            let bytes = writer.into_inner()?;
            let root = tempfile::tempdir()?;
            let destination = root.path().join("layout");
            assert!(unpack_transport(&bytes[..], &destination).is_err());
            assert!(!root.path().join("outside").exists());
            if count == 2 {
                assert_eq!(fs::read(destination.join("index.json"))?, b"x");
            }
        }
        Ok(())
    }
}
