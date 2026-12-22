use std::{
    ffi::OsStr,
    fs::{self, File},
    io::{self, Read, Write},
    os::unix::ffi::OsStrExt,
    path::{Component, Path, PathBuf},
    str,
};

use capsid_core::{
    len_u64,
    units::{KIB, bytes_usize},
};
use capsid_protocol::ContentDigest;
use rustix::{
    fd::{AsFd, OwnedFd},
    fs::{self as rfs, Dir, Mode, OFlags},
};

use crate::{
    BLOBS_DIR, Error, ImageLimits, Result, archive,
    error::Limit,
    oci_layout::{INDEX_FILE, LAYOUT_FILE},
};

const COPY_BUFFER_BYTES: usize = bytes_usize(64 * KIB);

// Packs an OCI layout directory into the tar transport that `unpack_transport`
// reads, writing at most `limit` bytes. Fixed ordering and headers give an
// unchanged directory one transport identity.
pub fn pack_layout(path: &Path, output: &mut File, limit: u64) -> Result<()> {
    let directory = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::DIRECTORY | OFlags::NOFOLLOW;
    let root = rfs::open(path, directory, Mode::empty())?;
    // One component at a time, so `NOFOLLOW` covers every level of `BLOBS_DIR`.
    let blobs = rfs::openat(&root, "blobs", directory, Mode::empty())?;
    let blobs = rfs::openat(&blobs, "sha256", directory, Mode::empty())?;
    let mut names = Vec::new();
    for entry in Dir::read_from(&blobs)? {
        let entry = entry?;
        let name = entry.file_name().to_bytes();
        if matches!(name, b"." | b"..") {
            continue;
        }

        if len_u64(names.len()) >= ImageLimits::DIRECTORY.files - 2 {
            return Err(Error::Limit(Limit::LayoutFiles));
        }

        let name = str::from_utf8(name).map_err(|error| {
            Error::invalid("OCI layout blob name is not UTF-8").with_source(error)
        })?;
        ContentDigest::from_hex(name)?;
        names.push(name.to_owned());
    }

    names.sort_unstable();
    let mut archive = tar::Builder::new(BoundedWriter {
        output,
        remaining: limit,
        exceeded: false,
    });
    for name in names {
        append(
            &mut archive,
            &blobs,
            &name,
            &format!("{BLOBS_DIR}/{name}"),
            limit,
        )?;
    }

    for name in [INDEX_FILE, LAYOUT_FILE] {
        append(&mut archive, &root, name, name, limit)?;
    }
    archive.finish().map_err(|error| written(&archive, error))
}

fn append(
    archive: &mut tar::Builder<BoundedWriter<'_>>,
    directory: &OwnedFd,
    name: &str,
    archive_path: &str,
    limit: u64,
) -> Result<()> {
    let fd = rfs::openat(
        directory.as_fd(),
        name,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::NOCTTY,
        Mode::empty(),
    )?;
    let mut file = File::from(fd);
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > limit {
        return Err(Error::invalid(
            "OCI layout inputs must be bounded regular files",
        ));
    }

    let mut header = tar::Header::new_ustar();
    header.set_entry_type(tar::EntryType::Regular);
    header.set_size(metadata.len());
    header.set_mode(0o444);
    header.set_uid(0);
    header.set_gid(0);
    header.set_mtime(0);
    header.set_cksum();
    archive
        .append_data(&mut header, archive_path, &mut file)
        .map_err(|error| written(archive, error))
}

fn written(archive: &tar::Builder<BoundedWriter<'_>>, error: io::Error) -> Error {
    if archive.get_ref().exceeded {
        Error::Limit(Limit::TransferBytes)
    } else {
        Error::Io(error)
    }
}

struct BoundedWriter<'a> {
    output: &'a mut File,

    remaining: u64,

    exceeded: bool,
}

impl Write for BoundedWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if len_u64(bytes.len()) > self.remaining {
            self.exceeded = true;
            return Err(io::ErrorKind::FileTooLarge.into());
        }

        let count = self.output.write(bytes)?;
        self.remaining -= len_u64(count);
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

pub fn unpack_transport(source: impl Read, destination: &Path, limits: &ImageLimits) -> Result<()> {
    fs::create_dir(destination)?;
    let maximum = limits.source_bytes.saturating_add(1);
    let mut source = source.take(maximum);
    let (mut total, mut files) = (0u64, 0u64);
    archive::visit(&mut source, |entry, body| {
        files += 1;
        if files > limits.files {
            return Err(Error::Limit(Limit::TransportEntries));
        }

        let path = normalized(Path::new(OsStr::from_bytes(&entry.path)))?;
        if path == Path::new("manifest.json") {
            return Err(Error::invalid(
                "Docker-save archives are unsupported; export an OCI layout archive",
            ));
        }

        if entry.header.entry_type().is_dir() {
            if !matches!(path.to_str(), Some("" | "blobs" | BLOBS_DIR)) {
                return Err(Error::invalid("unexpected transport directory"));
            }

            fs::create_dir_all(destination.join(path))?;
            return Ok(());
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
            .filter(|total| *total <= limits.source_bytes)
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
    if maximum - source.limit() > limits.source_bytes {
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
    use std::{io::Seek, os::unix::fs::symlink};

    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_layout_packaging_is_stable_bounded_and_rejects_source_links() -> Result {
        let temporary = tempfile::tempdir()?;
        let root = temporary.path().join("layout");
        fs::create_dir_all(root.join("blobs/sha256"))?;
        fs::write(
            root.join("oci-layout"),
            br#"{"imageLayoutVersion":"1.0.0"}"#,
        )?;
        fs::write(root.join("index.json"), b"opaque metadata")?;
        let blob = root.join("blobs/sha256").join("a".repeat(64));
        fs::write(&blob, b"opaque blob")?;
        let mut first = tempfile::tempfile()?;
        let mut second = tempfile::tempfile()?;
        pack_layout(&root, &mut first, 8192)?;
        pack_layout(&root, &mut second, 8192)?;
        first.rewind()?;
        second.rewind()?;
        assert_eq!(
            ContentDigest::read(&mut first)?,
            ContentDigest::read(&mut second)?
        );
        assert!(matches!(
            pack_layout(&root, &mut tempfile::tempfile()?, 1024),
            Err(Error::Limit(_))
        ));
        fs::remove_file(&blob)?;
        symlink(root.join("index.json"), &blob)?;
        assert!(pack_layout(&root, &mut tempfile::tempfile()?, 8192).is_err());
        Ok(())
    }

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
            assert!(unpack_transport(&bytes[..], &destination, &ImageLimits::DIRECTORY).is_err());
            assert!(!root.path().join("outside").exists());
            if count == 2 {
                assert_eq!(fs::read(destination.join("index.json"))?, b"x");
            }
        }
        Ok(())
    }

    #[test]
    fn test_source_budget_includes_headers_and_trailing_data() -> Result {
        let mut writer = tar::Builder::new(Vec::new());
        let mut header = tar::Header::new_ustar();
        header.set_size(1);
        header.set_cksum();
        writer.append_data(&mut header, "index.json", &b"x"[..])?;
        let mut bytes = writer.into_inner()?;
        let limit = len_u64(bytes.len());
        bytes.extend_from_slice(b"over budget");
        let root = tempfile::tempdir()?;
        let limits = ImageLimits {
            source_bytes: limit,
            ..ImageLimits::DIRECTORY
        };
        let error = unpack_transport(&bytes[..], &root.path().join("layout"), &limits)
            .err()
            .ok_or("over-budget transport unexpectedly succeeded")?;
        assert!(matches!(error, Error::Limit(_)));
        assert!(error.to_string().contains("byte limit"));
        Ok(())
    }

    #[test]
    fn test_truncated_tar_headers_are_input_failures_not_filesystem_failures() -> Result {
        let root = tempfile::tempdir()?;
        let Err(error) = unpack_transport(
            &b"not an OCI archive\n"[..],
            &root.path().join("layout"),
            &ImageLimits::DIRECTORY,
        ) else {
            return Err("invalid archive reader unexpectedly succeeded".into());
        };
        assert!(matches!(error, Error::Archive(_)), "{error}");
        Ok(())
    }

    #[test]
    fn test_operating_system_read_failures_retain_their_cause() -> Result {
        struct FailedRead;

        impl Read for FailedRead {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::from_raw_os_error(5))
            }
        }
        let root = tempfile::tempdir()?;
        let Err(error) = unpack_transport(
            FailedRead,
            &root.path().join("layout"),
            &ImageLimits::DIRECTORY,
        ) else {
            return Err("invalid archive reader unexpectedly succeeded".into());
        };
        assert!(matches!(error, Error::Io(_)), "{error}");
        Ok(())
    }
}
