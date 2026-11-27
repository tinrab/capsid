use std::{
    ffi::OsStr,
    fs::{self, File},
    io::{self, Read, Write},
    os::unix::ffi::OsStrExt,
    path::{Component, Path, PathBuf},
};

use cell_protocol::ContentDigest;
use rustix::{
    fd::{AsFd, OwnedFd},
    fs::{Dir, Mode, OFlags},
};

use crate::{
    Error, ImageLimits,
    error::{input_error, invalid},
};

const TRANSFER_LIMIT: &str = "the transfer byte limit";

// Packs an OCI layout directory into the tar transport that `unpack_transport`
// reads, writing at most `limit` bytes. Fixed ordering and headers give an
// unchanged directory one transport identity.
pub fn pack_layout(path: &Path, output: &mut File, limit: u64) -> Result<(), Error> {
    let directory = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::DIRECTORY | OFlags::NOFOLLOW;
    let root = rustix::fs::open(path, directory, Mode::empty()).map_err(io::Error::from)?;
    let blobs =
        rustix::fs::openat(&root, "blobs", directory, Mode::empty()).map_err(io::Error::from)?;
    let sha256 =
        rustix::fs::openat(&blobs, "sha256", directory, Mode::empty()).map_err(io::Error::from)?;
    let mut names = Vec::new();
    for entry in Dir::read_from(&sha256).map_err(io::Error::from)? {
        let entry = entry.map_err(io::Error::from)?;
        let name = entry.file_name().to_bytes();
        if matches!(name, b"." | b"..") {
            continue;
        }

        if names.len() as u64 >= ImageLimits::default().files - 2 {
            return Err(Error::Limit("the OCI layout file count limit"));
        }

        let name =
            std::str::from_utf8(name).map_err(|_| invalid("OCI layout blob name is not UTF-8"))?;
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
            &sha256,
            &name,
            &format!("blobs/sha256/{name}"),
            limit,
        )?;
    }

    for name in ["index.json", "oci-layout"] {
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
) -> Result<(), Error> {
    let fd = rustix::fs::openat(
        directory.as_fd(),
        name,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::NOCTTY,
        Mode::empty(),
    )
    .map_err(io::Error::from)?;
    let mut file = File::from(fd);
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > limit {
        return Err(invalid("OCI layout inputs must be bounded regular files"));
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
        Error::Limit(TRANSFER_LIMIT)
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
        if bytes.len() as u64 > self.remaining {
            self.exceeded = true;
            return Err(io::ErrorKind::FileTooLarge.into());
        }

        let count = self.output.write(bytes)?;
        self.remaining -= count as u64;
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

pub fn unpack_transport(
    source: impl Read,
    destination: &Path,
    limits: &ImageLimits,
) -> Result<(), Error> {
    fs::create_dir(destination)?;
    let maximum = limits.source_bytes.saturating_add(1);
    let mut source = source.take(maximum);
    let (mut total, mut files) = (0u64, 0u64);
    crate::archive::visit(&mut source, |entry, body| {
        files += 1;
        if files > limits.files {
            return Err(Error::Limit("the transport entry limit"));
        }

        let path = normalized(Path::new(OsStr::from_bytes(&entry.path)))?;
        if path == Path::new("manifest.json") {
            return Err(invalid(
                "Docker-save archives are unsupported; export an OCI layout archive",
            ));
        }

        if entry.header.entry_type().is_dir() {
            if !matches!(path.to_str(), Some("" | "blobs" | "blobs/sha256")) {
                return Err(invalid("unexpected transport directory"));
            }

            fs::create_dir_all(destination.join(path))?;
            return Ok(());
        }

        if !entry.header.entry_type().is_file() {
            return Err(invalid("transport links and special files are unsupported"));
        }

        let valid = matches!(path.to_str(), Some("oci-layout" | "index.json"))
            || path
                .strip_prefix("blobs/sha256")
                .ok()
                .and_then(|path| path.to_str())
                .is_some_and(|hash| ContentDigest::from_hex(hash).is_ok());
        if !valid {
            return Err(invalid("unexpected OCI transport path"));
        }

        total = total
            .checked_add(entry.size)
            .filter(|total| *total <= limits.source_bytes)
            .ok_or(Error::Limit("the transport byte limit"))?;

        let target = destination.join(path);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }

        let mut output = File::options().write(true).create_new(true).open(target)?;
        let mut buffer = [0_u8; 64 * 1024];
        loop {
            let count = match body.read(&mut buffer) {
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                result => result.map_err(input_error)?,
            };
            if count == 0 {
                break;
            }

            output.write_all(&buffer[..count])?;
        }
        Ok(())
    })?;
    std::io::copy(&mut source, &mut std::io::sink()).map_err(input_error)?;
    if maximum - source.limit() > limits.source_bytes {
        return Err(Error::Limit("the transport byte limit"));
    }
    Ok(())
}

fn normalized(path: &Path) -> Result<PathBuf, Error> {
    let mut result = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(value) => result.push(value),
            Component::CurDir => {}
            _ => return Err(invalid("transport path escapes its layout")),
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use std::{io::Seek, os::unix::fs::symlink};

    use super::*;

    #[test]
    fn test_layout_packaging_is_stable_bounded_and_rejects_source_links()
    -> Result<(), Box<dyn std::error::Error>> {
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
    fn test_pax_paths_cannot_escape_and_duplicate_files_cannot_overwrite()
    -> Result<(), Box<dyn std::error::Error>> {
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
            assert!(unpack_transport(&bytes[..], &destination, &ImageLimits::default()).is_err());
            assert!(!root.path().join("outside").exists());
            if count == 2 {
                assert_eq!(fs::read(destination.join("index.json"))?, b"x");
            }
        }
        Ok(())
    }

    #[test]
    fn test_source_budget_includes_headers_and_trailing_data()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut writer = tar::Builder::new(Vec::new());
        let mut header = tar::Header::new_ustar();
        header.set_size(1);
        header.set_cksum();
        writer.append_data(&mut header, "index.json", &b"x"[..])?;
        let mut bytes = writer.into_inner()?;
        let limit = bytes.len() as u64;
        bytes.extend_from_slice(b"over budget");
        let root = tempfile::tempdir()?;
        let limits = ImageLimits {
            source_bytes: limit,
            ..ImageLimits::default()
        };
        let error = unpack_transport(&bytes[..], &root.path().join("layout"), &limits)
            .err()
            .ok_or("over-budget transport unexpectedly succeeded")?;
        assert!(matches!(error, Error::Limit(_)));
        assert!(error.to_string().contains("byte limit"));
        Ok(())
    }

    #[test]
    fn test_truncated_tar_headers_are_input_failures_not_filesystem_failures()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let Err(error) = unpack_transport(
            &b"not an OCI archive\n"[..],
            &root.path().join("layout"),
            &ImageLimits::default(),
        ) else {
            return Err("invalid archive reader unexpectedly succeeded".into());
        };
        assert!(matches!(error, Error::Archive(_)), "{error}");
        Ok(())
    }

    #[test]
    fn test_operating_system_read_failures_retain_their_cause()
    -> Result<(), Box<dyn std::error::Error>> {
        struct FailedRead;

        impl Read for FailedRead {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::Error::from_raw_os_error(5))
            }
        }
        let root = tempfile::tempdir()?;
        let Err(error) = unpack_transport(
            FailedRead,
            &root.path().join("layout"),
            &ImageLimits::default(),
        ) else {
            return Err("invalid archive reader unexpectedly succeeded".into());
        };
        assert!(matches!(error, Error::Io(_)), "{error}");
        Ok(())
    }
}
