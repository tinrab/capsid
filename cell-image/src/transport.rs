use std::{
    ffi::OsStr,
    fs::{self, File},
    io::{Read, Write},
    os::unix::ffi::OsStrExt,
    path::{Component, Path, PathBuf},
};

use crate::{
    ContentDigest, ImageError, ImageLimits,
    layout::{input_error, invalid},
};

/// Extract the outer OCI transport archive in an isolated builder staging area.
///
/// Only layout metadata and regular SHA-256 blob files are accepted. Layer
/// filesystems are handled separately by umoci, never by this transport reader.
pub fn unpack_transport(
    source: impl Read,
    destination: &Path,
    limits: &ImageLimits,
) -> Result<(), ImageError> {
    fs::create_dir(destination)?;
    let maximum = limits.source_bytes.saturating_add(1);
    let mut source = source.take(maximum);
    let (mut total, mut files) = (0u64, 0u64);
    crate::archive::visit(&mut source, |entry, body| {
        files += 1;
        if files > limits.files {
            return Err(invalid("transport entry limit exceeded"));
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
                .is_some_and(|hash| format!("sha256:{hash}").parse::<ContentDigest>().is_ok());
        if !valid {
            return Err(invalid("unexpected OCI transport path"));
        }
        total = total
            .checked_add(entry.size)
            .ok_or_else(|| invalid("transport size overflow"))?;
        if total > limits.source_bytes {
            return Err(invalid("transport byte limit exceeded"));
        }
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
        return Err(invalid("transport byte limit exceeded"));
    }
    Ok(())
}

fn normalized(path: &Path) -> Result<PathBuf, ImageError> {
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
    use super::*;

    #[test]
    fn pax_paths_cannot_escape_and_duplicate_files_cannot_overwrite()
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
    fn source_budget_includes_headers_and_trailing_data() -> Result<(), Box<dyn std::error::Error>>
    {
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
        assert!(matches!(error, ImageError::Invalid(_)));
        assert!(error.to_string().contains("byte limit"));
        Ok(())
    }

    #[test]
    fn truncated_tar_headers_are_input_failures_not_filesystem_failures()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let Err(error) = unpack_transport(
            &b"not an OCI archive\n"[..],
            &root.path().join("layout"),
            &ImageLimits::default(),
        ) else {
            return Err("invalid archive reader unexpectedly succeeded".into());
        };
        assert!(matches!(error, ImageError::Invalid(_)), "{error}");
        Ok(())
    }

    #[test]
    fn operating_system_read_failures_retain_their_cause() -> Result<(), Box<dyn std::error::Error>>
    {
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
        assert!(matches!(error, ImageError::Io(_)), "{error}");
        Ok(())
    }
}
