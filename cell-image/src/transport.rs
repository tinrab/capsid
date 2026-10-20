use std::{
    fs::{self, File},
    io::{Read, Write},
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
    let mut archive = tar::Archive::new(source.take(limits.source_bytes.saturating_add(1)));
    archive.set_max_metadata_size(crate::metadata::MAX_HEADER_BYTES);
    let (mut total, mut files) = (0u64, 0u64);
    for entry in archive.entries().map_err(input_error)? {
        let mut entry = entry.map_err(input_error)?;
        files += 1;
        if files > limits.files {
            return Err(invalid("transport entry limit exceeded"));
        }
        let path = normalized(&entry.path().map_err(input_error)?)?;
        if path == Path::new("manifest.json") {
            return Err(invalid(
                "Docker-save archives are unsupported; export an OCI layout archive",
            ));
        }
        if entry.header().entry_type().is_dir() {
            if !matches!(path.to_str(), Some("" | "blobs" | "blobs/sha256")) {
                return Err(invalid("unexpected transport directory"));
            }
            fs::create_dir_all(destination.join(path))?;
            continue;
        }
        if !entry.header().entry_type().is_file() {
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
            .checked_add(entry.size())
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
            let count = match entry.read(&mut buffer) {
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                result => result.map_err(input_error)?,
            };
            if count == 0 {
                break;
            }
            output.write_all(&buffer[..count])?;
        }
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
