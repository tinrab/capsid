use std::{
    fs::File,
    io::{self, Write},
    path::Path,
};

use rustix::{
    fd::{AsFd, OwnedFd},
    fs::{Dir, Mode, OFlags},
};

/// Package only OCI metadata and opaque blobs. Directory descriptors prevent
/// source symlinks or renamed directories from redirecting reads outside the layout.
pub(crate) fn pack_layout(path: &Path, output: &mut File, limit: u64) -> io::Result<()> {
    let directory = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::DIRECTORY | OFlags::NOFOLLOW;
    let root = rustix::fs::open(path, directory, Mode::empty())?;
    let blobs = rustix::fs::openat(&root, "blobs", directory, Mode::empty())?;
    let sha256 = rustix::fs::openat(&blobs, "sha256", directory, Mode::empty())?;
    let mut names = Vec::new();
    for entry in Dir::read_from(&sha256)? {
        let entry = entry?;
        let name = entry.file_name().to_bytes();
        if matches!(name, b"." | b"..") {
            continue;
        }
        if names.len() as u64 >= cell_image::ImageLimits::default().files - 2 {
            return Err(io::Error::other("OCI layout file count limit exceeded"));
        }
        let name = std::str::from_utf8(name).map_err(io::Error::other)?;
        format!("sha256:{name}")
            .parse::<cell_image::ContentDigest>()
            .map_err(io::Error::other)?;
        names.push(name.to_owned());
    }
    names.sort_unstable();
    let mut archive = tar::Builder::new(BoundedWriter {
        output,
        remaining: limit,
    });
    // Fixed ordering and headers give an unchanged directory one transport identity.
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
    archive.finish()
}

fn append(
    archive: &mut tar::Builder<BoundedWriter<'_>>,
    directory: &OwnedFd,
    name: &str,
    archive_path: &str,
    limit: u64,
) -> io::Result<()> {
    let fd = rustix::fs::openat(
        directory.as_fd(),
        name,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::NOCTTY,
        Mode::empty(),
    )?;
    let mut file = File::from(fd);
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > limit {
        return Err(io::Error::other(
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
    archive.append_data(&mut header, archive_path, &mut file)
}

struct BoundedWriter<'a> {
    output: &'a mut File,
    remaining: u64,
}

impl Write for BoundedWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() as u64 > self.remaining {
            return Err(io::Error::other(
                "OCI layout archive exceeds transfer byte limit",
            ));
        }
        let count = self.output.write(bytes)?;
        self.remaining -= count as u64;
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, io::Seek, os::unix::fs::symlink};

    #[test]
    fn layout_packaging_is_stable_bounded_and_rejects_source_links() -> io::Result<()> {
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
            cell_image::ContentDigest::read(&mut first)?,
            cell_image::ContentDigest::read(&mut second)?
        );
        assert!(pack_layout(&root, &mut tempfile::tempfile()?, 1024).is_err());
        fs::remove_file(&blob)?;
        symlink(root.join("index.json"), &blob)?;
        assert!(pack_layout(&root, &mut tempfile::tempfile()?, 8192).is_err());
        Ok(())
    }
}
