use std::{
    fs::{self, File},
    io::Read,
    os::unix::fs::MetadataExt as _,
    path::Path,
};

use capsid_core::{
    len_u64,
    units::{KIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_host::MANIFEST;
use capsid_model::checkpoint::{Artifact, Modified};
use capsid_protocol::Hasher;
use rustix::fs::{Mode, OFlags, Timespec, Timestamps, UTIME_OMIT, futimens, open};

const READ_BUFFER_BYTES: usize = bytes_usize(64 * KIB);

// Opens a regular file for reading; a symlink or another kind of file fails.
pub fn open_file(path: &Path) -> Result<File> {
    let file = File::from(open(
        path,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
    )?);
    if !file.metadata()?.is_file() {
        return Err(Error::invalid("transfer input is not a regular file"));
    }
    Ok(file)
}

// Reads the manifest of folder, refusing one larger than max_bytes.
pub fn read_manifest(folder: &Path, max_bytes: u64) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    open_file(&folder.join(MANIFEST))?
        .take(max_bytes.saturating_add(1))
        .read_to_end(&mut bytes)?;
    if len_u64(bytes.len()) > max_bytes {
        return Err(Error::invalid(format!(
            "transfer manifest exceeds {max_bytes} bytes"
        )));
    }
    Ok(bytes)
}

// When a file was last written to, which is how a checkpoint recognizes the
// volumes it left in place.
pub fn modified(path: &Path) -> Result<Modified> {
    let metadata = fs::metadata(path)?;
    Ok(Modified {
        seconds: metadata.mtime(),
        nanoseconds: metadata.mtime_nsec(),
    })
}

// Gives a copy the time its source was last written to.
pub fn set_modified(file: &File, modified: Modified) -> Result<()> {
    futimens(
        file,
        &Timestamps {
            last_access: Timespec {
                tv_sec: 0,
                tv_nsec: UTIME_OMIT,
            },
            last_modification: Timespec {
                tv_sec: modified.seconds,
                tv_nsec: modified.nanoseconds,
            },
        },
    )?;
    file.sync_all()?;
    Ok(())
}

pub fn inspect_artifact(path: &Path) -> Result<Artifact> {
    inspect_file(open_file(path)?)
}

fn inspect_file(mut file: File) -> Result<Artifact> {
    let size_bytes = file.metadata()?.len();
    let mut hasher = Hasher::default();
    let mut buffer = vec![0; READ_BUFFER_BYTES];
    let mut read = 0;
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }

        read += len_u64(count);
        if read > size_bytes {
            return Err(Error::invalid("file grew during verification"));
        }

        hasher.update(&buffer[..count]);
    }

    if read != size_bytes {
        return Err(Error::invalid("file changed during verification"));
    }
    Ok(Artifact {
        size_bytes,
        digest: hasher.digest(),
    })
}

pub fn verify_artifact(expected: &Artifact, path: &Path) -> Result<()> {
    let file = open_file(path)?;
    if file.metadata()?.len() != expected.size_bytes || inspect_file(file)? != *expected {
        return Err(Error::invalid(
            "file digest or size does not match its manifest",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{fs, os::unix::fs::symlink};

    use capsid_core::{Category, testing::Result};

    use crate::files::{inspect_artifact, verify_artifact};

    #[test]
    fn test_an_artifact_rejects_mutation_and_symlink() -> Result {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("memory");
        fs::write(&path, b"original session memory")?;
        let artifact = inspect_artifact(&path)?;
        verify_artifact(&artifact, &path)?;
        fs::write(&path, b"modified session memory")?;
        assert_eq!(
            verify_artifact(&artifact, &path)
                .err()
                .map(|error| error.category()),
            Some(Category::InvalidInput)
        );
        let link = directory.path().join("link");
        symlink(&path, &link)?;
        assert!(verify_artifact(&artifact, &link).is_err());
        Ok(())
    }
}
