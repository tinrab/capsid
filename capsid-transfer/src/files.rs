use std::{fs::File, io::Read, path::Path};

use capsid_error::{Error, Result};
use capsid_model::checkpoint::Artifact;
use capsid_protocol::Hasher;
use rustix::fs::{Mode, OFlags, open};

// The manifest that names the files of a transferred folder.
pub const MANIFEST: &str = "manifest.json";

const READ_BUFFER_BYTES: usize = 64 * 1024;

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
    if bytes.len() as u64 > max_bytes {
        return Err(Error::invalid(format!(
            "transfer manifest exceeds {max_bytes} bytes"
        )));
    }
    Ok(bytes)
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

        read += count as u64;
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

    use capsid_model::Category;

    use crate::{
        files::{inspect_artifact, verify_artifact},
        testing::Result,
    };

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
