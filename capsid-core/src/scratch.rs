use std::{
    fs, io,
    path::{Path, PathBuf},
};

use crate::{ErrorReport as _, IgnoreNotFound as _, diagnostic};

// A temporary file or directory, removed when the value drops however the
// work that used it ended; `persist` moves it to its final name instead.
#[derive(Debug)]
pub struct Scratch {
    path: PathBuf,

    persisted: bool,
}

impl Scratch {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            persisted: false,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn persist(mut self, destination: &Path) -> io::Result<()> {
        fs::rename(&self.path, destination)?;
        self.persisted = true;
        Ok(())
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if self.persisted {
            return;
        }

        if let Err(error) = remove(&self.path) {
            diagnostic::warning!(
                "scratch cleanup of {}: {}",
                self.path.display(),
                error.report()
            );
        }
    }
}

fn remove(path: &Path) -> io::Result<()> {
    let Some(metadata) = fs::symlink_metadata(path).ignore_not_found()? else {
        return Ok(());
    };
    let removed = if metadata.is_dir() {
        fs::remove_dir_all(path)
    } else {
        fs::remove_file(path)
    };
    removed.ignore_not_found()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{env, process};

    use super::*;
    use crate::testing::Result;

    fn temporary(name: &str) -> PathBuf {
        env::temp_dir().join(format!("capsid-core-scratch-{}-{name}", process::id()))
    }

    #[test]
    fn test_a_directory_and_a_file_are_removed_on_drop() -> Result {
        let directory = Scratch::new(temporary("directory"));
        fs::create_dir(directory.path())?;
        fs::write(directory.path().join("inner"), b"data")?;
        let file = Scratch::new(temporary("file"));
        fs::write(file.path(), b"data")?;
        let paths = [directory.path().to_owned(), file.path().to_owned()];
        drop((directory, file));
        assert!(!paths[0].exists() && !paths[1].exists());
        Ok(())
    }

    #[test]
    fn test_a_persisted_path_stays_at_its_destination() -> Result {
        let scratch = Scratch::new(temporary("partial"));
        let destination = temporary("published");
        fs::write(scratch.path(), b"data")?;
        scratch.persist(&destination)?;
        assert_eq!(fs::read(&destination)?, b"data");
        fs::remove_file(destination)?;
        Ok(())
    }
}
