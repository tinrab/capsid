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
