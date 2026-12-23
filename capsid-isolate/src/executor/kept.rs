use std::{
    collections::{HashMap, HashSet},
    fs, io,
    path::{Path, PathBuf},
    time::Instant,
};

use capsid_core::{ErrorReport as _, IgnoreNotFound as _, diagnostic, units::MIB};

use crate::{executor::Shard, storage::discard};

// The bytes of databases one executor keeps for objects that left memory.
const MAX_KEPT_BYTES: u64 = 512 * MIB;

struct File {
    shard: Shard,

    bytes: u64,

    since: Instant,
}

// The local databases of objects that left memory. An object opens from its
// own again without asking the worker, which holds the same data, so the
// longest unused go once they take too much room.
pub(crate) struct Kept {
    files: HashMap<PathBuf, File>,

    limit: u64,
}

impl Default for Kept {
    fn default() -> Self {
        Self::new(MAX_KEPT_BYTES)
    }
}

impl Kept {
    fn new(limit: u64) -> Self {
        Self {
            files: HashMap::new(),
            limit,
        }
    }

    // Keeps the closed database at `path`, and removes the longest unused
    // ones past the limit.
    pub(crate) fn keep(&mut self, path: PathBuf, shard: Shard) {
        match size(&path) {
            Ok(Some(bytes)) => {
                let since = Instant::now();
                self.files.insert(
                    path,
                    File {
                        shard,
                        bytes,
                        since,
                    },
                );
            }
            Ok(None) => return,
            Err(error) => {
                diagnostic::warning!(
                    "capsid-isolate: measuring the database {} failed: {}",
                    path.display(),
                    error.report()
                );
                remove(&path);
                return;
            }
        }

        while self.files.values().map(|file| file.bytes).sum::<u64>() > self.limit {
            let oldest = self
                .files
                .iter()
                .min_by_key(|(_, file)| file.since)
                .map(|(path, _)| path.clone());
            let Some(oldest) = oldest else {
                return;
            };
            self.files.remove(&oldest);
            remove(&oldest);
        }
    }

    // An object uses the database at `path` again.
    pub(crate) fn take(&mut self, path: &Path) {
        self.files.remove(path);
    }

    // Removes the databases of every other shard than `owned`; their next
    // host writes them from here on.
    pub(crate) fn retain(&mut self, owned: &HashSet<Shard>) {
        for (path, _) in self
            .files
            .extract_if(|_, file| !owned.contains(&file.shard))
        {
            remove(&path);
        }
    }
}

fn size(path: &Path) -> io::Result<Option<u64>> {
    Ok(fs::metadata(path)
        .ignore_not_found()?
        .map(|metadata| metadata.len()))
}

// Removes a local database, whose data the worker holds.
pub(crate) fn remove(path: &Path) {
    if let Err(error) = discard(path) {
        diagnostic::warning!(
            "capsid-isolate: removing the database {} failed: {}",
            path.display(),
            error.report()
        );
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_protocol::DurableClassId;

    use super::*;

    #[test]
    fn test_the_longest_unused_databases_go_past_the_limit() -> Result {
        let data = tempfile::tempdir()?;
        let shard = (DurableClassId::new(), 0);
        let mut kept = Kept::new(10);
        let paths = ["a", "b", "c", "d"].map(|name| data.path().join(name));
        for path in &paths {
            fs::write(path, [0; 4])?;
        }

        kept.keep(paths[0].clone(), shard);
        kept.keep(paths[1].clone(), shard);
        // Its object opened, so its database is not one to remove.
        kept.take(&paths[0]);
        kept.keep(paths[2].clone(), shard);
        kept.keep(paths[3].clone(), shard);
        let left = paths.each_ref().map(|path| path.exists());
        assert_eq!(left, [true, false, true, true]);
        Ok(())
    }

    #[test]
    fn test_the_databases_of_a_shard_that_left_go() -> Result {
        let data = tempfile::tempdir()?;
        let class = DurableClassId::new();
        let mut kept = Kept::default();
        let paths = ["a", "b"].map(|name| data.path().join(name));
        for (path, shard) in paths.iter().zip([0, 1]) {
            fs::write(path, [0; 4])?;
            kept.keep(path.clone(), (class, shard));
        }

        kept.retain(&HashSet::from([(class, 1)]));
        assert_eq!(paths.each_ref().map(|path| path.exists()), [false, true]);
        Ok(())
    }
}
