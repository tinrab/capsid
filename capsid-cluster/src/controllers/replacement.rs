use std::{
    fs,
    path::{Path, PathBuf},
};

use capsid_core::files;
use capsid_error::Result;
use capsid_host::{StateRoot, present, sync_directory};
use capsid_model::time::UnixMillis;

// Where the files that were in the state directory wait until the new ones are
// in their place.
const SET_ASIDE: &str = "set-aside";

// A directory for the files of a controller, which `commit` puts in the place of
// the ones that `root` has. Until then nothing there changes.
pub(crate) fn stage(root: &StateRoot) -> Result<StateRoot> {
    let staging = root.controller_staging();
    if present(&staging)? {
        fs::remove_dir_all(&staging)?;
    }

    files::private_directory(&staging)?;
    let staging = StateRoot::new(staging);
    files::private_directory(&staging.cluster())?;
    Ok(staging)
}

// Puts the staged files in their place, and returns where the ones before them are.
pub(crate) fn commit(root: &StateRoot, staging: &StateRoot) -> Result<Option<PathBuf>> {
    fs::create_dir(staging.join(SET_ASIDE))?;
    sync_directory(staging.cluster())?;
    sync_directory(staging)?;
    fs::rename(staging, root.controller_ready())?;
    sync_directory(root)?;
    finish(root)
}

// Goes on with a `commit` that a crash cut short, in which every step can repeat.
pub fn finish(root: &StateRoot) -> Result<Option<PathBuf>> {
    let ready = root.controller_ready();
    let placing = root.controller_placing();
    if present(&ready)? {
        set_aside(root, &ready.join(SET_ASIDE))?;
        fs::rename(&ready, &placing)?;
        sync_directory(root)?;
    }

    if !present(&placing)? {
        return Ok(None);
    }

    let aside = placing.join(SET_ASIDE);
    for entry in fs::read_dir(&placing)? {
        let entry = entry?;
        if entry.path() != aside {
            fs::rename(entry.path(), root.join(entry.file_name()))?;
        }
    }

    sync_directory(root)?;
    let kept = if present(&aside)? && fs::read_dir(&aside)?.next().is_some() {
        let target = root.join(format!("replaced-{}", UnixMillis::now()));
        fs::rename(&aside, &target)?;
        sync_directory(root)?;
        Some(target)
    } else {
        None
    };

    fs::remove_dir_all(&placing)?;
    Ok(kept)
}

fn set_aside(root: &StateRoot, aside: &Path) -> Result<()> {
    let controller = root.controller_db();
    let cluster = root.cluster();
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let path = entry.path();
        let database = controller.file_name().is_some_and(|name| {
            entry
                .file_name()
                .as_encoded_bytes()
                .starts_with(name.as_encoded_bytes())
        });
        if database || path == *cluster {
            fs::rename(&path, aside.join(entry.file_name()))?;
        }
    }

    sync_directory(aside)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    fn write(root: &StateRoot, content: &str) -> Result {
        files::private_directory(&root.cluster())?;
        fs::write(root.controller_db(), content)?;
        fs::write(root.join("controller.db.raft"), content)?;
        fs::write(root.cluster().identity(), content)?;
        Ok(())
    }

    fn read(root: &StateRoot) -> Result<[String; 3]> {
        Ok([
            fs::read_to_string(root.controller_db())?,
            fs::read_to_string(root.join("controller.db.raft"))?,
            fs::read_to_string(root.cluster().identity())?,
        ])
    }

    #[test]
    fn test_a_replacement_keeps_the_files_before_it_and_whatever_else_is_there() -> Result {
        let directory = tempfile::tempdir()?;
        let root = StateRoot::new(directory.path());
        write(&root, "old")?;
        fs::write(root.worker_db(), "worker")?;
        let staging = stage(&root)?;
        write(&staging, "new")?;
        let kept = commit(&root, &staging)?.ok_or("nothing was kept")?;
        assert_eq!(read(&root)?, ["new"; 3]);
        assert_eq!(read(&StateRoot::new(kept))?, ["old"; 3]);
        assert_eq!(fs::read_to_string(root.worker_db())?, "worker");
        assert_eq!(finish(&root)?, None);

        let empty = tempfile::tempdir()?;
        let root = StateRoot::new(empty.path());
        let staging = stage(&root)?;
        write(&staging, "new")?;
        assert_eq!(commit(&root, &staging)?, None);
        assert_eq!(read(&root)?, ["new"; 3]);
        Ok(())
    }

    #[test]
    fn test_a_replacement_that_a_crash_cut_short_goes_on() -> Result {
        // After the staged files were whole, after one old file moved away, and
        // after one new file moved in.
        for moved in ["none", "old", "new"] {
            let directory = tempfile::tempdir()?;
            let root = StateRoot::new(directory.path());
            write(&root, "old")?;
            let staging = stage(&root)?;
            write(&staging, "new")?;
            let aside = staging.join(SET_ASIDE);
            fs::create_dir(&aside)?;
            match moved {
                "none" => fs::rename(&staging, root.controller_ready())?,
                "old" => {
                    fs::rename(root.controller_db(), aside.join("controller.db"))?;
                    fs::rename(&staging, root.controller_ready())?;
                }
                _ => {
                    set_aside(&root, &aside)?;
                    fs::rename(staging.controller_db(), root.controller_db())?;
                    fs::rename(&staging, root.controller_placing())?;
                }
            }

            let kept = finish(&root)?.ok_or("nothing was kept")?;
            assert_eq!(read(&root)?, ["new"; 3], "{moved}");
            assert_eq!(read(&StateRoot::new(kept))?, ["old"; 3], "{moved}");
        }
        Ok(())
    }
}
