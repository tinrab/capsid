use std::{
    collections::HashSet,
    ffi::OsStr,
    fs::{self, File},
    io::{self, Read},
    os::unix::{ffi::OsStrExt, fs::PermissionsExt},
    path::{Component, Path, PathBuf},
};

use capsid_core::IgnoreNotFound;
use flate2::read::MultiGzDecoder;
use tar::{Archive, EntryType};

use crate::{Error, Result, selection::LayerEncoding};

const WHITEOUT: &[u8] = b".wh.";

const OPAQUE: &[u8] = b".wh..wh..opq";

// One verified layer blob of an image, opened before the caller confines
// itself to the root it unpacks into.
pub struct LayerFile {
    pub file: File,

    pub encoding: LayerEncoding,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Owners {
    // Files keep the owners and full modes that the image gives them.
    Kept,

    // Everything belongs to the process that unpacks.
    Dropped,
}

// Applies one OCI layer to the root at `target`, on top of the layers before
// it. The caller confines the process to `target` first, as the host runtime
// does with a chroot inside a user namespace, so no link in the layer can
// reach outside it. Device nodes are skipped: an unprivileged namespace cannot
// make them, and every runtime provides its own.
pub fn apply_layer(layer: LayerFile, target: &Path, owners: Owners) -> Result<()> {
    let reader: Box<dyn Read> = match layer.encoding {
        LayerEncoding::Tar => Box::new(layer.file),
        LayerEncoding::Gzip => Box::new(MultiGzDecoder::new(layer.file)),
    };
    let mut archive = Archive::new(reader);
    archive.set_preserve_ownerships(owners == Owners::Kept);
    archive.set_preserve_permissions(owners == Owners::Kept);
    archive.set_preserve_mtime(true);
    archive.set_unpack_xattrs(false);
    archive.set_overwrite(true);
    // Paths this layer wrote, which its own whiteouts leave alone: a
    // whiteout hides only what the layers below it put there.
    let mut written = HashSet::new();
    for entry in archive.entries().map_err(Error::input)? {
        let mut entry = entry.map_err(Error::input)?;
        let path = relative(&entry.path().map_err(Error::input)?)?;
        let Some(name) = path.file_name().map(OsStr::as_bytes) else {
            continue;
        };
        let parent = path.parent().unwrap_or_else(|| Path::new(""));
        if name == OPAQUE {
            clear_directory(&target.join(parent), parent, &written)?;
            continue;
        }

        if let Some(hidden) = name.strip_prefix(WHITEOUT) {
            let hidden = parent.join(OsStr::from_bytes(hidden));
            if !written.contains(&hidden) {
                remove_root(&target.join(&hidden))?;
            }

            continue;
        }

        let kind = entry.header().entry_type();
        if matches!(kind, EntryType::Char | EntryType::Block) {
            continue;
        }

        let destination = target.join(&path);
        replace_conflict(&destination, kind == EntryType::Directory)?;
        entry.unpack_in(target).map_err(Error::input)?;
        written.insert(path);
    }
    Ok(())
}

// Removes a root that `apply_layer` wrote. An image may hold directories its
// owner cannot write, so each directory is opened up before it is emptied.
pub fn remove_root(path: &Path) -> io::Result<()> {
    let Some(metadata) = fs::symlink_metadata(path).ignore_not_found()? else {
        return Ok(());
    };
    if !metadata.is_dir() {
        return fs::remove_file(path);
    }

    allow_writes(path)?;
    for entry in fs::read_dir(path)? {
        remove_root(&entry?.path())?;
    }
    fs::remove_dir(path)
}

fn allow_writes(directory: &Path) -> io::Result<()> {
    let mut permissions = fs::metadata(directory)?.permissions();
    if permissions.mode() & 0o700 != 0o700 {
        permissions.set_mode(permissions.mode() | 0o700);
        fs::set_permissions(directory, permissions)?;
    }
    Ok(())
}

fn relative(path: &Path) -> Result<PathBuf> {
    let mut relative = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => relative.push(part),
            Component::CurDir | Component::RootDir => {}
            Component::ParentDir | Component::Prefix(_) => {
                return Err(Error::invalid("a layer path leaves the image root"));
            }
        }
    }
    Ok(relative)
}

// An entry replaces whatever lower layers left at its path, except that a
// directory merges with a directory.
fn replace_conflict(destination: &Path, directory: bool) -> Result<()> {
    match fs::symlink_metadata(destination).ignore_not_found()? {
        Some(existing) if existing.is_dir() && directory => Ok(()),
        Some(_) => Ok(remove_root(destination)?),
        None => Ok(()),
    }
}

fn clear_directory(directory: &Path, relative: &Path, written: &HashSet<PathBuf>) -> Result<()> {
    let Some(entries) = fs::read_dir(directory).ignore_not_found()? else {
        return Ok(());
    };
    for entry in entries {
        let entry = entry?;
        if !written.contains(&relative.join(entry.file_name())) {
            remove_root(&entry.path())?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
