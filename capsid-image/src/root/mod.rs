use std::{
    collections::HashSet,
    ffi::OsStr,
    fs::{self, File},
    io::{self, Read},
    os::unix::{ffi::OsStrExt, fs::PermissionsExt},
    path::{Component, Path, PathBuf},
};

use flate2::read::MultiGzDecoder;
use tar::{Archive, EntryType};

use crate::{Error, Result, error::invalid, selection::LayerEncoding};

const WHITEOUT: &[u8] = b".wh.";

const OPAQUE: &[u8] = b".wh..wh..opq";

// One verified layer blob of an image, opened before the caller confines
// itself to the root it unpacks into.
pub struct LayerFile {
    pub file: File,

    pub encoding: LayerEncoding,
}

// Applies one OCI layer to the root at `target`, on top of the layers before
// it. The caller confines the process to `target` first, as the host runtime
// does with a chroot inside a user namespace, so no link in the layer can
// reach outside it. Owners are not kept: everything belongs to the process.
// Set-ID bits are dropped by `tar`, and device nodes are skipped, since an
// unprivileged namespace cannot make them.
pub fn apply_layer(layer: LayerFile, target: &Path) -> Result<()> {
    let reader: Box<dyn Read> = match layer.encoding {
        LayerEncoding::Tar => Box::new(layer.file),
        LayerEncoding::Gzip => Box::new(MultiGzDecoder::new(layer.file)),
    };
    let mut archive = Archive::new(reader);
    archive.set_preserve_ownerships(false);
    archive.set_preserve_permissions(false);
    archive.set_preserve_mtime(true);
    archive.set_unpack_xattrs(false);
    archive.set_overwrite(true);
    // Paths this layer wrote, which its own whiteouts leave alone: a
    // whiteout hides only what the layers below it put there.
    let mut written = HashSet::new();
    for entry in archive.entries().map_err(input)? {
        let mut entry = entry.map_err(input)?;
        let path = relative(&entry.path().map_err(input)?)?;
        let Some(name) = path.file_name().map(OsStr::as_bytes) else {
            continue;
        };
        let parent = path.parent().unwrap_or(Path::new(""));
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
        entry.unpack_in(target).map_err(input)?;
        written.insert(path);
    }
    Ok(())
}

// Removes a root that `apply_layer` wrote. An image may hold directories its
// owner cannot write, so each directory is opened up before it is emptied.
pub fn remove_root(path: &Path) -> io::Result<()> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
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
                return Err(invalid("a layer path leaves the image root"));
            }
        }
    }
    Ok(relative)
}

// An entry replaces whatever lower layers left at its path, except that a
// directory merges with a directory.
fn replace_conflict(destination: &Path, directory: bool) -> Result<()> {
    match fs::symlink_metadata(destination) {
        Ok(existing) if existing.is_dir() && directory => Ok(()),
        Ok(_) => Ok(remove_root(destination)?),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn clear_directory(directory: &Path, relative: &Path, written: &HashSet<PathBuf>) -> Result<()> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    for entry in entries {
        let entry = entry?;
        if !written.contains(&relative.join(entry.file_name())) {
            remove_root(&entry.path())?;
        }
    }
    Ok(())
}

fn input(error: io::Error) -> Error {
    Error::Archive(error)
}

#[cfg(test)]
mod tests;
