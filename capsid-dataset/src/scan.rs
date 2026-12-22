use std::{
    collections::BTreeMap,
    fs::{self, File},
    io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use capsid_error::{Error, Result};
use capsid_model::{
    Validate as _,
    dataset::{Entry, MAX_ENTRIES, Manifest},
};
use capsid_protocol::{ContentDigest, HashingReader};
use rustix::fs::{Mode, OFlags, open};

pub(crate) const ANY_EXECUTE: u32 = 0o111;

// The files of a directory, and where each content was found.
pub struct Scanned {
    pub manifest: Manifest,

    pub sources: BTreeMap<ContentDigest, PathBuf>,
}

// Reads every file of `directory`. A link must lead to another file in it, and
// sockets and devices are refused. The files may have `most` bytes together,
// which is checked before they are read: one with holes takes no room until then.
pub fn scan(directory: &Path, most: u64) -> Result<Scanned> {
    let mut total: u64 = 0;
    let mut scanned = Scanned {
        manifest: Manifest::default(),
        sources: BTreeMap::new(),
    };
    let mut open = vec![(directory.to_owned(), String::new())];
    while let Some((path, prefix)) = open.pop() {
        for child in fs::read_dir(&path)? {
            let child = child?;
            let name = child.file_name().into_string().map_err(|name| {
                Error::invalid(format!("the file name {} is not UTF-8", name.display()))
            })?;
            let name = format!("{prefix}{name}");
            // ext4 makes it at the top of every disk.
            if name == "lost+found" {
                continue;
            }

            if scanned.manifest.entries.len() >= MAX_ENTRIES {
                return Err(Error::quota_exceeded(format!(
                    "a version of a dataset has at most {MAX_ENTRIES} files and directories"
                )));
            }

            let path = child.path();
            let kind = child.file_type()?;
            let entry = if kind.is_dir() {
                open.push((path, format!("{name}/")));
                Entry::Directory
            } else if kind.is_symlink() {
                let target = fs::read_link(&path)?.into_os_string().into_string();
                // no-slop-allow: no-discarded-error -- the error is the target itself, which the message is about
                let target = target
                    .map_err(|_| Error::invalid(format!("{name} links to a path not in UTF-8")))?;
                Entry::Link { target }
            } else if kind.is_file() {
                total = total.saturating_add(child.metadata()?.len());
                if total > most {
                    return Err(Error::quota_exceeded(format!(
                        "the files have more than {most} bytes together"
                    )));
                }

                let (digest, bytes, executable) = hash(&path)?;
                scanned.sources.entry(digest.clone()).or_insert(path);
                Entry::File {
                    digest,
                    bytes,
                    executable,
                }
            } else {
                return Err(Error::invalid(format!(
                    "{name} is neither a file, a directory, nor a link"
                )));
            };
            scanned.manifest.entries.insert(name, entry);
        }
    }

    scanned.manifest.validate()?;
    Ok(scanned)
}

fn hash(path: &Path) -> Result<(ContentDigest, u64, bool)> {
    let file = File::from(open(
        path,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    let executable = file.metadata()?.permissions().mode() & ANY_EXECUTE != 0;
    let mut reader = HashingReader::new(file);
    io::copy(&mut reader, &mut io::sink())?;
    Ok((reader.digest(), reader.length(), executable))
}
