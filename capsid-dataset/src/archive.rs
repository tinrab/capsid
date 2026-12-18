use std::{
    fs::{self, File},
    io::{self, Read},
};

use capsid_core::{IgnoreNotFound, files};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    ProjectId, RequestId, Validate as _,
    dataset::{Entry, MAX_ENTRIES, Manifest},
};
use capsid_protocol::{ContentDigest, HashingWriter};
use tar::EntryType;

use crate::{
    Key,
    files::{object, publish, store_manifest},
};

const ANY_EXECUTE: u32 = 0o111;

// Stores the files of a tar that a guest sent as a version of `project`, and
// returns its key. The guest wrote the tar, so only directories, regular
// files, and links are taken, the manifest's checks decide which names and
// link targets may stand, and the host writes nothing but the files' contents
// under their digests. The files may have `most` bytes together.
pub fn read_tree(root: &StateRoot, project: ProjectId, tar: impl Read, most: u64) -> Result<Key> {
    let objects = root.datasets_of(project).objects();
    files::private_directory(&objects)?;
    let mut manifest = Manifest::default();
    let mut total: u64 = 0;
    let mut archive = tar::Archive::new(tar);
    for entry in archive.entries()? {
        let mut entry = entry?;
        if manifest.entries.len() >= MAX_ENTRIES {
            return Err(Error::quota_exceeded(format!(
                "a version of a dataset has at most {MAX_ENTRIES} files and directories"
            )));
        }

        // no-slop-allow: no-discarded-error -- the bytes are the name, which the message is about
        let name = String::from_utf8(entry.path_bytes().into_owned())
            .map_err(|_| Error::invalid("a file name in the new version is not UTF-8"))?;
        let name = name
            .trim_end_matches('/')
            .trim_start_matches("./")
            .to_owned();
        if name.is_empty() || name == "." {
            continue;
        }

        let kind = entry.header().entry_type();
        let recorded = match kind {
            EntryType::Directory => Entry::Directory,
            EntryType::Symlink => {
                let target = entry
                    .link_name_bytes()
                    .ok_or_else(|| Error::invalid(format!("{name} links to nothing")))?;
                // no-slop-allow: no-discarded-error -- the bytes are the target, which the message is about
                Entry::Link {
                    target: String::from_utf8(target.into_owned()).map_err(|_| {
                        Error::invalid(format!("{name} links to a path not in UTF-8"))
                    })?,
                }
            }
            EntryType::Regular => {
                let bytes = entry.header().size()?;
                total = total.saturating_add(bytes);
                if total > most {
                    return Err(Error::quota_exceeded(format!(
                        "the files have more than {most} bytes together"
                    )));
                }

                let executable = entry.header().mode()? & ANY_EXECUTE != 0;
                let digest = keep_file(root, project, &mut entry)?;
                Entry::File {
                    digest,
                    bytes,
                    executable,
                }
            }
            _ => {
                return Err(Error::invalid(format!(
                    "{name} is neither a file, a directory, nor a link"
                )));
            }
        };
        if manifest.entries.insert(name.clone(), recorded).is_some() {
            return Err(Error::invalid(format!(
                "{name} is in the new version twice"
            )));
        }
    }

    manifest.validate()?;
    store_manifest(root, project, &manifest)
}

// Writes one file's contents under its digest, unless that content is stored
// already.
fn keep_file(
    root: &StateRoot,
    project: ProjectId,
    content: &mut impl Read,
) -> Result<ContentDigest> {
    let objects = root.datasets_of(project).objects();
    // Several outputs may hold the same content at once.
    let staging = objects.join(format!("{}.receiving", RequestId::new()));
    let written = (|| {
        let mut writer = HashingWriter::new(File::create(&staging)?);
        io::copy(content, &mut writer)?;
        let digest = writer.digest();
        writer.into_inner().sync_all()?;
        Ok::<_, Error>(digest)
    })();
    let digest = match written {
        Ok(digest) => digest,
        Err(error) => {
            fs::remove_file(&staging).ignore_not_found()?;
            return Err(error);
        }
    };
    let stored = object(root, project, &digest);
    if stored.is_file() {
        fs::remove_file(&staging)?;
    } else {
        publish(&staging, &stored)?;
    }
    Ok(digest)
}
