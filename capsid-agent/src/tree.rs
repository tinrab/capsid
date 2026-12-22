use std::{
    ffi::OsStr,
    fs::File,
    io::{self, Write},
    os::{fd::OwnedFd, unix::ffi::OsStrExt},
};

use capsid_guest::{Error, Result};
use rustix::fs::{AtFlags, Dir, FileType, Mode, OFlags, openat, readlinkat, statat};
use tar::{EntryType, Header};

use crate::platform;

const MAX_DEPTH: usize = 256;

const ANY_EXECUTE: u32 = 0o111;

const DIRECTORY_MODE: u32 = 0o755;

const LINK_MODE: u32 = 0o777;

const FILE_MODE: u32 = 0o644;

const EXECUTABLE_MODE: u32 = 0o755;

const NO_FOLLOW: OFlags = OFlags::RDONLY
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC)
    .union(OFlags::NOCTTY);

// Writes the directory at `path` in the application's root as a tar of its
// directories, files, and links, in name order, with no owners or times, for
// a new version of a dataset. Every name is opened without following a link,
// so the tar holds only what lies under `path`; a link stays a link, and
// anything else is refused. The files may have `limit` bytes together.
// Returns the number of entries.
pub(crate) fn write(path: &[u8], out: impl Write, limit: u64) -> Result<usize> {
    let mut directory = OwnedFd::from(File::open(platform::application_root())?);
    for component in path
        .split(|byte| *byte == b'/')
        .filter(|part| !part.is_empty())
    {
        directory = open_directory(&directory, component)?;
    }

    let mut tree = Tree {
        builder: tar::Builder::new(out),
        limit,
        written: 0,
        entries: 0,
    };
    tree.directory(&directory, "", 0)?;
    tree.builder.into_inner()?.flush()?;
    Ok(tree.entries)
}

fn open_directory(parent: &OwnedFd, name: &[u8]) -> Result<OwnedFd> {
    Ok(openat(
        parent,
        OsStr::from_bytes(name),
        NO_FOLLOW | OFlags::DIRECTORY,
        Mode::empty(),
    )?)
}

struct Tree<W: Write> {
    builder: tar::Builder<W>,

    limit: u64,

    written: u64,

    entries: usize,
}

impl<W: Write> Tree<W> {
    fn directory(&mut self, directory: &OwnedFd, prefix: &str, depth: usize) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(Error::invalid("the directory is nested too deeply"));
        }

        let mut names = Vec::new();
        for entry in Dir::read_from(directory)? {
            let name = entry?.file_name().to_bytes().to_vec();
            if name != b"." && name != b".." {
                names.push(name);
            }
        }

        names.sort();
        for name in names {
            // no-slop-allow: no-discarded-error -- the bytes are the name, which the message is about
            let text = String::from_utf8(name.clone())
                .map_err(|_| Error::invalid("a file name in the new version is not UTF-8"))?;
            let path = format!("{prefix}{text}");
            let stat = statat(directory, name.as_slice(), AtFlags::SYMLINK_NOFOLLOW)?;
            let mut header = Header::new_gnu();
            header.set_uid(0);
            header.set_gid(0);
            header.set_mtime(0);
            header.set_size(0);
            self.entries += 1;
            match FileType::from_raw_mode(stat.st_mode) {
                FileType::Directory => {
                    header.set_entry_type(EntryType::Directory);
                    header.set_mode(DIRECTORY_MODE);
                    self.builder.append_data(&mut header, &path, io::empty())?;
                    let child = open_directory(directory, &name)?;
                    self.directory(&child, &format!("{path}/"), depth + 1)?;
                }
                FileType::Symlink => {
                    let target = readlinkat(directory, name.as_slice(), Vec::new())?;
                    header.set_entry_type(EntryType::Symlink);
                    header.set_mode(LINK_MODE);
                    self.builder.append_link(
                        &mut header,
                        &path,
                        OsStr::from_bytes(target.as_bytes()),
                    )?;
                }
                FileType::RegularFile => {
                    let file = File::from(openat(
                        directory,
                        name.as_slice(),
                        NO_FOLLOW,
                        Mode::empty(),
                    )?);
                    let bytes = file.metadata()?.len();
                    self.written = self.written.saturating_add(bytes);
                    if self.written > self.limit {
                        return Err(Error::quota_exceeded(format!(
                            "the new version has more than {} bytes",
                            self.limit
                        )));
                    }

                    header.set_entry_type(EntryType::Regular);
                    header.set_mode(if stat.st_mode & ANY_EXECUTE != 0 {
                        EXECUTABLE_MODE
                    } else {
                        FILE_MODE
                    });
                    header.set_size(bytes);
                    self.builder
                        .append_data(&mut header, &path, io::Read::take(file, bytes))?;
                }
                _ => {
                    return Err(Error::invalid(format!(
                        "{path} is neither a file, a directory, nor a link"
                    )));
                }
            }
        }
        Ok(())
    }
}
