use std::{
    borrow::Cow,
    ffi::{CStr, CString},
    fs::File,
    os::{
        fd::{AsFd, OwnedFd},
        unix::fs::FileExt,
    },
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use capsid_core::{
    Category, len_u64,
    units::{SECOND_MS, SECOND_NANOS},
};
use capsid_protocol::fs::{Entry, Kind, MAX_PAGE_BYTES, Times};
use rustix::{
    fs::{self, AtFlags, FileType, Mode, OFlags},
    io::Errno,
};

use crate::{
    Error, Owner, Result, Root,
    conversion::to_usize,
    filesystem::{cstring, listed, open_in_root, selection},
};

const FILE_MODE: u32 = 0o644;

const DIRECTORY_MODE: u32 = 0o755;

// The most names a listing sorts, so a huge directory fails instead of
// filling the guest agent's memory.
const MAX_LISTED: usize = 1 << 20;

// Each operation takes a path that `fs::Operation::validate` accepted, and
// resolves it inside `root`: symlinks are followed only within it, as if it
// were `/`. The final name of a remove or a rename is never followed, nor
// that of a stat without `follow`.

// What the path leads to, through a final symlink.
pub fn stat(root: &Root, path: &str) -> Result<Entry> {
    let file = locate(root, path)?;
    let stat = fs::fstat(&file)?;
    let name = path
        .rsplit('/')
        .find(|part| !part.is_empty())
        .unwrap_or("/");
    Ok(entry(&cstring(name.as_bytes())?, &stat, None))
}

// What the path names, which may be a symlink.
pub fn lstat(root: &Root, path: &str) -> Result<Entry> {
    let (parent, name) = parent(root, path)?;
    let stat = fs::statat(&parent, &name, AtFlags::SYMLINK_NOFOLLOW)
        .map_err(|error| failed(error, path))?;
    let target = link_target(&parent, &name, &stat)?;
    Ok(entry(&name, &stat, target))
}

#[derive(Debug, PartialEq, Eq)]
pub struct Page {
    pub entries: Vec<Entry>,

    // What lists the next page, when more entries follow.
    pub next: Option<String>,
}

// One page of the directory's entries in name order, from the start or from
// the `next` of the page before, which is a name in base64, since a name need
// not be UTF-8.
pub fn list(root: &Root, path: &str, after: Option<&str>) -> Result<Page> {
    let after = after
        .map(|after| STANDARD.decode(after))
        .transpose()
        .map_err(|error| {
            Error::invalid("a listing continues after the `next` of a page").with_source(error)
        })?;
    let directory = open(root, path, OFlags::RDONLY | OFlags::DIRECTORY, 0)?;
    let mut names = Vec::new();
    for name in listed(&directory)? {
        let name = name?;
        if after
            .as_ref()
            .is_some_and(|after| name.to_bytes() <= after.as_slice())
        {
            continue;
        }

        if names.len() == MAX_LISTED {
            return Err(Error::unsupported(format!(
                "{path} holds more than {MAX_LISTED} entries"
            )));
        }

        names.push(name);
    }

    names.sort_unstable();
    let mut entries = Vec::new();
    let mut last: Option<CString> = None;
    let mut bytes = 0;
    for name in names {
        let stat = match fs::statat(&directory, &name, AtFlags::SYMLINK_NOFOLLOW) {
            // Removed since it was listed.
            Err(Errno::NOENT) => continue,
            result => result?,
        };
        let entry = entry(&name, &stat, link_target(&directory, &name, &stat)?);
        bytes += serde_json::to_vec(&entry)?.len() + 1;
        if bytes > MAX_PAGE_BYTES {
            let next = last.map(|name| STANDARD.encode(name.to_bytes()));
            return Ok(Page { entries, next });
        }

        entries.push(entry);
        last = Some(name);
    }
    Ok(Page {
        entries,
        next: None,
    })
}

#[derive(Debug, PartialEq, Eq)]
pub struct Part {
    pub bytes: Vec<u8>,

    // Whether the file ends with them.
    pub end: bool,
}

// Up to `length` bytes from `offset`.
pub fn read(root: &Root, path: &str, offset: u64, length: u64) -> Result<Part> {
    let file = open_regular(root, path, OFlags::RDONLY, 0)?;
    let size = file.metadata()?.len();
    let wanted = length.min(size.saturating_sub(offset));
    let mut data = vec![0; to_usize(wanted, "read length")?];
    let mut done = 0;
    while done < data.len() {
        let count = file.read_at(&mut data[done..], offset + len_u64(done))?;
        if count == 0 {
            break;
        }

        done += count;
    }

    data.truncate(done);
    Ok(Part {
        bytes: data,
        end: offset + len_u64(done) >= size,
    })
}

// How a write opens its file.
#[derive(Debug, Clone, Copy, Default)]
pub struct Opening {
    // Makes the file when it is missing, with `mode` or 0644.
    pub create: bool,

    // Cuts the file to nothing first.
    pub truncate: bool,

    pub mode: Option<u32>,
}

// Writes `data` at `offset`, making the file as `owner` when `opening`
// allows it.
pub fn write(
    root: &Root,
    path: &str,
    offset: u64,
    data: &[u8],
    opening: Opening,
    owner: Option<Owner>,
) -> Result<()> {
    let Opening {
        create,
        truncate,
        mode,
    } = opening;
    let mut flags = OFlags::WRONLY;
    // openat2 takes a mode only with `O_CREAT`.
    let mode = if create {
        flags |= OFlags::CREATE;
        mode.unwrap_or(FILE_MODE)
    } else {
        0
    };

    if truncate {
        flags |= OFlags::TRUNC;
    }

    let existed = create && lstat(root, path).is_ok();
    let file = open_regular(root, path, flags, mode)?;
    if create
        && !existed
        && let Some(owner) = owner
    {
        owner.apply(&file)?;
    }

    file.write_all_at(data, offset)?;
    Ok(())
}

// Changes what is given of the file's permission bits, size, and times.
pub fn set(
    root: &Root,
    path: &str,
    mode: Option<u32>,
    size: Option<u64>,
    times: Option<Times>,
) -> Result<()> {
    if let Some(size) = size {
        let file = open(root, path, OFlags::WRONLY | OFlags::NONBLOCK, 0)?;
        fs::ftruncate(&file, size).map_err(|error| failed(error, path))?;
    }

    if mode.is_none() && times.is_none() {
        return Ok(());
    }

    // A directory opens only for reading; the owner of a file may change it
    // through a descriptor of either kind.
    let file = open(root, path, OFlags::RDONLY | OFlags::NONBLOCK, 0)?;
    if let Some(mode) = mode {
        fs::fchmod(&file, Mode::from_raw_mode(mode)).map_err(|error| failed(error, path))?;
    }

    if let Some(times) = times {
        let timestamps = fs::Timestamps {
            last_access: timespec(times.accessed_ms),
            last_modification: timespec(times.modified_ms),
        };
        fs::futimens(&file, &timestamps).map_err(|error| failed(error, path))?;
    }
    Ok(())
}

fn timespec(ms: i64) -> fs::Timespec {
    let second = SECOND_MS.cast_signed();
    fs::Timespec {
        tv_sec: ms.div_euclid(second),
        tv_nsec: ms.rem_euclid(second) * (SECOND_NANOS / SECOND_MS).cast_signed(),
    }
}

// Makes the directory as `owner`.
pub fn mkdir(root: &Root, path: &str, owner: Option<Owner>) -> Result<()> {
    let (parent, name) = parent(root, path)?;
    fs::mkdirat(&parent, &name, Mode::from_raw_mode(DIRECTORY_MODE))
        .map_err(|error| failed(error, path))?;
    own(&parent, &name, owner)
}

// Makes the directory and every missing one above it as `owner`; those that
// are there already are fine.
pub fn mkdir_all(root: &Root, path: &str, owner: Option<Owner>) -> Result<()> {
    let relative = selection(path.as_bytes())?;
    let mut current = root.selected_directory(b"")?;
    for component in relative
        .split(|byte| *byte == b'/')
        .filter(|part| !part.is_empty())
    {
        let name = cstring(component)?;
        match fs::mkdirat(&current, &name, Mode::from_raw_mode(DIRECTORY_MODE)) {
            Ok(()) => own(&current, &name, owner)?,
            Err(Errno::EXIST) => {}
            Err(error) => return Err(failed(error, path)),
        }

        current = current
            .selected_directory(component)
            .map_err(|error| located(error, path))?;
    }
    Ok(())
}

fn own(parent: &Root, name: &CString, owner: Option<Owner>) -> Result<()> {
    owner.map_or(Ok(()), |owner| owner.link(parent, name))
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Removal {
    // Removes a directory with everything in it, never following a symlink.
    pub recursive: bool,

    // A path that is gone already is fine.
    pub missing_ok: bool,
}

// Removes the file, symlink, or directory.
pub fn remove(root: &Root, path: &str, removal: Removal) -> Result<()> {
    let (parent, name) = parent(root, path)?;
    let stat = match fs::statat(&parent, &name, AtFlags::SYMLINK_NOFOLLOW) {
        Err(Errno::NOENT) if removal.missing_ok => return Ok(()),
        result => result.map_err(|error| failed(error, path))?,
    };
    if FileType::from_raw_mode(stat.st_mode) != FileType::Directory {
        return fs::unlinkat(&parent, &name, AtFlags::empty()).map_err(|error| failed(error, path));
    }

    if removal.recursive {
        parent
            .pin_directory(&name)
            .and_then(|directory| empty_directory(&directory))
            .map_err(|error| located(error, path))?;
    }

    fs::unlinkat(&parent, &name, AtFlags::REMOVEDIR).map_err(|error| match error {
        Errno::NOTEMPTY => Error::conflict(format!(
            "{path} is a directory that isn't empty; remove it recursively"
        )),
        error => failed(error, path),
    })
}

fn empty_directory(directory: &Root) -> Result<()> {
    let names: Vec<CString> = listed(directory)?.collect::<Result<_>>()?;
    for name in names {
        let stat = match fs::statat(directory, &name, AtFlags::SYMLINK_NOFOLLOW) {
            Err(Errno::NOENT) => continue,
            result => result?,
        };
        if FileType::from_raw_mode(stat.st_mode) == FileType::Directory {
            empty_directory(&directory.pin_directory(&name)?)?;
            fs::unlinkat(directory, &name, AtFlags::REMOVEDIR)?;
        } else {
            fs::unlinkat(directory, &name, AtFlags::empty())?;
        }
    }
    Ok(())
}

// Renames `from` to `to`, replacing a file there.
pub fn rename(root: &Root, from: &str, to: &str) -> Result<()> {
    let (source, source_name) = parent(root, from)?;
    let (target, target_name) = parent(root, to)?;
    fs::renameat(&source, &source_name, &target, &target_name).map_err(|error| failed(error, from))
}

// The directory that holds `path`, resolved inside the root, and its final name.
fn parent(root: &Root, path: &str) -> Result<(Root, CString)> {
    root.parent(path.as_bytes())
        .map_err(|error| located(error, path))
}

fn open(root: &Root, path: &str, flags: OFlags, mode: u32) -> Result<OwnedFd> {
    open_flags(root, path, flags | OFlags::CLOEXEC | OFlags::NOCTTY, mode)
}

// Doesn't wait for the other end of a FIFO, which may never open it.
fn open_regular(root: &Root, path: &str, flags: OFlags, mode: u32) -> Result<File> {
    let file = open(root, path, flags | OFlags::NONBLOCK, mode)?;
    match FileType::from_raw_mode(fs::fstat(&file)?.st_mode) {
        FileType::RegularFile => Ok(File::from(file)),
        FileType::Directory => Err(failed(Errno::ISDIR, path)),
        _ => Err(failed(Errno::NXIO, path)),
    }
}

// A descriptor that only names the file, for a stat; openat2 takes no other
// flag beside `O_PATH`.
fn locate(root: &Root, path: &str) -> Result<OwnedFd> {
    open_flags(root, path, OFlags::PATH | OFlags::CLOEXEC, 0)
}

fn open_flags(root: &Root, path: &str, flags: OFlags, mode: u32) -> Result<OwnedFd> {
    let relative = selection(path.as_bytes())?;
    let relative = if relative.is_empty() {
        b".".to_vec()
    } else {
        relative
    };
    open_in_root(
        &root.fd,
        &cstring(&relative)?,
        flags,
        Mode::from_raw_mode(mode),
    )
    .map_err(|error| located(error, path))
}

// Where `name` points when it is a symlink.
fn link_target(parent: impl AsFd, name: &CStr, stat: &fs::Stat) -> Result<Option<String>> {
    if FileType::from_raw_mode(stat.st_mode) != FileType::Symlink {
        return Ok(None);
    }

    let target = fs::readlinkat(parent, name, Vec::new())?;
    Ok(Some(
        String::from_utf8_lossy(target.to_bytes()).into_owned(),
    ))
}

fn entry(name: &CStr, stat: &fs::Stat, target: Option<String>) -> Entry {
    let kind = match FileType::from_raw_mode(stat.st_mode) {
        FileType::RegularFile => Kind::File,
        FileType::Directory => Kind::Directory,
        FileType::Symlink => Kind::Symlink,
        _ => Kind::Other,
    };
    let text = String::from_utf8_lossy(name.to_bytes());
    Entry {
        lossy: matches!(text, Cow::Owned(_)),
        name: text.into_owned(),
        kind,
        size: u64::try_from(stat.st_size).unwrap_or_default(),
        mode: stat.st_mode & 0o7777,
        uid: stat.st_uid,
        gid: stat.st_gid,
        modified_ms: modified_ms(stat),
        target,
    }
}

fn modified_ms(stat: &fs::Stat) -> i64 {
    stat.st_mtime
        .saturating_mul(SECOND_MS.cast_signed())
        .saturating_add(stat.st_mtime_nsec.cast_signed() / (SECOND_NANOS / SECOND_MS).cast_signed())
}

// A failed system call while working on `path`, as `failed` names it.
fn located(error: Error, path: &str) -> Error {
    match error {
        Error::Io(io) => io.raw_os_error().map_or_else(
            || Error::Io(io),
            |code| failed(Errno::from_raw_os_error(code), path),
        ),
        error => error,
    }
}

// A failed call on `path`, with the category and words an agent can act on.
fn failed(error: Errno, path: &str) -> Error {
    let (category, what) = match error {
        Errno::NOENT => (Category::NotFound, "doesn't exist"),
        Errno::EXIST => (Category::Conflict, "exists already"),
        Errno::NOTDIR => (Category::InvalidInput, "has a part that isn't a directory"),
        Errno::ISDIR => (Category::InvalidInput, "is a directory"),
        // The errno of a FIFO that nobody reads, and of a socket.
        Errno::NXIO => (Category::InvalidInput, "isn't a regular file"),
        Errno::NOTEMPTY => (Category::Conflict, "is a directory that isn't empty"),
        Errno::ACCESS | Errno::PERM => (Category::PermissionDenied, "can't be changed"),
        Errno::ROFS => (Category::PermissionDenied, "is on a read-only filesystem"),
        Errno::NOSPC | Errno::DQUOT => (Category::StorageFull, "doesn't fit on its disk"),
        Errno::LOOP => (Category::InvalidInput, "has too many symlinks"),
        Errno::XDEV => (Category::InvalidInput, "leaves the sandbox's filesystem"),
        error => return Error::Io(error.into()),
    };
    Error::failure(category, format!("{path} {what}"))
}

#[cfg(test)]
mod tests;
