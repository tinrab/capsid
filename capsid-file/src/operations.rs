use std::{
    borrow::Cow,
    ffi::{CStr, CString},
    fs::File,
    os::{
        fd::{AsFd, OwnedFd},
        unix::fs::FileExt,
    },
};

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
    filesystem::{cstring, open_in_root, selection},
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

pub fn stat(root: &Root, path: &str, follow: bool) -> Result<Entry> {
    if follow {
        let file = locate(root, path)?;
        let stat = fs::fstat(&file)?;
        let name = path
            .rsplit('/')
            .find(|part| !part.is_empty())
            .unwrap_or("/");
        return Ok(entry(&cstring(name.as_bytes())?, &stat, None));
    }

    let (parent, name) = parent(root, path)?;
    let stat = fs::statat(&parent, &name, AtFlags::SYMLINK_NOFOLLOW)
        .map_err(|error| failed(error, path))?;
    let target = link_target(&parent, &name, &stat)?;
    Ok(entry(&name, &stat, target))
}

// One page of the directory's entries in name order, after `after`, and the
// name to continue after when more follow.
pub fn list(root: &Root, path: &str, after: Option<&str>) -> Result<(Vec<Entry>, Option<String>)> {
    let directory = open(root, path, OFlags::RDONLY | OFlags::DIRECTORY, 0)?;
    let mut names = Vec::new();
    for item in fs::Dir::read_from(&directory)? {
        let item = item?;
        let name = item.file_name();
        if matches!(name.to_bytes(), b"." | b"..") {
            continue;
        }

        if after.is_some_and(|after| name.to_bytes() <= after.as_bytes()) {
            continue;
        }

        if names.len() == MAX_LISTED {
            return Err(Error::failure(
                Category::Unsupported,
                format!("{path} holds more than {MAX_LISTED} entries"),
            ));
        }

        names.push(name.to_owned());
    }

    names.sort_unstable();
    let mut entries = Vec::new();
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
            let next = entries.last().map(|last: &Entry| last.name.clone());
            return Ok((entries, next));
        }

        entries.push(entry);
    }
    Ok((entries, None))
}

// Up to `length` bytes from `offset`, and whether the file ends with them.
pub fn read(root: &Root, path: &str, offset: u64, length: u64) -> Result<(Vec<u8>, bool)> {
    let file = File::from(open(root, path, OFlags::RDONLY, 0)?);
    let size = file.metadata()?.len();
    let wanted = usize::try_from(length.min(size.saturating_sub(offset)))
        .map_err(|error| Error::invalid("a read is too long").with_source(error))?;
    let mut data = vec![0; wanted];
    let mut done = 0;
    while done < data.len() {
        let count = file.read_at(&mut data[done..], offset + len_u64(done))?;
        if count == 0 {
            break;
        }

        done += count;
    }

    data.truncate(done);
    Ok((data, offset + len_u64(done) >= size))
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

    let existed = create && stat(root, path, false).is_ok();
    let file = File::from(open(root, path, flags, mode)?);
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

// Makes the directory as `owner`, and with `parents` every missing one above
// it; a directory that is there already is fine with `parents`.
pub fn mkdir(root: &Root, path: &str, parents: bool, owner: Option<Owner>) -> Result<()> {
    if !parents {
        let (parent, name) = parent(root, path)?;
        return make_directory(&parent, &name, owner, path, false);
    }

    let relative = selection(path.as_bytes())?;
    let mut current = root.selected_directory(b"")?;
    for component in relative
        .split(|byte| *byte == b'/')
        .filter(|part| !part.is_empty())
    {
        make_directory(&current, &cstring(component)?, owner, path, true)?;
        current = current
            .selected_directory(component)
            .map_err(|error| located(error, path))?;
    }
    Ok(())
}

// Makes one directory as `owner`; `existing_ok` accepts one that is there.
fn make_directory(
    parent: &Root,
    name: &CString,
    owner: Option<Owner>,
    path: &str,
    existing_ok: bool,
) -> Result<()> {
    match fs::mkdirat(parent, name, Mode::from_raw_mode(DIRECTORY_MODE)) {
        Ok(()) => {
            if let Some(owner) = owner {
                owner.link(parent, name)?;
            }
            Ok(())
        }
        Err(Errno::EXIST) if existing_ok => Ok(()),
        Err(error) => Err(failed(error, path)),
    }
}

// Removes the file, symlink, or empty directory, or with `recursive` a
// directory and everything in it, never following a symlink. A path that is
// gone already is fine with `missing_ok`.
pub fn remove(root: &Root, path: &str, recursive: bool, missing_ok: bool) -> Result<()> {
    let (parent, name) = parent(root, path)?;
    let stat = match fs::statat(&parent, &name, AtFlags::SYMLINK_NOFOLLOW) {
        Err(Errno::NOENT) if missing_ok => return Ok(()),
        result => result.map_err(|error| failed(error, path))?,
    };
    if FileType::from_raw_mode(stat.st_mode) != FileType::Directory {
        return fs::unlinkat(&parent, &name, AtFlags::empty()).map_err(|error| failed(error, path));
    }

    if recursive {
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
    let mut names = Vec::new();
    for item in fs::Dir::read_from(directory)? {
        let item = item?;
        if !matches!(item.file_name().to_bytes(), b"." | b"..") {
            names.push(item.file_name().to_owned());
        }
    }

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
mod tests {
    use std::{fmt::Debug, fs as std_fs, os::unix::fs::symlink};

    use capsid_core::testing;

    use super::*;

    const CREATE: Opening = Opening {
        create: true,
        truncate: false,
        mode: None,
    };

    const TRUNCATE: Opening = Opening {
        create: false,
        truncate: true,
        mode: None,
    };

    fn category<T: Debug>(result: Result<T>) -> Category {
        match result {
            Ok(value) => panic!("the operation should fail, and gave {value:?}"),
            Err(error) => error.category(),
        }
    }

    #[test]
    fn test_files_are_written_read_and_listed_inside_the_root() -> testing::Result {
        let directory = tempfile::tempdir()?;
        let root = Root::open(directory.path())?;
        write(&root, "/notes.txt", 0, b"hello", CREATE, None)?;
        write(&root, "/notes.txt", 5, b" world", Opening::default(), None)?;
        // A retried write lands the same bytes again.
        write(&root, "/notes.txt", 5, b" world", Opening::default(), None)?;
        assert_eq!(
            read(&root, "/notes.txt", 0, 64)?,
            (b"hello world".to_vec(), true)
        );
        assert_eq!(read(&root, "/notes.txt", 6, 3)?, (b"wor".to_vec(), false));
        write(&root, "/notes.txt", 0, b"new", TRUNCATE, None)?;
        assert_eq!(read(&root, "/notes.txt", 0, 64)?.0, b"new");
        assert_eq!(
            category(write(&root, "/absent", 0, b"x", Opening::default(), None)),
            Category::NotFound
        );

        let stat = stat(&root, "/notes.txt", false)?;
        assert_eq!(
            (stat.name.as_str(), stat.kind, stat.size),
            ("notes.txt", Kind::File, 3)
        );
        mkdir(&root, "/a/b/c", true, None)?;
        mkdir(&root, "/a/b/c", true, None)?;
        assert_eq!(
            category(mkdir(&root, "/a", false, None)),
            Category::Conflict
        );
        let (entries, next) = list(&root, "/", None)?;
        let names: Vec<_> = entries.iter().map(|entry| entry.name.as_str()).collect();
        assert_eq!((names, next), (vec!["a", "notes.txt"], None));
        let (after, _) = list(&root, "/", Some("a"))?;
        assert_eq!(after.len(), 1);
        Ok(())
    }

    #[test]
    fn test_removes_and_renames_change_only_what_they_name() -> testing::Result {
        let directory = tempfile::tempdir()?;
        let root = Root::open(directory.path())?;
        mkdir(&root, "/tree/deep", true, None)?;
        write(&root, "/tree/deep/file", 0, b"x", CREATE, None)?;
        assert_eq!(
            category(remove(&root, "/tree", false, false)),
            Category::Conflict
        );
        rename(&root, "/tree/deep/file", "/moved")?;
        assert_eq!(read(&root, "/moved", 0, 8)?.0, b"x");
        remove(&root, "/tree", true, false)?;
        assert_eq!(category(stat(&root, "/tree", false)), Category::NotFound);
        assert_eq!(
            category(remove(&root, "/tree", false, false)),
            Category::NotFound
        );
        remove(&root, "/tree", false, true)?;
        Ok(())
    }

    #[test]
    fn test_symlinks_resolve_inside_the_root() -> testing::Result {
        let outside = tempfile::tempdir()?;
        std_fs::write(outside.path().join("secret"), b"outside")?;
        let directory = tempfile::tempdir()?;
        let root = Root::open(directory.path())?;
        symlink(
            outside.path().join("secret"),
            directory.path().join("escape"),
        )?;
        symlink(outside.path(), directory.path().join("away"))?;
        // The link's target names a path that doesn't exist inside the root.
        assert_eq!(category(read(&root, "/escape", 0, 64)), Category::NotFound);
        assert_eq!(stat(&root, "/escape", false)?.kind, Kind::Symlink);
        assert_ne!(
            category(write(&root, "/away/secret", 0, b"x", CREATE, None)),
            Category::Internal
        );
        // A recursive remove takes the link, never what it points to.
        remove(&root, "/away", true, false)?;
        assert_eq!(std_fs::read(outside.path().join("secret"))?, b"outside");
        Ok(())
    }

    #[test]
    fn test_a_set_changes_mode_size_and_times_through_links_inside_the_root() -> testing::Result {
        let directory = tempfile::tempdir()?;
        let root = Root::open(directory.path())?;
        let private = Opening {
            mode: Some(0o600),
            ..CREATE
        };
        write(&root, "/data", 0, b"0123456789", private, None)?;
        assert_eq!(stat(&root, "/data", false)?.mode & 0o777, 0o600);
        symlink("data", directory.path().join("link"))?;
        assert_eq!(stat(&root, "/link", false)?.kind, Kind::Symlink);
        let followed = stat(&root, "/link", true)?;
        assert_eq!(
            (followed.name.as_str(), followed.kind, followed.size),
            ("link", Kind::File, 10)
        );

        let times = Times {
            accessed_ms: 1_000,
            modified_ms: 1_700_000_000_500,
        };
        set(&root, "/link", Some(0o640), Some(4), Some(times))?;
        let changed = stat(&root, "/data", false)?;
        assert_eq!((changed.mode, changed.size), (0o640, 4));
        assert_eq!(changed.modified_ms, 1_700_000_000_500);
        set(&root, "/data", None, Some(8), None)?;
        assert_eq!(read(&root, "/data", 0, 64)?.0, b"0123\0\0\0\0");
        assert_eq!(
            category(set(&root, "/absent", Some(0o600), None, None)),
            Category::NotFound
        );
        Ok(())
    }
}
