use std::{
    ffi::{CStr, CString},
    fs::File,
    io,
    os::fd::OwnedFd,
    path::Path,
};

use rustix::{
    fs::{self, AtFlags, Mode, OFlags, ResolveFlags},
    io::Errno,
};

use crate::{MAX_PATH, component, invalid};

/// A pinned directory used as a filesystem boundary. Peer data never selects
/// its host path; the invoking client or trusted guest boot code opens it.
#[derive(Debug)]
pub struct Root {
    pub(crate) fd: OwnedFd,
}

impl std::os::fd::AsFd for Root {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

impl std::os::fd::AsRawFd for Root {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        std::os::fd::AsRawFd::as_raw_fd(&self.fd)
    }
}

impl Root {
    /// Open a caller-selected existing directory, without following its final link.
    pub fn open(path: &Path) -> io::Result<Self> {
        Ok(Self {
            fd: fs::open(
                path,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
                Mode::empty(),
            )?,
        })
    }

    pub(crate) fn duplicate(&self) -> io::Result<Self> {
        Ok(Self {
            fd: self.fd.try_clone()?,
        })
    }

    pub(crate) fn selected_directory(&self, path: &[u8]) -> io::Result<Self> {
        let path = if path.is_empty() { &b"."[..] } else { path };
        Ok(Self {
            fd: open_in_root(
                &self.fd,
                &cstring(path)?,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NONBLOCK,
            )?,
        })
    }

    /// The user-selected destination can itself be a mount. Pin its final
    /// directory without following a link; only received descendants reject
    /// mount crossings. Callers pass one already validated leaf component.
    pub(crate) fn pin_directory(&self, name: &CStr) -> io::Result<Self> {
        Ok(Self {
            fd: fs::openat(
                &self.fd,
                name,
                OFlags::RDONLY
                    | OFlags::DIRECTORY
                    | OFlags::CLOEXEC
                    | OFlags::NONBLOCK
                    | OFlags::NOFOLLOW,
                Mode::empty(),
            )?,
        })
    }

    /// Resolve a selected path's parent inside this root. Ordinary absolute
    /// symlinks are root-relative; kernel magic links cannot cross the boundary.
    pub(crate) fn parent(&self, path: &[u8]) -> io::Result<(Self, CString)> {
        let path = selection(path)?;
        if path.is_empty() {
            return Ok((self.duplicate()?, c".".to_owned()));
        }
        let split = path.iter().rposition(|byte| *byte == b'/');
        let (parent, name) = split.map_or((&b"."[..], path.as_slice()), |index| {
            (&path[..index], &path[index + 1..])
        });
        let fd = open_in_root(
            &self.fd,
            &cstring(parent)?,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NONBLOCK,
        )?;
        Ok((Self { fd }, cstring(name)?))
    }

    /// Open a received descendant without following any symlink or crossing a
    /// mount. The selected destination itself may be a separately pinned mount.
    pub(crate) fn directory(&self, path: &[u8]) -> io::Result<Self> {
        let path = if path.is_empty() { &b"."[..] } else { path };
        let flags = OFlags::RDONLY
            | OFlags::DIRECTORY
            | OFlags::CLOEXEC
            | OFlags::NONBLOCK
            | OFlags::NOFOLLOW;
        let fd = match fs::openat2(
            &self.fd,
            cstring(path)?,
            flags,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_XDEV,
        ) {
            Err(Errno::NOSYS) => walk_beneath(&self.fd, path, flags)?,
            result => result?,
        };
        Ok(Self { fd })
    }

    pub(crate) fn stat(&self, name: &CString) -> io::Result<Option<fs::Stat>> {
        match fs::statat(&self.fd, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => Ok(Some(stat)),
            Err(Errno::NOENT) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }
}

/// Ownership applied to newly copied guest files. Client-side receivers leave
/// ownership unset so guest UIDs cannot select host credentials.
#[derive(Debug, Clone, Copy)]
pub struct Owner {
    uid: u32,
    gid: u32,
}

impl Owner {
    /// Construct real IDs, rejecting the fchown "leave unchanged" sentinel.
    pub fn create(uid: u32, gid: u32) -> io::Result<Self> {
        if uid == u32::MAX || gid == u32::MAX {
            return Err(invalid("invalid copy ownership"));
        }
        Ok(Self { uid, gid })
    }

    pub(crate) fn apply(self, file: &File) -> io::Result<()> {
        fs::fchown(
            file,
            Some(fs::Uid::from_raw(self.uid)),
            Some(fs::Gid::from_raw(self.gid)),
        )?;
        Ok(())
    }

    pub(crate) fn link(self, parent: &Root, name: &CString) -> io::Result<()> {
        fs::chownat(
            &parent.fd,
            name,
            Some(fs::Uid::from_raw(self.uid)),
            Some(fs::Gid::from_raw(self.gid)),
            AtFlags::SYMLINK_NOFOLLOW,
        )?;
        Ok(())
    }
}

/// Open `path` resolved inside `root`, as `openat2` with `RESOLVE_IN_ROOT`.
///
/// Workaround: gVisor does not implement `openat2`. When `root` is the
/// process's own root, ordinary resolution cannot leave it either, so plain
/// `openat` keeps the guarantee there; any other root keeps the error.
fn open_in_root(root: &OwnedFd, path: &CStr, flags: OFlags) -> io::Result<OwnedFd> {
    match fs::openat2(
        root,
        path,
        flags,
        Mode::empty(),
        ResolveFlags::IN_ROOT | ResolveFlags::NO_MAGICLINKS,
    ) {
        Err(Errno::NOSYS) if is_process_root(root)? => {
            Ok(fs::openat(root, path, flags, Mode::empty())?)
        }
        result => Ok(result?),
    }
}

fn is_process_root(directory: &OwnedFd) -> io::Result<bool> {
    let directory = fs::fstat(directory)?;
    let root = fs::stat("/")?;
    Ok(directory.st_dev == root.st_dev && directory.st_ino == root.st_ino)
}

/// The `RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_XDEV` lookup, one
/// component at a time, for kernels without `openat2` (gVisor): no `..`, no
/// symlink, and no change of device on the way.
fn walk_beneath(base: &OwnedFd, path: &[u8], flags: OFlags) -> io::Result<OwnedFd> {
    let device = fs::fstat(base)?.st_dev;
    let mut current = base.try_clone()?;
    for name in path
        .split(|byte| *byte == b'/')
        .filter(|name| !name.is_empty() && *name != b".")
    {
        if name == b".." {
            return Err(Errno::XDEV.into());
        }
        let next = fs::openat(&current, cstring(name)?, flags, Mode::empty())?;
        if fs::fstat(&next)?.st_dev != device {
            return Err(Errno::XDEV.into());
        }
        current = next;
    }
    Ok(current)
}

pub(crate) fn cstring(bytes: &[u8]) -> io::Result<CString> {
    CString::new(bytes).map_err(io::Error::other)
}

/// Reopen a descriptor already pinned and classified as a regular file. The
/// original pathname can change after lstat; reopening it could activate a
/// substituted device before a second metadata check rejects that substitution.
pub(crate) fn reopen_pinned(file: &OwnedFd) -> io::Result<File> {
    let number = std::os::fd::AsRawFd::as_raw_fd(file);
    Ok(File::from(fs::open(
        format!("/proc/self/fd/{number}"),
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY,
        Mode::empty(),
    )?))
}

pub(crate) fn selection(path: &[u8]) -> io::Result<Vec<u8>> {
    if path.len() > MAX_PATH || path.contains(&0) {
        return Err(invalid("invalid selected copy path"));
    }
    let mut result = Vec::new();
    for name in path.split(|byte| *byte == b'/') {
        if name.is_empty() || name == b"." {
            continue;
        }
        component(name)?;
        if !result.is_empty() {
            result.push(b'/');
        }
        result.extend_from_slice(name);
    }
    Ok(result)
}

pub(crate) fn names(directory: &Root) -> io::Result<Vec<Vec<u8>>> {
    let mut names = Vec::new();
    for entry in fs::Dir::read_from(&directory.fd)? {
        let entry = entry?;
        let name = entry.file_name().to_bytes();
        if matches!(name, b"." | b"..") {
            continue;
        }
        component(name)?;
        if names.len() == crate::MAX_ENTRIES {
            return Err(invalid("copy directory exceeds entry limit"));
        }
        names.push(name.to_vec());
    }
    names.sort_unstable();
    Ok(names)
}

/// One sibling publication. It never truncates the existing destination inode,
/// follows its link, or writes through an application-held hard link.
pub(crate) struct AtomicEntry {
    parent: Root,
    temporary: CString,
    file: Option<File>,
    published: bool,
}

impl AtomicEntry {
    pub fn file(parent: &Root) -> io::Result<Self> {
        let parent = parent.duplicate()?;
        let temporary = cstring(format!(".cell-copy-{}", uuid::Uuid::new_v4()).as_bytes())?;
        let file = File::from(fs::openat(
            &parent.fd,
            &temporary,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )?);
        Ok(Self {
            parent,
            temporary,
            file: Some(file),
            published: false,
        })
    }

    pub fn symlink(parent: &Root, target: &[u8]) -> io::Result<Self> {
        let parent = parent.duplicate()?;
        let temporary = cstring(format!(".cell-copy-{}", uuid::Uuid::new_v4()).as_bytes())?;
        fs::symlinkat(cstring(target)?, &parent.fd, &temporary)?;
        Ok(Self {
            parent,
            temporary,
            file: None,
            published: false,
        })
    }

    pub fn output(&mut self) -> io::Result<&mut File> {
        self.file
            .as_mut()
            .ok_or_else(|| invalid("not a regular-file publication"))
    }

    pub fn commit(mut self, name: &CString, owner: Option<Owner>, mode: u32) -> io::Result<()> {
        if let Some(file) = &self.file {
            if let Some(owner) = owner {
                owner.apply(file)?;
            }
            fs::fchmod(file, Mode::from_raw_mode(mode))?;
            fs::fsync(file)?;
        } else if let Some(owner) = owner {
            owner.link(&self.parent, &self.temporary)?;
        }
        fs::renameat(&self.parent.fd, &self.temporary, &self.parent.fd, name)?;
        self.published = true;
        fs::fsync(&self.parent.fd)?;
        Ok(())
    }
}

impl Drop for AtomicEntry {
    fn drop(&mut self) {
        if !self.published {
            let _ = fs::unlinkat(&self.parent.fd, &self.temporary, AtFlags::empty());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{io::Read, os::unix::fs::symlink};

    #[test]
    fn the_component_walk_refuses_symlinks_and_parent_components() -> io::Result<()> {
        let temporary = tempfile::tempdir()?;
        std::fs::create_dir_all(temporary.path().join("base/a/b"))?;
        std::fs::create_dir(temporary.path().join("outside"))?;
        symlink("../../outside", temporary.path().join("base/a/link"))?;
        let base = Root::open(&temporary.path().join("base"))?;
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
        let opened = walk_beneath(&base.fd, b"a//./b", flags)?;
        let expected = fs::stat(temporary.path().join("base/a/b"))?;
        assert_eq!(fs::fstat(&opened)?.st_ino, expected.st_ino);
        assert!(walk_beneath(&base.fd, b"a/link", flags).is_err());
        assert!(walk_beneath(&base.fd, b"a/../../outside", flags).is_err());
        Ok(())
    }

    #[test]
    fn source_read_uses_the_pinned_inode_after_the_name_becomes_a_fifo() -> io::Result<()> {
        let temporary = tempfile::tempdir()?;
        let path = temporary.path().join("source");
        std::fs::write(&path, b"selected contents")?;
        let pinned = fs::open(
            &path,
            OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        std::fs::rename(&path, temporary.path().join("moved"))?;
        fs::mknodat(
            fs::CWD,
            &path,
            fs::FileType::Fifo,
            Mode::RUSR | Mode::WUSR,
            0,
        )?;
        let mut bytes = Vec::new();
        reopen_pinned(&pinned)?.read_to_end(&mut bytes)?;
        assert_eq!(bytes, b"selected contents");
        assert_eq!(
            fs::FileType::from_raw_mode(
                fs::statat(fs::CWD, path, AtFlags::SYMLINK_NOFOLLOW)?.st_mode
            ),
            fs::FileType::Fifo
        );
        Ok(())
    }
}
