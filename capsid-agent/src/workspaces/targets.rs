use std::{
    fs,
    os::fd::{AsRawFd as _, OwnedFd},
    path::{Path, PathBuf},
};

use capsid_core::{
    files::ensure_directory_at,
    units::{KIB, MIB},
};
use capsid_guest::{Error, Result, files::fd_path};
use capsid_protocol::{read_bounded, workspace};
use rustix::{
    fs::{CWD, Mode, OFlags, ResolveFlags, open, openat2},
    mount::{
        MountFlags, MoveMountFlags, OpenTreeFlags, mount, mount_bind, mount_remount, move_mount,
        open_tree,
    },
};

use crate::{
    platform,
    workspaces::{RUNTIME, SESSIONS, TREE, VIEW},
};

const OPEN_DIRECTORY: OFlags = OFlags::PATH
    .union(OFlags::DIRECTORY)
    .union(OFlags::CLOEXEC)
    .union(OFlags::NOFOLLOW);

const MAX_FDINFO_BYTES: u64 = 4 * KIB;

const MAX_MOUNTINFO_BYTES: u64 = MIB;

pub(crate) struct Tree {
    writable: OwnedFd,

    visible: OwnedFd,
}

pub(crate) struct Target {
    directory: OwnedFd,

    parent: OwnedFd,

    name: String,
}

fn directory_at(root: &OwnedFd, path: &str) -> Result<OwnedFd> {
    Ok(openat2(
        root,
        path,
        OPEN_DIRECTORY,
        Mode::empty(),
        ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_XDEV,
    )?)
}

fn ensure_directory(root: &OwnedFd, name: &str) -> Result<OwnedFd> {
    ensure_directory_at(root, name, 0o755)?;
    directory_at(root, name)
}

impl Tree {
    pub(crate) fn prepare() -> Result<Self> {
        // /run belongs to init, not the application overlay or its quotas.
        fs::create_dir(RUNTIME)?;
        mount(
            "tmpfs",
            RUNTIME,
            "tmpfs",
            MountFlags::NODEV | MountFlags::NOSUID | MountFlags::NOEXEC,
            Some(c"size=8m,nr_inodes=8192,mode=0700"),
        )?;
        fs::create_dir(TREE)?;
        fs::create_dir(SESSIONS)?;
        let writable = open(TREE, OPEN_DIRECTORY, Mode::empty())?;
        let app = open(platform::application_root(), OPEN_DIRECTORY, Mode::empty())?;
        let name = workspace::GUEST_ROOT.trim_start_matches('/');
        let destination = ensure_directory(&app, name)?;
        let destination_path = fd_path(&destination);
        if fs::read_dir(&destination_path)?.next().is_some() {
            return Err(Error::conflict(
                "reserved workspace root contains application files",
            ));
        }

        // The view is read-only before it is mounted for the application, since
        // a later remount doesn't reach the application's namespace.
        fs::create_dir(VIEW)?;
        mount_bind(TREE, VIEW)?;
        mount_remount(
            VIEW,
            MountFlags::BIND
                | MountFlags::RDONLY
                | MountFlags::NODEV
                | MountFlags::NOSUID
                | MountFlags::NOEXEC,
            "",
        )?;
        mount_bind(VIEW, &destination_path)?;
        // Reopen through the application root to obtain the new bind mount,
        // rather than the descriptor for the covered overlay directory.
        let visible = openat2(
            &app,
            name,
            OPEN_DIRECTORY,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
        )?;
        Ok(Self { writable, visible })
    }

    pub(crate) fn target(&self, target: &str) -> Result<Target> {
        workspace::validate_target(target)?;
        let tail = workspace::target_path(target)
            .ok_or_else(|| Error::invalid("workspace target is outside the workspace tree"))?;
        let mut directory = self.writable.try_clone()?;
        for component in tail.split('/') {
            directory = ensure_directory(&directory, component)?;
        }

        let (parent, name) = tail.rsplit_once('/').unwrap_or((".", tail));
        // NO_XDEV rejects an ancestor already hidden by another mount. Resolve
        // against the pinned read-only view, never an application-provided root.
        Ok(Target {
            directory: directory_at(&self.visible, tail)?,
            parent: directory_at(&self.visible, parent)?,
            name: name.to_owned(),
        })
    }
}

impl Target {
    pub(crate) fn install(&self, staging: &Path) -> Result<()> {
        let mounted = open_tree(CWD, staging, OpenTreeFlags::OPEN_TREE_CLOEXEC)?;
        move_mount(
            &mounted,
            "",
            &self.directory,
            "",
            MoveMountFlags::MOVE_MOUNT_F_EMPTY_PATH | MoveMountFlags::MOVE_MOUNT_T_EMPTY_PATH,
        )?;
        Ok(())
    }

    pub(crate) fn cleanup_path(&self) -> PathBuf {
        // The pinned parent is on the read-only view. No writable path lookup
        // or open on the potentially blocked FUSE filesystem is needed here.
        PathBuf::from(format!("/proc/1/fd/{}", self.parent.as_raw_fd())).join(&self.name)
    }
}

pub(crate) fn is_fuse(path: &Path) -> Result<bool> {
    let fd = open(path, OPEN_DIRECTORY, Mode::empty())?;
    // statfs on FUSE calls the serving process and can block indefinitely.
    // Kernel mount metadata identifies even a disconnected mount without I/O.
    let info = read_text(
        &PathBuf::from(format!("/proc/self/fdinfo/{}", fd.as_raw_fd())),
        MAX_FDINFO_BYTES,
    )?;
    let id = info
        .lines()
        .find_map(|line| line.strip_prefix("mnt_id:").map(str::trim))
        .ok_or_else(|| Error::internal("workspace target has no kernel mount identity"))?;
    let mounts = read_text(Path::new("/proc/self/mountinfo"), MAX_MOUNTINFO_BYTES)?;
    let line = mounts
        .lines()
        .find(|line| line.split_whitespace().next() == Some(id))
        .ok_or_else(|| Error::internal("workspace target mount identity disappeared"))?;
    let filesystem = line
        .split_once(" - ")
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .ok_or_else(|| Error::corrupt("invalid kernel mount metadata"))?;
    Ok(filesystem == "fuse" || filesystem.starts_with("fuse."))
}

fn read_text(path: &Path, limit: u64) -> Result<String> {
    String::from_utf8(read_bounded(fs::File::open(path)?, limit)?)
        .map_err(|error| Error::corrupt("kernel mount metadata is not UTF-8").with_source(error))
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use rustix::fs::{fstat, open};

    use super::*;

    #[test]
    fn test_resolution_rejects_symlinks_and_pins_moved_directories() -> Result<()> {
        let root = tempfile::tempdir()?;
        fs::create_dir(root.path().join("safe"))?;
        symlink("safe", root.path().join("link"))?;
        let root_fd = open(root.path(), OPEN_DIRECTORY, Mode::empty())?;
        assert!(directory_at(&root_fd, "link").is_err());
        assert!(directory_at(&root_fd, "../").is_err());
        let original = directory_at(&root_fd, "safe")?;
        fs::rename(root.path().join("safe"), root.path().join("moved"))?;
        fs::create_dir(root.path().join("safe"))?;
        let replacement = directory_at(&root_fd, "safe")?;
        assert_ne!(fstat(&original)?.st_ino, fstat(&replacement)?.st_ino);
        assert_eq!(
            fs::read_link(fd_path(&original))?,
            root.path().join("moved")
        );
        Ok(())
    }
}
