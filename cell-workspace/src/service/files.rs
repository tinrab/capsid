//! Root-owned workspace layout. Application-writable files stay beneath data/.

use std::fs::{self, File};
use std::io;
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
use std::path::Path;

use nix::sys::quota::{self, Dqblk, QuotaType, QuotaValidFlags};
use nix::sys::stat::{Mode, SFlag, makedev, mknod};
use nix::unistd::{Gid, Uid, chown};

use super::Service;

pub(super) fn directory(path: &Path, mode: u32) -> io::Result<()> {
    match fs::create_dir(path) {
        Ok(()) => fs::set_permissions(path, fs::Permissions::from_mode(mode))?,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error),
    }
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir() || metadata.uid() != 0 || metadata.mode() & 0o777 != mode {
        return Err(io::Error::other(
            "storage metadata directory has unsafe ownership or permissions",
        ));
    }
    Ok(())
}

fn write_file(path: &Path, bytes: &[u8], mode: u32) -> io::Result<()> {
    fs::write(path, bytes)?;
    fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
    File::open(path)?.sync_all()
}

impl Service {
    pub(super) fn materialize(&self, id: &str) -> io::Result<()> {
        let item = self
            .journal
            .workspaces
            .get(id)
            .ok_or_else(|| io::Error::other("unknown workspace"))?;
        let root = self.root.join("workspaces").join(id);
        directory(&root, 0o755)?;
        for name in ["bin", "etc", "dev"] {
            directory(&root.join(name), 0o755)?;
        }
        let server = root.join("bin/sftp-server");
        fs::copy(&self.sftp, &server)?;
        fs::set_permissions(&server, fs::Permissions::from_mode(0o555))?;
        File::open(&server)?.sync_all()?;
        write_file(
            &root.join("etc/passwd"),
            format!("workspace:x:{0}:{0}:workspace:/data:/bin/false\n", item.uid).as_bytes(),
            0o444,
        )?;
        write_file(
            &root.join("etc/group"),
            format!("workspace:x:{}:\n", item.uid).as_bytes(),
            0o444,
        )?;
        let null = root.join("dev/null");
        match fs::symlink_metadata(&null) {
            Ok(metadata) if metadata.rdev() == makedev(1, 3) => {}
            Ok(_) => return Err(io::Error::other("invalid workspace null device")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                mknod(
                    &null,
                    SFlag::S_IFCHR,
                    Mode::from_bits_truncate(0o666),
                    makedev(1, 3),
                )?;
                fs::set_permissions(&null, fs::Permissions::from_mode(0o666))?;
            }
            Err(error) => return Err(error),
        }
        let mut limit = Dqblk::default();
        limit.set_blocks_hard_limit(item.quota.bytes.div_ceil(1024));
        limit.set_inodes_hard_limit(item.quota.inodes);
        quota::quotactl_set(
            QuotaType::USRQUOTA,
            &self.device,
            i32::try_from(item.uid).map_err(io::Error::other)?,
            &limit,
            QuotaValidFlags::QIF_LIMITS,
        )?;
        let data = root.join("data");
        match fs::create_dir(&data) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
        if !fs::symlink_metadata(&data)?.is_dir() {
            return Err(io::Error::other("workspace data target is not a directory"));
        }
        fs::set_permissions(&data, fs::Permissions::from_mode(0o700))?;
        chown(
            &data,
            Some(Uid::from_raw(item.uid)),
            Some(Gid::from_raw(item.uid)),
        )?;
        for path in [
            &data,
            &root.join("bin"),
            &root.join("etc"),
            &root.join("dev"),
            &root,
            &self.root.join("workspaces"),
        ] {
            File::open(path)?.sync_all()?;
        }
        Ok(())
    }

    pub(super) fn remove_files(&self, id: &str) -> io::Result<()> {
        match fs::remove_dir_all(self.root.join("workspaces").join(id)) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        File::open(self.root.join("workspaces"))?.sync_all()
    }
}
