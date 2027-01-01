use std::{
    fs::{self, File},
    io::{self, Write as _},
    os::unix::fs::{MetadataExt as _, PermissionsExt as _},
    path::Path,
};

use capsid_core::{IgnoreNotFound, files, units::KIB};
use capsid_guest::{Error, Result};
use capsid_protocol::WorkspaceId;
use nix::sys::quota::{self, Dqblk, QuotaType, QuotaValidFlags};
use rustix::fs::{CWD, FileType, Gid, Mode, Uid, chown, makedev, mknodat};

use crate::{conversion::to_i32, service::Service};

pub(crate) fn directory(path: &Path, mode: u32) -> Result<()> {
    match fs::create_dir(path) {
        Ok(()) => fs::set_permissions(path, fs::Permissions::from_mode(mode))?,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.into()),
    }

    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir() || metadata.uid() != 0 || metadata.mode() & 0o777 != mode {
        return Err(Error::corrupt(
            "storage metadata directory has unsafe ownership or permissions",
        ));
    }
    Ok(())
}

impl Service {
    pub(crate) fn materialize(&self, id: WorkspaceId) -> Result<()> {
        let item =
            self.journal.workspaces.get(&id).ok_or_else(|| {
                Error::internal("workspace disappeared before its files were made")
            })?;
        let root = self.workspace_root(id);
        directory(&root, 0o755)?;
        for name in ["bin", "etc", "dev"] {
            directory(&root.join(name), 0o755)?;
        }

        let server = root.join("bin/sftp-server");
        fs::copy(&self.sftp, &server)?;
        fs::set_permissions(&server, fs::Permissions::from_mode(0o555))?;
        File::open(&server)?.sync_all()?;
        let etc = File::open(root.join("etc"))?;
        let passwd = format!("workspace:x:{0}:{0}:workspace:/data:/bin/false\n", item.uid);
        files::atomic_write_at(&etc, "passwd", 0o444, |file| {
            file.write_all(passwd.as_bytes())
        })?;
        let group = format!("workspace:x:{}:\n", item.uid);
        files::atomic_write_at(&etc, "group", 0o444, |file| {
            file.write_all(group.as_bytes())
        })?;
        let null = root.join("dev/null");
        match fs::symlink_metadata(&null).ignore_not_found()? {
            Some(metadata) if metadata.rdev() == makedev(1, 3) => {}
            Some(_) => return Err(Error::invalid("invalid workspace null device")),
            None => {
                mknodat(
                    CWD,
                    &null,
                    FileType::CharacterDevice,
                    Mode::from_raw_mode(0o666),
                    makedev(1, 3),
                )?;
                fs::set_permissions(&null, fs::Permissions::from_mode(0o666))?;
            }
        }

        let mut limit = Dqblk::default();
        limit.set_blocks_hard_limit(item.quota.bytes.div_ceil(KIB));
        limit.set_inodes_hard_limit(item.quota.inodes);
        quota::quotactl_set(
            QuotaType::USRQUOTA,
            &self.device,
            to_i32(item.uid, "storage UID")?,
            &limit,
            QuotaValidFlags::QIF_LIMITS,
        )
        .map_err(io::Error::from)?;
        let data = root.join("data");
        match fs::create_dir(&data) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }

        if !fs::symlink_metadata(&data)?.is_dir() {
            return Err(Error::invalid("workspace data target is not a directory"));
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
            &self.workspaces_root(),
        ] {
            File::open(path)?.sync_all()?;
        }
        Ok(())
    }

    pub(crate) fn remove_files(&self, id: WorkspaceId) -> Result<()> {
        fs::remove_dir_all(self.workspace_root(id)).ignore_not_found()?;
        Ok(File::open(self.workspaces_root())?.sync_all()?)
    }
}
