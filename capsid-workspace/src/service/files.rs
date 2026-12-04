use std::{
    fs::{self, File},
    io,
    os::unix::fs::{MetadataExt as _, PermissionsExt as _},
    path::Path,
};

use capsid_guest::{Error, Result, files::write_atomic};
use capsid_protocol::WorkspaceId;
use nix::{
    sys::{
        quota::{self, Dqblk, QuotaType, QuotaValidFlags},
        stat::{Mode, SFlag, makedev, mknod},
    },
    unistd::{Gid, Uid, chown},
};

use super::Service;

pub(crate) fn directory(path: &Path, mode: u32) -> Result<()> {
    match fs::create_dir(path) {
        Ok(()) => fs::set_permissions(path, fs::Permissions::from_mode(mode))?,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.into()),
    }

    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir() || metadata.uid() != 0 || metadata.mode() & 0o777 != mode {
        return Err(Error::Corrupt(
            "storage metadata directory has unsafe ownership or permissions",
        ));
    }
    Ok(())
}

impl Service {
    pub(crate) fn materialize(&self, id: WorkspaceId) -> Result<()> {
        let item = self
            .journal
            .workspaces
            .get(&id)
            .ok_or(Error::NotFound("unknown workspace"))?;
        let root = self.root.join("workspaces").join(id.to_string());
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
        write_atomic(&etc, "passwd", passwd.as_bytes(), 0o444)?;
        let group = format!("workspace:x:{}:\n", item.uid);
        write_atomic(&etc, "group", group.as_bytes(), 0o444)?;
        let null = root.join("dev/null");
        match fs::symlink_metadata(&null) {
            Ok(metadata) if metadata.rdev() == makedev(1, 3) => {}
            Ok(_) => return Err(Error::Invalid("invalid workspace null device")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                mknod(
                    &null,
                    SFlag::S_IFCHR,
                    Mode::from_bits_truncate(0o666),
                    makedev(1, 3),
                )?;
                fs::set_permissions(&null, fs::Permissions::from_mode(0o666))?;
            }
            Err(error) => return Err(error.into()),
        }

        let mut limit = Dqblk::default();
        limit.set_blocks_hard_limit(item.quota.bytes.div_ceil(1024));
        limit.set_inodes_hard_limit(item.quota.inodes);
        quota::quotactl_set(
            QuotaType::USRQUOTA,
            &self.device,
            i32::try_from(item.uid).map_err(|_| Error::Invalid("invalid storage UID"))?,
            &limit,
            QuotaValidFlags::QIF_LIMITS,
        )?;
        let data = root.join("data");
        match fs::create_dir(&data) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }

        if !fs::symlink_metadata(&data)?.is_dir() {
            return Err(Error::Invalid("workspace data target is not a directory"));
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

    pub(crate) fn remove_files(&self, id: WorkspaceId) -> Result<()> {
        match fs::remove_dir_all(self.root.join("workspaces").join(id.to_string())) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        Ok(File::open(self.root.join("workspaces"))?.sync_all()?)
    }
}
