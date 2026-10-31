use std::{
    collections::BTreeSet,
    fs::File,
    io::{self, Read, Write},
    path::Path,
};

use crate::platform;
use cell_protocol::boot::Platform;
use nix::unistd::{Gid, Uid};
use rustix::{
    fd::OwnedFd,
    fs::{Mode, OFlags, ResolveFlags},
    io::Errno,
};

#[derive(Clone)]
pub(super) struct Identity {
    pub uid: Uid,
    pub gid: Gid,
    pub groups: Vec<Gid>,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedOwner {
    user: String,
    uid: u32,
    gid: u32,
}

fn owner_directory() -> io::Result<OwnedFd> {
    let data = rustix::fs::open(
        platform::data_root(),
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    )?;
    match rustix::fs::mkdirat(&data, ".cell-identity", Mode::from_raw_mode(0o700)) {
        Ok(()) | Err(Errno::EXIST) => {}
        Err(error) => return Err(error.into()),
    }
    let root = rustix::fs::openat(
        &data,
        ".cell-identity",
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    )?;
    let stat = rustix::fs::fstat(&root)?;
    if stat.st_uid != 0 || stat.st_mode & 0o077 != 0 {
        return Err(io::Error::other(
            "launch identity must be private and owned by guest root",
        ));
    }
    Ok(root)
}

pub(super) fn remember_owner(user: &str, identity: &Identity) -> io::Result<()> {
    let directory = owner_directory()?;
    let temporary = format!(".owner-{}", uuid::Uuid::new_v4());
    let mut file = File::from(rustix::fs::openat(
        &directory,
        temporary.as_str(),
        OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::from_raw_mode(0o600),
    )?);
    let result = (|| {
        serde_json::to_writer(
            &mut file,
            &SavedOwner {
                user: user.to_owned(),
                uid: identity.uid.as_raw(),
                gid: identity.gid.as_raw(),
            },
        )
        .map_err(io::Error::other)?;
        file.flush()?;
        file.sync_all()?;
        rustix::fs::renameat(&directory, temporary.as_str(), &directory, "owner.json")?;
        rustix::fs::fsync(&directory)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = rustix::fs::unlinkat(&directory, temporary.as_str(), rustix::fs::AtFlags::empty());
    }
    result
}

pub(super) fn management_owner(user: &str) -> io::Result<cell_files::Owner> {
    let directory = owner_directory()?;
    let file = match rustix::fs::openat(
        &directory,
        "owner.json",
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
        Mode::empty(),
    ) {
        Ok(file) => file,
        Err(Errno::NOENT) => {
            // Runtimes predating retained identity can still be managed. Read
            // immutable image accounts, never the host or management accounts.
            let identity = ApplicationRoot::open(Path::new("/run/lower"))?.resolve(user)?;
            return cell_files::Owner::create(identity.uid.as_raw(), identity.gid.as_raw());
        }
        Err(error) => return Err(error.into()),
    };
    let stat = rustix::fs::fstat(&file)?;
    if rustix::fs::FileType::from_raw_mode(stat.st_mode) != rustix::fs::FileType::RegularFile
        || stat.st_uid != 0
        || stat.st_size > 4096
    {
        return Err(io::Error::other("invalid retained application identity"));
    }
    let saved: SavedOwner =
        serde_json::from_reader(File::from(file).take(4097)).map_err(io::Error::other)?;
    if saved.user != user {
        return Err(io::Error::other(
            "retained identity differs from the original application user",
        ));
    }
    cell_files::Owner::create(saved.uid, saved.gid)
}

/// Every account-file and readiness lookup is rooted in the application, even
/// when its image uses absolute symlinks. No host or management account database
/// participates in image user resolution.
pub(super) struct ApplicationRoot(OwnedFd);

impl ApplicationRoot {
    pub fn initialize_clone(&self, attempt: &str) -> io::Result<()> {
        use std::io::Write as _;
        match rustix::fs::mkdirat(&self.0, "etc", Mode::from_raw_mode(0o755)) {
            Ok(()) | Err(Errno::EXIST) => {}
            Err(error) => return Err(error.into()),
        }
        let directory =
            self.open_in_root("/etc", OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC)?;
        let temporary = format!(".cell-machine-id-{attempt}");
        let mut file = File::from(rustix::fs::openat(
            &directory,
            temporary.as_str(),
            OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o444),
        )?);
        writeln!(file, "{}", attempt.replace('-', ""))?;
        file.sync_all()?;
        rustix::fs::renameat(&directory, temporary.as_str(), &directory, "machine-id")?;
        File::from(directory).sync_all()
    }

    pub fn configure_dns(&self, attempt: &str) -> io::Result<()> {
        use std::io::Write;
        match rustix::fs::mkdirat(&self.0, "etc", Mode::from_raw_mode(0o755)) {
            Ok(()) | Err(Errno::EXIST) => {}
            Err(error) => return Err(error.into()),
        }
        let directory =
            self.open_in_root("/etc", OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC)?;
        let temporary = format!(".cell-resolv-{attempt}");
        let mut file = File::from(rustix::fs::openat(
            &directory,
            temporary.as_str(),
            OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o644),
        )?);
        file.write_all(b"nameserver 172.30.0.1\noptions timeout:2 attempts:2\n")?;
        file.sync_all()?;
        // Replace the leaf itself. Never modify an image hardlink or follow a
        // resolver symlink into the guest's management runtime.
        rustix::fs::renameat(&directory, temporary.as_str(), &directory, "resolv.conf")?;
        File::from(directory).sync_all()
    }

    /// Open `path` resolved inside the application root.
    ///
    /// Workaround: gVisor does not implement `openat2`. A container's
    /// application root is the container's own root, where ordinary
    /// resolution cannot climb out either, so plain `openat` keeps the
    /// guarantee there. Magic links stay inside the same sandbox.
    fn open_in_root(&self, path: &str, flags: OFlags) -> io::Result<OwnedFd> {
        match rustix::fs::openat2(
            &self.0,
            path,
            flags,
            Mode::empty(),
            ResolveFlags::IN_ROOT | ResolveFlags::NO_MAGICLINKS,
        ) {
            Err(Errno::NOSYS) if platform::current() == Platform::Container => {
                let relative = path.trim_start_matches('/');
                Ok(rustix::fs::openat(
                    &self.0,
                    if relative.is_empty() { "." } else { relative },
                    flags,
                    Mode::empty(),
                )?)
            }
            result => Ok(result?),
        }
    }

    pub fn open(path: &Path) -> io::Result<Self> {
        Ok(Self(rustix::fs::open(
            path,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )?))
    }

    fn file(&self, path: &str) -> io::Result<File> {
        let file = File::from(self.open_in_root(
            path,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY,
        )?);
        if !file.metadata()?.is_file() {
            return Err(io::Error::other(
                "application lookup requires a regular file",
            ));
        }
        Ok(file)
    }

    pub fn ready_file(&self, path: &str) -> bool {
        self.file(path).is_ok()
    }

    fn account_file(&self, path: &str) -> io::Result<String> {
        let mut file = match self.file(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(String::new()),
            Err(error) => return Err(error),
        };
        let mut text = String::new();
        (&mut file).take(512 * 1024 + 1).read_to_string(&mut text)?;
        if text.len() > 512 * 1024 || text.contains('\0') {
            return Err(io::Error::other(
                "image account file is invalid or exceeds 512 KiB",
            ));
        }
        Ok(text)
    }

    pub fn resolve(&self, user: &str) -> io::Result<Identity> {
        let (user, group) = user
            .split_once(':')
            .map_or((user, None), |(u, g)| (u, Some(g)));
        let numeric = numeric_id(user)?;
        let passwd = if numeric.is_none() || group.is_none() {
            self.account_file("/etc/passwd")?
        } else {
            String::new()
        };
        let mut entry = None;
        for line in records(&passwd) {
            let fields = line.split(':').collect::<Vec<_>>();
            if fields.len() != 7 {
                return Err(io::Error::other("invalid image passwd record"));
            }
            let uid = account_id(fields[2])?;
            let gid = account_id(fields[3])?;
            if numeric.map_or(fields[0] == user, |id| uid == id) && entry.is_none() {
                entry = Some((fields[0].to_owned(), uid, gid));
            }
        }
        let uid = numeric
            .or_else(|| entry.as_ref().map(|(_, uid, _)| *uid))
            .ok_or_else(|| {
                io::Error::other("image user was not found in application /etc/passwd")
            })?;
        let need_groups = group.is_some_and(|g| !g.bytes().all(|b| b.is_ascii_digit()))
            || (group.is_none() && entry.is_some());
        let group_file = if need_groups {
            self.account_file("/etc/group")?
        } else {
            String::new()
        };
        let mut supplementary = BTreeSet::new();
        let mut named_gid = None;
        for line in records(&group_file) {
            let fields = line.split(':').collect::<Vec<_>>();
            if fields.len() != 4 {
                return Err(io::Error::other("invalid image group record"));
            }
            let gid = account_id(fields[2])?;
            if group == Some(fields[0]) {
                named_gid = Some(gid);
            }
            if group.is_none()
                && entry
                    .as_ref()
                    .is_some_and(|(name, _, _)| fields[3].split(',').any(|member| member == name))
            {
                supplementary.insert(gid);
            }
        }
        let gid = match group {
            Some(group) => numeric_id(group)?.or(named_gid).ok_or_else(|| {
                io::Error::other("image group was not found in application /etc/group")
            })?,
            // An explicit numeric UID without a passwd entry uses GID 0, matching
            // Docker. A failed named-user lookup above can never choose UID 0.
            None => entry.as_ref().map_or(0, |(_, _, gid)| *gid),
        };
        supplementary.remove(&gid);
        if supplementary.len() > 128 {
            return Err(io::Error::other(
                "image user exceeds 128 supplementary groups",
            ));
        }
        Ok(Identity {
            uid: Uid::from_raw(uid),
            gid: Gid::from_raw(gid),
            groups: supplementary.into_iter().map(Gid::from_raw).collect(),
        })
    }
}

fn records(text: &str) -> impl Iterator<Item = &str> {
    text.lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
}

fn numeric_id(value: &str) -> io::Result<Option<u32>> {
    if value.bytes().all(|byte| byte.is_ascii_digit()) {
        account_id(value).map(Some)
    } else {
        Ok(None)
    }
}

fn account_id(value: &str) -> io::Result<u32> {
    value
        .parse::<u32>()
        .ok()
        .filter(|id| *id < u32::MAX)
        .ok_or_else(|| io::Error::other("invalid numeric image user or group ID"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink};

    #[test]
    fn managed_dns_replaces_a_symlink_without_modifying_its_target() -> io::Result<()> {
        let temporary = tempfile::tempdir()?;
        fs::create_dir(temporary.path().join("etc"))?;
        fs::write(temporary.path().join("sentinel"), "unchanged")?;
        symlink("/sentinel", temporary.path().join("etc/resolv.conf"))?;
        ApplicationRoot::open(temporary.path())?.configure_dns("test-attempt")?;
        assert_eq!(
            fs::read_to_string(temporary.path().join("sentinel"))?,
            "unchanged"
        );
        assert!(!fs::symlink_metadata(temporary.path().join("etc/resolv.conf"))?.is_symlink());
        assert!(
            fs::read_to_string(temporary.path().join("etc/resolv.conf"))?
                .contains("nameserver 172.30.0.1")
        );
        Ok(())
    }

    #[test]
    fn managed_dns_preserves_other_files_linked_to_the_original_resolver() -> io::Result<()> {
        let temporary = tempfile::tempdir()?;
        fs::create_dir(temporary.path().join("etc"))?;
        fs::write(temporary.path().join("sentinel"), "unchanged")?;
        fs::hard_link(
            temporary.path().join("sentinel"),
            temporary.path().join("etc/resolv.conf"),
        )?;
        ApplicationRoot::open(temporary.path())?.configure_dns("test-attempt")?;
        assert_eq!(
            fs::read_to_string(temporary.path().join("sentinel"))?,
            "unchanged"
        );
        Ok(())
    }

    #[test]
    fn resolves_image_accounts_and_explicit_group_removes_supplementary_membership()
    -> io::Result<()> {
        let temporary = tempfile::tempdir()?;
        fs::create_dir(temporary.path().join("etc"))?;
        fs::write(
            temporary.path().join("etc/passwd"),
            "alice:x:1001:1002::/workspace:/bin/sh\n",
        )?;
        fs::write(
            temporary.path().join("etc/group"),
            "app:x:1002:\nextra:x:1003:alice\n",
        )?;
        let root = ApplicationRoot::open(temporary.path())?;
        let identity = root.resolve("alice")?;
        assert_eq!((identity.uid.as_raw(), identity.gid.as_raw()), (1001, 1002));
        assert_eq!(identity.groups, [Gid::from_raw(1003)]);
        assert_eq!(root.resolve("1001")?.groups, identity.groups);
        assert!(root.resolve("alice:extra")?.groups.is_empty());
        assert_eq!(root.resolve("1234:app")?.gid.as_raw(), 1002);
        assert!(root.resolve("missing").is_err());
        assert!(root.resolve("alice:missing").is_err());
        assert!(root.resolve("4294967295:1").is_err());
        Ok(())
    }

    #[test]
    fn absolute_account_symlinks_remain_inside_the_application() -> io::Result<()> {
        let temporary = tempfile::tempdir()?;
        fs::create_dir(temporary.path().join("etc"))?;
        fs::write(
            temporary.path().join("accounts"),
            "alice:x:1234:5678::/:/bin/sh\n",
        )?;
        symlink("/accounts", temporary.path().join("etc/passwd"))?;
        let root = ApplicationRoot::open(temporary.path())?;
        assert_eq!(root.resolve("alice")?.uid.as_raw(), 1234);
        fs::remove_file(temporary.path().join("etc/passwd"))?;
        symlink("/../../etc/passwd", temporary.path().join("etc/passwd"))?;
        assert!(root.resolve("root").is_err());
        assert_eq!(root.resolve("1234:5678")?.uid.as_raw(), 1234);
        Ok(())
    }

    #[test]
    fn test_clone_machine_identity_replaces_the_leaf_without_modifying_links() -> io::Result<()> {
        let temporary = tempfile::tempdir()?;
        fs::create_dir(temporary.path().join("etc"))?;
        fs::write(temporary.path().join("original"), b"prepared identity")?;
        fs::hard_link(
            temporary.path().join("original"),
            temporary.path().join("etc/machine-id"),
        )?;
        let root = ApplicationRoot::open(temporary.path())?;
        root.initialize_clone("e497b3e7-4416-4e1a-9b2b-699bc9ecef5d")?;
        assert_eq!(
            fs::read_to_string(temporary.path().join("etc/machine-id"))?,
            "e497b3e744164e1a9b2b699bc9ecef5d\n"
        );
        assert_eq!(
            fs::read(temporary.path().join("original"))?,
            b"prepared identity"
        );
        fs::remove_file(temporary.path().join("etc/machine-id"))?;
        symlink("/original", temporary.path().join("etc/machine-id"))?;
        root.initialize_clone("e497b3e7-4416-4e1a-9b2b-699bc9ecef5e")?;
        assert_eq!(
            fs::read(temporary.path().join("original"))?,
            b"prepared identity"
        );
        assert_eq!(
            fs::read_to_string(temporary.path().join("etc/machine-id"))?,
            "e497b3e744164e1a9b2b699bc9ecef5e\n"
        );
        Ok(())
    }
}
