use std::{
    collections::BTreeSet,
    fs::File,
    io::{self, Read},
    path::Path,
};

use cell_guest::{Error, Result, files::write_atomic};
use cell_protocol::boot::Platform;
use nix::unistd::{Gid, Uid};
use rustix::{
    fd::OwnedFd,
    fs::{Mode, OFlags, ResolveFlags},
    io::Errno,
};

use crate::platform;

const OWNER_FILE: &str = "owner.json";

const RESOLVER: &[u8] = b"nameserver 172.30.0.1\noptions timeout:2 attempts:2\n";

#[derive(Clone)]
pub(crate) struct Identity {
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

fn owner_directory() -> Result<OwnedFd> {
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
        return Err(Error::Rejected(
            "launch identity must be private and owned by guest root",
        ));
    }
    Ok(root)
}

pub(crate) fn remember_owner(user: &str, identity: &Identity) -> Result<()> {
    let bytes = serde_json::to_vec(&SavedOwner {
        user: user.to_owned(),
        uid: identity.uid.as_raw(),
        gid: identity.gid.as_raw(),
    })?;
    write_atomic(owner_directory()?, OWNER_FILE, &bytes, 0o600)
}

pub(crate) fn management_owner(user: &str) -> Result<cell_files::Owner> {
    let directory = owner_directory()?;
    let file = match rustix::fs::openat(
        &directory,
        OWNER_FILE,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
        Mode::empty(),
    ) {
        Ok(file) => file,
        Err(Errno::NOENT) => {
            // Runtimes predating retained identity can still be managed. Read
            // immutable image accounts, never the host or management accounts.
            let identity = ApplicationRoot::open(Path::new("/run/lower"))?.resolve(user)?;
            return Ok(
                cell_files::Owner::create(identity.uid.as_raw(), identity.gid.as_raw())
                    .map_err(io::Error::from)?,
            );
        }
        Err(error) => return Err(error.into()),
    };
    let stat = rustix::fs::fstat(&file)?;
    if rustix::fs::FileType::from_raw_mode(stat.st_mode) != rustix::fs::FileType::RegularFile
        || stat.st_uid != 0
        || stat.st_size > 4096
    {
        return Err(Error::Rejected("invalid retained application identity"));
    }

    let saved: SavedOwner = serde_json::from_reader(File::from(file).take(4097))?;
    if saved.user != user {
        return Err(Error::Rejected(
            "retained identity differs from the original application user",
        ));
    }
    Ok(cell_files::Owner::create(saved.uid, saved.gid).map_err(io::Error::from)?)
}

pub(crate) struct ApplicationRoot(OwnedFd);

impl ApplicationRoot {
    pub fn initialize_clone(&self, attempt: &str) -> Result<()> {
        let machine = format!("{}\n", attempt.replace('-', ""));
        write_atomic(self.etc()?, "machine-id", machine.as_bytes(), 0o444)
    }

    pub fn configure_dns(&self) -> Result<()> {
        // Replace the leaf itself. Never modify an image hardlink or follow a
        // resolver symlink into the guest's management runtime.
        write_atomic(self.etc()?, "resolv.conf", RESOLVER, 0o644)
    }

    fn etc(&self) -> Result<OwnedFd> {
        match rustix::fs::mkdirat(&self.0, "etc", Mode::from_raw_mode(0o755)) {
            Ok(()) | Err(Errno::EXIST) => {}
            Err(error) => return Err(error.into()),
        }
        self.open_in_root("/etc", OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC)
    }

    fn open_in_root(&self, path: &str, flags: OFlags) -> Result<OwnedFd> {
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

    pub fn open(path: &Path) -> Result<Self> {
        Ok(Self(rustix::fs::open(
            path,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )?))
    }

    fn file(&self, path: &str) -> Result<File> {
        let file = File::from(self.open_in_root(
            path,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY,
        )?);
        if !file.metadata()?.is_file() {
            return Err(Error::Rejected(
                "application lookup requires a regular file",
            ));
        }
        Ok(file)
    }

    pub fn ready_file(&self, path: &str) -> bool {
        self.file(path).is_ok()
    }

    fn account_file(&self, path: &str) -> Result<String> {
        let mut file = match self.file(path) {
            Ok(file) => file,
            Err(Error::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(String::new());
            }
            Err(error) => return Err(error),
        };
        let mut text = String::new();
        (&mut file).take(512 * 1024 + 1).read_to_string(&mut text)?;
        if text.len() > 512 * 1024 || text.contains('\0') {
            return Err(Error::Rejected(
                "image account file is invalid or exceeds 512 KiB",
            ));
        }
        Ok(text)
    }

    pub fn resolve(&self, user: &str) -> Result<Identity> {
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
                return Err(Error::Rejected("invalid image passwd record"));
            }

            let uid = account_id(fields[2])?;
            let gid = account_id(fields[3])?;
            if numeric.map_or(fields[0] == user, |id| uid == id) && entry.is_none() {
                entry = Some((fields[0].to_owned(), uid, gid));
            }
        }

        let uid = numeric
            .or_else(|| entry.as_ref().map(|(_, uid, _)| *uid))
            .ok_or(Error::Rejected(
                "image user was not found in application /etc/passwd",
            ))?;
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
                return Err(Error::Rejected("invalid image group record"));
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
            Some(group) => numeric_id(group)?.or(named_gid).ok_or(Error::Rejected(
                "image group was not found in application /etc/group",
            ))?,
            // An explicit numeric UID without a passwd entry uses GID 0, matching
            // Docker. A failed named-user lookup above can never choose UID 0.
            None => entry.as_ref().map_or(0, |(_, _, gid)| *gid),
        };
        supplementary.remove(&gid);
        if supplementary.len() > 128 {
            return Err(Error::Rejected(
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

fn numeric_id(value: &str) -> Result<Option<u32>> {
    if value.bytes().all(|byte| byte.is_ascii_digit()) {
        account_id(value).map(Some)
    } else {
        Ok(None)
    }
}

fn account_id(value: &str) -> Result<u32> {
    value
        .parse::<u32>()
        .ok()
        .filter(|id| *id < u32::MAX)
        .ok_or(Error::Rejected("invalid numeric image user or group ID"))
}

#[cfg(test)]
mod tests {
    use std::{fs, os::unix::fs::symlink};

    use super::*;

    #[test]
    fn test_managed_dns_replaces_a_symlink_without_modifying_its_target() -> Result<()> {
        let temporary = tempfile::tempdir()?;
        fs::create_dir(temporary.path().join("etc"))?;
        fs::write(temporary.path().join("sentinel"), "unchanged")?;
        symlink("/sentinel", temporary.path().join("etc/resolv.conf"))?;
        ApplicationRoot::open(temporary.path())?.configure_dns()?;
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
    fn test_managed_dns_preserves_other_files_linked_to_the_original_resolver() -> Result<()> {
        let temporary = tempfile::tempdir()?;
        fs::create_dir(temporary.path().join("etc"))?;
        fs::write(temporary.path().join("sentinel"), "unchanged")?;
        fs::hard_link(
            temporary.path().join("sentinel"),
            temporary.path().join("etc/resolv.conf"),
        )?;
        ApplicationRoot::open(temporary.path())?.configure_dns()?;
        assert_eq!(
            fs::read_to_string(temporary.path().join("sentinel"))?,
            "unchanged"
        );
        Ok(())
    }

    #[test]
    fn test_resolves_image_accounts_and_explicit_group_removes_supplementary_membership()
    -> Result<()> {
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
    fn test_absolute_account_symlinks_remain_inside_the_application() -> Result<()> {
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
    fn test_clone_machine_identity_replaces_the_leaf_without_modifying_links() -> Result<()> {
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
