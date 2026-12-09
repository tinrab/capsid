use std::{
    collections::BTreeSet,
    fs::File,
    io::{self, Write as _},
    path::Path,
};

use capsid_core::{IgnoreNotFound, files};
use capsid_guest::{Error, Result};
use capsid_protocol::{AttemptId, boot::Platform, network::RESOLV_CONF, read_bounded};
use nix::unistd::{Gid, Uid};
use rustix::{
    fd::OwnedFd,
    fs::{AtFlags, Mode, OFlags, ResolveFlags},
    io::Errno,
};
use serde::{Deserialize, Serialize};

use crate::platform;

const OWNER_FILE: &str = "owner.json";

const MAX_OWNER_BYTES: u64 = 4096;

const MAX_ACCOUNT_BYTES: u64 = 512 * 1024;

const MAX_SUPPLEMENTARY_GROUPS: usize = 128;

#[derive(Clone)]
pub(crate) struct Identity {
    pub uid: Uid,
    pub gid: Gid,
    pub groups: Vec<Gid>,
}

#[derive(Serialize, Deserialize)]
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
    Ok(files::private_directory_at(
        &data,
        platform::IDENTITY_STATE,
    )?)
}

pub(crate) fn remember_owner(user: &str, identity: &Identity) -> Result<()> {
    let bytes = serde_json::to_vec(&SavedOwner {
        user: user.to_owned(),
        uid: identity.uid.as_raw(),
        gid: identity.gid.as_raw(),
    })?;
    Ok(files::atomic_write_at(
        owner_directory()?,
        OWNER_FILE,
        0o600,
        |file| file.write_all(&bytes),
    )?)
}

pub(crate) fn management_owner(user: &str) -> Result<capsid_file::Owner> {
    let directory = owner_directory()?;
    let Some(file) = rustix::fs::openat(
        &directory,
        OWNER_FILE,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
        Mode::empty(),
    )
    .ignore_not_found()?
    else {
        // An application that never launched on this disk left no identity.
        // Read the immutable image accounts, never the host or management ones.
        let identity = ApplicationRoot::open(Path::new("/run/lower"))?.resolve(user)?;
        return Ok(capsid_file::Owner::create(
            identity.uid.as_raw(),
            identity.gid.as_raw(),
        )?);
    };
    let stat = rustix::fs::fstat(&file)?;
    if rustix::fs::FileType::from_raw_mode(stat.st_mode) != rustix::fs::FileType::RegularFile
        || stat.st_uid != 0
    {
        return Err(Error::Corrupt("invalid retained application identity"));
    }

    let saved: SavedOwner =
        serde_json::from_slice(&read_bounded(File::from(file), MAX_OWNER_BYTES)?)?;
    if saved.user != user {
        return Err(Error::Conflict(
            "retained identity differs from the original application user",
        ));
    }
    Ok(capsid_file::Owner::create(saved.uid, saved.gid)?)
}

pub(crate) struct ApplicationRoot(OwnedFd);

impl ApplicationRoot {
    pub(crate) fn write_machine_id(&self, attempt: AttemptId) -> Result<()> {
        let machine = format!("{}\n", attempt.as_uuid().simple());
        Ok(files::atomic_write_at(
            self.etc()?,
            "machine-id",
            0o444,
            |file| file.write_all(machine.as_bytes()),
        )?)
    }

    // Gives a sandbox whose image has no machine ID its own, as systemd does
    // on a first boot; a commit leaves the file out of the image again.
    pub(crate) fn ensure_machine_id(&self, attempt: AttemptId) -> Result<()> {
        let existing = rustix::fs::statat(self.etc()?, "machine-id", AtFlags::SYMLINK_NOFOLLOW)
            .ignore_not_found()?;
        if existing.is_some_and(|stat| stat.st_size > 0) {
            return Ok(());
        }

        self.write_machine_id(attempt)
    }

    pub(crate) fn configure_dns(&self) -> Result<()> {
        // Replace the leaf itself. Never modify an image hardlink or follow a
        // resolver symlink into the guest's management runtime.
        Ok(files::atomic_write_at(
            self.etc()?,
            "resolv.conf",
            0o644,
            |file| file.write_all(RESOLV_CONF.as_bytes()),
        )?)
    }

    fn etc(&self) -> Result<OwnedFd> {
        files::ensure_directory_at(&self.0, "etc", 0o755)?;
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
            Err(Errno::NOSYS) if platform::current() != Platform::Vm => {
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

    pub(crate) fn open(path: &Path) -> Result<Self> {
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
            return Err(Error::Invalid("application lookup requires a regular file"));
        }
        Ok(file)
    }

    pub(crate) fn ready_file(&self, path: &str) -> bool {
        self.file(path).is_ok()
    }

    fn account_file(&self, path: &str) -> Result<String> {
        let file = match self.file(path) {
            Ok(file) => file,
            Err(Error::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(String::new());
            }
            Err(error) => return Err(error),
        };
        String::from_utf8(read_bounded(file, MAX_ACCOUNT_BYTES)?)
            .ok()
            .filter(|text| !text.contains('\0'))
            .ok_or(Error::Corrupt("image account file is invalid"))
    }

    pub(crate) fn resolve(&self, user: &str) -> Result<Identity> {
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
                return Err(Error::Corrupt("invalid image passwd record"));
            }

            let uid = account_id(fields[2])?;
            let gid = account_id(fields[3])?;
            if numeric.map_or(fields[0] == user, |id| uid == id) && entry.is_none() {
                entry = Some((fields[0].to_owned(), uid, gid));
            }
        }

        let uid = numeric
            .or_else(|| entry.as_ref().map(|(_, uid, _)| *uid))
            .ok_or(Error::NotFound(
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
                return Err(Error::Corrupt("invalid image group record"));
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
            Some(group) => numeric_id(group)?.or(named_gid).ok_or(Error::NotFound(
                "image group was not found in application /etc/group",
            ))?,
            // An explicit numeric UID without a passwd entry uses GID 0, matching
            // Docker. A failed named-user lookup above can never choose UID 0.
            None => entry.as_ref().map_or(0, |(_, _, gid)| *gid),
        };
        supplementary.remove(&gid);
        if supplementary.len() > MAX_SUPPLEMENTARY_GROUPS {
            return Err(Error::Invalid(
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
        .ok_or(Error::Invalid("invalid numeric image user or group ID"))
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
    fn test_a_missing_or_empty_machine_identity_is_written_and_a_present_one_kept() -> Result<()> {
        let temporary = tempfile::tempdir()?;
        let root = ApplicationRoot::open(temporary.path())?;
        let first = AttemptId::new();
        root.ensure_machine_id(first)?;
        let path = temporary.path().join("etc/machine-id");
        let written = format!("{}\n", first.as_uuid().simple());
        assert_eq!(fs::read_to_string(&path)?, written);
        root.ensure_machine_id(AttemptId::new())?;
        assert_eq!(fs::read_to_string(&path)?, written);
        fs::remove_file(&path)?;
        fs::write(&path, b"")?;
        let second = AttemptId::new();
        root.ensure_machine_id(second)?;
        assert_eq!(
            fs::read_to_string(&path)?,
            format!("{}\n", second.as_uuid().simple())
        );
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
        let attempt = AttemptId::new();
        root.write_machine_id(attempt)?;
        assert_eq!(
            fs::read_to_string(temporary.path().join("etc/machine-id"))?,
            format!("{}\n", attempt.as_uuid().simple())
        );
        assert_eq!(
            fs::read(temporary.path().join("original"))?,
            b"prepared identity"
        );
        fs::remove_file(temporary.path().join("etc/machine-id"))?;
        symlink("/original", temporary.path().join("etc/machine-id"))?;
        let clone = AttemptId::new();
        root.write_machine_id(clone)?;
        assert_eq!(
            fs::read(temporary.path().join("original"))?,
            b"prepared identity"
        );
        assert_eq!(
            fs::read_to_string(temporary.path().join("etc/machine-id"))?,
            format!("{}\n", clone.as_uuid().simple())
        );
        Ok(())
    }
}
