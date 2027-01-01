use std::{
    collections::BTreeSet,
    fs::{File, read_link},
    io::Write as _,
    path::Path,
};

use capsid_core::{IgnoreNotFound, files, units::KIB};
use capsid_guest::{Error, Result, files::fd_path};
use capsid_protocol::{AttemptId, boot::Platform, network::RESOLV_CONF, read_bounded};
use rustix::{
    fd::OwnedFd,
    fs::{self, AtFlags, FileType, Gid, Mode, OFlags, ResolveFlags, Uid},
    io::Errno,
};
use serde::{Deserialize, Serialize};

use crate::platform;

const OWNER_FILE: &str = "owner.json";

const MAX_OWNER_BYTES: u64 = 4 * KIB;

const MAX_ACCOUNT_BYTES: u64 = 512 * KIB;

const MAX_SUPPLEMENTARY_GROUPS: usize = 128;

#[derive(Clone)]
pub(crate) struct Identity {
    pub(crate) uid: Uid,

    pub(crate) gid: Gid,

    pub(crate) groups: Vec<Gid>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedOwner {
    user: String,

    uid: u32,

    gid: u32,
}

pub(crate) fn state_directory() -> Result<OwnedFd> {
    let data = fs::open(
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
        state_directory()?,
        OWNER_FILE,
        0o600,
        |file| file.write_all(&bytes),
    )?)
}

pub(crate) fn management_owner(user: &str) -> Result<capsid_file::Owner> {
    let directory = state_directory()?;
    let Some(file) = fs::openat(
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
    let stat = fs::fstat(&file)?;
    if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile || stat.st_uid != 0 {
        return Err(Error::corrupt("invalid retained application identity"));
    }

    let saved: SavedOwner = serde_json::from_slice(&read_bounded(
        File::from(file),
        MAX_OWNER_BYTES,
    )?)
    .map_err(|error| {
        Error::corrupt("the retained application identity does not parse").with_source(error)
    })?;
    if saved.user != user {
        return Err(Error::conflict(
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
        let existing =
            fs::statat(self.etc()?, "machine-id", AtFlags::SYMLINK_NOFOLLOW).ignore_not_found()?;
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

    // Writes a file, with the directories it needs, which belong to `owner` or,
    // without one, to root.
    pub(crate) fn write_file(
        &self,
        path: &str,
        bytes: &[u8],
        owner: Option<&Identity>,
    ) -> Result<()> {
        let (parent, name) = path
            .rsplit_once('/')
            .ok_or_else(|| Error::invalid("a file needs an absolute path"))?;
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
        let mut directory = self.open_in_root("/", flags)?;
        let mut reached = String::new();
        for component in parent.split('/').filter(|component| !component.is_empty()) {
            reached.push('/');
            reached.push_str(component);
            // Each step resolves inside the root, whatever links the image has.
            directory = match self.open_in_root(&reached, flags) {
                Ok(next) => next,
                Err(error) if error.is_not_found() => {
                    files::ensure_directory_at(&directory, component, 0o755)?;
                    let made = self.open_in_root(&reached, flags)?;
                    give(&made, owner)?;
                    made
                }
                Err(error) => return Err(error),
            };
        }

        files::atomic_write_at(&directory, name, 0o644, |file| file.write_all(bytes))?;
        let file = fs::openat(
            &directory,
            name,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        give(&file, owner)
    }

    fn etc(&self) -> Result<OwnedFd> {
        files::ensure_directory_at(&self.0, "etc", 0o755)?;
        self.open_in_root("/etc", OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC)
    }

    fn open_in_root(&self, path: &str, flags: OFlags) -> Result<OwnedFd> {
        match fs::openat2(
            &self.0,
            path,
            flags,
            Mode::empty(),
            ResolveFlags::IN_ROOT | ResolveFlags::NO_MAGICLINKS,
        ) {
            Err(Errno::NOSYS) if platform::current() != Platform::Vm => {
                let relative = path.trim_start_matches('/');
                Ok(fs::openat(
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
        Ok(Self(fs::open(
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
            return Err(Error::invalid("application lookup requires a regular file"));
        }
        Ok(file)
    }

    pub(crate) fn read(&self, path: &str, limit: u64) -> Result<Option<Vec<u8>>> {
        match self.file(path).ignore_not_found()? {
            Some(file) => Ok(Some(read_bounded(file, limit)?)),
            None => Ok(None),
        }
    }

    pub(crate) fn append(&self, path: &str, text: &str) -> Result<()> {
        let mut file =
            File::from(self.open_in_root(path, OFlags::WRONLY | OFlags::APPEND | OFlags::CLOEXEC)?);
        Ok(file.write_all(text.as_bytes())?)
    }

    // Where `path` leads through the links of the image.
    pub(crate) fn real_path(&self, path: &str) -> Result<String> {
        let file = self.open_in_root(path, OFlags::PATH | OFlags::CLOEXEC)?;
        let own = read_link(fd_path(&self.0))?;
        let real = read_link(fd_path(&file))?;
        let relative = real.strip_prefix(&own).map_err(|error| {
            Error::internal("a file of the application is outside its root").with_source(error)
        })?;
        Ok(format!("/{}", relative.display()))
    }

    // A file of any kind, such as a server's socket.
    pub(crate) fn exists(&self, path: &str) -> bool {
        self.open_in_root(path, OFlags::PATH | OFlags::CLOEXEC)
            .is_ok()
    }

    fn account_file(&self, path: &str) -> Result<String> {
        let Some(file) = self.file(path).ignore_not_found()? else {
            return Ok(String::new());
        };
        String::from_utf8(read_bounded(file, MAX_ACCOUNT_BYTES)?)
            .ok()
            .filter(|text| !text.contains('\0'))
            .ok_or_else(|| Error::corrupt("image account file is invalid"))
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
                return Err(Error::corrupt("invalid image passwd record"));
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
                Error::not_found("image user was not found in application /etc/passwd")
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
                return Err(Error::corrupt("invalid image group record"));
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
                Error::not_found("image group was not found in application /etc/group")
            })?,
            // An explicit numeric UID without a passwd entry uses GID 0, matching
            // Docker. A failed named-user lookup above can never choose UID 0.
            None => entry.as_ref().map_or(0, |(_, _, gid)| *gid),
        };
        supplementary.remove(&gid);
        if supplementary.len() > MAX_SUPPLEMENTARY_GROUPS {
            return Err(Error::invalid(format!(
                "image user exceeds {MAX_SUPPLEMENTARY_GROUPS} supplementary groups"
            )));
        }
        Ok(Identity {
            uid: Uid::from_raw(uid),
            gid: Gid::from_raw(gid),
            groups: supplementary.into_iter().map(Gid::from_raw).collect(),
        })
    }
}

fn give(file: &OwnedFd, owner: Option<&Identity>) -> Result<()> {
    if let Some(owner) = owner {
        fs::fchown(file, Some(owner.uid), Some(owner.gid))?;
    }
    Ok(())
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
        .ok_or_else(|| Error::invalid("invalid numeric image user or group ID"))
}

#[cfg(test)]
mod tests;
