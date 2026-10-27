//! Init-owned dynamic mounts. Storage authority remains independent of cleanup.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use cell_protocol::ExitOutcome;
use cell_protocol::workspace::{self, Mount, MountState, MountStatus};
use nix::sys::signal::{self, Signal};
use nix::unistd::Pid;

use crate::identity::Identity;

mod client;
mod targets;

const CLIENT: &str = "/sbin/workspace-sshfs";
const START_TIMEOUT: Duration = Duration::from_secs(10);

struct Entry {
    status: MountStatus,
    target: Option<targets::Target>,
    staging: PathBuf,
    pid: Option<Pid>,
    group: Option<Pid>,
    installed: bool,
    force: bool,
    deadline: Instant,
    cleanup: Option<Cleanup>,
    cleaned: bool,
}

struct Cleanup {
    pid: Pid,
    deadline: Instant,
}

pub(super) struct Mounts {
    tree: targets::Tree,
    entries: BTreeMap<String, Entry>,
}

pub(super) fn available() -> bool {
    Path::new(CLIENT).is_file()
}

pub(super) fn run_client(args: &[String]) -> io::Result<()> {
    client::run(args)
}

pub(super) fn run_cleanup(args: &[String]) -> io::Result<()> {
    if args.len() != 2
        || nix::unistd::getppid().as_raw() != 1
        || !fs::read_to_string("/proc/cmdline")?
            .split_whitespace()
            .any(|arg| arg.starts_with("cell.attempt="))
        || !(args[0].starts_with("/proc/1/fd/")
            || args[0].starts_with("/run/cell-workspaces/sessions/"))
        || !matches!(args[1].as_str(), "force" | "graceful")
    {
        return Err(io::Error::other("invalid internal workspace cleanup"));
    }
    let path = Path::new(&args[0]);
    if targets::is_fuse(path)? {
        nix::mount::umount2(
            path,
            if args[1] == "force" {
                nix::mount::MntFlags::MNT_DETACH
            } else {
                nix::mount::MntFlags::empty()
            },
        )?;
    }
    Ok(())
}

fn canonical_id(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value)
}

fn validate(binding: &Mount) -> io::Result<()> {
    workspace::validate_target(&binding.target)?;
    if !canonical_id(&binding.grant)
        || !canonical_id(&binding.attachment)
        || binding.generation == 0
        || binding.user.len() > 1024
    {
        return Err(io::Error::other("invalid workspace mount identity or user"));
    }
    Ok(())
}

fn signal_client(pid: Pid) -> io::Result<()> {
    // Each helper starts a new process group; its SSHFS child inherits it.
    // PID 1 records helper termination before releasing this ownership.
    match signal::killpg(pid, Signal::SIGKILL) {
        Ok(()) | Err(nix::errno::Errno::ESRCH) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

impl Mounts {
    pub(super) fn required(
        &self,
        required: &[workspace::RequiredMount],
        user: &str,
    ) -> io::Result<Option<String>> {
        if required.len() > workspace::MAX_MOUNTS {
            return Err(io::Error::other("too many required workspace mounts"));
        }
        for (index, value) in required.iter().enumerate() {
            workspace::validate_target(&value.target)?;
            if !canonical_id(&value.attachment)
                || required[..index].iter().any(|other| {
                    other.attachment == value.attachment
                        || workspace::targets_overlap(&other.target, &value.target)
                })
            {
                return Err(io::Error::other("invalid required workspace mount set"));
            }
        }
        for value in required {
            if !self.entries.values().any(|entry| {
                entry.status.binding.attachment == value.attachment
                    && entry.status.binding.target == value.target
                    && entry.status.binding.access == value.access
                    && entry.status.binding.user == user
                    && entry.status.state == MountState::Mounted
                    && entry.installed
                    && !entry.cleaned
            }) {
                return Ok(Some(format!(
                    "waiting for attachment {} at {}",
                    value.attachment, value.target
                )));
            }
        }
        Ok(None)
    }

    pub(super) fn prepare() -> io::Result<Self> {
        Ok(Self {
            tree: targets::Tree::prepare()?,
            entries: BTreeMap::new(),
        })
    }

    pub(super) fn mount(
        &mut self,
        binding: Mount,
        attempt: &str,
        identity: &Identity,
    ) -> io::Result<MountStatus> {
        use std::os::unix::process::CommandExt as _;

        validate(&binding)?;
        if let Some(old) = self.entries.get(&binding.grant) {
            return if old.status.binding == binding {
                Ok(old.status.clone())
            } else {
                Err(io::Error::other(
                    "workspace grant replay changed its mount intent",
                ))
            };
        }
        if self.entries.len() >= workspace::MAX_NEW_GRANTS {
            return Err(io::Error::other("guest workspace receipt capacity reached"));
        }
        let active = self
            .entries
            .values()
            .filter(|entry| entry.status.state != MountState::Detached);
        let mut count = 0;
        for entry in active {
            count += 1;
            if entry.status.binding.attachment == binding.attachment {
                return Err(io::Error::other(
                    "logical attachment still has an owned mount",
                ));
            }
            if workspace::targets_overlap(&entry.status.binding.target, &binding.target) {
                return Err(io::Error::other(
                    "workspace target overlaps a retained mount",
                ));
            }
        }
        if count >= workspace::MAX_MOUNTS {
            return Err(io::Error::other("guest workspace mount capacity reached"));
        }
        if self.entries.values().any(|entry| {
            entry.status.binding.attachment == binding.attachment
                && entry.status.binding.generation >= binding.generation
        }) {
            return Err(io::Error::other("workspace mount generation is stale"));
        }
        let target = self.tree.target(&binding.target)?;
        let staging = Path::new("/run/cell-workspaces/sessions").join(&binding.grant);
        fs::create_dir(&staging)?;
        let mut command = Command::new("/sbin/cell-agent");
        command.args([
            "workspace-client",
            &binding.grant,
            &binding.attachment,
            attempt,
            &identity.uid.as_raw().to_string(),
            &identity.gid.as_raw().to_string(),
            if binding.access == workspace::Access::ReadOnly {
                "ro"
            } else {
                "rw"
            },
        ]);
        command
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .process_group(0);
        let spawned = command.spawn();
        let mut entry = Entry {
            status: MountStatus {
                binding,
                state: MountState::Mounting,
                message: None,
            },
            target: Some(target),
            staging,
            pid: None,
            group: None,
            installed: false,
            force: false,
            deadline: Instant::now() + START_TIMEOUT,
            cleanup: None,
            cleaned: false,
        };
        match spawned {
            Ok(child) => {
                entry.pid = Some(Pid::from_raw(child.id() as i32));
                entry.group = entry.pid;
                // The agent's one waitpid(-1) loop owns all guest child exits.
                drop(child);
            }
            Err(error) => entry.fail(error),
        }
        let status = entry.status.clone();
        self.entries.insert(status.binding.grant.clone(), entry);
        Ok(status)
    }

    pub(super) fn status(&self, grant: &str) -> io::Result<MountStatus> {
        self.entries
            .get(grant)
            .map(|entry| entry.status.clone())
            .ok_or_else(|| io::Error::other("unknown workspace mount grant"))
    }

    pub(super) fn unmount(&mut self, grant: &str, force: bool) -> io::Result<MountStatus> {
        let entry = self
            .entries
            .get_mut(grant)
            .ok_or_else(|| io::Error::other("unknown workspace mount grant"))?;
        if entry.status.state == MountState::Detached {
            return Ok(entry.status.clone());
        }
        // A lost reply to forced cleanup must not let a later graceful poll
        // downgrade that already-accepted operation.
        entry.force |= force;
        if entry.cleanup.is_none() {
            entry.status.state = MountState::Detaching;
            entry.status.message = None;
        }
        if (entry.force || !entry.installed)
            && let Some(pid) = entry.pid
        {
            signal_client(pid)?;
        }
        entry.detach_tick()?;
        Ok(entry.status.clone())
    }

    pub(super) fn tick(&mut self) -> io::Result<()> {
        for entry in self.entries.values_mut() {
            if entry.pid.is_none()
                && let Some(group) = entry.group
            {
                match signal::killpg(group, None) {
                    Err(nix::errno::Errno::ESRCH) => entry.group = None,
                    Ok(()) => signal_client(group)?,
                    Err(error) => return Err(error.into()),
                }
            }
            if entry.status.state == MountState::Mounting {
                if targets::is_fuse(&entry.staging)? {
                    match entry
                        .target
                        .as_ref()
                        .ok_or_else(|| io::Error::other("workspace target ownership missing"))?
                        .install(&entry.staging)
                    {
                        Ok(()) => {
                            entry.installed = true;
                            entry.status.state = MountState::Mounted;
                        }
                        Err(error) => {
                            if let Some(pid) = entry.pid {
                                signal_client(pid)?;
                            }
                            entry.fail(error);
                        }
                    }
                } else if Instant::now() >= entry.deadline {
                    if let Some(pid) = entry.pid {
                        signal_client(pid)?;
                    }
                    entry.fail(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "workspace client startup timed out",
                    ));
                }
            }
            if entry.status.state == MountState::Detaching {
                entry.detach_tick()?;
            }
        }
        Ok(())
    }

    pub(super) fn exited(&mut self, pid: Pid, outcome: ExitOutcome) -> bool {
        for entry in self.entries.values_mut() {
            if entry
                .cleanup
                .as_ref()
                .is_some_and(|cleanup| cleanup.pid == pid)
            {
                entry.cleanup = None;
                match outcome {
                    ExitOutcome::Code(0) => {
                        entry.cleaned = true;
                        entry.installed = false;
                        if let Some(pid) = entry.pid
                            && let Err(error) = signal_client(pid)
                        {
                            entry.fail(error);
                        }
                    }
                    ExitOutcome::Code(16) if !entry.force => {
                        entry.status.state = MountState::Busy;
                        entry.status.message = Some("workspace has open handles".to_owned());
                    }
                    _ => entry.fail(io::Error::other(
                        "workspace cleanup failed or exceeded its deadline",
                    )),
                }
                return true;
            }
            if entry.pid == Some(pid) {
                // Also terminate an orphaned SSHFS child if the helper itself
                // was killed. Preserve installed FUSE mounts until cleanup.
                if let Err(error) = signal_client(pid) {
                    entry.fail(error);
                }
                entry.pid = None;
                if !matches!(
                    entry.status.state,
                    MountState::Detaching | MountState::Detached
                ) {
                    entry.fail(io::Error::other(
                        "workspace client ended; explicit cleanup required",
                    ));
                }
                return true;
            }
        }
        false
    }
}

impl Entry {
    fn fail(&mut self, error: io::Error) {
        self.status.state = MountState::Failed;
        self.status.message = Some(error.to_string().chars().take(256).collect());
    }

    fn detach_tick(&mut self) -> io::Result<()> {
        if let Some(cleanup) = &self.cleanup {
            if Instant::now() >= cleanup.deadline {
                signal_client(cleanup.pid)?;
                self.status.message = Some(
                    "workspace cleanup exceeded its deadline; waiting for process termination"
                        .to_owned(),
                );
            }
        } else if self.cleaned && self.pid.is_none() && self.group.is_none() {
            self.status.state = MountState::Detached;
            self.status.message = None;
            self.target = None;
        } else if !self.cleaned && (self.installed && !self.force || self.pid.is_none()) {
            use std::os::unix::process::CommandExt as _;

            let path = if self.installed {
                self.target
                    .as_ref()
                    .ok_or_else(|| io::Error::other("workspace target ownership missing"))?
                    .cleanup_path()
            } else {
                self.staging.clone()
            };
            let child = Command::new("/sbin/cell-agent")
                .arg("workspace-cleanup")
                .arg(path)
                .arg(if self.force { "force" } else { "graceful" })
                .env_clear()
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .process_group(0)
                .spawn()?;
            self.cleanup = Some(Cleanup {
                pid: Pid::from_raw(child.id() as i32),
                deadline: Instant::now() + Duration::from_secs(2),
            });
            drop(child);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mount_identity_rejects_aliases_and_reserved_paths() {
        let mut mount = Mount {
            attachment: uuid::Uuid::new_v4().to_string(),
            grant: uuid::Uuid::new_v4().to_string(),
            generation: 1,
            target: "/workspaces/output".to_owned(),
            access: workspace::Access::ReadOnly,
            user: "1000".to_owned(),
        };
        assert!(validate(&mount).is_ok());
        mount.grant = mount.grant.replace('-', "");
        assert!(validate(&mount).is_err());
        mount.grant = uuid::Uuid::new_v4().to_string();
        mount.target = "/workspaces/link/../private".to_owned();
        assert!(validate(&mount).is_err());
    }
}
