mod client;
mod targets;

use std::{
    collections::BTreeMap,
    error::Error as StdError,
    fs, io,
    os::unix::process::CommandExt as _,
    path::{Path, PathBuf},
    process::{Child, Command, ExitCode, Stdio},
    time::{Duration, Instant},
};

use capsid_guest::{Error, Result};
use capsid_protocol::{
    AttemptId, ExitOutcome, WorkspaceGrantId, path,
    workspace::{self, Mount, MountState, MountStatus},
};
use clap::ValueEnum;
use nix::{
    errno::Errno,
    mount::MntFlags,
    sys::signal::{self, Signal},
    unistd::Pid,
};

pub(crate) use client::{ClientArguments, run as run_client};

use crate::{identity::Identity, process::child_pid};

const AGENT: &str = "/sbin/capsid-agent";

const CLIENT: &str = "/sbin/workspace-sshfs";

const RUNTIME: &str = "/run/capsid-workspaces";

const TREE: &str = "/run/capsid-workspaces/tree";

const SESSIONS: &str = "/run/capsid-workspaces/sessions";

const ROOT_DESCRIPTORS: &str = "/proc/1/fd/";

const START_TIMEOUT: Duration = Duration::from_secs(10);

const CLEANUP_TIMEOUT: Duration = Duration::from_secs(2);

const MAX_USER_BYTES: usize = 1024;

const CLEANUP_BUSY: u8 = 16;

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

pub(crate) struct Mounts {
    tree: targets::Tree,
    entries: BTreeMap<WorkspaceGrantId, Entry>,
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum CleanupMode {
    Graceful,
    Force,
}

impl CleanupMode {
    fn argument(self) -> &'static str {
        match self {
            Self::Graceful => "graceful",
            Self::Force => "force",
        }
    }
}

#[derive(clap::Args)]
pub(crate) struct CleanupArguments {
    path: String,

    #[arg(value_enum)]
    mode: CleanupMode,
}

pub(crate) fn available() -> bool {
    Path::new(CLIENT).is_file()
}

pub(crate) fn run_cleanup(arguments: &CleanupArguments) -> ExitCode {
    match cleanup(arguments) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!(
                "workspace cleanup failed: {}",
                capsid_guest::diagnostic(&error)
            );
            match error {
                Error::Io(error) if error.raw_os_error() == Some(Errno::EBUSY as i32) => {
                    ExitCode::from(CLEANUP_BUSY)
                }
                _ => ExitCode::FAILURE,
            }
        }
    }
}

fn cleanup(arguments: &CleanupArguments) -> Result<()> {
    let session = arguments
        .path
        .strip_prefix(SESSIONS)
        .is_some_and(|tail| tail.starts_with('/'));
    if nix::unistd::getppid().as_raw() != 1
        || capsid_guest::boot::load().is_err()
        || !(arguments.path.starts_with(ROOT_DESCRIPTORS) || session)
    {
        return Err(Error::Invalid("invalid internal workspace cleanup"));
    }

    let path = Path::new(&arguments.path);
    if targets::is_fuse(path)? {
        let flags = match arguments.mode {
            CleanupMode::Force => MntFlags::MNT_DETACH,
            CleanupMode::Graceful => MntFlags::empty(),
        };
        nix::mount::umount2(path, flags)?;
    }
    Ok(())
}

fn spawn_client(binding: &Mount, attempt: AttemptId, identity: &Identity) -> io::Result<Child> {
    let mut command = Command::new(AGENT);
    command.args([
        "workspace-client",
        &binding.grant.to_string(),
        &binding.attachment.to_string(),
        &attempt.to_string(),
        &identity.uid.as_raw().to_string(),
        &identity.gid.as_raw().to_string(),
        client::Access::from(binding.access).argument(),
    ]);
    command
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .process_group(0);
    command.spawn()
}

fn validate(binding: &Mount) -> Result<()> {
    workspace::validate_target(&binding.target)?;
    if binding.generation == 0 || binding.user.len() > MAX_USER_BYTES {
        return Err(Error::Invalid("invalid workspace mount identity or user"));
    }
    Ok(())
}

fn signal_client(pid: Pid) -> Result<()> {
    // Each helper starts a new process group; its SSHFS child inherits it.
    // PID 1 records helper termination before releasing this ownership.
    match signal::killpg(pid, Signal::SIGKILL) {
        Ok(()) | Err(Errno::ESRCH) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

impl Mounts {
    pub(crate) fn required(
        &self,
        required: &[workspace::RequiredMount],
        user: &str,
    ) -> Result<Option<String>> {
        if required.len() > workspace::MAX_MOUNTS {
            return Err(Error::Invalid("too many required workspace mounts"));
        }

        for (index, value) in required.iter().enumerate() {
            workspace::validate_target(&value.target)?;
            if required[..index].iter().any(|other| {
                other.attachment == value.attachment || path::overlap(&other.target, &value.target)
            }) {
                return Err(Error::Invalid("invalid required workspace mount set"));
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

    pub(crate) fn prepare() -> Result<Self> {
        Ok(Self {
            tree: targets::Tree::prepare()?,
            entries: BTreeMap::new(),
        })
    }

    pub(crate) fn mount(
        &mut self,
        binding: Mount,
        attempt: AttemptId,
        identity: &Identity,
    ) -> Result<MountStatus> {
        validate(&binding)?;
        if let Some(replayed) = self.admit(&binding)? {
            return Ok(replayed);
        }

        let target = self.tree.target(&binding.target)?;
        let staging = Path::new(SESSIONS).join(binding.grant.to_string());
        fs::create_dir(&staging)?;
        // The agent's one waitpid(-1) loop owns all guest child exits.
        let spawned = spawn_client(&binding, attempt, identity)
            .map_err(Error::from)
            .and_then(|child| child_pid(&child));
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
            Ok(pid) => {
                entry.pid = Some(pid);
                entry.group = entry.pid;
            }
            Err(error) => entry.fail(error),
        }

        let status = entry.status.clone();
        self.entries.insert(status.binding.grant, entry);
        Ok(status)
    }

    // Returns the recorded status when the grant is a replay of an earlier
    // identical request, and fails when the new mount does not fit.
    fn admit(&self, binding: &Mount) -> Result<Option<MountStatus>> {
        if let Some(old) = self.entries.get(&binding.grant) {
            return if old.status.binding == *binding {
                Ok(Some(old.status.clone()))
            } else {
                Err(Error::Conflict(
                    "workspace grant replay changed its mount intent",
                ))
            };
        }

        if self.entries.len() >= workspace::MAX_NEW_GRANTS {
            return Err(Error::Conflict("guest workspace receipt capacity reached"));
        }

        let active = self
            .entries
            .values()
            .filter(|entry| entry.status.state != MountState::Detached);
        let mut count = 0;
        for entry in active {
            count += 1;
            if entry.status.binding.attachment == binding.attachment {
                return Err(Error::Conflict(
                    "logical attachment still has an owned mount",
                ));
            }
            if path::overlap(&entry.status.binding.target, &binding.target) {
                return Err(Error::Conflict(
                    "workspace target overlaps a retained mount",
                ));
            }
        }

        if count >= workspace::MAX_MOUNTS {
            return Err(Error::Conflict("guest workspace mount capacity reached"));
        }

        if self.entries.values().any(|entry| {
            entry.status.binding.attachment == binding.attachment
                && entry.status.binding.generation >= binding.generation
        }) {
            return Err(Error::Conflict("workspace mount generation is stale"));
        }
        Ok(None)
    }

    pub(crate) fn status(&self, grant: WorkspaceGrantId) -> Result<MountStatus> {
        self.entries
            .get(&grant)
            .map(|entry| entry.status.clone())
            .ok_or(Error::NotFound("unknown workspace mount grant"))
    }

    pub(crate) fn unmount(&mut self, grant: WorkspaceGrantId, force: bool) -> Result<MountStatus> {
        let entry = self
            .entries
            .get_mut(&grant)
            .ok_or(Error::NotFound("unknown workspace mount grant"))?;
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

    pub(crate) fn tick(&mut self) -> Result<()> {
        for entry in self.entries.values_mut() {
            if entry.pid.is_none()
                && let Some(group) = entry.group
            {
                match signal::killpg(group, None) {
                    Err(Errno::ESRCH) => entry.group = None,
                    Ok(()) => signal_client(group)?,
                    Err(error) => return Err(error.into()),
                }
            }

            if entry.status.state == MountState::Mounting {
                if targets::is_fuse(&entry.staging)? {
                    match entry
                        .target
                        .as_ref()
                        .ok_or(Error::NotFound("workspace target ownership missing"))?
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

                    entry.fail(Error::TimedOut("workspace client startup"));
                }
            }
            if entry.status.state == MountState::Detaching {
                entry.detach_tick()?;
            }
        }
        Ok(())
    }

    pub(crate) fn exited(&mut self, pid: Pid, outcome: ExitOutcome) -> bool {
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
                    ExitOutcome::Code(code) if code == i32::from(CLEANUP_BUSY) && !entry.force => {
                        entry.status.state = MountState::Busy;
                        entry.status.message = Some("workspace has open handles".to_owned());
                    }
                    _ => entry.fail(Error::Internal(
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
                    entry.fail(Error::Internal(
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
    fn fail(&mut self, error: impl StdError) {
        self.status.state = MountState::Failed;
        self.status.message = Some(capsid_guest::diagnostic(&error));
    }

    fn detach_tick(&mut self) -> Result<()> {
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
            let path = if self.installed {
                self.target
                    .as_ref()
                    .ok_or(Error::NotFound("workspace target ownership missing"))?
                    .cleanup_path()
            } else {
                self.staging.clone()
            };
            let mode = if self.force {
                CleanupMode::Force
            } else {
                CleanupMode::Graceful
            };
            let child = Command::new(AGENT)
                .arg("workspace-cleanup")
                .arg(path)
                .arg(mode.argument())
                .env_clear()
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .process_group(0)
                .spawn()?;
            self.cleanup = Some(Cleanup {
                pid: child_pid(&child)?,
                deadline: Instant::now() + CLEANUP_TIMEOUT,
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
    fn test_mount_validation_rejects_stale_generations_and_reserved_paths() {
        let mut mount = Mount {
            attachment: capsid_protocol::WorkspaceAttachmentId::new(),
            grant: WorkspaceGrantId::new(),
            generation: 1,
            target: "/workspaces/output".to_owned(),
            access: workspace::Access::ReadOnly,
            user: "1000".to_owned(),
        };
        assert!(validate(&mount).is_ok());
        mount.generation = 0;
        assert!(validate(&mount).is_err());
        mount.generation = 1;
        mount.target = "/workspaces/link/../private".to_owned();
        assert!(validate(&mount).is_err());
    }
}
