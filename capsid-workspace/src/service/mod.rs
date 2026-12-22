mod files;
mod sessions;

use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    os::unix::fs::{FileTypeExt as _, MetadataExt as _, OpenOptionsExt as _},
    path::{Path, PathBuf},
    process::Child,
    time::Duration,
};

use capsid_core::{ErrorReport, diagnostic, procfs};
use capsid_guest::{
    ACCEPT_INTERVAL, Acceptor, Error, Result,
    transport::{Listener, Transport},
};
use capsid_protocol::{
    AttemptId, VERSION, WorkspaceGrantId, WorkspaceId,
    ports::{WORKSPACE_CONTROL, WORKSPACE_DATA},
    read_frame, reason,
    workspace::{
        DataRequest, DataResponse, StorageAction, StorageGrantState, StorageRequest,
        StorageResponse, StorageResult, StorageState,
    },
    write_frame,
};
use capsid_relay::Handshake;
use nix::{
    errno::Errno,
    sys::{
        quota::{self, QuotaFmt, QuotaType},
        signal::{SigSet, Signal},
        signalfd::{SfdFlags, SignalFd},
    },
};
use rustix::fs::{OFlags, major, minor, statvfs};

use crate::{
    conversion::to_i32,
    journal::{BYTES_PER_INODE, Journal},
};

const SECTOR_BYTES: u64 = 512;

const MIN_CAPACITY: u64 = 128 * 1024 * 1024;

const MAX_SFTP_BYTES: u64 = 4 * 1024 * 1024;

const METADATA_DIRECTORY: &str = ".capsid";

const WORKSPACES_DIRECTORY: &str = "workspaces";

pub(crate) struct Service {
    root: PathBuf,
    metadata: PathBuf,
    device: PathBuf,
    sftp: PathBuf,
    attempt: AttemptId,
    capacity: u64,
    journal: Journal,
    children: BTreeMap<WorkspaceGrantId, Child>,
    poisoned: bool,
    _lock: File,
}

impl Service {
    pub(crate) fn open(root: &Path, sftp: &Path, attempt: AttemptId) -> Result<Self> {
        // An encrypted volume is mounted from its device-mapper device.
        let device = procfs::block_device(root)?;
        let capacity = storage_capacity(root, &device)?;
        let metadata = root.join(METADATA_DIRECTORY);
        files::directory(&metadata, 0o700)?;
        files::directory(&root.join(WORKSPACES_DIRECTORY), 0o755)?;
        File::open(root)?.sync_all()?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(OFlags::NOFOLLOW.bits().cast_signed())
            .open(metadata.join("service.lock"))?;
        lock.try_lock()
            .map_err(|_| Error::conflict("another storage service owns this root"))?;
        check_sftp(sftp)?;
        let boot = procfs::boot_id()?;
        let mut journal = Journal::load(&metadata, boot)?;
        sessions::recover(&journal, boot)?;
        journal.boot = boot;
        journal.sessions.clear();
        for grant in journal.grants.values_mut() {
            grant.state = StorageGrantState::Revoked;
        }

        journal.save(&metadata)?;
        Ok(Self {
            root: root.to_owned(),
            metadata,
            device,
            sftp: sftp.to_owned(),
            attempt,
            capacity,
            journal,
            children: BTreeMap::new(),
            poisoned: false,
            _lock: lock,
        })
    }

    fn workspaces_root(&self) -> PathBuf {
        self.root.join(WORKSPACES_DIRECTORY)
    }

    fn workspace_root(&self, id: WorkspaceId) -> PathBuf {
        self.workspaces_root().join(id.to_string())
    }

    fn persist(&mut self) -> Result<()> {
        self.journal
            .save(&self.metadata)
            .inspect_err(|_| self.poisoned = true)
    }

    fn workspace_result(&self, id: WorkspaceId) -> Result<StorageResult> {
        let item = self
            .journal
            .workspaces
            .get(&id)
            .ok_or_else(|| Error::not_found("unknown workspace"))?;
        let usage = quota::quotactl_get(
            QuotaType::USRQUOTA,
            &self.device,
            to_i32(item.uid, "storage UID")?,
        )
        .map_err(io::Error::from)?;
        Ok(StorageResult::Workspace {
            workspace: id,
            uid: item.uid,
            quota: item.quota,
            state: item.state,
            bytes: usage
                .occupied_space()
                .ok_or_else(|| Error::internal("quota byte usage unavailable"))?,
            inodes: usage
                .allocated_inodes()
                .ok_or_else(|| Error::internal("quota inode usage unavailable"))?,
        })
    }

    fn grant_result(&self, id: WorkspaceGrantId) -> Result<StorageResult> {
        let grant = self
            .journal
            .grants
            .get(&id)
            .ok_or_else(|| Error::not_found("unknown grant"))?;
        Ok(StorageResult::Grant {
            grant: grant.clone(),
        })
    }

    fn control(&mut self, request: StorageRequest) -> Result<StorageResult> {
        if request.version != VERSION || request.storage_attempt != self.attempt {
            return Err(Error::conflict(
                "unsupported storage command or stale storage execution",
            ));
        }
        match request.action {
            StorageAction::Hello => Ok(StorageResult::Hello {
                boot: self.journal.boot,
                capacity_bytes: self.capacity,
            }),
            StorageAction::Create {
                workspace,
                uid,
                quota,
            } => {
                self.journal
                    .allocate(workspace, uid, quota, self.capacity)?;
                self.persist()?;
                if self
                    .journal
                    .workspaces
                    .get(&workspace)
                    .is_some_and(|item| item.state == StorageState::Creating)
                {
                    self.materialize(workspace)?;
                    self.journal
                        .workspaces
                        .get_mut(&workspace)
                        .ok_or_else(|| Error::not_found("workspace disappeared"))?
                        .state = StorageState::Ready;
                    self.persist()?;
                }
                self.workspace_result(workspace)
            }
            StorageAction::Inspect { workspace } => self.workspace_result(workspace),
            StorageAction::Delete {
                workspace,
                uid,
                quota,
            } => {
                self.journal.delete(workspace, uid, quota)?;
                self.persist()?;
                if self
                    .journal
                    .workspaces
                    .get(&workspace)
                    .is_some_and(|item| item.state == StorageState::Deleting)
                {
                    self.remove_files(workspace)?;
                    self.journal
                        .workspaces
                        .get_mut(&workspace)
                        .ok_or_else(|| Error::not_found("workspace disappeared"))?
                        .state = StorageState::Removed;
                    self.persist()?;
                }
                self.workspace_result(workspace)
            }
            StorageAction::Grant { grant } => {
                let id = grant.id;
                self.journal.grant(grant, self.attempt)?;
                self.persist()?;
                self.grant_result(id)
            }
            StorageAction::Revoke { grant } => {
                let id = grant.id;
                self.journal.revoke(grant)?;
                self.persist()?;
                self.stop_sessions(Some(id))?;
                self.journal
                    .grants
                    .get_mut(&id)
                    .ok_or_else(|| Error::not_found("grant disappeared"))?
                    .state = StorageGrantState::Revoked;
                self.persist()?;
                self.grant_result(id)
            }
            StorageAction::GrantStatus { grant } => self.grant_result(grant),
        }
    }

    fn control_connection(&mut self, mut stream: Handshake) -> Result<()> {
        let result = read_frame(&mut stream)
            .map_err(Error::from)
            .and_then(|request| self.control(request))
            .unwrap_or_else(|error| StorageResult::Error {
                category: error.category(),
                message: reason::of(&error),
            });
        let response = StorageResponse {
            version: VERSION,
            storage_attempt: self.attempt,
            result,
        };
        Ok(write_frame(&mut stream, &response)?)
    }

    fn data_connection(&mut self, mut stream: Handshake) {
        let result = read_frame(&mut stream)
            .map_err(Error::from)
            .and_then(|request: DataRequest| self.start_session(&mut stream, request));
        if let Err(error) = result {
            let message = reason::of(&error);
            let _ = write_frame(&mut stream, &DataResponse::Error { message });
        }
    }

    fn check_admission(&self) -> Result<()> {
        if self.poisoned {
            return Err(Error::internal(
                "storage persistence failed; admission closed",
            ));
        }
        Ok(())
    }

    fn serve(&mut self, signals: &SignalFd, control: &Listener, data: &Listener) -> Result<()> {
        let mut controls = Acceptor::new("storage control");
        let mut sessions = Acceptor::new("storage data");
        loop {
            if signals.read_signal().map_err(io::Error::from)?.is_some() {
                return Ok(());
            }

            self.reap()?;
            if let Some(stream) = controls.admit(accept_host(control, Duration::ZERO))
                && let Err(error) = self.control_connection(stream)
            {
                diagnostic::warning!("storage control: {}", error.report());
            }

            self.check_admission()?;
            if let Some(stream) = sessions.admit(accept_host(data, ACCEPT_INTERVAL)) {
                self.data_connection(stream);
            }

            self.check_admission()?;
        }
    }

    pub(crate) fn run(mut self) -> Result<()> {
        let mut mask = SigSet::empty();
        mask.add(Signal::SIGTERM);
        mask.add(Signal::SIGINT);
        mask.thread_block().map_err(io::Error::from)?;
        let signals = SignalFd::with_flags(&mask, SfdFlags::SFD_NONBLOCK | SfdFlags::SFD_CLOEXEC)
            .map_err(io::Error::from)?;
        let control = Transport::Vsock.listen(WORKSPACE_CONTROL)?;
        let data = Transport::Vsock.listen(WORKSPACE_DATA)?;
        fs::write("/ready", b"workspace-service\n")?;
        let result = self.serve(&signals, &control, &data);
        let cleanup = self.shutdown();
        result.and(cleanup)
    }

    fn shutdown(&mut self) -> Result<()> {
        for grant in self.journal.grants.values_mut() {
            if grant.state == StorageGrantState::Active {
                grant.state = StorageGrantState::Revoking;
            }
        }

        // Even when persistence fails, terminate children before returning. A failed
        // save never authorizes an acknowledgement; recovery repeats the barrier.
        let saved = self.persist();
        let stopped = self.stop_sessions(None);
        saved?;
        stopped?;
        for grant in self.journal.grants.values_mut() {
            grant.state = StorageGrantState::Revoked;
        }
        self.persist()
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        if let Err(error) = self.stop_sessions(None) {
            diagnostic::error!(
                "storage session termination remains unconfirmed: {}",
                error.report()
            );
        }
    }
}

fn accept_host(listener: &Listener, timeout: Duration) -> io::Result<Option<Handshake>> {
    let Some(stream) = listener.accept_within(timeout)? else {
        return Ok(None);
    };
    if !stream.is_host()? {
        return Ok(None);
    }
    Ok(Some(stream.handshake()?))
}

// Enables quota enforcement on the backing device and returns its capacity in bytes.
fn storage_capacity(root: &Path, device: &Path) -> Result<u64> {
    let owned_root = fs::symlink_metadata(root)?;
    let backing = fs::metadata(device)?;
    if !owned_root.is_dir()
        || owned_root.uid() != 0
        || owned_root.mode() & 0o022 != 0
        || !backing.file_type().is_block_device()
        || backing.rdev() != owned_root.dev()
    {
        return Err(Error::conflict(
            "storage root must exclusively own its mounted block filesystem",
        ));
    }

    quota::quotactl_get(QuotaType::USRQUOTA, device, 0).map_err(io::Error::from)?;
    // ext4's hidden quota inode enables accounting at mount, independently
    // of enforcement. Q_QUOTAON enables limits and ignores the filename.
    match quota::quotactl_on(QuotaType::USRQUOTA, device, QuotaFmt::QFMT_VFS_V1, device) {
        // Hidden quota inodes report EEXIST when enforcement is already on.
        Ok(()) | Err(Errno::EBUSY | Errno::EEXIST) => {}
        Err(error) => return Err(io::Error::from(error).into()),
    }

    let filesystem = statvfs(root)?;
    let sectors = fs::read_to_string(format!(
        "/sys/dev/block/{}:{}/size",
        major(backing.rdev()),
        minor(backing.rdev())
    ))?;
    let capacity = sectors
        .trim()
        .parse::<u64>()
        .ok()
        .and_then(|sectors| sectors.checked_mul(SECTOR_BYTES))
        .ok_or_else(|| Error::invalid("invalid storage capacity"))?;
    if filesystem.f_files < capacity / BYTES_PER_INODE || capacity < MIN_CAPACITY {
        return Err(Error::invalid(
            "storage requires the ext4_quota volume profile",
        ));
    }
    Ok(capacity)
}

fn check_sftp(sftp: &Path) -> Result<()> {
    let binary = fs::symlink_metadata(sftp)?;
    if !binary.is_file()
        || binary.uid() != 0
        || binary.mode() & 0o022 != 0
        || binary.len() > MAX_SFTP_BYTES
    {
        return Err(Error::invalid(
            "SFTP executable must be a bounded root-owned trusted file",
        ));
    }
    Ok(())
}
