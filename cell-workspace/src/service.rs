//! Single owner of the guest's storage catalogue, control listener, and SFTP children.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read as _};
use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::process::Child;
use std::thread;
use std::time::{Duration, Instant};

use cell_protocol::workspace::{
    CONTROL_PORT, DATA_PORT, DataRequest, DataResponse, StorageAction, StorageGrantState,
    StorageRequest, StorageResponse, StorageResult, StorageState, VERSION,
};
use nix::sys::quota::{self, QuotaFmt, QuotaType};
use nix::sys::signal::{SigSet, Signal};
use nix::sys::signalfd::{SfdFlags, SignalFd};
use serde::de::DeserializeOwned;
use vsock::{VMADDR_CID_ANY, VMADDR_CID_HOST, VsockListener, VsockStream};

use crate::journal::{self, Journal};

mod files;
mod sessions;

pub(crate) struct Service {
    root: PathBuf,
    metadata: PathBuf,
    device: PathBuf,
    sftp: PathBuf,
    attempt: String,
    capacity: u64,
    journal: Journal,
    children: BTreeMap<String, Child>,
    poisoned: bool,
    _lock: File,
}

impl Service {
    pub(crate) fn open(
        root: &Path,
        device: &Path,
        sftp: &Path,
        attempt: String,
    ) -> io::Result<Self> {
        journal::identity(&attempt)?;
        let owned_root = fs::symlink_metadata(root)?;
        let backing = fs::metadata(device)?;
        if !owned_root.is_dir()
            || owned_root.uid() != 0
            || owned_root.mode() & 0o022 != 0
            || !backing.file_type().is_block_device()
            || backing.rdev() != owned_root.dev()
        {
            return Err(io::Error::other(
                "storage root must exclusively own its mounted block filesystem",
            ));
        }
        quota::quotactl_get(QuotaType::USRQUOTA, device, 0)?;
        // ext4's hidden quota inode enables accounting at mount, independently
        // of enforcement. Q_QUOTAON enables limits and ignores the filename.
        match quota::quotactl_on(QuotaType::USRQUOTA, device, QuotaFmt::QFMT_VFS_V1, device) {
            // Hidden quota inodes report EEXIST when enforcement is already on.
            Ok(()) | Err(nix::errno::Errno::EBUSY | nix::errno::Errno::EEXIST) => {}
            Err(error) => return Err(error.into()),
        }
        let filesystem = nix::sys::statvfs::statvfs(root)?;
        let sectors = fs::read_to_string(format!(
            "/sys/dev/block/{}:{}/size",
            rustix::fs::major(backing.rdev()),
            rustix::fs::minor(backing.rdev())
        ))?;
        let capacity = sectors
            .trim()
            .parse::<u64>()
            .map_err(io::Error::other)?
            .checked_mul(512)
            .ok_or_else(|| io::Error::other("storage capacity overflow"))?;
        if filesystem.files() < capacity / 16384 || capacity < 128 * 1024 * 1024 {
            return Err(io::Error::other(
                "storage requires the ext4-quota volume profile",
            ));
        }
        files::directory(&root.join(".cell"), 0o700)?;
        files::directory(&root.join("workspaces"), 0o755)?;
        File::open(root)?.sync_all()?;
        let metadata = root.join(".cell");
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(nix::libc::O_NOFOLLOW)
            .open(metadata.join("service.lock"))?;
        lock.try_lock().map_err(io::Error::other)?;
        let binary = fs::symlink_metadata(sftp)?;
        if !binary.is_file()
            || binary.uid() != 0
            || binary.mode() & 0o022 != 0
            || binary.len() > 4 * 1024 * 1024
        {
            return Err(io::Error::other(
                "SFTP executable must be a bounded root-owned trusted file",
            ));
        }
        let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id")?
            .trim()
            .to_owned();
        journal::identity(&boot)?;
        let mut journal = Journal::load(&metadata, &boot)?;
        sessions::recover(&journal, &boot)?;
        journal.boot = boot;
        journal.sessions.clear();
        for grant in journal.grants.values_mut() {
            grant.state = StorageGrantState::Revoked;
        }
        journal.save(&metadata)?;
        Ok(Self {
            root: root.to_owned(),
            metadata,
            device: device.to_owned(),
            sftp: sftp.to_owned(),
            attempt,
            capacity,
            journal,
            children: BTreeMap::new(),
            poisoned: false,
            _lock: lock,
        })
    }

    fn persist(&mut self) -> io::Result<()> {
        self.journal
            .save(&self.metadata)
            .inspect_err(|_| self.poisoned = true)
    }

    fn workspace_result(&self, id: &str) -> io::Result<StorageResult> {
        let item = self
            .journal
            .workspaces
            .get(id)
            .ok_or_else(|| io::Error::other("unknown workspace"))?;
        let usage = quota::quotactl_get(
            QuotaType::USRQUOTA,
            &self.device,
            i32::try_from(item.uid).map_err(io::Error::other)?,
        )?;
        Ok(StorageResult::Workspace {
            workspace: id.to_owned(),
            uid: item.uid,
            quota: item.quota,
            state: item.state,
            bytes: usage
                .occupied_space()
                .ok_or_else(|| io::Error::other("quota byte usage unavailable"))?,
            inodes: usage
                .allocated_inodes()
                .ok_or_else(|| io::Error::other("quota inode usage unavailable"))?,
        })
    }

    fn grant_result(&self, id: &str) -> io::Result<StorageResult> {
        let grant = self
            .journal
            .grants
            .get(id)
            .ok_or_else(|| io::Error::other("unknown grant"))?;
        Ok(StorageResult::Grant {
            grant: grant.clone(),
        })
    }

    fn control(&mut self, request: StorageRequest) -> io::Result<StorageResult> {
        if request.version != VERSION || request.storage_attempt != self.attempt {
            return Err(io::Error::other(
                "unsupported storage command or stale storage execution",
            ));
        }
        match request.action {
            StorageAction::Hello => Ok(StorageResult::Hello {
                boot: self.journal.boot.clone(),
                capacity_bytes: self.capacity,
            }),
            StorageAction::Create {
                workspace,
                uid,
                quota,
            } => {
                self.journal.create(&workspace, uid, quota, self.capacity)?;
                self.persist()?;
                if self
                    .journal
                    .workspaces
                    .get(&workspace)
                    .is_some_and(|item| item.state == StorageState::Creating)
                {
                    self.materialize(&workspace)?;
                    self.journal
                        .workspaces
                        .get_mut(&workspace)
                        .ok_or_else(|| io::Error::other("workspace disappeared"))?
                        .state = StorageState::Ready;
                    self.persist()?;
                }
                self.workspace_result(&workspace)
            }
            StorageAction::Inspect { workspace } => self.workspace_result(&workspace),
            StorageAction::Delete {
                workspace,
                uid,
                quota,
            } => {
                self.journal.delete(&workspace, uid, quota)?;
                self.persist()?;
                if self
                    .journal
                    .workspaces
                    .get(&workspace)
                    .is_some_and(|item| item.state == StorageState::Deleting)
                {
                    self.remove_files(&workspace)?;
                    self.journal
                        .workspaces
                        .get_mut(&workspace)
                        .ok_or_else(|| io::Error::other("workspace disappeared"))?
                        .state = StorageState::Removed;
                    self.persist()?;
                }
                self.workspace_result(&workspace)
            }
            StorageAction::Grant { grant } => {
                let id = grant.id.clone();
                self.journal.grant(grant, &self.attempt)?;
                self.persist()?;
                self.grant_result(&id)
            }
            StorageAction::Revoke { grant } => {
                let id = grant.id.clone();
                self.journal.revoke(grant)?;
                self.persist()?;
                self.stop_sessions(Some(&id))?;
                self.journal
                    .grants
                    .get_mut(&id)
                    .ok_or_else(|| io::Error::other("grant disappeared"))?
                    .state = StorageGrantState::Revoked;
                self.persist()?;
                self.grant_result(&id)
            }
            StorageAction::GrantStatus { grant } => self.grant_result(&grant),
        }
    }

    fn control_connection(&mut self, stream: &mut VsockStream) -> io::Result<()> {
        let result = read_request(stream)
            .and_then(|request| self.control(request))
            .unwrap_or_else(|error| StorageResult::Error {
                message: diagnostic(&error),
            });
        cell_protocol::write_frame(
            stream,
            &StorageResponse {
                version: VERSION,
                storage_attempt: self.attempt.clone(),
                result,
            },
        )
    }

    pub(crate) fn run(mut self) -> io::Result<()> {
        let mut mask = SigSet::empty();
        mask.add(Signal::SIGTERM);
        mask.add(Signal::SIGINT);
        mask.thread_block()?;
        let signals = SignalFd::with_flags(&mask, SfdFlags::SFD_NONBLOCK | SfdFlags::SFD_CLOEXEC)?;
        let control = listener(CONTROL_PORT)?;
        let data = listener(DATA_PORT)?;
        fs::write("/ready", b"workspace-service\n")?;
        let result = (|| {
            loop {
                if signals.read_signal()?.is_some() {
                    return Ok(());
                }
                self.reap()?;
                if let Some(mut stream) = accept_host(&control)?
                    && let Err(error) = self.control_connection(&mut stream)
                {
                    eprintln!("storage control: {error}");
                }
                if self.poisoned {
                    return Err(io::Error::other(
                        "storage persistence failed; admission closed",
                    ));
                }
                if let Some(mut stream) = accept_host(&data)? {
                    let request = read_request::<DataRequest>(&mut stream);
                    if let Err(error) =
                        request.and_then(|request| self.start_session(&mut stream, request))
                    {
                        let _ = cell_protocol::write_frame(
                            &mut stream,
                            &DataResponse::Error {
                                message: diagnostic(&error),
                            },
                        );
                    }
                }
                if self.poisoned {
                    return Err(io::Error::other(
                        "storage persistence failed; admission closed",
                    ));
                }
                thread::sleep(Duration::from_millis(10));
            }
        })();
        let cleanup = self.shutdown();
        result.and(cleanup)
    }

    fn shutdown(&mut self) -> io::Result<()> {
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
            eprintln!("storage session termination remains unconfirmed: {error}");
        }
    }
}

fn listener(port: u32) -> io::Result<VsockListener> {
    let listener = VsockListener::bind_with_cid_port(VMADDR_CID_ANY, port)?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}

fn accept_host(listener: &VsockListener) -> io::Result<Option<VsockStream>> {
    match listener.accept() {
        Ok((stream, address)) if address.cid() == VMADDR_CID_HOST => {
            stream.set_read_timeout(Some(Duration::from_millis(100)))?;
            stream.set_write_timeout(Some(Duration::from_millis(500)))?;
            Ok(Some(stream))
        }
        Ok(_) => Ok(None),
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(None),
        Err(error) => Err(error),
    }
}

fn read_request<T: DeserializeOwned>(stream: &mut VsockStream) -> io::Result<T> {
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut header = [0; 4];
    read_before(stream, &mut header, deadline)?;
    let length = u32::from_be_bytes(header) as usize;
    if length == 0 || length > cell_protocol::MAX_FRAME_BYTES {
        return Err(io::Error::other("invalid storage frame length"));
    }
    let mut bytes = vec![0; length];
    read_before(stream, &mut bytes, deadline)?;
    serde_json::from_slice(&bytes).map_err(io::Error::other)
}

fn read_before(
    stream: &mut VsockStream,
    mut bytes: &mut [u8],
    deadline: Instant,
) -> io::Result<()> {
    while !bytes.is_empty() {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "storage handshake deadline exceeded",
            ));
        }
        match stream.read(bytes) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "storage handshake closed",
                ));
            }
            Ok(length) => bytes = &mut bytes[length..],
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn diagnostic(error: &io::Error) -> String {
    error.to_string().chars().take(1024).collect()
}
