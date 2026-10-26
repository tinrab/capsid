//! File transfers stay in the guest. Durable upload receipts live outside the
//! application overlay so a lost connection cannot silently repeat publication.

use std::{
    collections::BTreeSet,
    fs::File,
    io::{self, Read, Write},
    os::fd::{AsFd, AsRawFd},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use cell_files::{Owner, Root, Snapshot};
use cell_protocol::{
    copy::{self, Ack, Action, Receipt, Request, Response},
    forwarding::{Connections, Handshake},
    read_frame, write_frame,
};
use rustix::fs::{self, AtFlags, FileType, Mode, OFlags};
use serde::{Deserialize, Serialize};
use vsock::{VMADDR_CID_ANY, VsockListener};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u32,
    action: Action,
    state: State,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum State {
    Receiving,
    Publishing,
    Complete { receipt: Receipt },
    Uncertain { message: String },
}

struct Disk {
    journal: Root,
    scratch: Root,
}

impl Disk {
    fn open() -> io::Result<Self> {
        let data = Root::open(std::path::Path::new("/run/data"))?;
        let private = private_directory(&data, c".cell-copy")?;
        let journal = private_directory(&private, c"journal")?;
        let scratch = private_directory(&private, c"scratch")?;
        // Snapshots contain flat, numbered regular files only. Validate all
        // children before collecting a previous boot's private scratch files.
        for entry in fs::Dir::read_from(&scratch)? {
            let entry = entry?;
            let name = entry.file_name();
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            if !name.to_bytes().starts_with(b"cell-copy-")
                || !name
                    .to_bytes()
                    .iter()
                    .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
            {
                return Err(io::Error::other("unrecognized private copy scratch entry"));
            }
            let directory = Root::open(&PathBuf::from(format!(
                "/proc/self/fd/{}/{}",
                scratch.as_raw_fd(),
                name.to_string_lossy()
            )))?;
            let mut files = Vec::new();
            for child in fs::Dir::read_from(&directory)? {
                let child = child?;
                let name = child.file_name();
                if matches!(name.to_bytes(), b"." | b"..") {
                    continue;
                }
                let stat = fs::statat(&directory, name, AtFlags::SYMLINK_NOFOLLOW)?;
                if !name.to_bytes().iter().all(u8::is_ascii_digit)
                    || FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile
                {
                    return Err(io::Error::other(
                        "unrecognized copy scratch payload; collection refused",
                    ));
                }
                files.push(name.to_owned());
            }
            for name in files {
                fs::unlinkat(&directory, name, AtFlags::empty())?;
            }
            fs::unlinkat(&scratch, name, AtFlags::REMOVEDIR)?;
        }
        Ok(Self { journal, scratch })
    }

    fn count(&self) -> io::Result<usize> {
        let mut count = 0;
        for entry in fs::Dir::read_from(&self.journal)? {
            let entry = entry?;
            let name = entry.file_name();
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            let stat = fs::statat(&self.journal, name, AtFlags::SYMLINK_NOFOLLOW)?;
            if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile || stat.st_uid != 0 {
                return Err(io::Error::other(
                    "invalid copy journal ownership or entry type",
                ));
            }
            if name.to_bytes().starts_with(b".tmp-") {
                fs::unlinkat(&self.journal, name, AtFlags::empty())?;
                continue;
            }
            if !name.to_bytes().ends_with(b".json") {
                return Err(io::Error::other("invalid copy journal name"));
            }
            count += 1;
            if count > copy::MAX_HISTORY {
                return Err(io::Error::other("copy journal exceeds its history limit"));
            }
        }
        Ok(count)
    }

    fn read(&self, id: &str) -> io::Result<Option<Record>> {
        let fd = match fs::openat(
            &self.journal,
            format!("{id}.json"),
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
            Mode::empty(),
        ) {
            Ok(fd) => fd,
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let stat = fs::fstat(&fd)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile || stat.st_uid != 0 {
            return Err(io::Error::other("invalid copy journal record"));
        }
        let mut bytes = Vec::new();
        File::from(fd)
            .take(cell_protocol::MAX_FRAME_BYTES as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > cell_protocol::MAX_FRAME_BYTES {
            return Err(io::Error::other("copy journal record exceeds its limit"));
        }
        let record: Record = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
        if record.version != copy::VERSION {
            return Err(io::Error::other("unsupported copy journal version"));
        }
        Ok(Some(record))
    }

    fn save(&self, id: &str, record: &Record) -> io::Result<()> {
        let bytes = serde_json::to_vec(record).map_err(io::Error::other)?;
        if bytes.len() > cell_protocol::MAX_FRAME_BYTES {
            return Err(io::Error::other("copy journal record exceeds its limit"));
        }
        let temporary = format!(".tmp-{}", uuid::Uuid::new_v4());
        let result = (|| -> io::Result<()> {
            let mut file = File::from(fs::openat(
                &self.journal,
                temporary.as_str(),
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::RUSR | Mode::WUSR,
            )?);
            file.write_all(&bytes)?;
            file.sync_all()?;
            fs::renameat(
                &self.journal,
                temporary.as_str(),
                &self.journal,
                format!("{id}.json"),
            )?;
            fs::fsync(&self.journal)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::unlinkat(&self.journal, temporary.as_str(), AtFlags::empty());
        }
        result
    }
}

fn private_directory(parent: &Root, name: &std::ffi::CStr) -> io::Result<Root> {
    match fs::mkdirat(parent, name, Mode::RUSR | Mode::WUSR | Mode::XUSR) {
        Ok(()) | Err(rustix::io::Errno::EXIST) => {}
        Err(error) => return Err(error.into()),
    }
    let directory = Root::open(&PathBuf::from(format!(
        "/proc/self/fd/{}/{}",
        parent.as_raw_fd(),
        name.to_string_lossy()
    )))?;
    let stat = fs::fstat(&directory)?;
    if stat.st_uid != 0 || stat.st_mode & 0o077 != 0 {
        return Err(io::Error::other(
            "copy state directory must be private and owned by guest root",
        ));
    }
    Ok(directory)
}

#[derive(Default)]
struct Live {
    active: BTreeSet<String>,
    history: usize,
}
struct Slot {
    live: Arc<Mutex<Live>>,
    id: String,
}
impl Drop for Slot {
    fn drop(&mut self) {
        if let Ok(mut live) = self.live.lock() {
            live.active.remove(&self.id);
        }
    }
}

struct Wire {
    socket: socket2::Socket,
    deadline: Instant,
    stop: Arc<AtomicBool>,
}
impl Wire {
    fn budget(&self) -> io::Result<Duration> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() || self.stop.load(Ordering::Acquire) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(remaining.min(Duration::from_millis(100)))
    }
}
impl Read for Wire {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        loop {
            self.socket.set_read_timeout(Some(self.budget()?))?;
            match self.socket.read(bytes) {
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock
                            | io::ErrorKind::TimedOut
                            | io::ErrorKind::Interrupted
                    ) =>
                {
                    continue;
                }
                result => return result,
            }
        }
    }
}
impl Write for Wire {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        loop {
            self.socket.set_write_timeout(Some(self.budget()?))?;
            match self.socket.write(bytes) {
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock
                            | io::ErrorKind::TimedOut
                            | io::ErrorKind::Interrupted
                    ) =>
                {
                    continue;
                }
                result => return result,
            }
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        self.socket.flush()
    }
}

fn complete(wire: &mut Wire, receipt: Receipt) -> io::Result<()> {
    let id = receipt.request_id.clone();
    write_frame(wire, &Response::Complete { receipt })?;
    let ack: Ack = read_frame(wire)?;
    if ack.request_id != id {
        return Err(io::Error::other("copy receipt acknowledgement mismatch"));
    }
    Ok(())
}

fn reject(wire: &mut Wire, response: &Response) -> io::Result<()> {
    write_frame(wire, response)?;
    // Keep the final diagnostic readable while an uploader stops its producer.
    // Drain only transport bytes; malformed or incomplete payloads stay private.
    wire.deadline = wire.deadline.min(Instant::now() + Duration::from_secs(2));
    let mut discard = [0; 4096];
    while let Ok(count) = wire.read(&mut discard) {
        if count == 0 {
            break;
        }
    }
    Ok(())
}

fn transfer(
    mut handshake: Handshake,
    attempt: &str,
    owner: &Mutex<Option<Owner>>,
    disk: &Disk,
    live: Arc<Mutex<Live>>,
    stop: Arc<AtomicBool>,
) -> io::Result<()> {
    let request: Request = read_frame(&mut handshake)?;
    let owner = *owner
        .lock()
        .map_err(|_| io::Error::other("copy context lock poisoned"))?;
    let path = match &request.action {
        Action::Download { path } | Action::Upload { path, .. } => path,
    };
    let valid = request.version == copy::VERSION
        && request.attempt_id == attempt
        && owner.is_some()
        && !request.request_id.is_empty()
        && request.request_id.len() <= 128
        && request
            .request_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        && path.starts_with(b"/")
        && path.len() <= cell_files::MAX_PATH
        && !path.contains(&0)
        && !path.split(|byte| *byte == b'/').any(|part| part == b"..");
    if !valid {
        return write_frame(
            &mut handshake,
            &Response::Rejected {
                message: "invalid copy request, inactive application, boot, or service version"
                    .into(),
            },
        );
    }
    {
        let mut live = live
            .lock()
            .map_err(|_| io::Error::other("copy admission lock poisoned"))?;
        if live.active.len() >= copy::MAX_ACTIVE || !live.active.insert(request.request_id.clone())
        {
            return write_frame(
                &mut handshake,
                &Response::Rejected {
                    message: "copy concurrency limit reached or request is already active".into(),
                },
            );
        }
    }
    let _slot = Slot {
        live: Arc::clone(&live),
        id: request.request_id.clone(),
    };
    let mut wire = Wire {
        socket: handshake.into_socket(),
        deadline: Instant::now() + Duration::from_secs(copy::DEADLINE_SECS),
        stop,
    };
    let root = Root::open(std::path::Path::new("/run/app"))?;
    let scratch = PathBuf::from(format!("/proc/self/fd/{}", disk.scratch.as_raw_fd()));
    match &request.action {
        Action::Download { path } => {
            write_frame(&mut wire, &Response::Ready)?;
            let snapshot = match Snapshot::capture(&root, path, &scratch) {
                Ok(snapshot) => snapshot,
                Err(error) => return Snapshot::send_failure(&mut wire, &error.to_string()),
            };
            let receipt = Receipt {
                request_id: request.request_id,
                identity: snapshot.tree().identity()?,
                entries: snapshot.tree().entries.len(),
                bytes: snapshot.size_bytes(),
            };
            if let Err(error) = snapshot.send(&mut wire) {
                return Snapshot::send_failure(&mut wire, &error.to_string());
            }
            complete(&mut wire, receipt)
        }
        Action::Upload { path, identity } => {
            if identity.len() != 64
                || !identity
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            {
                return write_frame(
                    &mut wire,
                    &Response::Rejected {
                        message: "invalid copy manifest identity".into(),
                    },
                );
            }
            let mut record = match disk.read(&request.request_id)? {
                Some(record) if record.action != request.action => return write_frame(&mut wire, &Response::Rejected { message: "copy request ID was already used with different contents or destination".into() }),
                Some(record) => record,
                None => {
                    let mut live = live.lock().map_err(|_| io::Error::other("copy admission lock poisoned"))?;
                    if live.history >= copy::MAX_HISTORY { return write_frame(&mut wire, &Response::Rejected { message: "copy history limit reached for this instance disk".into() }); }
                    let record = Record { version: copy::VERSION, action: request.action.clone(), state: State::Receiving };
                    disk.save(&request.request_id, &record)?; live.history += 1;
                    record
                },
            };
            match record.state {
                State::Complete { receipt } => return complete(&mut wire, receipt),
                State::Publishing | State::Uncertain { .. } => return write_frame(&mut wire, &Response::Uncertain { message: "copy publication may have changed files; inspect the destination before starting a new request".into() }),
                State::Receiving => {},
            }
            write_frame(&mut wire, &Response::Ready)?;
            let snapshot = match Snapshot::receive(&mut wire, &scratch) {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    return reject(
                        &mut wire,
                        &Response::Rejected {
                            message: error.to_string().chars().take(256).collect(),
                        },
                    );
                }
            };
            if snapshot.tree().identity()? != *identity {
                return reject(
                    &mut wire,
                    &Response::Rejected {
                        message: "received copy differs from the original upload identity".into(),
                    },
                );
            }
            record.state = State::Publishing;
            disk.save(&request.request_id, &record)?;
            let publication = match snapshot.publish(&root, path, owner) {
                Ok(publication) => publication,
                Err(error) => {
                    let message = error.to_string().chars().take(256).collect::<String>();
                    record.state = State::Uncertain {
                        message: message.clone(),
                    };
                    disk.save(&request.request_id, &record)?;
                    return reject(&mut wire, &Response::Uncertain { message });
                }
            };
            let receipt = Receipt {
                request_id: request.request_id.clone(),
                identity: identity.clone(),
                entries: publication.entries,
                bytes: publication.bytes,
            };
            record.state = State::Complete {
                receipt: receipt.clone(),
            };
            disk.save(&request.request_id, &record)?;
            complete(&mut wire, receipt)
        }
    }
}

pub(crate) struct Service {
    owner: Arc<Mutex<Option<Owner>>>,
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<io::Result<()>>>,
}
impl Service {
    pub fn start(attempt: String) -> io::Result<Self> {
        let disk = Arc::new(Disk::open()?);
        let live = Arc::new(Mutex::new(Live {
            active: BTreeSet::new(),
            history: disk.count()?,
        }));
        let owner = Arc::new(Mutex::new(None));
        let context = Arc::clone(&owner);
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);
        let listener = VsockListener::bind_with_cid_port(VMADDR_CID_ANY, copy::PORT)?;
        listener.set_nonblocking(true)?;
        let worker = thread::Builder::new()
            .name("file-copy".into())
            .stack_size(256 * 1024)
            .spawn(move || {
                let mut connections = Connections::default();
                while !stopping.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            let disk = Arc::clone(&disk);
                            let live = Arc::clone(&live);
                            let owner = Arc::clone(&context);
                            let attempt = attempt.clone();
                            connections.spawn(move |stop| {
                                let handshake =
                                    Handshake::new(stream.as_fd().try_clone_to_owned()?.into());
                                transfer(handshake, &attempt, &owner, &disk, live, stop)
                            })?;
                        }
                        Err(error)
                            if matches!(
                                error.kind(),
                                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                            ) =>
                        {
                            thread::sleep(Duration::from_millis(10))
                        }
                        Err(error) => return Err(error),
                    }
                }
                Ok(())
            })?;
        Ok(Self {
            owner,
            stop,
            worker: Some(worker),
        })
    }
    pub fn set_owner(&self, owner: Option<Owner>) -> io::Result<()> {
        *self
            .owner
            .lock()
            .map_err(|_| io::Error::other("copy context lock poisoned"))? = owner;
        Ok(())
    }
    pub fn check(&mut self) -> io::Result<()> {
        if self
            .worker
            .as_ref()
            .is_some_and(|worker| worker.is_finished())
        {
            return match self
                .worker
                .take()
                .ok_or_else(|| io::Error::other("missing copy service"))?
                .join()
            {
                Ok(Err(error)) => Err(error),
                _ => Err(io::Error::other("copy service stopped unexpectedly")),
            };
        }
        Ok(())
    }
}
impl Drop for Service {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
