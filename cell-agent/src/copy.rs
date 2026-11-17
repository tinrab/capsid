use std::{
    collections::BTreeSet,
    ffi::CStr,
    fs::File,
    io::{self, Read, Write},
    os::fd::AsRawFd,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use cell_files::{Owner, Root, Snapshot};
use cell_guest::{Error, Result, Server, files::TEMPORARY_PREFIX, transport::Transport};
use cell_protocol::{
    ContentDigest, ErrorReport,
    copy::{self, Ack, Action, Receipt, Request, Response},
    ports, read_frame, write_frame,
};
use cell_relay::Handshake;
use rustix::fs::{self, AtFlags, FileType, Mode, OFlags};
use serde::{Deserialize, Serialize};

use crate::platform;

const WIRE_POLL: Duration = Duration::from_millis(100);

const REJECTION_DRAIN: Duration = Duration::from_secs(2);

const MAX_REQUEST_ID_BYTES: usize = 128;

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
    fn open() -> Result<Self> {
        let data = Root::open(platform::data_root()).map_err(io::Error::from)?;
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
                return Err(Error::Rejected("unrecognized private copy scratch entry"));
            }

            let directory = Root::open(&PathBuf::from(format!(
                "/proc/self/fd/{}/{}",
                scratch.as_raw_fd(),
                name.to_string_lossy()
            )))
            .map_err(io::Error::from)?;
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
                    return Err(Error::Rejected(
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

    fn count(&self) -> Result<usize> {
        let mut count = 0;
        for entry in fs::Dir::read_from(&self.journal)? {
            let entry = entry?;
            let name = entry.file_name();
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }

            let stat = fs::statat(&self.journal, name, AtFlags::SYMLINK_NOFOLLOW)?;
            if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile || stat.st_uid != 0 {
                return Err(Error::Rejected(
                    "invalid copy journal ownership or entry type",
                ));
            }

            if name.to_bytes().starts_with(TEMPORARY_PREFIX.as_bytes()) {
                fs::unlinkat(&self.journal, name, AtFlags::empty())?;
                continue;
            }

            if !name.to_bytes().ends_with(b".json") {
                return Err(Error::Rejected("invalid copy journal name"));
            }

            count += 1;
            if count > copy::MAX_HISTORY {
                return Err(Error::Rejected("copy journal exceeds its history limit"));
            }
        }
        Ok(count)
    }

    fn read(&self, id: &str) -> Result<Option<Record>> {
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
            return Err(Error::Rejected("invalid copy journal record"));
        }

        let mut bytes = Vec::new();
        File::from(fd)
            .take(cell_protocol::MAX_FRAME_BYTES as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > cell_protocol::MAX_FRAME_BYTES {
            return Err(Error::Rejected("copy journal record exceeds its limit"));
        }

        let record: Record = serde_json::from_slice(&bytes)?;
        if record.version != cell_protocol::VERSION {
            return Err(Error::Rejected("unsupported copy journal version"));
        }
        Ok(Some(record))
    }

    fn save(&self, id: &str, record: &Record) -> Result<()> {
        let bytes = serde_json::to_vec(record)?;
        if bytes.len() > cell_protocol::MAX_FRAME_BYTES {
            return Err(Error::Rejected("copy journal record exceeds its limit"));
        }

        cell_guest::files::write_atomic(&self.journal, &format!("{id}.json"), &bytes, 0o600)
    }
}

fn private_directory(parent: &Root, name: &CStr) -> Result<Root> {
    match fs::mkdirat(parent, name, Mode::RUSR | Mode::WUSR | Mode::XUSR) {
        Ok(()) | Err(rustix::io::Errno::EXIST) => {}
        Err(error) => return Err(error.into()),
    }

    let directory = Root::open(&PathBuf::from(format!(
        "/proc/self/fd/{}/{}",
        parent.as_raw_fd(),
        name.to_string_lossy()
    )))
    .map_err(io::Error::from)?;
    let stat = fs::fstat(&directory)?;
    if stat.st_uid != 0 || stat.st_mode & 0o077 != 0 {
        return Err(Error::Rejected(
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
        Ok(remaining.min(WIRE_POLL))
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

fn complete(wire: &mut Wire, receipt: Receipt) -> Result<()> {
    let id = receipt.request_id.clone();
    write_frame(wire, &Response::Complete { receipt })?;
    let ack: Ack = read_frame(wire)?;
    if ack.request_id != id {
        return Err(Error::Rejected("copy receipt acknowledgement mismatch"));
    }
    Ok(())
}

fn reject(wire: &mut Wire, response: &Response) -> Result<()> {
    respond(wire, response)?;
    // Keep the final diagnostic readable while an uploader stops its producer.
    // Drain only transport bytes; malformed or incomplete payloads stay private.
    wire.deadline = wire.deadline.min(Instant::now() + REJECTION_DRAIN);
    let mut discard = [0; 4096];
    while let Ok(count) = wire.read(&mut discard) {
        if count == 0 {
            break;
        }
    }
    Ok(())
}

fn respond(writer: &mut impl Write, response: &Response) -> Result<()> {
    Ok(write_frame(writer, response)?)
}

fn rejected(message: &str) -> Response {
    Response::Rejected {
        message: message.into(),
    }
}

fn valid_request(request: &Request, attempt: &str, owner: Option<Owner>) -> bool {
    request.version == cell_protocol::VERSION
        && request.attempt_id == attempt
        && owner.is_some()
        && !request.request_id.is_empty()
        && request.request_id.len() <= MAX_REQUEST_ID_BYTES
        && request
            .request_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        && request.action.validate().is_ok()
}

fn transfer(
    mut handshake: Handshake,
    attempt: &str,
    owner: &Mutex<Option<Owner>>,
    disk: &Disk,
    live: Arc<Mutex<Live>>,
    stop: Arc<AtomicBool>,
) -> Result<()> {
    let request: Request = read_frame(&mut handshake)?;
    let owner = *cell_guest::lock(owner, "copy context")?;
    if !valid_request(&request, attempt, owner) {
        return respond(
            &mut handshake,
            &rejected("invalid copy request, inactive application, boot, or service version"),
        );
    }

    {
        let mut live = cell_guest::lock(&live, "copy admission")?;
        if live.active.len() >= copy::MAX_ACTIVE || !live.active.insert(request.request_id.clone())
        {
            return respond(
                &mut handshake,
                &rejected("copy concurrency limit reached or request is already active"),
            );
        }
    }

    let _slot = Slot {
        live: Arc::clone(&live),
        id: request.request_id.clone(),
    };
    let mut wire = Wire {
        socket: handshake.into_socket(),
        deadline: Instant::now() + copy::DEADLINE,
        stop,
    };
    let root = Root::open(platform::application_root()).map_err(io::Error::from)?;
    let scratch = PathBuf::from(format!("/proc/self/fd/{}", disk.scratch.as_raw_fd()));
    match &request.action {
        Action::Download { path } => download(&mut wire, &root, path, &scratch, request.request_id),
        Action::Upload { path, identity } => {
            let Some(record) = admit_upload(&mut wire, &request, disk, &live)? else {
                return Ok(());
            };
            let upload = Upload {
                id: &request.request_id,
                identity,
                scratch: &scratch,
                disk,
            };
            upload.receive(&mut wire, record, &root, path, owner)
        }
    }
}

fn download(
    wire: &mut Wire,
    root: &Root,
    path: &[u8],
    scratch: &Path,
    request_id: String,
) -> Result<()> {
    respond(wire, &Response::Ready)?;
    let snapshot = match Snapshot::capture(root, path, scratch) {
        Ok(snapshot) => snapshot,
        Err(error) => return Ok(Snapshot::send_failure(wire, &error.report().to_string())?),
    };
    let receipt = Receipt {
        request_id,
        identity: snapshot.tree().identity().map_err(io::Error::from)?,
        entries: snapshot.tree().entries.len(),
        bytes: snapshot.size_bytes(),
    };
    if let Err(error) = snapshot.send(wire) {
        return Ok(Snapshot::send_failure(wire, &error.report().to_string())?);
    }
    complete(wire, receipt)
}

fn admit_upload(
    wire: &mut Wire,
    request: &Request,
    disk: &Disk,
    live: &Mutex<Live>,
) -> Result<Option<Record>> {
    let record = match disk.read(&request.request_id)? {
        Some(record) if record.action != request.action => {
            respond(
                wire,
                &rejected(
                    "copy request ID was already used with different contents or destination",
                ),
            )?;
            return Ok(None);
        }
        Some(record) => record,
        None => {
            let mut live = cell_guest::lock(live, "copy admission")?;
            if live.history >= copy::MAX_HISTORY {
                respond(
                    wire,
                    &rejected("copy history limit reached for this instance disk"),
                )?;
                return Ok(None);
            }

            let record = Record {
                version: cell_protocol::VERSION,
                action: request.action.clone(),
                state: State::Receiving,
            };
            disk.save(&request.request_id, &record)?;
            live.history += 1;
            record
        }
    };
    match record.state {
        State::Complete { receipt } => {
            complete(wire, receipt)?;
            Ok(None)
        }
        State::Publishing | State::Uncertain { .. } => {
            let message = "copy publication may have changed files; inspect the destination before starting a new request";
            respond(
                wire,
                &Response::Uncertain {
                    message: message.into(),
                },
            )?;
            Ok(None)
        }
        State::Receiving => Ok(Some(record)),
    }
}

struct Upload<'a> {
    id: &'a str,
    identity: &'a ContentDigest,
    scratch: &'a Path,
    disk: &'a Disk,
}

impl Upload<'_> {
    fn receive(
        &self,
        wire: &mut Wire,
        mut record: Record,
        root: &Root,
        path: &[u8],
        owner: Option<Owner>,
    ) -> Result<()> {
        respond(wire, &Response::Ready)?;
        let snapshot = match Snapshot::receive(wire, self.scratch) {
            Ok(snapshot) => snapshot,
            Err(error) => return reject(wire, &rejected(&cell_guest::diagnostic(&error))),
        };
        if snapshot.tree().identity().map_err(io::Error::from)? != *self.identity {
            return reject(
                wire,
                &rejected("received copy differs from the original upload identity"),
            );
        }

        record.state = State::Publishing;
        self.disk.save(self.id, &record)?;
        let publication = match snapshot.publish(root, path, owner) {
            Ok(publication) => publication,
            Err(error) => {
                let message = cell_guest::diagnostic(&error);
                record.state = State::Uncertain {
                    message: message.clone(),
                };
                self.disk.save(self.id, &record)?;
                return reject(wire, &Response::Uncertain { message });
            }
        };
        let receipt = Receipt {
            request_id: self.id.to_owned(),
            identity: self.identity.clone(),
            entries: publication.entries,
            bytes: publication.bytes,
        };
        record.state = State::Complete {
            receipt: receipt.clone(),
        };
        self.disk.save(self.id, &record)?;
        complete(wire, receipt)
    }
}

pub(crate) struct Service {
    owner: Arc<Mutex<Option<Owner>>>,
    server: Server,
}

impl Service {
    pub fn start(transport: &Transport, attempt: String) -> Result<Self> {
        let disk = Arc::new(Disk::open()?);
        let live = Arc::new(Mutex::new(Live {
            active: BTreeSet::new(),
            history: disk.count()?,
        }));
        let owner = Arc::new(Mutex::new(None));
        let context = Arc::clone(&owner);
        let server = Server::start(
            transport.listen(ports::COPY)?,
            "file-copy",
            move |handshake, stop| {
                transfer(
                    handshake,
                    &attempt,
                    &context,
                    &disk,
                    Arc::clone(&live),
                    stop,
                )
            },
        )?;
        Ok(Self { owner, server })
    }

    pub fn set_owner(&self, owner: Option<Owner>) -> Result<()> {
        *cell_guest::lock(&self.owner, "copy context")? = owner;
        Ok(())
    }

    pub fn check(&mut self) -> Result<()> {
        self.server.check()
    }
}
