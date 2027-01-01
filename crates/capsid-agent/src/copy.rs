use std::{
    collections::BTreeSet,
    fs::File,
    io::{self, BufWriter, Read, Write},
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_core::{
    IgnoreNotFound, files, len_u64,
    sync::lock,
    units::{KIB, bytes_usize},
};
use capsid_file::{
    Durability, Owner, Root, Snapshot,
    operations::{self, Opening, Page, Part, Removal},
    send_failure,
};
use capsid_guest::{Error, Result, Server, files::fd_path, transport::Transport};
use capsid_protocol::{
    AttemptId, ContentDigest, HashingWriter, MAX_FRAME_BYTES, RequestId,
    copy::{self, Ack, Action, Measured, Receipt, Request, Response},
    fs::{Operation, Reply},
    ports, read_bounded, read_frame, reason, write_frame,
};
use capsid_relay::{Handshake, StopFlag};
use rustix::fs::{self, AtFlags, FileType, Mode, OFlags};
use serde::{Deserialize, Serialize};

use crate::{identity, layer, pause::Pause, platform, tree, trust};

const WIRE_INTERVAL: Duration = Duration::from_millis(100);

const REJECTION_GRACE: Duration = Duration::from_secs(2);

const LAYER_BUFFER_BYTES: usize = bytes_usize(256 * KIB);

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
        let data = Root::open(platform::data_root())?;
        let private = private_directory(&data, platform::COPY_STATE)?;
        let journal = private_directory(&private, "journal")?;
        let scratch = private_directory(&private, "scratch")?;
        // Snapshots contain flat, numbered regular files only. Validate all
        // children before collecting a previous boot's private scratch files.
        for entry in fs::Dir::read_from(&scratch)? {
            let entry = entry?;
            let name = entry.file_name();
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }

            if !name.to_bytes().starts_with(b"capsid-copy-")
                || !name
                    .to_bytes()
                    .iter()
                    .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
            {
                return Err(Error::corrupt("unrecognized private copy scratch entry"));
            }

            let directory = Root::open(&fd_path(&scratch).join(&*name.to_string_lossy()))?;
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
                    return Err(Error::corrupt(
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
                return Err(Error::corrupt(
                    "invalid copy journal ownership or entry type",
                ));
            }

            if name.to_str().is_ok_and(files::is_atomic_temporary) {
                fs::unlinkat(&self.journal, name, AtFlags::empty())?;
                continue;
            }

            if !name.to_bytes().ends_with(b".json") {
                return Err(Error::invalid("invalid copy journal name"));
            }

            count += 1;
            if count > copy::MAX_HISTORY {
                return Err(Error::conflict("copy journal exceeds its history limit"));
            }
        }
        Ok(count)
    }

    fn read(&self, id: RequestId) -> Result<Option<Record>> {
        let Some(fd) = fs::openat(
            &self.journal,
            format!("{id}.json"),
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
            Mode::empty(),
        )
        .ignore_not_found()?
        else {
            return Ok(None);
        };
        let stat = fs::fstat(&fd)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile || stat.st_uid != 0 {
            return Err(Error::corrupt("invalid copy journal record"));
        }

        let bytes = read_bounded(File::from(fd), len_u64(MAX_FRAME_BYTES))?;
        let record: Record = serde_json::from_slice(&bytes).map_err(|error| {
            Error::corrupt("a copy journal record does not parse").with_source(error)
        })?;
        if record.version != capsid_protocol::VERSION {
            return Err(Error::corrupt("unsupported copy journal version"));
        }
        Ok(Some(record))
    }

    fn save(&self, id: RequestId, record: &Record) -> Result<()> {
        let bytes = serde_json::to_vec(record)?;
        if bytes.len() > MAX_FRAME_BYTES {
            return Err(Error::corrupt("copy journal record exceeds its limit"));
        }

        Ok(files::atomic_write_at(
            &self.journal,
            &format!("{id}.json"),
            0o600,
            |file| file.write_all(&bytes),
        )?)
    }
}

fn private_directory(parent: &Root, name: &str) -> Result<Root> {
    files::ensure_directory_at(parent, name, 0o700)?;
    let directory = Root::open(&fd_path(parent).join(name))?;
    files::require_private(&directory)?;
    Ok(directory)
}

#[derive(Default)]
struct Live {
    active: BTreeSet<RequestId>,

    history: usize,
}

struct Slot {
    live: Arc<Mutex<Live>>,

    id: RequestId,
}

impl Slot {
    fn take(live: &Arc<Mutex<Live>>, id: RequestId) -> Result<Self> {
        let mut held = lock(live);
        if held.active.len() >= copy::MAX_ACTIVE {
            return Err(Error::busy(format!(
                "at most {} copies run at once",
                copy::MAX_ACTIVE
            )));
        }

        if !held.active.insert(id) {
            return Err(Error::conflict("the copy is already running"));
        }

        Ok(Self {
            live: Arc::clone(live),
            id,
        })
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        lock(&self.live).active.remove(&self.id);
    }
}

struct Wire {
    socket: socket2::Socket,

    deadline: Instant,

    stop: StopFlag,
}

impl Wire {
    fn budget(&self) -> io::Result<Duration> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() || self.stop.is_stopped() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(remaining.min(WIRE_INTERVAL))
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
                    ) => {}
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
                    ) => {}
                result => return result,
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.socket.flush()
    }
}

fn complete(wire: &mut Wire, receipt: Receipt) -> Result<()> {
    let id = receipt.request_id;
    write_frame(wire, &Response::Complete { receipt })?;
    let ack: Ack = read_frame(wire)?;
    if ack.request_id != id {
        return Err(Error::invalid("copy receipt acknowledgement mismatch"));
    }
    Ok(())
}

fn reject(wire: &mut Wire, response: &Response) -> Result<()> {
    respond(wire, response)?;
    // Keep the final diagnostic readable while an uploader stops its producer.
    // Drain only transport bytes; malformed or incomplete payloads stay private.
    wire.deadline = wire.deadline.min(Instant::now() + REJECTION_GRACE);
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

// A tree leaves only from an output after the application succeeded; every
// other action needs the running application's owner.
fn check_request(
    request: &Request,
    attempt: AttemptId,
    owner: Option<Owner>,
    outputs: &[String],
) -> Result<()> {
    if request.version != capsid_protocol::VERSION {
        return Err(Error::invalid("unsupported copy version"));
    }

    if request.attempt_id != attempt {
        return Err(Error::conflict("the copy names another attempt"));
    }

    let allowed = match &request.action {
        Action::Tree { path } => outputs.iter().any(|output| output.as_bytes() == path),
        _ => owner.is_some(),
    };
    if !allowed {
        return Err(Error::conflict(match &request.action {
            Action::Tree { .. } => "the directory is not an output of a finished application",
            _ => "the application is not running",
        }));
    }
    Ok(request.action.validate()?)
}

fn transfer(
    mut handshake: Handshake,
    attempt: AttemptId,
    gate: &Mutex<Gate>,
    disk: &Disk,
    live: &Arc<Mutex<Live>>,
    stop: StopFlag,
) -> Result<()> {
    let request: Request = read_frame(&mut handshake)?;
    let (owner, outputs) = {
        let gate = lock(gate);
        (gate.owner, gate.outputs.clone())
    };
    if let Err(error) = check_request(&request, attempt, owner, &outputs) {
        return respond(&mut handshake, &rejected(&reason::of(&error)));
    }

    // An operation on files takes no copy slot: it is small, keeps no
    // receipt, and is safe to send again.
    let _slot = if matches!(request.action, Action::Fs { .. }) {
        None
    } else {
        match Slot::take(live, request.request_id) {
            Ok(slot) => Some(slot),
            Err(error) => {
                return respond(&mut handshake, &rejected(&reason::of(&error)));
            }
        }
    };
    let mut wire = Wire {
        socket: handshake.into_socket(),
        deadline: Instant::now() + request.action.deadline(),
        stop,
    };
    let root = Root::open(platform::application_root())?;
    let scratch = fd_path(&disk.scratch);
    match &request.action {
        Action::Fs { operation } => serve_files(&mut wire, &root, operation, owner),
        Action::Layer => send_layer(&mut wire, request.request_id),
        Action::Tree { path } => send_tree(&mut wire, request.request_id, path),
        Action::Download { path } => download(&mut wire, &root, path, &scratch, request.request_id),
        Action::Upload {
            path,
            identity,
            durable,
        } => {
            let Some(record) = admit_upload(&mut wire, &request, disk, live)? else {
                return Ok(());
            };
            let upload = Upload {
                id: request.request_id,
                identity,
                durability: if *durable {
                    Durability::Synced
                } else {
                    Durability::Unsynced
                },
                scratch: &scratch,
                disk,
            };
            upload.receive(&mut wire, record, &root, path, owner)
        }
    }
}

// Runs one operation on the application's files, as the copy owner, and
// answers with its reply; a read's bytes follow the reply.
fn serve_files(
    wire: &mut Wire,
    root: &Root,
    operation: &Operation,
    owner: Option<Owner>,
) -> Result<()> {
    let mut sent = Vec::new();
    (&mut *wire)
        .take(operation.sent_bytes())
        .read_to_end(&mut sent)?;
    if len_u64(sent.len()) != operation.sent_bytes() {
        return Err(Error::invalid("a file write ended before its data"));
    }

    let mut data = Vec::new();
    let result = match operation {
        Operation::Stat { path, follow } => {
            let entry = if *follow {
                operations::stat(root, path)
            } else {
                operations::lstat(root, path)
            };
            entry.map(|entry| Reply::Stat { entry })
        }
        Operation::List { path, after } => operations::list(root, path, after.as_deref())
            .map(|Page { entries, next }| Reply::Listed { entries, next }),
        Operation::Read {
            path,
            offset,
            length,
        } => operations::read(root, path, *offset, *length).map(|Part { bytes, end }| {
            data = bytes;
            Reply::Read {
                length: len_u64(data.len()),
                end,
            }
        }),
        Operation::Write {
            path,
            offset,
            create,
            truncate,
            mode,
            ..
        } => {
            let opening = Opening {
                create: *create,
                truncate: *truncate,
                mode: *mode,
            };
            operations::write(root, path, *offset, &sent, opening, owner).map(|()| Reply::Done)
        }
        Operation::Set {
            path,
            mode,
            size,
            times,
        } => operations::set(root, path, *mode, *size, *times).map(|()| Reply::Done),
        Operation::Mkdir { path, parents } => {
            let made = if *parents {
                operations::mkdir_all(root, path, owner)
            } else {
                operations::mkdir(root, path, owner)
            };
            made.map(|()| Reply::Done)
        }
        Operation::Remove {
            path,
            recursive,
            missing_ok,
        } => {
            let removal = Removal {
                recursive: *recursive,
                missing_ok: *missing_ok,
            };
            operations::remove(root, path, removal).map(|()| Reply::Done)
        }
        Operation::Rename { from, to } => operations::rename(root, from, to).map(|()| Reply::Done),
    };
    let reply = result.unwrap_or_else(|error| Reply::Failed {
        failure: error.category(),
        reason: reason::of(&error),
    });
    write_frame(&mut *wire, &reply)?;
    wire.write_all(&data)?;
    wire.flush()?;
    Ok(())
}

fn download(
    wire: &mut Wire,
    root: &Root,
    path: &[u8],
    scratch: &Path,
    request_id: RequestId,
) -> Result<()> {
    respond(wire, &Response::Ready)?;
    let snapshot = match Snapshot::capture(root, path, scratch) {
        Ok(snapshot) => snapshot,
        Err(error) => return Ok(send_failure(wire, &reason::of(&error))?),
    };
    let receipt = Receipt {
        request_id,
        identity: snapshot.tree().identity()?,
        entries: snapshot.tree().entries.len(),
        bytes: snapshot.size_bytes(),
    };
    if let Err(error) = snapshot.send(wire) {
        return Ok(send_failure(wire, &reason::of(&error))?);
    }
    complete(wire, receipt)
}

// Pauses every guest process, measures the layer, sends it, and resumes
// them: the two passes read the same files only while nothing changes them.
// `Ready` goes out first, since measuring can outlast the host's handshake.
fn send_layer(wire: &mut Wire, request_id: RequestId) -> Result<()> {
    let Some(upper) = platform::upper_directory() else {
        return respond(
            wire,
            &rejected(
                "commit takes a Firecracker or gVisor sandbox; this one's agent cannot see its changes",
            ),
        );
    };

    respond(wire, &Response::Ready)?;
    let mut pause = Pause::default();
    let result = match pause.stop_all() {
        Ok(()) => {
            // gVisor may still hold writes that the upper directory doesn't show.
            fs::sync();
            match identity::state_directory().and_then(trust::Record::load) {
                Ok(record) => send_measured(wire, request_id, |out, limit| {
                    layer::write(upper, record.as_ref(), out, limit)
                }),
                Err(error) => refuse_measured(wire, &error),
            }
        }
        Err(error) => refuse_measured(wire, &error),
    };
    let released = pause.release();
    result.and(released)
}

// Sends a directory the application wrote. The application has ended, so
// nothing should change the files between the two passes; if something did,
// the host refuses what it got.
fn send_tree(wire: &mut Wire, request_id: RequestId, path: &[u8]) -> Result<()> {
    respond(wire, &Response::Ready)?;
    send_measured(wire, request_id, |out, limit| tree::write(path, out, limit))
}

// Writes a tar twice, to measure it and to send it, so that the host can still
// be told why it gets none until the first byte leaves.
fn send_measured(
    wire: &mut Wire,
    request_id: RequestId,
    write: impl Fn(&mut dyn Write, u64) -> Result<usize>,
) -> Result<()> {
    let mut measure = HashingWriter::new(io::sink());
    if let Err(error) = write(&mut measure, copy::MAX_LAYER_BYTES) {
        return refuse_measured(wire, &error);
    }

    let (bytes, digest) = (measure.length(), measure.digest());
    write_frame(
        &mut *wire,
        &Measured::Ready {
            bytes,
            digest: digest.clone(),
        },
    )?;
    let mut sent = HashingWriter::new(BufWriter::with_capacity(LAYER_BUFFER_BYTES, &mut *wire));
    let entries = write(&mut sent, bytes)?;
    sent.flush()?;
    if sent.length() != bytes || sent.digest() != digest {
        return Err(Error::conflict("the files changed while they were sent"));
    }

    drop(sent);
    complete(
        wire,
        Receipt {
            request_id,
            identity: digest,
            entries,
            bytes,
        },
    )
}

fn refuse_measured(wire: &mut Wire, error: &Error) -> Result<()> {
    let message = reason::of(error);
    Ok(write_frame(wire, &Measured::Rejected { message })?)
}

fn admit_upload(
    wire: &mut Wire,
    request: &Request,
    disk: &Disk,
    live: &Mutex<Live>,
) -> Result<Option<Record>> {
    let record = match disk.read(request.request_id)? {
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
            let mut live = lock(live);
            if live.history >= copy::MAX_HISTORY {
                respond(
                    wire,
                    &rejected("copy history limit reached for this instance disk"),
                )?;
                return Ok(None);
            }

            let record = Record {
                version: capsid_protocol::VERSION,
                action: request.action.clone(),
                state: State::Receiving,
            };
            disk.save(request.request_id, &record)?;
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
    id: RequestId,

    identity: &'a ContentDigest,

    durability: Durability,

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
            Err(error) => return reject(wire, &rejected(&reason::of(&error))),
        };
        if snapshot.tree().identity()? != *self.identity {
            return reject(
                wire,
                &rejected("received copy differs from the original upload identity"),
            );
        }

        record.state = State::Publishing;
        self.disk.save(self.id, &record)?;
        let publication = match snapshot.publish(root, path, owner, self.durability) {
            Ok(publication) => publication,
            Err(error) => {
                let message = reason::of(&error);
                record.state = State::Uncertain {
                    message: message.clone(),
                };
                self.disk.save(self.id, &record)?;
                return reject(wire, &Response::Uncertain { message });
            }
        };
        let receipt = Receipt {
            request_id: self.id,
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

// Who may copy: the running application's owner, and the outputs whose
// trees may leave.
#[derive(Default)]
struct Gate {
    owner: Option<Owner>,

    outputs: Vec<String>,
}

pub(crate) struct Service {
    gate: Arc<Mutex<Gate>>,

    server: Server,
}

impl Service {
    pub(crate) fn start(transport: &Transport, attempt: AttemptId) -> Result<Self> {
        let disk = Arc::new(Disk::open()?);
        let live = Arc::new(Mutex::new(Live {
            active: BTreeSet::new(),
            history: disk.count()?,
        }));
        let gate = Arc::new(Mutex::new(Gate::default()));
        let context = Arc::clone(&gate);
        let server = Server::start(
            transport.listen(ports::COPY)?,
            "file-copy",
            move |handshake, stop| transfer(handshake, attempt, &context, &disk, &live, stop),
        )?;
        Ok(Self { gate, server })
    }

    pub(crate) fn set_owner(&self, owner: Option<Owner>) {
        lock(&self.gate).owner = owner;
    }

    pub(crate) fn set_outputs(&self, outputs: Vec<String>) {
        lock(&self.gate).outputs = outputs;
    }

    pub(crate) fn check(&mut self) -> Result<()> {
        self.server.check()
    }
}
