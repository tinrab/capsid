use std::{
    fs,
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
};

use capsid_core::{
    frame, len_u64,
    units::{KIB, MIB, bytes_usize},
};
use capsid_database::{Result, StoreError};
use capsid_host::{
    Error as HostError,
    secret::{Context, MAX_SECRET_BYTES, SealedReader, SealedWriter, SealingKey, StreamBinding},
};
use capsid_model::{
    AuthorityEpoch,
    release::RELEASE,
    snapshot::{SNAPSHOT_FORMAT, SnapshotHeader},
    versions,
};
use capsid_raft::MemberId;
use serde::Deserialize;
use uuid::Uuid;

use crate::{
    database::{Database, registry_path},
    log::log_path,
    replica::Authority,
    succession::{Succession, Successor, succeed},
};

const MAGIC: &[u8; 8] = b"CAPSIDS1";

const MAX_HEADER_BYTES: usize = bytes_usize(64 * KIB);

const MAX_IDENTITY_BYTES: u64 = MIB;

// Both databases at one replicated entry, built by the leader.
pub struct Backup {
    pub epoch: AuthorityEpoch,

    pub era: u64,

    pub member: MemberId,

    pub index: u64,

    pub file: fs::File,
}

impl Authority {
    // Builds a snapshot of both databases at the applied entry; only the
    // leader makes one, so it holds every committed change.
    pub fn backup(&self) -> Result<Backup> {
        let replica = &self.0;
        if !replica.leader() {
            return Err(StoreError::NotLeader);
        }

        let raft = replica.group.raft.clone();
        let log = log_path(&replica.paths[&Database::Controller]);
        let mut file = replica
            .group
            .run(async move { capsid_raft::backup(&raft, &log).await })??;
        let index = capsid_raft::backup_index(&mut file)?;
        file.seek(SeekFrom::Start(0))?;
        Ok(Backup {
            epoch: replica.epoch,
            era: self.era(),
            member: replica.member,
            index,
            file,
        })
    }

    // Takes what was deleted or overwritten in the databases out of this
    // controller's files.
    pub fn compact(&self) -> Result<()> {
        let replica = &self.0;
        let raft = replica.group.raft.clone();
        let log = log_path(&replica.paths[&Database::Controller]);
        let databases: Vec<_> = replica.paths.values().cloned().collect();
        replica
            .group
            .run(async move { capsid_raft::compact(&raft, &log, &databases).await })??;
        Ok(())
    }
}

// Writes a snapshot file: the header, then a copy of it, the cluster
// identity, and the backup, encrypted under a new key that the root key
// seals. The copy authenticates the header, which stays readable.
pub fn write_snapshot(
    out: &mut impl Write,
    mut header: SnapshotHeader,
    root: &SealingKey,
    identity: &[u8],
    backup: &mut impl Read,
) -> Result<SnapshotHeader> {
    let key = SealingKey::random()?;
    header.format = SNAPSHOT_FORMAT;
    RELEASE.clone_into(&mut header.release);
    header.data_key = root.seal_key(Context::snapshot_key(header.authority, header.id)?, &key)?;
    let encoded = serde_json::to_vec(&header)?;
    out.write_all(MAGIC)?;
    frame::write_prefixed(out, &encoded, MAX_HEADER_BYTES)?;
    let inner = serde_json::to_vec(&authenticated(&header))?;
    let inner_length = frame::header(inner.len(), MAX_HEADER_BYTES)?;
    let length = len_u64(identity.len());
    if length > MAX_IDENTITY_BYTES {
        return Err(invalid_snapshot("identity is too large"));
    }

    let length = length.to_be_bytes();
    let mut payload = inner_length
        .as_slice()
        .chain(inner.as_slice())
        .chain(length.as_slice())
        .chain(identity)
        .chain(backup);
    let mut writer = SealedWriter::new(&mut *out, &key, binding(&header));
    loop {
        let chunk = read_chunk(&mut payload)?;
        if chunk.is_empty() {
            break;
        }

        writer.data(&chunk)?;
    }

    writer.finish()?;
    out.flush()?;
    Ok(header)
}

fn binding(header: &SnapshotHeader) -> StreamBinding {
    StreamBinding {
        authority: header.authority,
        snapshot: header.id,
    }
}

// The header without the sealed data key, as the payload repeats it.
fn authenticated(header: &SnapshotHeader) -> SnapshotHeader {
    SnapshotHeader {
        data_key: Vec::new(),
        ..header.clone()
    }
}

fn read_frame(input: &mut impl Read, max: usize) -> Result<Vec<u8>> {
    frame::read_prefixed(input, max).map_err(|error| match error.kind() {
        io::ErrorKind::UnexpectedEof => invalid_snapshot("truncated"),
        io::ErrorKind::InvalidData => invalid_snapshot("a frame is empty or too large"),
        _ => error.into(),
    })
}

fn read_chunk(input: &mut impl Read) -> Result<Vec<u8>> {
    let mut chunk = Vec::with_capacity(MAX_SECRET_BYTES);
    input
        .take(len_u64(MAX_SECRET_BYTES))
        .read_to_end(&mut chunk)?;
    Ok(chunk)
}

fn invalid_snapshot(message: &'static str) -> StoreError {
    StoreError::invalid(format!("invalid snapshot file: {message}"))
}

pub fn read_header(input: &mut impl Read) -> Result<SnapshotHeader> {
    let mut magic = [0; 8];
    input
        .read_exact(&mut magic)
        .map_err(|error| invalid_snapshot("too short").with_source(error))?;
    if &magic != MAGIC {
        return Err(invalid_snapshot("not a Capsid snapshot"));
    }

    let encoded = read_frame(input, MAX_HEADER_BYTES)?;
    let origin: Origin = serde_json::from_slice(&encoded)?;
    if origin.format != SNAPSHOT_FORMAT {
        return Err(foreign(
            "format",
            origin.format,
            SNAPSHOT_FORMAT,
            &origin.release,
        ));
    }
    Ok(serde_json::from_slice(&encoded)?)
}

// What the headers of all formats say.
// no-slop-allow: require-deny-unknown-fields -- another release may have written the rest
#[derive(Deserialize)]
struct Origin {
    format: u32,

    release: String,
}

fn foreign(what: &str, theirs: u32, ours: u32, release: &str) -> StoreError {
    StoreError::invalid(format!(
        "the snapshot has {what} {theirs} and this release {ours}; restore it with release {release:?}, which made it"
    ))
}

// The decrypted payload of a snapshot file, read after its header.
struct Payload<'a, R> {
    records: SealedReader<'a, R>,

    buffer: Vec<u8>,

    position: usize,
}

impl<R: Read> Payload<'_, R> {
    // Whether another chunk was read.
    fn next(&mut self) -> Result<bool> {
        let record = self.records.next_chunk().map_err(|error| match error {
            HostError::Io(error) => error.into(),
            error => {
                invalid_snapshot("a chunk does not open; the file is damaged").with_source(error)
            }
        })?;
        match record {
            Some(chunk) => {
                self.buffer = chunk.expose().to_vec();
                self.position = 0;
                Ok(true)
            }
            None => Ok(false),
        }
    }
}

impl<R: Read> Read for Payload<'_, R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        while self.position == self.buffer.len() {
            if !self.next().map_err(StoreError::into_io)? {
                return Ok(0);
            }
        }

        let count = out.len().min(self.buffer.len() - self.position);
        out[..count].copy_from_slice(&self.buffer[self.position..self.position + count]);
        self.position += count;
        Ok(count)
    }
}

// What a snapshot file gave.
pub struct RestoredSnapshot {
    pub header: SnapshotHeader,

    // The cluster identity of the controller that made it.
    pub identity: Vec<u8>,

    pub succession: Succession,
}

// Writes both databases of a snapshot file, opened by the root key, into a new
// directory, as the state of `successor`, which goes on with it alone.
pub fn restore_snapshot(
    input: &mut impl Read,
    controller: &Path,
    root: &SealingKey,
    successor: &Successor,
) -> Result<RestoredSnapshot> {
    let header = read_header(input)?;
    if header.schema != versions::STORE_SCHEMA {
        return Err(foreign(
            "schema",
            header.schema,
            versions::STORE_SCHEMA,
            &header.release,
        ));
    }

    let key = root
        .open_key(
            Context::snapshot_key(header.authority, header.id)?,
            &header.data_key,
        )
        .map_err(|error| {
            StoreError::denied("the key does not open this snapshot").with_source(error)
        })?;
    let mut payload = Payload {
        records: SealedReader::new(input, &key, binding(&header)),
        buffer: Vec::new(),
        position: 0,
    };
    let inner = read_frame(&mut payload, MAX_HEADER_BYTES)?;
    let inner: SnapshotHeader = serde_json::from_slice(&inner)?;
    if inner != authenticated(&header) {
        return Err(invalid_snapshot("the header was changed"));
    }

    let mut length = [0; 8];
    payload.read_exact(&mut length)?;
    let length = u64::from_be_bytes(length);
    if length > MAX_IDENTITY_BYTES {
        return Err(invalid_snapshot("identity is too large"));
    }

    let length = usize::try_from(length)
        .map_err(|error| invalid_snapshot("identity is too large").with_source(error))?;
    let mut identity = vec![0; length];
    payload.read_exact(&mut identity)?;

    let registry = registry_path(controller);
    let databases = [
        (Database::Controller.as_str(), controller),
        (Database::Registry.as_str(), registry.as_path()),
    ];
    let restored = capsid_raft::restore(&databases, &mut payload)?;
    let succession = succeed(
        controller,
        &restored,
        header.authority,
        header.member,
        header.controller,
        successor,
    )?;
    Ok(RestoredSnapshot {
        header,
        identity,
        succession,
    })
}

// A new snapshot ID.
pub fn snapshot_id() -> Uuid {
    Uuid::new_v4()
}

#[cfg(test)]
mod tests;
