use std::{
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
};

use capsid_database::{AuthorityEpoch, Result, StoreError};
use capsid_host::secret::{Context, MAX_SECRET_BYTES, SealingKey};
use capsid_model::{
    snapshot::{SNAPSHOT_FORMAT, SnapshotHeader},
    versions,
};
use capsid_raft::{LogStore, MemberId};
use rusqlite::Connection;
use uuid::Uuid;

use crate::{
    database::{Database, registry_path},
    log::{EPOCH_LABEL, MEMBER_LABEL, log_path},
    replica::{Authority, FIRST_MEMBER},
};

const MAGIC: &[u8; 8] = b"CAPSIDS1";

const MAX_HEADER_BYTES: u32 = 64 * 1024;

const MAX_IDENTITY_BYTES: u64 = 1024 * 1024;

// A sealed chunk: one plaintext chunk and the envelope around it.
const MAX_CHUNK_BYTES: u32 = MAX_SECRET_BYTES as u32 + 64;

// Generations are counted within an era in the low 32 bits; a restore starts
// the next era, so every generation it hands out is above any a worker saw
// before it, even one newer than the snapshot.
const RESTORE_ERA: &str = "
    UPDATE controller_epoch SET generation = ((generation >> 32) + 1) << 32";

const OTHER_CONTROLLERS: &str = "DELETE FROM controllers WHERE member <> ?1";

// Each worker's next poll adopts the commands it accepted after the snapshot.
const ADOPT_CHANNELS: &str = "
    UPDATE execution_channels
    SET record = json_set(
        record,
        '$.adopt', json('true'),
        '$.restored', json('true'),
        '$.resend', json('true')
    )";

// Both databases at one replicated entry, built by the leader.
pub struct Backup {
    pub epoch: AuthorityEpoch,

    pub member: MemberId,

    pub index: u64,

    pub file: std::fs::File,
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
            epoch: replica.epoch.clone(),
            member: replica.member,
            index,
            file,
        })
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
    header.data_key = root.seal_key(Context::snapshot_key(header.authority, header.id)?, &key)?;
    let encoded = serde_json::to_vec(&header)?;
    out.write_all(MAGIC)?;
    out.write_all(&frame_length(encoded.len(), MAX_HEADER_BYTES)?)?;
    out.write_all(&encoded)?;
    let inner = serde_json::to_vec(&authenticated(&header))?;
    let inner_length = frame_length(inner.len(), MAX_HEADER_BYTES)?;
    let length = u64::try_from(identity.len())
        .ok()
        .filter(|length| *length <= MAX_IDENTITY_BYTES)
        .ok_or_else(|| invalid("identity is too large"))?
        .to_be_bytes();
    let mut payload = inner_length
        .as_slice()
        .chain(inner.as_slice())
        .chain(length.as_slice())
        .chain(identity)
        .chain(backup);
    let mut chunk = read_chunk(&mut payload)?;
    let mut index = 0;
    loop {
        let next = read_chunk(&mut payload)?;
        let last = next.is_empty();
        let context = Context::snapshot_chunk(header.authority, header.id, index, last)?;
        let sealed = key.seal(context, &chunk)?;
        out.write_all(&[u8::from(last)])?;
        out.write_all(&frame_length(sealed.len(), MAX_CHUNK_BYTES)?)?;
        out.write_all(&sealed)?;
        if last {
            break;
        }

        chunk = next;
        index += 1;
    }

    out.flush()?;
    Ok(header)
}

// The header without the sealed data key, as the payload repeats it.
fn authenticated(header: &SnapshotHeader) -> SnapshotHeader {
    SnapshotHeader {
        data_key: Vec::new(),
        ..header.clone()
    }
}

// The big-endian length of a frame the reader accepts, at most `max`.
fn frame_length(length: usize, max: u32) -> Result<[u8; 4]> {
    u32::try_from(length)
        .ok()
        .filter(|length| *length <= max)
        .map(u32::to_be_bytes)
        .ok_or_else(|| invalid("a frame is too large"))
}

fn read_chunk(input: &mut impl Read) -> Result<Vec<u8>> {
    let mut chunk = Vec::with_capacity(MAX_SECRET_BYTES);
    input
        .take(MAX_SECRET_BYTES as u64)
        .read_to_end(&mut chunk)?;
    Ok(chunk)
}

fn invalid(message: &'static str) -> StoreError {
    StoreError::invalid(format!("invalid snapshot file: {message}"))
}

pub fn read_header(input: &mut impl Read) -> Result<SnapshotHeader> {
    let mut magic = [0; 8];
    input
        .read_exact(&mut magic)
        .map_err(|_| invalid("too short"))?;
    if &magic != MAGIC {
        return Err(invalid("not a Capsid snapshot"));
    }

    let mut length = [0; 4];
    input.read_exact(&mut length)?;
    let length = u32::from_be_bytes(length);
    if length > MAX_HEADER_BYTES {
        return Err(invalid("header is too large"));
    }

    let mut encoded = vec![0; length as usize];
    input.read_exact(&mut encoded)?;
    let header: SnapshotHeader = serde_json::from_slice(&encoded)?;
    if header.format != SNAPSHOT_FORMAT {
        return Err(invalid("unknown format version"));
    }
    Ok(header)
}

// The decrypted payload of a snapshot file, read after its header.
struct Payload<'a, R> {
    input: R,
    key: SealingKey,
    header: &'a SnapshotHeader,
    index: u64,
    buffer: Vec<u8>,
    position: usize,
    done: bool,
}

impl<R: Read> Payload<'_, R> {
    fn next(&mut self) -> Result<()> {
        let mut last = [0; 1];
        self.input
            .read_exact(&mut last)
            .map_err(|_| invalid("truncated"))?;
        let mut length = [0; 4];
        self.input
            .read_exact(&mut length)
            .map_err(|_| invalid("truncated"))?;
        let length = u32::from_be_bytes(length) as usize;
        if length > MAX_CHUNK_BYTES as usize {
            return Err(invalid("chunk is too large"));
        }

        let mut sealed = vec![0; length];
        self.input
            .read_exact(&mut sealed)
            .map_err(|_| invalid("truncated"))?;
        let last = last[0] == 1;
        let context =
            Context::snapshot_chunk(self.header.authority, self.header.id, self.index, last)?;
        let opened = self
            .key
            .open(context, &sealed)
            .map_err(|_| invalid("a chunk does not open; the file is damaged"))?;
        self.buffer = opened.expose().to_vec();
        self.position = 0;
        self.index += 1;
        self.done = last;
        Ok(())
    }
}

impl<R: Read> Read for Payload<'_, R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        while self.position == self.buffer.len() {
            if self.done {
                return Ok(0);
            }

            self.next().map_err(StoreError::into_io)?;
        }

        let count = out.len().min(self.buffer.len() - self.position);
        out[..count].copy_from_slice(&self.buffer[self.position..self.position + count]);
        self.position += count;
        Ok(count)
    }
}

// Writes a controller's state from a snapshot file into a new directory,
// opened by the root key: the identity through `identity`, both databases, and a log that starts at
// the snapshot's entry with this controller as the only voter. The controller
// generation moves to a new era and every worker channel waits to adopt what
// its worker accepted since.
pub fn restore_snapshot(
    input: &mut impl Read,
    controller: &Path,
    root: &SealingKey,
    identity: impl FnOnce(&[u8]) -> io::Result<()>,
) -> Result<SnapshotHeader> {
    let header = read_header(input)?;
    if header.schema != versions::STORE_SCHEMA {
        return Err(StoreError::invalid(format!(
            "the snapshot has schema {} and this binary {}; restore it with the binary that made it",
            header.schema,
            versions::STORE_SCHEMA
        )));
    }

    let key = root
        .open_key(
            Context::snapshot_key(header.authority, header.id)?,
            &header.data_key,
        )
        .map_err(|_| StoreError::denied("the key does not open this snapshot"))?;
    let mut payload = Payload {
        input,
        key,
        header: &header,
        index: 0,
        buffer: Vec::new(),
        position: 0,
        done: false,
    };
    let mut inner_length = [0; 4];
    payload.read_exact(&mut inner_length)?;
    let inner_length = u32::from_be_bytes(inner_length);
    if inner_length > MAX_HEADER_BYTES {
        return Err(invalid("header is too large"));
    }

    let mut inner = vec![0; inner_length as usize];
    payload.read_exact(&mut inner)?;
    let inner: SnapshotHeader = serde_json::from_slice(&inner)?;
    if inner != authenticated(&header) {
        return Err(invalid("the header was changed"));
    }

    let mut length = [0; 8];
    payload.read_exact(&mut length)?;
    let length = u64::from_be_bytes(length);
    if length > MAX_IDENTITY_BYTES {
        return Err(invalid("identity is too large"));
    }

    let length = usize::try_from(length).map_err(|_| invalid("identity is too large"))?;
    let mut written = vec![0; length];
    payload.read_exact(&mut written)?;
    identity(&written)?;

    let registry = registry_path(controller);
    let databases = [
        (Database::Controller.name(), controller),
        (Database::Registry.name(), registry.as_path()),
    ];
    let restored = capsid_raft::restore(&databases, &mut payload)?;
    let member = header.member;
    {
        let registry = Connection::open(&registry)?;
        registry.execute(
            OTHER_CONTROLLERS,
            [i64::try_from(member).map_err(|_| invalid("member is out of range"))?],
        )?;
        registry.execute(RESTORE_ERA, [])?;
        Connection::open(controller)?.execute(ADOPT_CHANNELS, [])?;
    }

    let log = log_path(controller);
    capsid_raft::seed(&log, &databases, &restored, member)?;
    let store = LogStore::open(&log)?;
    store.put_label(EPOCH_LABEL, &header.authority.to_string())?;
    if member != FIRST_MEMBER {
        store.put_label(MEMBER_LABEL, &member.to_string())?;
    }
    Ok(header)
}

// A new snapshot ID.
pub fn snapshot_id() -> Uuid {
    Uuid::new_v4()
}

#[cfg(test)]
mod tests;
