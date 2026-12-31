use capsid_core::{is_default, units::MIB};
use capsid_error::{Error, Result};
use capsid_protocol::entries::{decode_message, encode_message};
use serde::{Deserialize, Serialize};

use crate::store::{Entry, Position, SnapshotMeta};

// A message carries at most this many bytes of entries, or of a snapshot.
pub(crate) const MAX_MESSAGE_DATA_BYTES: u64 = 4 * MIB;

// A message carries at most this many entries, since its JSON names each.
pub(crate) const MAX_MESSAGE_ENTRIES: usize = 10_000;

// What a replica answers a claim with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Claimed {
    pub accepted: u64,

    pub log_generation: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last: Option<Position>,

    pub committed: u64,

    // Entries that the replica held are gone, so its log doesn't count.
    #[serde(default, skip_serializing_if = "is_default")]
    pub damaged: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<Position>,

    // The snapshots it keeps, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub snapshots: Vec<SnapshotMeta>,
}

impl Claimed {
    pub(crate) fn last_index(&self) -> u64 {
        self.last.map_or(0, |last| last.index)
    }

    pub(crate) fn first(&self) -> u64 {
        self.base.map_or(1, |base| base.index + 1)
    }

    // The index of the newest snapshot, or 0.
    pub(crate) fn snapshot_index(&self) -> u64 {
        self.snapshots.last().map_or(0, |snapshot| snapshot.index)
    }

    // The order in which a claim adopts logs.
    pub(crate) fn rank(&self) -> (u64, u64) {
        (self.log_generation, self.last_index())
    }
}

// One request from a log's sequencer to one of its replicas. Every request
// names the generation it is sent at; a replica takes it only at the
// generation its own routes name for the log, from that generation's
// sequencer, and never at an older one than it accepted. The bytes of entries
// and snapshots follow a message's JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    // Accept the generation and describe the log held. With `reopen`, a
    // person accepted what is lost, and a damaged log ends at its last good
    // entry.
    Claim {
        log: String,
        generation: u64,
        #[serde(default, skip_serializing_if = "is_default")]
        reopen: bool,
    },

    // Take entries that follow `prev`; with none, only learn `committed`.
    // `end` is where the log the generation adopted ends, and `snapshot` the
    // sequencer's newest. The replica drops entries before `first`, the
    // sequencer's, as far as its own snapshots.
    Append {
        log: String,
        generation: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prev: Option<Position>,
        entries: Vec<Entry>,
        committed: u64,
        end: u64,
        first: u64,
        snapshot: u64,
    },

    // Send the entries from `from` on, as many as a message carries.
    Fetch {
        log: String,
        generation: u64,
        from: u64,
    },

    // Answer whether the generation is still the newest accepted.
    Confirm {
        log: String,
        generation: u64,
    },

    // Take part of a snapshot at `offset`; the last part finishes it, and
    // the replica keeps the newest `keep` snapshots. With `base`, a replica
    // that lacks the entry there starts its log over after it.
    Install {
        log: String,
        generation: u64,
        snapshot: SnapshotMeta,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        base: Option<Position>,
        keep: u16,
        offset: u64,
        #[serde(skip)]
        data: Vec<u8>,
        last: bool,
    },

    // Send part of the snapshot at `index`.
    FetchSnapshot {
        log: String,
        generation: u64,
        index: u64,
        offset: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Reply {
    Claimed(Claimed),

    // The replica's log is a prefix of the sequencer's through `through`, and
    // its newest snapshot is at `snapshot`, or it has none at 0. The replica
    // counts toward a majority once it is `whole`.
    Appended {
        through: u64,
        snapshot: u64,
        whole: bool,
    },

    // The append doesn't follow the replica's log; the sequencer sends again
    // from after `last` when `log_generation` is its own, else from after
    // `committed`, and from the start when the log is damaged.
    Diverged {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last: Option<Position>,
        committed: u64,
        log_generation: u64,
        damaged: bool,
    },

    Entries {
        entries: Vec<Entry>,
    },

    Confirmed,

    // The replica took the part; its newest snapshot is at `snapshot`.
    Installed {
        snapshot: u64,
    },

    Snapshot {
        snapshot: SnapshotMeta,
        offset: u64,
        #[serde(skip)]
        data: Vec<u8>,
    },

    // The replica doesn't hold what was asked for.
    Missing,

    // The replica accepted, or is routed at, a newer generation.
    Refused {
        generation: u64,
    },

    // The replica's routes are older than the request.
    Stale {
        generation: u64,
    },
}

// Gives the bytes that follow a message's JSON to the fields left out of it.
fn fill<'a>(fields: impl IntoIterator<Item = &'a mut Vec<u8>>, bodies: Vec<Vec<u8>>) -> Result<()> {
    let mut bodies = bodies.into_iter();
    let mut fields = fields.into_iter();
    loop {
        match (fields.next(), bodies.next()) {
            (Some(field), Some(body)) => *field = body,
            (None, None) => return Ok(()),
            _ => {
                return Err(Error::invalid(
                    "a segment log message carries other bytes than it names",
                ));
            }
        }
    }
}

fn bytes_of(entries: &[Entry]) -> Vec<&[u8]> {
    entries.iter().map(|entry| entry.data.as_slice()).collect()
}

fn bytes_in(entries: &mut [Entry]) -> impl Iterator<Item = &mut Vec<u8>> {
    entries.iter_mut().map(|entry| &mut entry.data)
}

impl Request {
    pub fn log(&self) -> &str {
        match self {
            Self::Claim { log, .. }
            | Self::Append { log, .. }
            | Self::Fetch { log, .. }
            | Self::Confirm { log, .. }
            | Self::Install { log, .. }
            | Self::FetchSnapshot { log, .. } => log,
        }
    }

    pub fn generation(&self) -> u64 {
        match self {
            Self::Claim { generation, .. }
            | Self::Append { generation, .. }
            | Self::Fetch { generation, .. }
            | Self::Confirm { generation, .. }
            | Self::Install { generation, .. }
            | Self::FetchSnapshot { generation, .. } => *generation,
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let bodies = match self {
            Self::Append { entries, .. } => bytes_of(entries),
            Self::Install { data, .. } => vec![data.as_slice()],
            _ => Vec::new(),
        };
        Ok(encode_message(self, &bodies)?)
    }

    pub fn decode(encoded: &[u8]) -> Result<Self> {
        let (mut request, bodies) = decode_message(encoded)?;
        match &mut request {
            Self::Append { entries, .. } => fill(bytes_in(entries), bodies)?,
            Self::Install { data, .. } => fill([data], bodies)?,
            _ => fill([], bodies)?,
        }
        Ok(request)
    }
}

impl Reply {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let bodies = match self {
            Self::Entries { entries } => bytes_of(entries),
            Self::Snapshot { data, .. } => vec![data.as_slice()],
            _ => Vec::new(),
        };
        Ok(encode_message(self, &bodies)?)
    }

    pub fn decode(encoded: &[u8]) -> Result<Self> {
        let (mut reply, bodies) = decode_message(encoded)?;
        match &mut reply {
            Self::Entries { entries } => fill(bytes_in(entries), bodies)?,
            Self::Snapshot { data, .. } => fill([data], bodies)?,
            _ => fill([], bodies)?,
        }
        Ok(reply)
    }
}
