use capsid_core::units::MIB;
use capsid_error::{Error, Result};
use serde::{Deserialize, Serialize};

use crate::store::{Entry, Position, SnapshotMeta};

// A message carries at most this many bytes of entries or of a snapshot
// part.
pub(crate) const MAX_MESSAGE_DATA_BYTES: u64 = 4 * MIB;

// An entry's index, generation, and length, before its bytes.
const ENTRY_HEADER_BYTES: usize = 8 + 8 + 4;

// What a replica answers a claim with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Claimed {
    pub accepted: u64,

    pub log_generation: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last: Option<Position>,

    pub committed: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<Position>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<SnapshotMeta>,
}

impl Claimed {
    pub(crate) fn last_index(&self) -> u64 {
        self.last.map_or(0, |last| last.index)
    }

    pub(crate) fn first(&self) -> u64 {
        self.base.map_or(1, |base| base.index + 1)
    }

    // The order in which a claim adopts logs.
    pub(crate) fn rank(&self) -> (u64, u64) {
        (self.log_generation, self.last_index())
    }
}

// One request from a log's sequencer to one of its replicas. Every request
// names the generation it is sent at; a replica takes it only at the
// generation its own routes name for the log, from that generation's
// sequencer, and never at an older one than it accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    // Accept the generation and describe the log held.
    Claim {
        log: String,
        generation: u64,
    },

    // Take entries that follow `prev`; with none, only learn `committed`.
    // `end` is where the log the generation adopted ends.
    Append {
        log: String,
        generation: u64,
        prev: Option<Position>,
        entries: Vec<Entry>,
        committed: u64,
        end: u64,
    },

    // Send the entries from `from` on, at most `MAX_MESSAGE_DATA_BYTES`.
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
    // the replica keeps the newest `keep` snapshots.
    Install {
        log: String,
        generation: u64,
        snapshot: SnapshotMeta,
        keep: u16,
        offset: u64,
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

    // Drop entries through `through`, as far as the replica's snapshot.
    Trim {
        log: String,
        generation: u64,
        through: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Claimed(Claimed),

    // The replica's log is a prefix of the sequencer's through `through`.
    Appended {
        through: u64,
    },

    // The append doesn't follow the replica's log; the sequencer sends again
    // from after `last` when `log_generation` is its own, else from after
    // `committed`.
    Diverged {
        last: Option<Position>,
        committed: u64,
        log_generation: u64,
    },

    Entries {
        entries: Vec<Entry>,
    },

    Confirmed,

    Installed,

    Snapshot {
        snapshot: SnapshotMeta,
        offset: u64,
        data: Vec<u8>,
    },

    Trimmed {
        first: u64,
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

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum RequestHeader {
    Claim {
        log: String,
        generation: u64,
    },
    Append {
        log: String,
        generation: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prev: Option<Position>,
        committed: u64,
        end: u64,
    },
    Fetch {
        log: String,
        generation: u64,
        from: u64,
    },
    Confirm {
        log: String,
        generation: u64,
    },
    Install {
        log: String,
        generation: u64,
        snapshot: SnapshotMeta,
        keep: u16,
        offset: u64,
        last: bool,
    },
    FetchSnapshot {
        log: String,
        generation: u64,
        index: u64,
        offset: u64,
    },
    Trim {
        log: String,
        generation: u64,
        through: u64,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum ReplyHeader {
    Claimed {
        claimed: Claimed,
    },
    Appended {
        through: u64,
    },
    Diverged {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last: Option<Position>,
        committed: u64,
        log_generation: u64,
    },
    Entries,
    Confirmed,
    Installed,
    Snapshot {
        snapshot: SnapshotMeta,
        offset: u64,
    },
    Trimmed {
        first: u64,
    },
    Missing,
    Refused {
        generation: u64,
    },
    Stale {
        generation: u64,
    },
}

fn join(header: &impl Serialize, body: &[u8]) -> Result<Vec<u8>> {
    let mut encoded = serde_json::to_vec(header)?;
    encoded.push(b'\n');
    encoded.extend_from_slice(body);
    Ok(encoded)
}

fn split<T: for<'de> Deserialize<'de>>(encoded: &[u8]) -> Result<(T, &[u8])> {
    let newline = encoded
        .iter()
        .position(|byte| *byte == b'\n')
        .ok_or_else(|| Error::invalid("a segment log message starts with a header line"))?;
    let header = serde_json::from_slice(&encoded[..newline])?;
    Ok((header, &encoded[newline + 1..]))
}

// Entries as index, generation, length, and bytes, one after another.
fn encode_entries(entries: &[Entry]) -> Result<Vec<u8>> {
    let size: usize = entries
        .iter()
        .map(|entry| ENTRY_HEADER_BYTES + entry.data.len())
        .sum();
    let mut body = Vec::with_capacity(size);
    for entry in entries {
        body.extend_from_slice(&entry.index.to_be_bytes());
        body.extend_from_slice(&entry.generation.to_be_bytes());
        let length = u32::try_from(entry.data.len())?;
        body.extend_from_slice(&length.to_be_bytes());
        body.extend_from_slice(&entry.data);
    }
    Ok(body)
}

fn decode_entries(mut body: &[u8]) -> Result<Vec<Entry>> {
    let mut entries = Vec::new();
    while !body.is_empty() {
        let damaged = || Error::invalid("a segment log message holds a damaged entry");
        let header = body.get(..ENTRY_HEADER_BYTES).ok_or_else(damaged)?;
        // no-slop-allow: no-discarded-error -- a slice of the wrong length is the damage the message states
        let index = u64::from_be_bytes(header[0..8].try_into().map_err(|_| damaged())?);
        // no-slop-allow: no-discarded-error -- a slice of the wrong length is the damage the message states
        let generation = u64::from_be_bytes(header[8..16].try_into().map_err(|_| damaged())?);
        // no-slop-allow: no-discarded-error -- a slice of the wrong length is the damage the message states
        let length = u32::from_be_bytes(
            header[16..ENTRY_HEADER_BYTES]
                .try_into()
                .map_err(|_| damaged())?,
        );
        let length = usize::try_from(length)?;
        let data = body
            .get(ENTRY_HEADER_BYTES..ENTRY_HEADER_BYTES + length)
            .ok_or_else(damaged)?
            .to_vec();
        entries.push(Entry {
            index,
            generation,
            data,
        });
        body = &body[ENTRY_HEADER_BYTES + length..];
    }
    Ok(entries)
}

impl Request {
    pub fn log(&self) -> &str {
        match self {
            Self::Claim { log, .. }
            | Self::Append { log, .. }
            | Self::Fetch { log, .. }
            | Self::Confirm { log, .. }
            | Self::Install { log, .. }
            | Self::FetchSnapshot { log, .. }
            | Self::Trim { log, .. } => log,
        }
    }

    pub fn generation(&self) -> u64 {
        match self {
            Self::Claim { generation, .. }
            | Self::Append { generation, .. }
            | Self::Fetch { generation, .. }
            | Self::Confirm { generation, .. }
            | Self::Install { generation, .. }
            | Self::FetchSnapshot { generation, .. }
            | Self::Trim { generation, .. } => *generation,
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        match self {
            Self::Claim { log, generation } => join(
                &RequestHeader::Claim {
                    log: log.clone(),
                    generation: *generation,
                },
                &[],
            ),
            Self::Append {
                log,
                generation,
                prev,
                entries,
                committed,
                end,
            } => join(
                &RequestHeader::Append {
                    log: log.clone(),
                    generation: *generation,
                    prev: *prev,
                    committed: *committed,
                    end: *end,
                },
                &encode_entries(entries)?,
            ),
            Self::Fetch {
                log,
                generation,
                from,
            } => join(
                &RequestHeader::Fetch {
                    log: log.clone(),
                    generation: *generation,
                    from: *from,
                },
                &[],
            ),
            Self::Confirm { log, generation } => join(
                &RequestHeader::Confirm {
                    log: log.clone(),
                    generation: *generation,
                },
                &[],
            ),
            Self::Install {
                log,
                generation,
                snapshot,
                keep,
                offset,
                data,
                last,
            } => join(
                &RequestHeader::Install {
                    log: log.clone(),
                    generation: *generation,
                    snapshot: snapshot.clone(),
                    keep: *keep,
                    offset: *offset,
                    last: *last,
                },
                data,
            ),
            Self::FetchSnapshot {
                log,
                generation,
                index,
                offset,
            } => join(
                &RequestHeader::FetchSnapshot {
                    log: log.clone(),
                    generation: *generation,
                    index: *index,
                    offset: *offset,
                },
                &[],
            ),
            Self::Trim {
                log,
                generation,
                through,
            } => join(
                &RequestHeader::Trim {
                    log: log.clone(),
                    generation: *generation,
                    through: *through,
                },
                &[],
            ),
        }
    }

    pub fn decode(encoded: &[u8]) -> Result<Self> {
        let (header, body) = split(encoded)?;
        Ok(match header {
            RequestHeader::Claim { log, generation } => Self::Claim { log, generation },
            RequestHeader::Append {
                log,
                generation,
                prev,
                committed,
                end,
            } => Self::Append {
                log,
                generation,
                prev,
                entries: decode_entries(body)?,
                committed,
                end,
            },
            RequestHeader::Fetch {
                log,
                generation,
                from,
            } => Self::Fetch {
                log,
                generation,
                from,
            },
            RequestHeader::Confirm { log, generation } => Self::Confirm { log, generation },
            RequestHeader::Install {
                log,
                generation,
                snapshot,
                keep,
                offset,
                last,
            } => Self::Install {
                log,
                generation,
                snapshot,
                keep,
                offset,
                data: body.to_vec(),
                last,
            },
            RequestHeader::FetchSnapshot {
                log,
                generation,
                index,
                offset,
            } => Self::FetchSnapshot {
                log,
                generation,
                index,
                offset,
            },
            RequestHeader::Trim {
                log,
                generation,
                through,
            } => Self::Trim {
                log,
                generation,
                through,
            },
        })
    }
}

impl Reply {
    pub fn encode(&self) -> Result<Vec<u8>> {
        match self {
            Self::Claimed(claimed) => join(
                &ReplyHeader::Claimed {
                    claimed: claimed.clone(),
                },
                &[],
            ),
            Self::Appended { through } => join(&ReplyHeader::Appended { through: *through }, &[]),
            Self::Diverged {
                last,
                committed,
                log_generation,
            } => join(
                &ReplyHeader::Diverged {
                    last: *last,
                    committed: *committed,
                    log_generation: *log_generation,
                },
                &[],
            ),
            Self::Entries { entries } => join(&ReplyHeader::Entries, &encode_entries(entries)?),
            Self::Confirmed => join(&ReplyHeader::Confirmed, &[]),
            Self::Installed => join(&ReplyHeader::Installed, &[]),
            Self::Snapshot {
                snapshot,
                offset,
                data,
            } => join(
                &ReplyHeader::Snapshot {
                    snapshot: snapshot.clone(),
                    offset: *offset,
                },
                data,
            ),
            Self::Trimmed { first } => join(&ReplyHeader::Trimmed { first: *first }, &[]),
            Self::Missing => join(&ReplyHeader::Missing, &[]),
            Self::Refused { generation } => join(
                &ReplyHeader::Refused {
                    generation: *generation,
                },
                &[],
            ),
            Self::Stale { generation } => join(
                &ReplyHeader::Stale {
                    generation: *generation,
                },
                &[],
            ),
        }
    }

    pub fn decode(encoded: &[u8]) -> Result<Self> {
        let (header, body) = split(encoded)?;
        Ok(match header {
            ReplyHeader::Claimed { claimed } => Self::Claimed(claimed),
            ReplyHeader::Appended { through } => Self::Appended { through },
            ReplyHeader::Diverged {
                last,
                committed,
                log_generation,
            } => Self::Diverged {
                last,
                committed,
                log_generation,
            },
            ReplyHeader::Entries => Self::Entries {
                entries: decode_entries(body)?,
            },
            ReplyHeader::Confirmed => Self::Confirmed,
            ReplyHeader::Installed => Self::Installed,
            ReplyHeader::Snapshot { snapshot, offset } => Self::Snapshot {
                snapshot,
                offset,
                data: body.to_vec(),
            },
            ReplyHeader::Trimmed { first } => Self::Trimmed { first },
            ReplyHeader::Missing => Self::Missing,
            ReplyHeader::Refused { generation } => Self::Refused { generation },
            ReplyHeader::Stale { generation } => Self::Stale { generation },
        })
    }
}
