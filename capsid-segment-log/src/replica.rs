use std::{
    fs::File,
    io::{Read as _, Seek as _, SeekFrom},
    path::Path,
};

use capsid_core::len_u64;
use capsid_error::{Error, Result};
use capsid_model::NodeId;

use crate::{
    protocol::{Claimed, MAX_MESSAGE_DATA_BYTES, Reply, Request},
    store::{Appended, SegmentStore},
};

// What a replica's own routes say of a log: its generation and the worker
// that sequences it at that generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Routed {
    pub generation: u64,

    pub sequencer: NodeId,
}

// How a request's generation compares with the replica's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fence {
    Accepted,

    Refused { generation: u64 },

    Stale { generation: u64 },
}

// Checks a request's generation: older than what the replica accepted or
// its routes name is refused, newer than its routes is stale, and the
// routes' generation is accepted, which raises the replica's.
pub(crate) fn fence(store: &mut SegmentStore, generation: u64, routed: u64) -> Result<Fence> {
    let accepted = store.state().accepted;
    if generation < accepted || generation < routed {
        return Ok(Fence::Refused {
            generation: accepted.max(routed),
        });
    }

    if generation > routed {
        return Ok(Fence::Stale { generation: routed });
    }

    store.accept(generation)?;
    Ok(Fence::Accepted)
}

pub(crate) fn describe(store: &SegmentStore) -> Claimed {
    let state = store.state();
    Claimed {
        accepted: state.accepted,
        log_generation: state.log_generation,
        last: store.last(),
        committed: state.committed,
        base: state.base,
        snapshot: store.snapshot().cloned(),
    }
}

// Answers a request from worker `from` for a log this worker keeps, as its
// routes describe it.
pub fn serve(
    store: &mut SegmentStore,
    routed: Routed,
    from: NodeId,
    request: &Request,
) -> Result<Reply> {
    let generation = request.generation();
    if generation == routed.generation && from != routed.sequencer {
        return Err(Error::denied(format!(
            "worker {from} does not sequence log {} at generation {generation}",
            request.log()
        )));
    }

    match fence(store, generation, routed.generation)? {
        Fence::Accepted => {}
        Fence::Refused { generation } => return Ok(Reply::Refused { generation }),
        Fence::Stale { generation } => return Ok(Reply::Stale { generation }),
    }

    Ok(match request {
        Request::Claim { .. } => Reply::Claimed(describe(store)),
        Request::Append {
            prev,
            entries,
            committed,
            end,
            ..
        } => match store.append(generation, *prev, entries, *committed, *end)? {
            Appended::Through(through) => Reply::Appended { through },
            Appended::Diverged => {
                let state = store.state();
                Reply::Diverged {
                    last: store.last(),
                    committed: state.committed,
                    log_generation: state.log_generation,
                }
            }
        },
        Request::Fetch { from, .. } => Reply::Entries {
            entries: store.read(*from, u64::MAX, usize::MAX, MAX_MESSAGE_DATA_BYTES)?,
        },
        Request::Confirm { .. } => Reply::Confirmed,
        Request::Install {
            snapshot,
            keep,
            offset,
            data,
            last,
            ..
        } => {
            store.write_snapshot_part(*offset, data)?;
            if *last {
                store.finish_snapshot(snapshot, usize::from(*keep))?;
            }
            Reply::Installed
        }
        Request::FetchSnapshot { index, offset, .. } => match store.find_snapshot(*index) {
            Some(snapshot) => {
                let snapshot = snapshot.clone();
                let data = read_part(&store.snapshot_path(*index), *offset)?;
                Reply::Snapshot {
                    snapshot,
                    offset: *offset,
                    data,
                }
            }
            _ => Reply::Missing,
        },
        Request::Trim { through, .. } => Reply::Trimmed {
            first: store.trim(*through)?,
        },
    })
}

// At most `MAX_MESSAGE_DATA_BYTES` of the file at `path`, from `offset`.
pub fn read_part(path: &Path, offset: u64) -> Result<Vec<u8>> {
    let mut file = File::open(path)?;
    let size = file.metadata()?.len();
    if offset > size {
        return Err(Error::invalid(format!(
            "a snapshot part at offset {offset} is past its end"
        )));
    }

    file.seek(SeekFrom::Start(offset))?;
    let length = (size - offset).min(MAX_MESSAGE_DATA_BYTES);
    let mut data = vec![0; usize::try_from(length)?];
    file.read_exact(&mut data)?;
    debug_assert_eq!(len_u64(data.len()), length);
    Ok(data)
}
