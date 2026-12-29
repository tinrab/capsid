use capsid_error::{Error, Result};
use capsid_model::NodeId;
use capsid_quorum::{Fence, fence};

use crate::{
    protocol::{Claimed, MAX_MESSAGE_DATA_BYTES, MAX_MESSAGE_ENTRIES, Reply, Request},
    store::{Appended, SegmentStore},
};

// What a replica's own routes say of a log: its generation and the worker
// that sequences it at that generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Routed {
    pub generation: u64,

    pub sequencer: NodeId,
}

fn describe(store: &SegmentStore) -> Claimed {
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

    match fence(store.state().accepted, routed.generation, generation) {
        Fence::Accepted => store.accept(generation)?,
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
            entries: store.read(*from, u64::MAX, MAX_MESSAGE_ENTRIES, MAX_MESSAGE_DATA_BYTES)?,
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
                let data = store.read_snapshot_part(*index, *offset)?;
                Reply::Snapshot {
                    snapshot,
                    offset: *offset,
                    data,
                }
            }
            None => Reply::Missing,
        },
        Request::Trim { through, .. } => Reply::Trimmed {
            first: store.trim(*through)?,
        },
    })
}
