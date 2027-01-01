use capsid_core::{Category, ErrorReport as _, is_default};
use capsid_error::{Error, Result};
use capsid_model::{
    ledger::{Cause, Claimant, Done, End, EntryKind, Holder, HolderState, WriteFailure, Writer},
    private_network::ShardRoute,
    time::UnixMillis,
};
use capsid_segment_log::{Entry, SegmentStore, SnapshotMeta};
use serde::{Deserialize, Serialize};

#[cfg(test)]
use crate::mutation::{Mutation, mutated};
use crate::{entry, sequencing::Write};

// What the last entry leaves: the claim or the end, and the time that no later
// entry goes below.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Head {
    pub epoch: u64,

    // The entry that began the epoch, or 0 if the log has none and the controller
    // knew of the epoch or the end.
    pub since: u64,

    pub holder: Option<Claimant>,

    pub ended: Option<End>,

    pub at: UnixMillis,
}

impl Head {
    // What `entry` leaves, whose claim is in `store` or in the note of a snapshot
    // that is as new as the claim.
    pub(crate) fn after(store: &SegmentStore, entry: &Entry) -> Result<Self> {
        let (header, data) = entry::decode(entry)?;
        let holder = match (header.kind, header.claim) {
            (EntryKind::Claim, _) => Some(Claimant {
                index: header.index,
                writer: header.writer,
                data: entry::claim_data(&data),
            }),
            (EntryKind::Data, Some(index)) => Some(claimant(store, index)?),
            _ => None,
        };
        let since = match header.kind {
            EntryKind::Data => header.claim.unwrap_or_default(),
            _ => header.index,
        };
        let ended = (header.kind == EntryKind::End).then_some(End {
            index: header.index,
            successors: header.successors,
        });
        Ok(Self {
            epoch: header.epoch,
            since,
            holder,
            ended,
            at: header.committed_at,
        })
    }

    pub(crate) fn at_snapshot(snapshot: &SnapshotMeta) -> Self {
        let note = Note::of(snapshot);
        Self {
            epoch: note.epoch,
            since: snapshot.index,
            holder: note.holder,
            // The end stays in the log, since no snapshot covers it.
            ended: None,
            at: note.at,
        }
    }

    // The head of a log that ends at `last`, which may have lost entries that the
    // controller heard of. The claims of those don't count, but no epoch comes
    // back, and a shard that ended stays ended.
    pub(crate) fn at_least(self, route: &ShardRoute, last: u64) -> Self {
        if self.epoch >= route.epoch && (self.ended.is_some() || route.ended.is_none()) {
            return self;
        }

        Self {
            epoch: self.epoch.max(route.epoch),
            since: 0,
            holder: None,
            ended: self.ended.or_else(|| {
                route.ended.as_ref().map(|end| End {
                    index: last,
                    successors: end.successors.clone(),
                })
            }),
            at: self.at,
        }
    }

    // What `write`, as the entry at `index`, leaves, if this head lets it in.
    pub(crate) fn next(&self, write: &Write, index: u64, now: UnixMillis) -> Result<Self, Refused> {
        if write.kind == EntryKind::Claim {
            self.check_end()?;
        } else {
            self.admit(write.writer, write.epoch)?;
        }

        let at = self.at.max(now);
        Ok(match write.kind {
            EntryKind::Data => Self { at, ..self.clone() },
            EntryKind::Claim => Self {
                epoch: self.epoch + 1,
                since: index,
                holder: Some(Claimant {
                    index,
                    writer: write.writer,
                    data: entry::claim_data(&write.data),
                }),
                ended: None,
                at,
            },
            EntryKind::Release | EntryKind::End => Self {
                epoch: self.epoch + 1,
                since: index,
                holder: None,
                ended: (write.kind == EntryKind::End).then(|| End {
                    index,
                    successors: write.successors.clone(),
                }),
                at,
            },
        })
    }

    fn check_end(&self) -> Result<(), Refused> {
        match &self.ended {
            Some(end) => Err(Refused::new(
                Cause::Ended,
                format!("the shard ended at index {}", end.index),
            )),
            None => Ok(()),
        }
    }

    // Checks that `writer` may write at `epoch`.
    pub(crate) fn admit(&self, writer: Writer, epoch: Option<u64>) -> Result<(), Refused> {
        self.check_end()?;
        if self.epoch == 0 {
            return match epoch {
                None | Some(0) => Ok(()),
                Some(epoch) => Err(Refused::new(
                    Cause::Epoch,
                    format!("the shard was never claimed, so epoch {epoch} is not current"),
                )),
            };
        }

        #[cfg(test)]
        if mutated(Mutation::SkipClaim) {
            return Ok(());
        }

        let Some(holder) = &self.holder else {
            return Err(Refused::new(
                Cause::Released,
                format!(
                    "the shard was released at epoch {}; claim it first",
                    self.epoch
                ),
            ));
        };
        if holder.writer != writer {
            return Err(Refused::new(
                Cause::NotHolder,
                format!(
                    "the shard's claim at epoch {} is held by another writer",
                    self.epoch
                ),
            ));
        }

        match epoch {
            Some(epoch) if epoch == self.epoch => Ok(()),
            Some(epoch) => Err(Refused::new(
                Cause::Epoch,
                format!(
                    "epoch {epoch} is stale; the shard's epoch is {}",
                    self.epoch
                ),
            )),
            None => Err(Refused::new(
                Cause::Epoch,
                format!(
                    "the shard is claimed; a write names its epoch {}",
                    self.epoch
                ),
            )),
        }
    }

    // The holder with what the leader last said of it. One that the leader
    // hasn't heard of yet claimed a moment ago.
    pub(crate) fn holder(&self, known: Option<Holder>) -> Option<Holder> {
        self.holder.as_ref().map(|holder| Holder {
            writer: holder.writer,
            state: known
                .filter(|known| known.writer == holder.writer)
                .map_or(HolderState::Running, |known| known.state),
            data: holder.data.clone(),
        })
    }
}

// Who wrote the claim at `index`.
fn claimant(store: &SegmentStore, index: u64) -> Result<Claimant> {
    if index >= store.first()
        && let Some(claim) = store.read(index, index, 1, u64::MAX)?.first()
    {
        let (header, data) = entry::decode(claim)?;
        return Ok(Claimant {
            index,
            writer: header.writer,
            data: entry::claim_data(&data),
        });
    }

    store
        .snapshots()
        .iter()
        .filter_map(|snapshot| Note::of(snapshot).holder)
        .find(|holder| holder.index == index)
        .ok_or_else(|| {
            Error::corrupt(format!(
                "the claim at index {index} is neither in the log nor in a snapshot"
            ))
        })
}

// What the sequencer records with a snapshot: the head at its index, and
// whether it is a list of bucket objects.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Note {
    pub epoch: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<Claimant>,

    pub at: UnixMillis,

    #[serde(default, skip_serializing_if = "is_default")]
    pub objects: bool,
}

impl Note {
    pub(crate) fn new(head: &Head, objects: bool) -> Self {
        Self {
            epoch: head.epoch,
            holder: head.holder.clone(),
            at: head.at,
            objects,
        }
    }

    // The sequencer writes the note itself, so one it can't read holds no
    // claim.
    pub(crate) fn of(snapshot: &SnapshotMeta) -> Self {
        serde_json::from_value(snapshot.meta.clone()).unwrap_or_default()
    }
}

// What about the shard speaks against a write.
#[derive(Debug)]
pub(crate) struct Refused {
    cause: Cause,

    reason: String,
}

impl Refused {
    pub(crate) fn new(cause: Cause, reason: String) -> Self {
        Self { cause, reason }
    }

    // The refusal of a write when the shard stood at `head`, with the index
    // of the next entry, and the holder as the leader `known` it.
    pub(crate) fn at(self, head: &Head, next: u64, known: Option<Holder>) -> Failure {
        // Only an earlier try can be in what was trimmed.
        let (failure, done) = match self.cause {
            Cause::Trimmed => (Category::TimedOut, Done::Unknown),
            _ => (Category::Conflict, Done::No),
        };
        Failure::Refused(Box::new(WriteFailure {
            failure,
            reason: self.reason,
            done,
            cause: Some(self.cause),
            next: Some(next),
            epoch: Some(head.epoch),
            holder: head.holder(known),
            ended: head.ended.clone(),
            retry_after_ms: None,
        }))
    }
}

// Why a write didn't go through.
#[derive(Debug)]
pub(crate) enum Failure {
    Refused(Box<WriteFailure>),

    Failed(Error),
}

impl Failure {
    // What the writer hears.
    pub(crate) fn told(self) -> Box<WriteFailure> {
        match self {
            Self::Refused(failure) => failure,
            Self::Failed(error) => write_failure(&error),
        }
    }
}

// What a writer hears of an error that says nothing of the shard.
pub fn write_failure(error: &Error) -> Box<WriteFailure> {
    Box::new(WriteFailure::new(
        error.category(),
        error.report().to_string(),
    ))
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Self::Failed(error)
    }
}
