use capsid_core::{Category, is_default};
use capsid_error::Error;
use capsid_model::{
    ledger::{Cause, Done, EntryKind, Holder, HolderState, WriteFailure, Writer},
    time::UnixMillis,
};
use capsid_segment_log::SnapshotMeta;
use serde::{Deserialize, Serialize};

use crate::entry::Stamp;
#[cfg(test)]
use crate::mutation::{Mutation, mutated};

// What the last entry leaves: the claim, and the time that no later entry
// goes below.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Head {
    pub epoch: u64,

    pub holder: Option<Writer>,

    pub at: UnixMillis,
}

impl Head {
    pub(crate) fn after(stamp: &Stamp) -> Self {
        Self {
            epoch: stamp.epoch,
            holder: stamp.holder(),
            at: stamp.committed_at,
        }
    }

    pub(crate) fn at_snapshot(snapshot: &SnapshotMeta) -> Self {
        let note = Note::of(snapshot);
        Self {
            epoch: note.epoch,
            holder: note.holder,
            at: note.at,
        }
    }

    // What an entry of `kind` by `writer` leaves, if this head lets it in.
    pub(crate) fn next(
        &self,
        kind: EntryKind,
        writer: Writer,
        epoch: Option<u64>,
        now: UnixMillis,
    ) -> Result<Self, Refused> {
        if kind != EntryKind::Claim {
            self.admit(writer, epoch)?;
        }

        let at = self.at.max(now);
        Ok(match kind {
            EntryKind::Data => Self { at, ..*self },
            EntryKind::Claim => Self {
                epoch: self.epoch + 1,
                holder: Some(writer),
                at,
            },
            EntryKind::Release => Self {
                epoch: self.epoch + 1,
                holder: None,
                at,
            },
        })
    }

    // Checks that `writer` may write at `epoch`.
    pub(crate) fn admit(&self, writer: Writer, epoch: Option<u64>) -> Result<(), Refused> {
        if self.epoch == 0 {
            return match epoch {
                None | Some(0) => Ok(()),
                Some(epoch) => Err(Refused::new(
                    Cause::Epoch,
                    format!("the ledger was never claimed, so epoch {epoch} is not current"),
                )),
            };
        }

        #[cfg(test)]
        if mutated(Mutation::SkipClaim) {
            return Ok(());
        }

        let Some(holder) = self.holder else {
            return Err(Refused::new(
                Cause::Released,
                format!(
                    "the ledger was released at epoch {}; claim it first",
                    self.epoch
                ),
            ));
        };
        if holder != writer {
            return Err(Refused::new(
                Cause::NotHolder,
                format!(
                    "the ledger's claim at epoch {} is held by another writer",
                    self.epoch
                ),
            ));
        }

        match epoch {
            Some(epoch) if epoch == self.epoch => Ok(()),
            Some(epoch) => Err(Refused::new(
                Cause::Epoch,
                format!(
                    "epoch {epoch} is stale; the ledger's epoch is {}",
                    self.epoch
                ),
            )),
            None => Err(Refused::new(
                Cause::Epoch,
                format!(
                    "the ledger is claimed; a write names its epoch {}",
                    self.epoch
                ),
            )),
        }
    }

    // The holder with what the leader last said of it. One that the leader
    // hasn't heard of yet claimed a moment ago.
    pub(crate) fn holder(&self, known: Option<Holder>) -> Option<Holder> {
        self.holder.map(|writer| Holder {
            writer,
            state: known
                .filter(|known| known.writer == writer)
                .map_or(HolderState::Running, |known| known.state),
        })
    }
}

// What the sequencer records with a snapshot: the head at its index, and
// whether it is a list of bucket objects.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Note {
    pub epoch: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<Writer>,

    pub at: UnixMillis,

    #[serde(default, skip_serializing_if = "is_default")]
    pub objects: bool,
}

impl Note {
    pub(crate) fn new(head: &Head, objects: bool) -> Self {
        Self {
            epoch: head.epoch,
            holder: head.holder,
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

// What about the ledger speaks against a write.
#[derive(Debug)]
pub(crate) struct Refused {
    cause: Cause,

    reason: String,
}

impl Refused {
    pub(crate) fn new(cause: Cause, reason: String) -> Self {
        Self { cause, reason }
    }

    // The refusal of a write when the ledger stood at `head`, with the index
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

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Self::Failed(error)
    }
}
