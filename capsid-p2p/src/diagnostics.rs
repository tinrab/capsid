use std::{
    array,
    collections::BTreeMap,
    io::ErrorKind,
    sync::atomic::{AtomicU64, Ordering},
};

use capsid_core::Category;
use serde::{Deserialize, Serialize};

use crate::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(usize)]
pub enum FailureKind {
    Authorization,

    Capacity,

    Timeout,

    Connection,

    Protocol,

    Uncertain,

    Validation,

    Relay,

    Task,
}

const KINDS: [FailureKind; 9] = [
    FailureKind::Authorization,
    FailureKind::Capacity,
    FailureKind::Timeout,
    FailureKind::Connection,
    FailureKind::Protocol,
    FailureKind::Uncertain,
    FailureKind::Validation,
    FailureKind::Relay,
    FailureKind::Task,
];

impl FailureKind {
    pub(crate) fn from_error(error: &Error) -> Self {
        match error {
            Error::Failure(failure) => match failure.category() {
                Category::PermissionDenied => Self::Authorization,
                Category::Busy | Category::QuotaExceeded | Category::StorageFull => Self::Capacity,
                Category::TimedOut => Self::Timeout,
                Category::Unauthenticated => Self::Validation,
                Category::Internal => Self::Task,
                Category::InvalidInput
                | Category::Unsupported
                | Category::Conflict
                | Category::PreconditionFailed
                | Category::NotFound => Self::Protocol,
            },
            Error::Unauthorized | Error::GossipRejected => Self::Authorization,
            Error::Overloaded | Error::GossipRateExhausted | Error::StreamBudget => Self::Capacity,
            Error::Timeout | Error::RelayIdle => Self::Timeout,
            Error::Io(error)
                if matches!(
                    error.kind(),
                    ErrorKind::InvalidData | ErrorKind::InvalidInput
                ) =>
            {
                Self::Protocol
            }
            Error::Closed
            | Error::Io(_)
            | Error::Listen(_)
            | Error::SocketNotOwned
            | Error::SocketReplaced
            | Error::StreamCancelled
            | Error::StreamClosed
            | Error::StreamFailed => Self::Connection,
            Error::OutOfRange(_)
            | Error::Unsupported
            | Error::Noise(_)
            | Error::Gossip(_)
            | Error::Message(_) => Self::Protocol,
            Error::Key(_) | Error::Signing(_) => Self::Validation,
            Error::Uncertain(_) => Self::Uncertain,
            Error::Task(_) => Self::Task,
        }
    }
}

pub(crate) struct Counters([AtomicU64; KINDS.len()]);

impl Default for Counters {
    fn default() -> Self {
        Self(array::from_fn(|_| AtomicU64::new(0)))
    }
}

impl Counters {
    pub(crate) fn record(&self, kind: FailureKind) {
        self.0[kind as usize].update(Ordering::Relaxed, Ordering::Relaxed, |count| {
            count.saturating_add(1)
        });
    }

    pub(crate) fn error(&self, error: &Error) {
        self.record(FailureKind::from_error(error));
    }

    pub(crate) fn snapshot(&self) -> BTreeMap<FailureKind, u64> {
        KINDS
            .into_iter()
            .filter_map(|kind| {
                let count = self.0[kind as usize].load(Ordering::Relaxed);
                (count > 0).then_some((kind, count))
            })
            .collect()
    }
}
