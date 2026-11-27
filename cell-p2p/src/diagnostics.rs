use std::{
    array,
    collections::BTreeMap,
    io::ErrorKind,
    sync::atomic::{AtomicU64, Ordering},
};

use serde::{Deserialize, Serialize};

use crate::Error;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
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
            Error::Unauthorized => Self::Authorization,
            Error::Overloaded => Self::Capacity,
            Error::Timeout => Self::Timeout,
            Error::Io(error)
                if matches!(
                    error.kind(),
                    ErrorKind::InvalidData | ErrorKind::InvalidInput
                ) =>
            {
                Self::Protocol
            }
            Error::Closed | Error::Io(_) | Error::Listen(_) => Self::Connection,
            Error::Configuration(_)
            | Error::Unsupported
            | Error::Protocol(_)
            | Error::Noise(_)
            | Error::Gossip(_)
            | Error::Message(_) => Self::Protocol,
            Error::Uncertain(_) => Self::Uncertain,
            Error::Task(_) | Error::Poisoned(_) | Error::Accounting(_) => Self::Task,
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
    pub fn record(&self, kind: FailureKind) {
        self.0[kind as usize].update(Ordering::Relaxed, Ordering::Relaxed, |count| {
            count.saturating_add(1)
        });
    }

    pub fn error(&self, error: &Error) {
        self.record(FailureKind::from_error(error));
    }

    pub fn snapshot(&self) -> BTreeMap<FailureKind, u64> {
        KINDS
            .into_iter()
            .filter_map(|kind| {
                let count = self.0[kind as usize].load(Ordering::Relaxed);
                (count > 0).then_some((kind, count))
            })
            .collect()
    }
}
