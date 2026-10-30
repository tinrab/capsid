//! Fixed failure categories with saturating, payload-free counters.

use std::{
    array,
    collections::BTreeMap,
    io::ErrorKind,
    sync::atomic::{AtomicU64, Ordering},
};

use serde::Serialize;

use crate::Error;

/// Stable failure categories for admission, transport, and owned protocol work.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(usize)]
pub enum FailureKind {
    /// A peer, protocol, or local operation lacks permission.
    Authorization,
    /// A bounded pool, queue, or rate allowance rejects new work.
    Capacity,
    /// An operation expires before application dispatch.
    Timeout,
    /// A connection or runtime closes, or socket I/O fails.
    Connection,
    /// Configuration, framing, or protocol negotiation is invalid.
    Protocol,
    /// A dispatched request fails without a conclusive response.
    Uncertain,
    /// Gossip validation or its bounded admission rejects a message.
    Validation,
    /// A configured relay listener or reservation fails.
    Relay,
    /// An owned task stops unexpectedly.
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
            Error::Closed | Error::Io(_) => Self::Connection,
            Error::Configuration(_) | Error::Unsupported | Error::Protocol(_) => Self::Protocol,
            Error::Uncertain(_) => Self::Uncertain,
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
