mod authorization;
mod broker;
mod channel;
pub mod direct;
pub mod ledger;
pub mod selection;
mod ticket;
pub mod workspace;

use std::time::Duration;

pub(crate) use authorization::check_execution;
pub use authorization::{check, check_destination, ready};
pub use broker::{Broker, Claimed};
pub(crate) use broker::{ClaimState, Delegated, Entry, at_capacity};
pub use channel::Channel;
pub(crate) use channel::Registration;
pub use ticket::{
    Access, AttachmentPoll, Destination, Failure, LOG_WAIT_TIMEOUT, MAX_TICKET_BYTES, Operation,
    Target, Ticket,
};

// Open attachments, such as commands and log streams, in the whole cluster.
pub const MAX_STREAMS: usize = 4096;

pub const MAX_STREAMS_PER_NODE: usize = 1024;

// One project leaves room on each worker for the others.
pub const MAX_STREAMS_PER_PROJECT: usize = MAX_STREAMS_PER_NODE / 2;

// Workspace data streams have their own limits so bulk transfers cannot starve
// control attachments.
pub const MAX_DATA_STREAMS: usize = 128;

pub const MAX_DATA_STREAMS_PER_NODE: usize = 64;

// Draining tickets hold no capacity, so this bounds how many can wait for
// their TLS tail at once.
const MAX_ENTRIES: usize = 2 * MAX_STREAMS;

const PENDING_TTL: Duration = Duration::from_secs(4);

// How long a worker has to claim a ticket before it's offered again, in case
// the answer that carried it was lost.
pub const OFFER_INTERVAL: Duration = Duration::from_secs(1);

pub const PREPARE_TTL: Duration = Duration::from_secs(30);

#[cfg(test)]
mod tests;
