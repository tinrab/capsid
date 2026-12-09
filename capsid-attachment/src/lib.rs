mod authorization;
mod broker;
mod channel;
pub mod direct;
pub mod selection;
mod ticket;
pub mod workspace;

use std::time::Duration;

pub(crate) use authorization::check_execution;
pub use authorization::{check, ready};
pub use broker::{Broker, Claimed};
pub(crate) use broker::{ClaimState, Delegated, Entry, at_capacity};
pub(crate) use channel::Registration;
pub use channel::{Channel, request_local};
pub use ticket::{Access, AttachmentPoll, Failure, MAX_TICKET_BYTES, Operation, Target, Ticket};

pub const MAX_STREAMS: usize = 32;

pub const MAX_STREAMS_PER_NODE: usize = 8;

// Workspace data streams have their own limits so bulk transfers cannot starve
// control attachments.
pub const MAX_DATA_STREAMS: usize = 128;

pub const MAX_DATA_STREAMS_PER_NODE: usize = 64;

// Draining tickets hold no capacity, so this bounds how many can wait for
// their TLS tail at once.
const MAX_ENTRIES: usize = 512;

const PENDING_TTL: Duration = Duration::from_secs(4);

pub const PREPARE_TTL: Duration = Duration::from_secs(30);

#[cfg(test)]
mod tests;
