//! The local Cell socket inside every sandbox.
//!
//! A program in the guest speaks HTTP/1.1 and JSON to `SOCKET` (or `LOOPBACK`).
//! The guest agent splices each connection to the host over its channel, and
//! the Cell process running the guest attaches the guest's identity. Paths start with
//! `VERSION`.

/// Guest-to-host channel port. The host speaks HTTP/1.1 on each connection.
pub const PORT: u32 = 1033;
/// Path of the local Cell socket inside the application root.
pub const SOCKET: &str = "/run/cell/cell.sock";
/// Loopback address serving the same API, for clients without Unix socket support.
pub const LOOPBACK: &str = "127.0.0.1:7377";
/// Path prefix of the current protocol version.
pub const VERSION: &str = "/v1";
/// Header carrying a caller-chosen idempotency identity for a mutation.
pub const REQUEST_HEADER: &str = "x-cell-request-id";
/// Simultaneous local socket connections.
pub const MAX_CONNECTIONS: usize = 64;
