//! Guest access to bound ledgers through the local Cell socket.

/// Guest-to-host vsock port. The host speaks HTTP/1.1 on each connection.
pub const PORT: u32 = 1033;
/// Path of the local Cell socket inside the application root.
pub const SOCKET: &str = "/run/cell/cell.sock";
/// Loopback address serving the same API, for clients without Unix socket support.
pub const LOOPBACK: &str = "127.0.0.1:7377";
/// Boot argument that asks the agent to serve the local Cell socket.
pub const BOOT_ARGUMENT: &str = "cell.ledgers=1";
/// Simultaneous local socket connections.
pub const MAX_CONNECTIONS: usize = 64;
