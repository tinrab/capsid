use std::{
    fs::{self, Permissions},
    io,
    os::{
        fd::AsFd,
        unix::fs::{FileTypeExt as _, MetadataExt as _, PermissionsExt as _},
    },
    path::Path,
    time::Duration,
};

use tokio::{
    io::{Interest, unix::AsyncFd},
    net::{TcpStream, UnixListener},
};

use crate::{
    error::{Error, Result},
    host::IgnoreNotFound,
};

const KEEPALIVE_IDLE: Duration = Duration::from_secs(3);

const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(1);

const USER_TIMEOUT: Duration = Duration::from_secs(8);

pub(crate) fn configure_socket(socket: &TcpStream) -> io::Result<()> {
    let options = socket2::SockRef::from(socket);
    options.set_tcp_nodelay(true)?;
    options.set_tcp_keepalive(
        &socket2::TcpKeepalive::new()
            .with_time(KEEPALIVE_IDLE)
            .with_interval(KEEPALIVE_INTERVAL)
            .with_retries(3),
    )?;
    // Bound stalled writes as well as idle, silently disconnected peers.
    // TCP_USER_TIMEOUT also bounds failed keepalive probes on Linux.
    options.set_tcp_user_timeout(Some(USER_TIMEOUT))
}

// Resolves once the peer of a connected socket shuts down its write half or
// the connection fails. It waits on its own descriptor, so another task can
// keep reading and writing the socket.
#[expect(
    unsafe_code,
    reason = "AsyncFd registers an OwnedFd that it owns until deregistration"
)]
pub(crate) async fn peer_closed(socket: &impl AsFd) -> io::Result<()> {
    let owned = socket.as_fd().try_clone_to_owned()?;
    // SAFETY: the OwnedFd moves into AsyncFd, so the descriptor stays open and
    // unreplaced until AsyncFd deregisters and drops it.
    let descriptor =
        unsafe { AsyncFd::register_with_interest(owned, Interest::READABLE | Interest::ERROR) }?;
    loop {
        let mut ready = descriptor
            .ready(Interest::READABLE | Interest::ERROR)
            .await?;
        if ready.ready().is_read_closed() || ready.ready().is_error() {
            return Ok(());
        }

        ready.clear_ready();
    }
}

// Binds a private socket, replacing a stale socket this user owns.
pub(crate) fn bind_owned_socket(path: &Path) -> Result<UnixListener> {
    if let Some(metadata) = fs::symlink_metadata(path).ignore_not_found()? {
        if !metadata.file_type().is_socket()
            || metadata.uid() != rustix::process::geteuid().as_raw()
        {
            return Err(Error::denied(format!(
                "{} is not a socket owned by this user",
                path.display()
            )));
        }

        fs::remove_file(path)?;
    }

    let listener = UnixListener::bind(path)?;
    fs::set_permissions(path, Permissions::from_mode(0o600))?;
    Ok(listener)
}
