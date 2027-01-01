use std::{
    fs,
    io::{self, IoSlice, IoSliceMut},
    mem::MaybeUninit,
    os::{
        fd::{AsFd, BorrowedFd, OwnedFd},
        unix::{
            fs::{FileTypeExt as _, MetadataExt as _, lchown},
            net,
        },
    },
    path::Path,
    time::Duration,
};

use capsid_core::IgnoreNotFound;
use rustix::{
    fs::{Mode, fchmod},
    net::{
        RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, SendAncillaryBuffer,
        SendAncillaryMessage, SendFlags, recvmsg, sendmsg,
    },
    process,
};
use socket2::{Domain, SockAddr, Socket, Type};
use tokio::{
    io::{Interest, unix::AsyncFd},
    net::{TcpStream, UnixListener, UnixStream},
};

use crate::error::{Error, Result};

const BACKLOG: i32 = 1024;

const KEEPALIVE_DELAY: Duration = Duration::from_secs(3);

const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(1);

const USER_TIMEOUT: Duration = Duration::from_secs(8);

pub fn configure_socket(socket: &TcpStream) -> io::Result<()> {
    let options = socket2::SockRef::from(socket);
    options.set_tcp_nodelay(true)?;
    options.set_tcp_keepalive(
        &socket2::TcpKeepalive::new()
            .with_time(KEEPALIVE_DELAY)
            .with_interval(KEEPALIVE_INTERVAL)
            .with_retries(3),
    )?;
    // Bound stalled writes as well as idle, silently disconnected peers.
    // TCP_USER_TIMEOUT also bounds failed keepalive probes on Linux.
    options.set_tcp_user_timeout(Some(USER_TIMEOUT))
}

// Sends a descriptor over a Unix socket, beside a byte that carries it.
pub fn send_descriptor(socket: impl AsFd, descriptor: BorrowedFd<'_>) -> io::Result<()> {
    let descriptors = [descriptor];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = SendAncillaryBuffer::new(&mut space);
    control.push(SendAncillaryMessage::ScmRights(&descriptors));
    sendmsg(
        socket,
        &[IoSlice::new(&[0])],
        &mut control,
        SendFlags::NOSIGNAL,
    )?;
    Ok(())
}

// Receives into `buffer`, and answers how much came and the descriptor beside
// it.
pub fn receive_descriptor(
    socket: impl AsFd,
    buffer: &mut [u8],
) -> io::Result<(usize, Option<OwnedFd>)> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let received = recvmsg(
        socket,
        &mut [IoSliceMut::new(buffer)],
        &mut control,
        RecvFlags::CMSG_CLOEXEC,
    )?;
    let descriptor = control.drain().find_map(|message| match message {
        RecvAncillaryMessage::ScmRights(mut descriptors) => descriptors.next(),
        _ => None,
    });
    Ok((received.bytes, descriptor))
}

// Resolves once the peer of a connected socket shuts down its write half or
// the connection fails. It waits on its own descriptor, so another task can
// keep reading and writing the socket.
#[expect(
    unsafe_code,
    reason = "AsyncFd registers an OwnedFd that it owns until deregistration"
)]
pub async fn peer_closed(socket: &impl AsFd) -> io::Result<()> {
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
pub fn bind_owned_socket(path: &Path) -> Result<UnixListener> {
    bind_socket_for(path, process::geteuid().as_raw())
}

// Binds a private socket for `uid`, replacing a stale socket that user owns.
// A guest may write to the directory and swap the name at any time, so nothing
// here follows it: the socket has its mode before it has a name.
pub fn bind_socket_for(path: &Path, uid: u32) -> Result<UnixListener> {
    Ok(UnixListener::from_std(bind_std_socket_for(path, uid)?)?)
}

// `bind_socket_for` for a caller outside an async runtime. The listener does
// not block.
pub fn bind_std_socket_for(path: &Path, uid: u32) -> Result<net::UnixListener> {
    if let Some(metadata) = fs::symlink_metadata(path).ignore_not_found()? {
        if !metadata.file_type().is_socket() || metadata.uid() != uid {
            return Err(Error::denied(format!(
                "{} is not a socket owned by its user",
                path.display()
            )));
        }

        fs::remove_file(path)?;
    }

    let socket = Socket::new(Domain::UNIX, Type::STREAM.nonblocking(), None)?;
    fchmod(&socket, Mode::RUSR | Mode::WUSR).map_err(io::Error::from)?;
    socket.bind(&SockAddr::unix(path)?)?;
    socket.listen(BACKLOG)?;
    if uid != process::geteuid().as_raw() {
        lchown(path, Some(uid), Some(uid))?;
    }
    Ok(socket.into())
}

// Binds a private socket like `bind_owned_socket`, but refuses to replace one
// that a running server still accepts on.
pub async fn bind_unserved_socket(path: &Path) -> Result<UnixListener> {
    if fs::symlink_metadata(path).ignore_not_found()?.is_some()
        && UnixStream::connect(path).await.is_ok()
    {
        return Err(Error::conflict(format!(
            "{} is already served",
            path.display()
        )));
    }
    bind_owned_socket(path)
}
