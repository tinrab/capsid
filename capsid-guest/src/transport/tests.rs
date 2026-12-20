use std::{
    io::{self, Read, Write},
    os::{
        fd::OwnedFd,
        unix::net::{UnixListener, UnixStream},
    },
    thread,
    time::Duration,
};

use capsid_core::thread::JoinExt as _;
use capsid_protocol::boot::{guest_socket, host_socket};
use capsid_relay::Streams;

use super::Transport;
use crate::Result;

#[test]
fn test_unix_transport_listens_and_connects_by_port() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let transport = Transport::Unix(directory.path().to_owned());
    let listener = transport.listen(1024)?;
    let path = guest_socket(directory.path(), 1024);
    let client =
        thread::spawn(move || -> io::Result<()> { UnixStream::connect(path)?.write_all(b"ping") });
    let mut accepted = listener
        .accept_within(Duration::from_secs(5))?
        .ok_or_else(|| io::Error::other("no connection"))?;
    let mut bytes = [0; 4];
    accepted.read_exact(&mut bytes)?;
    assert_eq!(&bytes, b"ping");
    client.join_named("client")??;

    let host = UnixListener::bind(host_socket(directory.path(), 1033))?;
    transport.open(1033)?.write_all(b"pong")?;
    let (inbound, _) = host.accept()?;
    let mut inbound = Streams::new(1)
        .accept(OwnedFd::from(inbound).into())?
        .ok_or_else(|| io::Error::other("no stream"))?;
    inbound.read_exact(&mut bytes)?;
    assert_eq!(&bytes, b"pong");
    Ok(())
}

#[test]
fn test_a_stale_guest_socket_is_replaced() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let transport = Transport::Unix(directory.path().to_owned());
    drop(transport.listen(1024)?);
    drop(transport.listen(1024)?);
    Ok(())
}
