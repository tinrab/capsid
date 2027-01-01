use std::{
    io::{self, Read as _, Write as _},
    os::{fd::OwnedFd, unix::net::UnixStream},
};

use capsid_protocol::{forwarding::Request, ports::FORWARDING, read_frame};
use capsid_relay::{Handshake, Streams};

// A connection to a fake guest's forwarding port: answers the Firecracker vsock
// CONNECT line, and returns the stream with its forwarding request.
pub(crate) fn accept_forwarding(
    streams: &Streams,
    mut stream: UnixStream,
) -> io::Result<(Handshake, Request)> {
    let mut line = Vec::new();
    while !line.ends_with(b"\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte)?;
        line.push(byte[0]);
    }
    if line != format!("CONNECT {FORWARDING}\n").as_bytes() {
        return Err(io::Error::other("unexpected vsock request"));
    }

    stream.write_all(b"OK 1026\n")?;
    let stream = streams
        .accept(OwnedFd::from(stream).into())?
        .ok_or_else(|| io::Error::other("no new stream"))?;
    let mut stream = Handshake::new(OwnedFd::from(stream).into());
    let request = read_frame(&mut stream)?;
    Ok((stream, request))
}
