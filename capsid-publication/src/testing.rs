use std::io::{self, Read, Write};

use capsid_protocol::{forwarding::Request, ports::FORWARDING};

pub(crate) type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

// The host side of a fake guest's forwarding port: answers the Firecracker
// vsock CONNECT line and reads the forwarding request.
pub(crate) fn accept_forwarding(stream: &mut (impl Read + Write)) -> io::Result<Request> {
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
    capsid_protocol::read_frame(stream)
}
