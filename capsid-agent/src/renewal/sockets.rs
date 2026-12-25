use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use capsid_core::units::{KIB, bytes_usize};
use capsid_guest::{Error, Result};
use rustix::{
    fd::OwnedFd,
    io::Errno,
    net::{
        AddressFamily, RecvFlags, SendFlags, SocketFlags, SocketType,
        netlink::{SOCK_DIAG, SocketAddrNetlink},
        recv, sendto, socket_with,
    },
};

// From `linux/netlink.h`, `linux/sock_diag.h`, and `linux/inet_diag.h`.
const REQUEST: u16 = 0x1;

const ACKNOWLEDGE: u16 = 0x4;

const DUMP: u16 = 0x300;

const MESSAGE_ERROR: u16 = 2;

const MESSAGE_DONE: u16 = 3;

const LIST_SOCKETS: u16 = 20;

const DESTROY_SOCKET: u16 = 21;

const HEADER_BYTES: usize = 16;

// Messages start at multiples of this.
const ALIGNMENT: usize = 4;

const IDENTITY_BYTES: usize = 48;

// Where a reply has the socket's identity, and where that has its addresses,
// each with room for IPv6.
const REPLY_IDENTITY: usize = 4;

const SOURCE: usize = 4;

const DESTINATION: usize = 20;

const TCP: u8 = 6;

const UDP: u8 = 17;

// Bits of the states a request asks for.
const ESTABLISHED: u32 = 1 << 1;

const LISTENING: u32 = 1 << 10;

const REPLY_BUFFER_BYTES: usize = bytes_usize(64 * KIB);

type Identity = [u8; IDENTITY_BYTES];

// Ends every connection that leads out of the sandbox, so its program gets an
// error instead of silence. The other end is gone, or belongs to the sandbox
// that this one is a copy of, and two copies that go on with one TLS session
// would use its nonces twice.
pub(crate) fn end_outside() -> Result<()> {
    let socket = socket_with(
        AddressFamily::NETLINK,
        SocketType::DGRAM,
        SocketFlags::CLOEXEC,
        Some(SOCK_DIAG),
    )?;
    // A UDP socket is established once it is connected, as QUIC's are.
    for (protocol, states) in [(TCP, !LISTENING), (UDP, ESTABLISHED)] {
        for family in [AddressFamily::INET, AddressFamily::INET6] {
            for identity in list(&socket, family, protocol, states)? {
                if leads_outside(family, &identity)? {
                    end(&socket, family, protocol, &identity)?;
                }
            }
        }
    }
    Ok(())
}

fn list(
    socket: &OwnedFd,
    family: AddressFamily,
    protocol: u8,
    states: u32,
) -> Result<Vec<Identity>> {
    let any = [0; IDENTITY_BYTES];
    let body = request(family, protocol, states, &any)?;
    send(socket, LIST_SOCKETS, REQUEST | DUMP, &body)?;
    let mut found = Vec::new();
    loop {
        let reply = receive(socket)?;
        let mut rest = reply.as_slice();
        while let Some(message) = Message::first(rest)? {
            match message.kind {
                MESSAGE_DONE => return Ok(found),
                MESSAGE_ERROR => return Err(acknowledged(&message)?.into()),
                _ => found.push(array(message.body, REPLY_IDENTITY)?),
            }

            let next = message.length.next_multiple_of(ALIGNMENT);
            rest = rest.get(next..).unwrap_or_default();
        }
    }
}

fn end(socket: &OwnedFd, family: AddressFamily, protocol: u8, identity: &Identity) -> Result<()> {
    let body = request(family, protocol, u32::MAX, identity)?;
    send(socket, DESTROY_SOCKET, REQUEST | ACKNOWLEDGE, &body)?;
    let reply = receive(socket)?;
    let message = Message::first(&reply)?.ok_or_else(malformed)?;
    match acknowledged(&message)? {
        // It may have ended by itself.
        Errno::NOENT => Ok(()),
        error if error.raw_os_error() == 0 => Ok(()),
        error => Err(error.into()),
    }
}

fn request(
    family: AddressFamily,
    protocol: u8,
    states: u32,
    identity: &Identity,
) -> Result<Vec<u8>> {
    // no-slop-allow: no-discarded-error -- the two families the callers pass are 2 and 10
    let family = u8::try_from(family.as_raw()).map_err(|_| malformed())?;
    let mut body = vec![family, protocol, 0, 0];
    body.extend(states.to_ne_bytes());
    body.extend(identity);
    Ok(body)
}

fn send(socket: &OwnedFd, kind: u16, flags: u16, body: &[u8]) -> Result<()> {
    let length = u32::try_from(HEADER_BYTES + body.len())
        .map_err(|error| Error::out_of_range("netlink message").with_source(error))?;
    let mut message = Vec::with_capacity(HEADER_BYTES + body.len());
    message.extend(length.to_ne_bytes());
    message.extend(kind.to_ne_bytes());
    message.extend(flags.to_ne_bytes());
    // The sequence number and the port, which one request at a time doesn't need.
    message.extend([0; 8]);
    message.extend(body);
    sendto(
        socket,
        &message,
        SendFlags::empty(),
        &SocketAddrNetlink::new(0, 0),
    )?;
    Ok(())
}

fn receive(socket: &OwnedFd) -> Result<Vec<u8>> {
    let mut reply = vec![0; REPLY_BUFFER_BYTES];
    let (length, _) = recv(socket, reply.as_mut_slice(), RecvFlags::empty())?;
    reply.truncate(length);
    Ok(reply)
}

struct Message<'a> {
    length: usize,

    kind: u16,

    body: &'a [u8],
}

impl<'a> Message<'a> {
    fn first(bytes: &'a [u8]) -> Result<Option<Self>> {
        if bytes.is_empty() {
            return Ok(None);
        }

        let length = bytes_usize(u32::from_ne_bytes(array(bytes, 0)?).into());
        Ok(Some(Self {
            length,
            kind: u16::from_ne_bytes(array(bytes, 4)?),
            body: bytes.get(HEADER_BYTES..length).ok_or_else(malformed)?,
        }))
    }
}

// The error number that a message of that kind carries, which is zero for a
// success.
fn acknowledged(message: &Message<'_>) -> Result<Errno> {
    let number = i32::from_ne_bytes(array(message.body, 0)?);
    Ok(Errno::from_raw_os_error(-number))
}

fn leads_outside(family: AddressFamily, identity: &Identity) -> Result<bool> {
    let (source, destination) = (
        address(family, identity, SOURCE)?,
        address(family, identity, DESTINATION)?,
    );
    Ok(!destination.is_loopback() && !destination.is_unspecified() && destination != source)
}

fn address(family: AddressFamily, identity: &Identity, start: usize) -> Result<IpAddr> {
    Ok(if family == AddressFamily::INET {
        Ipv4Addr::from(array::<4>(identity, start)?).into()
    } else {
        Ipv6Addr::from(array::<16>(identity, start)?).to_canonical()
    })
}

fn array<const N: usize>(bytes: &[u8], start: usize) -> Result<[u8; N]> {
    bytes
        .get(start..)
        .and_then(|rest| rest.first_chunk())
        .copied()
        .ok_or_else(malformed)
}

fn malformed() -> Error {
    Error::corrupt("malformed answer from the kernel's socket list")
}
