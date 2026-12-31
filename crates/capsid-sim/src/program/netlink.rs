// The few requests of rtnetlink that connect two network namespaces, since a
// sandbox that the simulator runs in may have no `ip`.

use std::{
    net::Ipv4Addr,
    os::fd::{AsFd as _, AsRawFd as _, BorrowedFd, OwnedFd},
};

use capsid_core::units::{KIB, bytes_usize};
use capsid_error::{Error, Result};
use rustix::{
    io::Errno,
    net::{
        AddressFamily, RecvFlags, SendFlags, SocketFlags, SocketType, netdevice::name_to_index,
        netlink::SocketAddrNetlink, recv, sendto, socket_with,
    },
};

// From `linux/netlink.h`, `linux/rtnetlink.h`, `linux/if_link.h`, and
// `linux/veth.h`.
const NEW_LINK: u16 = 16;

const NEW_ADDRESS: u16 = 20;

const NEW_ROUTE: u16 = 24;

const REQUEST: u16 = 0x1;

const ACKNOWLEDGE: u16 = 0x4;

const CREATE: u16 = 0x400;

const MESSAGE_ERROR: u16 = 2;

const LINK_NAME: u16 = 3;

const LINK_KIND: u16 = 18;

const LINK_NAMESPACE: u16 = 28;

const KIND_NAME: u16 = 1;

const KIND_DATA: u16 = 2;

const PEER: u16 = 1;

const ADDRESS: u16 = 1;

const LOCAL_ADDRESS: u16 = 2;

const ROUTE_DESTINATION: u16 = 1;

const ROUTE_LINK: u16 = 4;

const ROUTE_GATEWAY: u16 = 5;

const LINK_UP: u32 = 1;

const MAIN_TABLE: u8 = 254;

const LOCAL_TABLE: u8 = 255;

const EVERYWHERE: u8 = 0;

const THIS_HOST: u8 = 254;

const BOOT_PROTOCOL: u8 = 3;

const UNICAST: u8 = 1;

const LOCAL: u8 = 2;

const HEADER_BYTES: usize = 16;

// Messages and attributes start at multiples of this.
const ALIGNMENT: usize = 4;

const REPLY_BUFFER_BYTES: usize = bytes_usize(8 * KIB);

// The links of the network namespace it was opened in.
pub(crate) struct Links(OwnedFd);

impl Links {
    pub(crate) fn open() -> Result<Self> {
        // Without a protocol it is the one for links, addresses, and routes.
        Ok(Self(socket_with(
            AddressFamily::NETLINK,
            SocketType::RAW,
            SocketFlags::CLOEXEC,
            None,
        )?))
    }

    // Makes the link `name` here, whose other end is `peer` in `namespace`.
    pub(crate) fn connect(&self, name: &str, peer: &str, namespace: BorrowedFd<'_>) -> Result<()> {
        let other = Body::link(0, 0)
            .text(LINK_NAME, peer)?
            .attribute(LINK_NAMESPACE, &namespace.as_raw_fd().to_ne_bytes())?;
        let data = Body::default().attribute(PEER, &other.0)?;
        let kind = Body::default()
            .text(KIND_NAME, "veth")?
            .attribute(KIND_DATA, &data.0)?;
        let link = Body::link(0, 0)
            .text(LINK_NAME, name)?
            .attribute(LINK_KIND, &kind.0)?;
        self.request(NEW_LINK, CREATE, &link)
    }

    pub(crate) fn set_up(&self, name: &str) -> Result<()> {
        self.request(NEW_LINK, 0, &Body::link(self.index(name)?, LINK_UP))
    }

    pub(crate) fn add_address(&self, name: &str, address: Ipv4Addr, prefix: u8) -> Result<()> {
        let index = self.index(name)?;
        let mut body = Body::default();
        body.0.extend([family(), prefix, 0, 0]);
        body.0.extend(index.to_ne_bytes());
        let body = body
            .attribute(LOCAL_ADDRESS, &address.octets())?
            .attribute(ADDRESS, &address.octets())?;
        self.request(NEW_ADDRESS, CREATE, &body)
    }

    pub(crate) fn add_default_route(&self, gateway: Ipv4Addr) -> Result<()> {
        let body = Body::route(0, MAIN_TABLE, EVERYWHERE, UNICAST)
            .attribute(ROUTE_GATEWAY, &gateway.octets())?;
        self.request(NEW_ROUTE, CREATE, &body)
    }

    // Takes what comes to any address of the network, as if the link `name` had
    // them all.
    pub(crate) fn add_local_network(
        &self,
        name: &str,
        network: Ipv4Addr,
        prefix: u8,
    ) -> Result<()> {
        let body = Body::route(prefix, LOCAL_TABLE, THIS_HOST, LOCAL)
            .attribute(ROUTE_DESTINATION, &network.octets())?
            .attribute(ROUTE_LINK, &self.index(name)?.to_ne_bytes())?;
        self.request(NEW_ROUTE, CREATE, &body)
    }

    fn index(&self, name: &str) -> Result<u32> {
        Ok(name_to_index(self.0.as_fd(), name)?)
    }

    fn request(&self, kind: u16, flags: u16, body: &Body) -> Result<()> {
        let length = u32::try_from(HEADER_BYTES + body.0.len())
            .map_err(|error| Error::out_of_range("netlink message").with_source(error))?;
        let mut message = Vec::new();
        message.extend(length.to_ne_bytes());
        message.extend(kind.to_ne_bytes());
        message.extend((REQUEST | ACKNOWLEDGE | flags).to_ne_bytes());
        // The sequence number and the port, which one request at a time doesn't
        // need.
        message.extend([0; 8]);
        message.extend(&body.0);
        sendto(
            &self.0,
            &message,
            SendFlags::empty(),
            &SocketAddrNetlink::new(0, 0),
        )?;

        let mut reply = [0; REPLY_BUFFER_BYTES];
        let (count, _) = recv(&self.0, &mut reply, RecvFlags::empty())?;
        acknowledged(&reply[..count])
    }
}

// The answer to a request is an error, of which zero is none.
fn acknowledged(reply: &[u8]) -> Result<()> {
    let malformed = || Error::internal("the kernel's netlink reply is malformed");
    let field = |from: usize| -> Option<[u8; 4]> { reply.get(from..from + 4)?.try_into().ok() };
    let [first, second, ..] = field(4).ok_or_else(malformed)?;
    let code = i32::from_ne_bytes(field(HEADER_BYTES).ok_or_else(malformed)?);
    match (u16::from_ne_bytes([first, second]), code) {
        (MESSAGE_ERROR, 0) => Ok(()),
        (MESSAGE_ERROR, code) => Err(Errno::from_raw_os_error(-code).into()),
        _ => Err(malformed()),
    }
}

fn family() -> u8 {
    AddressFamily::INET.as_raw().to_le_bytes()[0]
}

#[derive(Default)]
struct Body(Vec<u8>);

impl Body {
    fn link(index: u32, flags: u32) -> Self {
        let mut body = Self(vec![0; ALIGNMENT]);
        body.0.extend(index.to_ne_bytes());
        body.0.extend(flags.to_ne_bytes());
        // Which of the flags change.
        body.0.extend(flags.to_ne_bytes());
        body
    }

    fn route(prefix: u8, table: u8, scope: u8, kind: u8) -> Self {
        let mut body = Self(vec![
            family(),
            prefix,
            0,
            0,
            table,
            BOOT_PROTOCOL,
            scope,
            kind,
        ]);
        // No flags.
        body.0.extend([0; 4]);
        body
    }

    fn text(self, kind: u16, text: &str) -> Result<Self> {
        let mut bytes = text.as_bytes().to_vec();
        bytes.push(0);
        self.attribute(kind, &bytes)
    }

    fn attribute(mut self, kind: u16, value: &[u8]) -> Result<Self> {
        let length = u16::try_from(ALIGNMENT + value.len())
            .map_err(|error| Error::out_of_range("netlink attribute").with_source(error))?;
        self.0.extend(length.to_ne_bytes());
        self.0.extend(kind.to_ne_bytes());
        self.0.extend(value);
        self.0.resize(self.0.len().next_multiple_of(ALIGNMENT), 0);
        Ok(self)
    }
}
