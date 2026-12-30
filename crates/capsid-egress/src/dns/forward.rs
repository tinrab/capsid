use std::{
    net::{Ipv4Addr, SocketAddrV4},
    time::Duration,
};

use capsid_host::with_deadline;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpStream, UdpSocket},
    time,
};

use crate::{
    dns::MAX_MESSAGE_BYTES,
    error::{Error, Result},
};

// A server that lost the query is asked again after each of these.
const ATTEMPT_TIMEOUTS: [Duration; 3] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(3),
];

const TCP_TIMEOUT: Duration = Duration::from_secs(5);

// Passes a query on as it is. The socket is new for each one, so that an answer
// has to guess its port, and takes datagrams only from the server.
pub(crate) async fn over_udp(upstream: SocketAddrV4, query: &[u8]) -> Result<Vec<u8>> {
    let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await?;
    socket.connect(upstream).await?;
    let mut buffer = vec![0; MAX_MESSAGE_BYTES];
    for timeout in ATTEMPT_TIMEOUTS {
        socket.send(query).await?;
        let answer = async {
            loop {
                let length = socket.recv(&mut buffer).await?;
                if answers(query, &buffer[..length]) {
                    return Ok::<_, Error>(length);
                }
            }
        };
        if let Ok(length) = time::timeout(timeout, answer).await {
            let length = length?;
            buffer.truncate(length);
            return Ok(buffer);
        }
    }
    Err(Error::timed_out("the DNS server doesn't answer"))
}

pub(crate) async fn over_tcp(upstream: SocketAddrV4, query: &[u8]) -> Result<Vec<u8>> {
    with_deadline(TCP_TIMEOUT, "DNS over TCP", async {
        let mut stream = TcpStream::connect(upstream).await?;
        write_message(&mut stream, query).await?;
        let mut reply = vec![0; usize::from(stream.read_u16().await?)];
        stream.read_exact(&mut reply).await?;
        if !answers(query, &reply) {
            return Err(Error::unexpected_reply("the DNS server"));
        }
        Ok(reply)
    })
    .await?
}

fn answers(query: &[u8], reply: &[u8]) -> bool {
    query.get(..2).is_some_and(|id| reply.get(..2) == Some(id))
}

pub(crate) async fn write_message(stream: &mut TcpStream, message: &[u8]) -> Result<()> {
    let length = u16::try_from(message.len())
        .map_err(|error| Error::invalid("a DNS message is too long").with_source(error))?;
    let mut framed = Vec::with_capacity(size_of::<u16>() + message.len());
    framed.extend_from_slice(&length.to_be_bytes());
    framed.extend_from_slice(message);
    stream.write_all(&framed).await?;
    Ok(())
}
