mod forward;
mod zone;

use std::{
    convert::Infallible,
    net::{Ipv4Addr, SocketAddrV4},
    sync::Arc,
    time::Duration,
};

use capsid_host::net::{self, ErrorLog};
use capsid_model::egress::host::Hostname;
use hickory_resolver::proto::{
    op::{Message, MessageType, OpCode, Query, ResponseCode},
    rr::{DNSClass, Name, RData, Record, RecordType, rdata},
};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream, UdpSocket},
    sync::Semaphore,
    task::JoinSet,
    time,
};
use tokio_util::sync::CancellationToken;
pub use zone::Zone;

use crate::{
    error::Result,
    gateway::{Authority, Gateway, Lookup},
};

const MAX_QUERIES: usize = 64;

const MAX_TCP_CONNECTIONS: usize = 16;

const MAX_MESSAGE_BYTES: usize = 65_535;

const HEADER_BYTES: usize = 12;

// A name keeps its address, but where it leads can change.
const TTL_SECONDS: u32 = 10;

const TCP_IDLE_TIMEOUT: Duration = Duration::from_secs(10);

// Answers the programs of one sandbox: names of private services itself, names
// that its policy allows with the gateway's addresses, and the rest from the
// host's own server, if everything may be reached directly.
pub struct Server<A> {
    pub zone: Zone,

    pub gateway: Option<Arc<Gateway<A>>>,

    // Where a sandbox that reaches everything has its queries go.
    pub upstream: Option<SocketAddrV4>,
}

enum Answer {
    Ready(Message),

    Forward(SocketAddrV4),
}

#[derive(Clone, Copy)]
enum Transport {
    Udp,

    Tcp,
}

impl Server<Infallible> {
    // For a sandbox that reaches nothing but its private network.
    pub fn private(zone: Zone) -> Self {
        Self {
            zone,
            gateway: None,
            upstream: None,
        }
    }
}

impl<A: Authority> Server<A> {
    pub async fn serve(self, udp: UdpSocket, tcp: TcpListener, stop: CancellationToken) {
        let server = Arc::new(self);
        let streams = net::serve_connections(
            tcp,
            MAX_TCP_CONNECTIONS,
            stop.clone(),
            "DNS connection failed",
            |stream| Arc::clone(&server).connection(stream),
        );
        tokio::select! {
            () = stop.cancelled() => {}
            () = streams => {}
            () = Arc::clone(&server).datagrams(udp) => {}
        }
    }

    async fn datagrams(self: Arc<Self>, udp: UdpSocket) {
        let udp = Arc::new(udp);
        let places = Arc::new(Semaphore::new(MAX_QUERIES));
        let errors = Arc::new(ErrorLog::new("DNS"));
        let mut answering = JoinSet::new();
        let mut buffer = vec![0; MAX_MESSAGE_BYTES];
        loop {
            while answering.try_join_next().is_some() {}
            let (length, from) = match udp.recv_from(&mut buffer).await {
                Ok(received) => received,
                Err(error) => {
                    errors.report(&error);
                    continue;
                }
            };
            // A program asks again for what is dropped here.
            let Ok(place) = Arc::clone(&places).try_acquire_owned() else {
                continue;
            };
            let query = buffer[..length].to_vec();
            let (server, udp, errors) = (Arc::clone(&self), Arc::clone(&udp), Arc::clone(&errors));
            answering.spawn(async move {
                let _place = place;
                let sent = match server.reply(&query, Transport::Udp).await {
                    Some(reply) => udp.send_to(&reply, from).await,
                    None => return,
                };
                if let Err(error) = sent {
                    errors.report(&error);
                }
            });
        }
    }

    async fn connection(self: Arc<Self>, mut stream: TcpStream) -> Result<()> {
        loop {
            let Ok(length) = time::timeout(TCP_IDLE_TIMEOUT, stream.read_u16()).await else {
                return Ok(());
            };
            let Ok(length) = length else {
                return Ok(());
            };
            let mut query = vec![0; usize::from(length)];
            let Ok(read) = time::timeout(TCP_IDLE_TIMEOUT, stream.read_exact(&mut query)).await
            else {
                return Ok(());
            };
            read?;
            let Some(reply) = self.reply(&query, Transport::Tcp).await else {
                return Ok(());
            };
            forward::write_message(&mut stream, &reply).await?;
            stream.flush().await?;
        }
    }

    async fn reply(&self, query: &[u8], transport: Transport) -> Option<Vec<u8>> {
        let Ok(message) = Message::from_vec(query) else {
            return malformed(query);
        };
        if message.metadata.message_type != MessageType::Query {
            return None;
        }

        let reply = match self.answer(&message) {
            Answer::Ready(reply) => reply,
            Answer::Forward(upstream) => {
                let forwarded = match transport {
                    Transport::Udp => forward::over_udp(upstream, query).await,
                    Transport::Tcp => forward::over_tcp(upstream, query).await,
                };
                match forwarded {
                    Ok(reply) => return Some(reply),
                    Err(_) => refusal(&message, ResponseCode::ServFail),
                }
            }
        };
        let bytes = reply.to_vec().ok()?;
        match transport {
            // The program asks again over TCP.
            Transport::Udp if bytes.len() > usize::from(message.max_payload()) => {
                reply.truncate().to_vec().ok()
            }
            Transport::Udp | Transport::Tcp => Some(bytes),
        }
    }

    fn answer(&self, message: &Message) -> Answer {
        if message.metadata.op_code != OpCode::Query {
            return Answer::Ready(refusal(message, ResponseCode::NotImp));
        }

        let [question] = message.queries.as_slice() else {
            return Answer::Ready(refusal(message, ResponseCode::FormErr));
        };
        if question.query_class() != DNSClass::IN {
            return Answer::Ready(refusal(message, ResponseCode::Refused));
        }

        let name = question.name().to_ascii().to_ascii_lowercase();
        let name = name.trim_end_matches('.');
        if let Some(found) = self.zone.find(name) {
            return Answer::Ready(match found {
                zone::Found::Addresses(address) => addresses(message, question, address),
                zone::Found::Ports(ports) => services(message, question, ports),
                zone::Found::Nothing => refusal(message, ResponseCode::NXDomain),
            });
        }

        let lookup = match (&self.gateway, Hostname::create(name)) {
            (Some(gateway), Ok(host)) => gateway.look_up(&host),
            // Not the name of a host, but maybe that of another record.
            (Some(gateway), Err(_)) if gateway.reaches_everything() => Lookup::Outside,
            (Some(_), Err(_)) => Lookup::Refused,
            (None, _) => Lookup::Outside,
        };
        match (lookup, self.upstream) {
            (Lookup::Gateway(address), _) => Answer::Ready(addresses(message, question, address)),
            (Lookup::Outside, Some(upstream)) => Answer::Forward(upstream),
            (Lookup::Outside | Lookup::Refused, _) => {
                if question.query_type() == RecordType::A
                    && let Some(gateway) = &self.gateway
                {
                    gateway.refuse_name(name);
                }
                Answer::Ready(refusal(message, ResponseCode::NXDomain))
            }
        }
    }
}

fn response(query: &Message) -> Message {
    let mut response = Message::response(query.metadata.id, query.metadata.op_code);
    response.metadata.recursion_desired = query.metadata.recursion_desired;
    response.metadata.recursion_available = true;
    for question in &query.queries {
        response.add_query(question.clone());
    }
    response
}

fn refusal(query: &Message, code: ResponseCode) -> Message {
    let mut response = response(query);
    response.metadata.response_code = code;
    response
}

// The name has one IPv4 address, and nothing of any other type.
fn addresses(query: &Message, question: &Query, address: Ipv4Addr) -> Message {
    let mut response = response(query);
    if matches!(question.query_type(), RecordType::A | RecordType::ANY) {
        response.add_answer(Record::from_rdata(
            question.name().clone(),
            TTL_SECONDS,
            RData::A(rdata::A(address)),
        ));
    }
    response
}

fn services(query: &Message, question: &Query, ports: &[(String, u16)]) -> Message {
    let mut response = response(query);
    if matches!(question.query_type(), RecordType::SRV | RecordType::ANY) {
        for (target, port) in ports {
            let Ok(target) = Name::from_ascii(format!("{target}.")) else {
                continue;
            };
            response.add_answer(Record::from_rdata(
                question.name().clone(),
                TTL_SECONDS,
                RData::SRV(rdata::SRV::new(0, 0, *port, target)),
            ));
        }
    }
    response
}

fn malformed(query: &[u8]) -> Option<Vec<u8>> {
    if query.len() < HEADER_BYTES {
        return None;
    }

    let id = u16::from_be_bytes([query[0], query[1]]);
    Message::error_msg(id, OpCode::Query, ResponseCode::FormErr)
        .to_vec()
        .ok()
}

#[cfg(test)]
mod tests;
