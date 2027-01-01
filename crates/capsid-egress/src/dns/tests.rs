use std::future;

use capsid_core::testing::Result;
use hickory_resolver::proto::op::Query;

use super::*;
use crate::lease::{Answer as Reply, Ask};

struct Nobody;

impl Authority for Nobody {
    fn ask(&self, _: Ask) -> impl Future<Output = crate::Result<Reply>> + Send {
        future::ready(Ok(Reply::Ended))
    }
}

fn server(upstream: Option<SocketAddrV4>) -> Server<Nobody> {
    let mut zone = Zone::default();
    zone.own("db");
    zone.add_address("db", Ipv4Addr::new(198, 19, 0, 1));
    zone.add_numbered("db", Ipv4Addr::new(198, 19, 33, 0));
    zone.add_port("_db._tcp.db", "db", 5432);
    // Not allowed to this sandbox.
    zone.own("vault");
    Server {
        zone,
        gateway: None,
        upstream,
    }
}

fn question(name: &str, kind: RecordType) -> Result<Message> {
    let mut message = Message::query();
    message.add_query(Query::query(Name::from_ascii(name)?, kind));
    Ok(message)
}

// A program that got a part of the ports would take it for all of them.
#[tokio::test]
async fn test_an_answer_that_is_too_long_for_a_datagram_says_so() -> Result {
    let mut server = server(None);
    for port in 1..64 {
        server.zone.add_port("_db._tcp.db", "db", port);
    }

    let query = question("_db._tcp.db.", RecordType::SRV)?.to_vec()?;
    for (transport, truncated) in [(Transport::Udp, true), (Transport::Tcp, false)] {
        let reply = server.reply(&query, transport).await.ok_or("no reply")?;
        let reply = Message::from_vec(&reply)?;
        assert_eq!(reply.metadata.truncation, truncated);
        assert_eq!(reply.answers.is_empty(), truncated);
    }
    Ok(())
}

#[test]
fn test_names_of_the_private_network_never_leave_the_host() -> Result {
    let server = server(Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 53)));
    for (name, kind, code, answers) in [
        ("db.", RecordType::A, ResponseCode::NoError, 1),
        ("DB.", RecordType::A, ResponseCode::NoError, 1),
        ("db.", RecordType::AAAA, ResponseCode::NoError, 0),
        ("0.db.", RecordType::A, ResponseCode::NoError, 1),
        ("255.db.", RecordType::A, ResponseCode::NoError, 1),
        ("_db._tcp.db.", RecordType::SRV, ResponseCode::NoError, 1),
        ("256.db.", RecordType::A, ResponseCode::NXDomain, 0),
        ("0.0.db.", RecordType::A, ResponseCode::NXDomain, 0),
        ("vault.", RecordType::A, ResponseCode::NXDomain, 0),
        ("0.vault.", RecordType::TXT, ResponseCode::NXDomain, 0),
    ] {
        let Answer::Ready(reply) = server.answer(&question(name, kind)?) else {
            return Err(format!("{name} {kind} was forwarded or dropped").into());
        };
        assert_eq!(reply.metadata.response_code, code, "{name} {kind}");
        assert_eq!(reply.answers.len(), answers, "{name} {kind}");
    }
    assert!(matches!(
        server.answer(&question("example.com.", RecordType::A)?),
        Answer::Forward(_)
    ));
    Ok(())
}
