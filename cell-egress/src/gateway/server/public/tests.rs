use std::{
    collections::BTreeSet,
    io,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    time::Duration,
};

use hickory_resolver::proto::{
    op::{Message, MessageType, OpCode},
    rr::{RData, Record, rdata::A},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UdpSocket},
    task::JoinHandle,
    time,
};

use super::*;

use crate::testing::Result;

async fn dns(answer: Ipv4Addr) -> io::Result<(SocketAddrV4, JoinHandle<io::Result<()>>)> {
    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let SocketAddr::V4(address) = socket.local_addr()? else {
        return Err(io::Error::other("IPv4 fixture required"));
    };
    let server = tokio::spawn(async move {
        loop {
            let mut bytes = [0; 4096];
            let (length, source) = socket.recv_from(&mut bytes).await?;
            let request = Message::from_vec(&bytes[..length]).map_err(io::Error::other)?;
            let query = request
                .queries
                .first()
                .ok_or_else(|| io::Error::other("missing query"))?;
            let mut response =
                Message::new(request.metadata.id, MessageType::Response, OpCode::Query);
            response.metadata.authoritative = true;
            response.metadata.recursion_available = true;
            response.metadata.recursion_desired = true;
            response.edns = request.edns.clone();
            response.add_query(query.clone());
            response.add_answer(Record::from_rdata(
                query.name().clone(),
                0,
                RData::A(A(answer)),
            ));
            socket
                .send_to(&response.to_vec().map_err(io::Error::other)?, source)
                .await?;
        }
    });
    Ok((address, server))
}

async fn exchange(proxy: SocketAddr, request: &str) -> io::Result<String> {
    let mut stream = TcpStream::connect(proxy).await?;
    stream.write_all(request.as_bytes()).await?;
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).await?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

#[tokio::test]
async fn test_public_egress_refuses_protected_destinations_ip_literals_and_broker_paths() -> Result
{
    let (upstream, dns) = dns(Ipv4Addr::new(169, 254, 169, 254)).await?;
    // The link-local network is one of the networks the worker blocks in production.
    let resolver = Resolver::create(upstream, vec!["169.254.0.0/16".parse()?], BTreeSet::new())?;
    let tcp = TcpListener::bind("127.0.0.1:0").await?;
    let proxy = tcp.local_addr()?;
    let stop = CancellationToken::new();
    let serving = tokio::spawn(serve_public(
        Listeners {
            tcp,
            unix: None,
            proxy: proxy.to_string(),
        },
        resolver,
        stop.clone(),
    ));
    for (request, status) in [
        (
            "CONNECT metadata.example.com:80 HTTP/1.1\r\nHost: metadata.example.com:80\r\n\r\n",
            "403",
        ),
        (
            "GET http://metadata.example.com/ HTTP/1.1\r\nHost: metadata.example.com\r\n\r\n",
            "403",
        ),
        (
            "CONNECT 169.254.169.254:80 HTTP/1.1\r\nHost: 169.254.169.254:80\r\n\r\n",
            "400",
        ),
        (
            "GET /broker/api/v1 HTTP/1.1\r\nHost: 127.0.0.1:3128\r\n\r\n",
            "400",
        ),
    ] {
        let reply = time::timeout(Duration::from_secs(5), exchange(proxy, request)).await??;
        assert!(
            reply.starts_with(&format!("HTTP/1.1 {status}")),
            "{request:?}: {reply}"
        );
    }
    stop.cancel();
    time::timeout(Duration::from_secs(5), serving).await???;
    dns.abort();
    Ok(())
}
