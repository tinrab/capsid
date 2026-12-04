use std::{
    io,
    net::SocketAddr,
    sync::{Arc, Mutex, PoisonError},
};

use capsid_model::Category;
use hickory_resolver::proto::{
    op::{Message, MessageType, OpCode},
    rr::{RData, Record, rdata::A},
};
use tokio::net::UdpSocket;

use super::*;
use crate::testing::Result;

fn destination() -> crate::error::Result<Destination> {
    Destination::authority("api.example.com:443", None)
}

// The networks in capsid-attempt/rules/blocked4.nft, which the worker passes in production.
fn blocked() -> Result<Vec<Ipv4Net>> {
    Ok([
        "0.0.0.0/8",
        "10.0.0.0/8",
        "100.64.0.0/10",
        "127.0.0.0/8",
        "169.254.0.0/16",
        "172.16.0.0/12",
        "192.0.0.0/24",
        "192.0.2.0/24",
        "192.88.99.0/24",
        "192.168.0.0/16",
        "198.18.0.0/15",
        "198.51.100.0/24",
        "203.0.113.0/24",
        "224.0.0.0/3",
    ]
    .iter()
    .map(|network| network.parse())
    .collect::<Result<_, _>>()?)
}

fn public_resolver(protected: impl IntoIterator<Item = Ipv4Addr>) -> Result<Resolver> {
    Ok(Resolver::create(
        SocketAddrV4::new(Ipv4Addr::new(1, 1, 1, 1), 53),
        blocked()?,
        protected.into_iter().collect(),
    )?)
}

#[tokio::test]
async fn test_protected_answers_reject_the_entire_set_before_any_connection() -> Result {
    let resolver = public_resolver([Ipv4Addr::new(9, 9, 9, 9)])?;
    let destination = destination()?;
    let public = IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1));
    for denied in [
        "127.0.0.1",
        "10.0.0.1",
        "169.254.169.254",
        "100.127.0.2",
        "192.0.2.1",
        "198.18.0.1",
        "224.0.0.1",
        "9.9.9.9",
        "::1",
        "2606:4700:4700::1111",
    ] {
        let denied: IpAddr = denied.parse()?;
        let error = resolver
            .screen(&destination, [public, denied])
            .err()
            .ok_or("mixed set accepted")?;
        assert_eq!(error.category(), Category::PermissionDenied);
    }
    let resolved = resolver.screen(&destination, [public])?;
    assert_eq!(resolved.destination(), &destination);
    assert_eq!(
        resolved.addresses,
        vec![SocketAddrV4::new(Ipv4Addr::new(1, 1, 1, 1), 443)]
    );
    Ok(())
}

async fn fixture(
    answers: Vec<Vec<Ipv4Addr>>,
) -> io::Result<(SocketAddrV4, tokio::task::JoinHandle<io::Result<()>>)> {
    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let SocketAddr::V4(address) = socket.local_addr()? else {
        return Err(io::Error::other("IPv4 fixture required"));
    };
    let server = tokio::spawn(async move {
        for answers in answers {
            let mut bytes = [0; 4096];
            let (length, source) =
                tokio::time::timeout(Duration::from_secs(4), socket.recv_from(&mut bytes))
                    .await??;
            let request = Message::from_vec(&bytes[..length]).map_err(io::Error::other)?;
            let query = request
                .queries
                .first()
                .ok_or_else(|| io::Error::other("missing query"))?;
            if !query
                .name()
                .to_ascii()
                .eq_ignore_ascii_case("api.example.com.")
                || query.query_type() != hickory_resolver::proto::rr::RecordType::A
            {
                return Err(io::Error::other(
                    "resolver used an ambient search or wrong record type",
                ));
            }
            let mut response =
                Message::new(request.metadata.id, MessageType::Response, OpCode::Query);
            response.metadata.authoritative = true;
            response.metadata.recursion_available = true;
            response.metadata.recursion_desired = true;
            response.edns = request.edns.clone();
            response.add_query(query.clone());
            for answer in answers {
                response.add_answer(Record::from_rdata(
                    query.name().clone(),
                    0,
                    RData::A(A(answer)),
                ));
            }
            socket
                .send_to(&response.to_vec().map_err(io::Error::other)?, source)
                .await?;
        }
        Ok(())
    });
    Ok((address, server))
}

#[tokio::test]
async fn test_dns_rebinding_cannot_reuse_a_previously_allowed_name_for_a_protected_ip() -> Result {
    let public = Ipv4Addr::new(1, 1, 1, 1);
    let (upstream, server) =
        fixture(vec![vec![public], vec![Ipv4Addr::new(169, 254, 169, 254)]]).await?;
    // Only the trusted resolver upstream uses loopback in this host-only test.
    // Destination checks are identical to production and remain fail closed.
    let resolver = Resolver::create(upstream, blocked()?, BTreeSet::new())?;
    let first = resolver.resolve(&destination()?).await?;
    assert_eq!(first.addresses, vec![SocketAddrV4::new(public, 443)]);
    let error = resolver
        .resolve(&destination()?)
        .await
        .err()
        .ok_or("rebound destination accepted")?;
    assert_eq!(error.category(), Category::PermissionDenied);
    server.await??;
    Ok(())
}

#[tokio::test]
async fn test_a_mixed_dns_response_does_not_select_only_its_public_answer() -> Result {
    let (upstream, server) = fixture(vec![vec![
        Ipv4Addr::new(1, 1, 1, 1),
        Ipv4Addr::new(10, 0, 0, 1),
    ]])
    .await?;
    let resolver = Resolver::create(upstream, blocked()?, BTreeSet::new())?;
    let error = resolver
        .resolve(&destination()?)
        .await
        .err()
        .ok_or("mixed DNS response accepted")?;
    assert_eq!(error.category(), Category::PermissionDenied);
    server.await??;
    Ok(())
}

#[tokio::test]
async fn test_stalled_lookups_have_no_unbounded_admission_queue_and_cancellation_releases_slots()
-> Result {
    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let SocketAddr::V4(upstream) = socket.local_addr()? else {
        return Err("IPv4 fixture required".into());
    };
    let resolver = Arc::new(Resolver::create(upstream, blocked()?, BTreeSet::new())?);
    let mut tasks = Vec::new();
    for _ in 0..MAX_LOOKUPS {
        let resolver = Arc::clone(&resolver);
        let destination = destination()?;
        tasks.push(tokio::spawn(
            async move { resolver.resolve(&destination).await },
        ));
    }
    tokio::time::timeout(Duration::from_secs(1), async {
        while resolver.slots.available_permits() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    assert_eq!(
        resolver
            .resolve(&destination()?)
            .await
            .err()
            .ok_or("DNS capacity not enforced")?
            .category(),
        Category::Busy
    );
    for task in &tasks {
        task.abort();
    }
    for task in tasks {
        let error = task.await.err().ok_or("cancelled lookup continued")?;
        assert!(error.is_cancelled());
    }
    assert_eq!(resolver.slots.available_permits(), MAX_LOOKUPS);
    Ok(())
}

#[tokio::test]
async fn test_newly_protected_address_invalidates_mixed_and_already_resolved_targets() -> Result {
    let protected = Arc::new(Mutex::new(Some(BTreeSet::new())));
    let current = Arc::clone(&protected);
    let resolver = public_resolver([])?.with_live_protection(LiveProtection::new(move || {
        current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| Error::internal("node protection is unavailable"))
    }))?;
    let set = |value: Option<BTreeSet<Ipv4Addr>>| {
        *protected.lock().unwrap_or_else(PoisonError::into_inner) = value;
    };
    let public = IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4));
    let destination = destination()?;
    let resolved = resolver.screen(&destination, [public])?;
    set(Some(BTreeSet::from([Ipv4Addr::new(1, 2, 3, 4)])));
    let error = resolved
        .connect()
        .await
        .err()
        .ok_or("connected to newly protected endpoint")?;
    assert_eq!(error.category(), Category::PermissionDenied);
    let mixed = resolver.screen(
        &destination,
        [IpAddr::V4(Ipv4Addr::new(9, 9, 9, 9)), public],
    );
    assert_eq!(
        mixed.err().ok_or("mixed set accepted")?.category(),
        Category::PermissionDenied
    );
    set(None);
    assert!(resolved.connect().await.is_err());
    assert!(resolver.screen(&destination, [public]).is_err());
    Ok(())
}
