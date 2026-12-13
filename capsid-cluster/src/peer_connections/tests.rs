use std::sync::atomic::AtomicUsize;

use capsid_core::{Category, testing::Result, uuid::Uuid};
use tokio::io::duplex;

use super::*;

const MAX: u64 = MIB;

fn node() -> NodeId {
    NodeId::from_uuid(Uuid::from_u128(7))
}

// A connector to an in-memory server that answers each message with itself
// reversed, after a delay the message names in its first byte, so later
// requests can be answered first. A message starting with 0xff fails.
fn connector(opened: Arc<AtomicUsize>) -> Connector {
    Arc::new(move |_node| {
        let opened = Arc::clone(&opened);
        Box::pin(async move {
            opened.fetch_add(1, Ordering::AcqRel);
            let (client, server) = duplex(64 * 1024);
            tokio::spawn(serve(server, MAX, |message: Vec<u8>| async move {
                if message.first() == Some(&0xff) {
                    return Err(Error::conflict("refused on purpose"));
                }
                let delay = u64::from(message.first().copied().unwrap_or_default());
                time::sleep(Duration::from_millis(delay)).await;
                Ok(message.into_iter().rev().collect())
            }));
            Ok(Box::new(client) as Box<dyn Stream>)
        })
    })
}

#[tokio::test(start_paused = true)]
async fn test_answers_come_back_to_their_requests_in_any_order() -> Result {
    let opened = Arc::new(AtomicUsize::new(0));
    let pool = PeerConnections::new(connector(Arc::clone(&opened)), MAX);
    let slow = pool.request(node(), vec![50, 1, 2]);
    let fast = pool.request(node(), vec![1, 3, 4]);
    let (slow, fast) = tokio::join!(slow, fast);
    assert_eq!(slow?, vec![2, 1, 50]);
    assert_eq!(fast?, vec![4, 3, 1]);
    assert_eq!(opened.load(Ordering::Acquire), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn test_a_failure_comes_back_with_its_category() -> Result {
    let pool = PeerConnections::new(connector(Arc::new(AtomicUsize::new(0))), MAX);
    let error = pool
        .request(node(), vec![0xff])
        .await
        .err()
        .ok_or("the request succeeded")?;
    assert_eq!(error.category(), Category::Conflict);
    // The connection still carries the next request.
    assert_eq!(pool.request(node(), vec![0, 9]).await?, vec![9, 0]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn test_a_message_over_the_cap_is_refused_before_it_is_sent() -> Result {
    let opened = Arc::new(AtomicUsize::new(0));
    let pool = PeerConnections::new(connector(Arc::clone(&opened)), 8);
    assert!(pool.request(node(), vec![0; 9]).await.is_err());
    assert_eq!(opened.load(Ordering::Acquire), 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn test_a_dropped_connection_fails_its_requests_and_the_next_reconnects() -> Result {
    let opened = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&opened);
    // The first server reads one message and hangs up.
    let connector: Connector = Arc::new(move |_node| {
        let count = Arc::clone(&count);
        Box::pin(async move {
            let first = count.fetch_add(1, Ordering::AcqRel) == 0;
            let (client, server) = duplex(64 * 1024);
            if first {
                tokio::spawn(async move {
                    let mut server = server;
                    let _ = read_message(&mut server, MAX).await;
                    drop(server);
                });
            } else {
                tokio::spawn(serve(
                    server,
                    MAX,
                    |message: Vec<u8>| async move { Ok(message) },
                ));
            }
            Ok(Box::new(client) as Box<dyn Stream>)
        })
    });
    let pool = PeerConnections::new(connector, MAX);
    assert!(pool.request(node(), vec![1]).await.is_err());
    assert_eq!(pool.request(node(), vec![2]).await?, vec![2]);
    assert_eq!(opened.load(Ordering::Acquire), 2);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn test_an_old_connection_takes_no_new_requests() -> Result {
    let opened = Arc::new(AtomicUsize::new(0));
    let pool = PeerConnections::new(connector(Arc::clone(&opened)), MAX);
    pool.request(node(), vec![0]).await?;
    time::advance(MAX_AGE).await;
    pool.request(node(), vec![0]).await?;
    assert_eq!(opened.load(Ordering::Acquire), 2);
    Ok(())
}
