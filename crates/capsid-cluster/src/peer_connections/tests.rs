use std::{future, sync::atomic::AtomicUsize};

use capsid_core::{testing::Result, uuid::Uuid};
use tokio::io::duplex;

use super::*;

const MAX: u64 = MIB;

const CALL_TIMEOUT: Duration = Duration::from_secs(1);

fn node() -> NodeId {
    NodeId::from_uuid(Uuid::from_u128(7))
}

// A connector to an in-memory server that answers each message with itself
// reversed, after a delay the message names in its first byte, so later
// requests can be answered first. A message starting with 0xff fails.
fn reversing(opened: Arc<AtomicUsize>) -> Connector {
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
            Ok(Box::new(client) as Attachment)
        })
    })
}

#[tokio::test(start_paused = true)]
async fn test_answers_come_back_to_their_requests_in_any_order() -> Result {
    let opened = Arc::new(AtomicUsize::new(0));
    let pool = PeerConnections::over(reversing(Arc::clone(&opened)), MAX);
    let slow = pool.call(node(), vec![50, 1, 2], SHORT_ANSWER_BYTES, CALL_TIMEOUT);
    let fast = pool.call(node(), vec![1, 3, 4], SHORT_ANSWER_BYTES, CALL_TIMEOUT);
    let (slow, fast) = tokio::join!(slow, fast);
    assert_eq!(slow?, vec![2, 1, 50]);
    assert_eq!(fast?, vec![4, 3, 1]);
    assert_eq!(opened.load(Ordering::Acquire), 1);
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
                    let _ = read(&mut server, MAX).await;
                    drop(server);
                });
            } else {
                tokio::spawn(serve(
                    server,
                    MAX,
                    |message: Vec<u8>| async move { Ok(message) },
                ));
            }
            Ok(Box::new(client) as Attachment)
        })
    });
    let pool = PeerConnections::over(connector, MAX);
    assert!(
        pool.call(node(), vec![1], SHORT_ANSWER_BYTES, CALL_TIMEOUT)
            .await
            .is_err()
    );
    assert_eq!(
        pool.call(node(), vec![2], SHORT_ANSWER_BYTES, CALL_TIMEOUT)
            .await?,
        vec![2]
    );
    assert_eq!(opened.load(Ordering::Acquire), 2);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn test_a_read_that_nobody_waits_for_ends_at_the_other_worker_too() -> Result {
    let running = Arc::new(());
    let held = Arc::clone(&running);
    let connector: Connector = Arc::new(move |_node| {
        let held = Arc::clone(&held);
        Box::pin(async move {
            let (client, server) = duplex(64 * 1024);
            tokio::spawn(serve(server, MAX, move |message: Vec<u8>| {
                let held = Arc::clone(&held);
                async move {
                    if message == [1] {
                        future::pending::<()>().await;
                    }
                    drop(held);
                    Ok(message)
                }
            }));
            Ok(Box::new(client) as Attachment)
        })
    });
    let pool = PeerConnections::over(connector, MAX);
    let idle = Arc::strong_count(&running);
    // More than one connection carries at once.
    for _ in 0..=IN_FLIGHT {
        let read = pool.watch(node(), vec![1], SHORT_ANSWER_BYTES, CALL_TIMEOUT);
        assert!(read.await.is_err());
    }

    let next = pool.call(node(), vec![2], SHORT_ANSWER_BYTES, CALL_TIMEOUT);
    assert_eq!(next.await?, vec![2]);
    // The server itself holds one more.
    assert_eq!(Arc::strong_count(&running), idle + 1);
    Ok(())
}
