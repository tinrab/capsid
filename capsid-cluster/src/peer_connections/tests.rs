use std::sync::atomic::AtomicUsize;

use capsid_core::{Category, testing::Result, uuid::Uuid};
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
async fn test_a_failure_comes_back_with_its_category() -> Result {
    let pool = PeerConnections::over(reversing(Arc::new(AtomicUsize::new(0))), MAX);
    let error = pool
        .call(node(), vec![0xff], SHORT_ANSWER_BYTES, CALL_TIMEOUT)
        .await
        .err()
        .ok_or("the request succeeded")?;
    assert_eq!(error.category(), Category::Conflict);
    // The connection still carries the next request.
    assert_eq!(
        pool.call(node(), vec![0, 9], SHORT_ANSWER_BYTES, CALL_TIMEOUT)
            .await?,
        vec![9, 0]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn test_a_message_over_the_cap_is_refused_before_it_is_sent() -> Result {
    let opened = Arc::new(AtomicUsize::new(0));
    let pool = PeerConnections::over(reversing(Arc::clone(&opened)), 8);
    assert!(
        pool.call(node(), vec![0; 9], SHORT_ANSWER_BYTES, CALL_TIMEOUT)
            .await
            .is_err()
    );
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
async fn test_an_old_connection_takes_no_new_requests() -> Result {
    let opened = Arc::new(AtomicUsize::new(0));
    let pool = PeerConnections::over(reversing(Arc::clone(&opened)), MAX);
    pool.call(node(), vec![0], SHORT_ANSWER_BYTES, CALL_TIMEOUT)
        .await?;
    time::advance(RENEW_INTERVAL).await;
    pool.call(node(), vec![0], SHORT_ANSWER_BYTES, CALL_TIMEOUT)
        .await?;
    assert_eq!(opened.load(Ordering::Acquire), 2);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn test_a_request_that_gets_no_answer_ends_at_its_deadline() -> Result {
    let opened = Arc::new(AtomicUsize::new(0));
    let pool = PeerConnections::over(reversing(Arc::clone(&opened)), MAX);
    let error = pool
        .call(
            node(),
            vec![200],
            SHORT_ANSWER_BYTES,
            Duration::from_millis(100),
        )
        .await
        .err()
        .ok_or("the request succeeded")?;
    assert_eq!(error.category(), Category::TimedOut);

    // The connection forgot it, so it closes once it is idle.
    let connection = lock(&pool.connections)
        .get(&node())
        .cloned()
        .ok_or("no connection")?;
    assert!(!connection.closed());
    time::sleep(IDLE_TIMEOUT * 2).await;
    assert!(connection.closed());
    pool.call(node(), vec![0], SHORT_ANSWER_BYTES, CALL_TIMEOUT)
        .await?;
    assert_eq!(opened.load(Ordering::Acquire), 2);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn test_a_connection_that_carried_its_bytes_takes_no_new_requests() -> Result {
    let (client, _server) = duplex(1);
    let connection = Connection::open(Box::new(client), MAX);
    assert!(connection.reserve(MAX_BYTES + 1));
    assert!(!connection.reserve(1));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn test_answers_count_from_the_start_and_then_at_their_size() -> Result {
    let opened = Arc::new(AtomicUsize::new(0));
    let pool = PeerConnections::over(reversing(Arc::clone(&opened)), MAX);
    let half = MAX_BYTES / 2;

    // Two long answers fit no connection together with their requests.
    let (first, second) = tokio::join!(
        pool.call(node(), vec![50], half, CALL_TIMEOUT),
        pool.call(node(), vec![50], half, CALL_TIMEOUT),
    );
    assert_eq!((first?, second?), (vec![50], vec![50]));
    assert_eq!(opened.load(Ordering::Acquire), 2);

    // Short ones that follow each other share one, whatever was expected.
    for _ in 0..4 {
        pool.call(node(), vec![0], half, CALL_TIMEOUT).await?;
    }
    assert_eq!(opened.load(Ordering::Acquire), 2);

    // An answer that turns out longer than expected counts whole.
    let connection = lock(&pool.connections)
        .get(&node())
        .cloned()
        .ok_or("no connection")?;
    let before = connection.shared.bytes.load(Ordering::Acquire);
    assert!(connection.reserve(8));
    connection.call(vec![0; 8], 0).await?;
    assert_eq!(
        connection.shared.bytes.load(Ordering::Acquire),
        before + 8 + 9
    );
    Ok(())
}
