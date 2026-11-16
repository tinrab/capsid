use std::{collections::BTreeSet, error::Error as StdError, time::Duration};

use cell_p2p::{Config, Identity, Limits, Multiaddr, Peer, PeerId};

use super::*;

type TestResult = std::result::Result<(), Box<dyn StdError>>;

const WAIT: Duration = Duration::from_secs(5);

fn config(peers: Vec<Peer>) -> std::result::Result<Config, Box<dyn StdError>> {
    Ok(Config {
        network: "demo".into(),
        listen: vec!["/ip4/127.0.0.1/tcp/0".parse()?],
        advertise: vec![],
        peers,
        protocols: BTreeSet::from([ECHO_PROTOCOL.into()]),
        management: None,
        topics: BTreeSet::new(),
        relays: vec![],
        relay_server: None,
        limits: Limits {
            operation_timeout: WAIT,
            ..Limits::default()
        },
    })
}

fn peer(id: PeerId, addresses: Vec<Multiaddr>) -> Peer {
    Peer {
        id,
        addresses,
        protocols: BTreeSet::from([ECHO_PROTOCOL.into()]),
        gossip: false,
    }
}

async fn listening(runtime: &Runtime) -> std::result::Result<Multiaddr, Box<dyn StdError>> {
    let status = tokio::time::timeout(WAIT, async {
        loop {
            let status = runtime.handle().status();
            if !status.listen.is_empty() {
                break status;
            }
            tokio::task::yield_now().await;
        }
    })
    .await?;
    Ok(format!("{}/p2p/{}", status.listen[0], status.peer).parse()?)
}

async fn until(mut condition: impl FnMut() -> bool) -> TestResult {
    tokio::time::timeout(WAIT, async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    Ok(())
}

fn echo() -> Demo {
    Demo {
        echo: true,
        objects: Objects::default(),
    }
}

#[tokio::test]
async fn test_runtime_failure_closes_the_private_api() -> TestResult {
    let temporary = tempfile::tempdir()?;
    let directory = temporary.path().join("peer");
    let identity = Identity::create(&directory)?;
    let runtime = Runtime::start(identity, config(vec![])?, None)?;
    let handle = runtime.handle();
    let serving = tokio::spawn({
        let directory = directory.clone();
        async move { serve(runtime, &directory, echo(), CancellationToken::new()).await }
    });
    until(|| directory.join("peer.sock").exists()).await?;
    handle.cancel();
    let result = tokio::time::timeout(Duration::from_secs(2), serving).await??;
    assert!(matches!(result, Err(Error::Closed)));
    assert!(!directory.join("peer.sock").exists());
    assert_eq!(handle.active_streams(), 0);
    Ok(())
}

#[tokio::test]
async fn test_a_single_handler_slot_is_reused_after_truncated_frames() -> TestResult {
    let temporary = tempfile::tempdir()?;
    let directory = temporary.path().join("b");
    let a = Identity::create(&temporary.path().join("a"))?;
    let b = Identity::create(&directory)?;
    let (a_id, b_id) = (a.peer_id(), b.peer_id());
    let mut profile = config(vec![peer(a_id, vec![])])?;
    profile.limits.streams = 1;
    let b = Runtime::start(b, profile, None)?;
    let address = listening(&b).await?;
    let observed = b.handle();
    let a = Runtime::start(a, config(vec![peer(b_id, vec![address])])?, None)?;
    let stop = CancellationToken::new();
    let serving = tokio::spawn({
        let directory = directory.clone();
        let stop = stop.clone();
        async move { serve(b, &directory, echo(), stop).await }
    });
    for _ in 0..16 {
        let mut broken = a.handle().open(b_id, ECHO_PROTOCOL).await?;
        until(|| observed.active_streams() == 1).await?;
        // Advertise eight payload bytes and close after sending only two.
        broken.write_all(&[0, 0, 0, 8, 0, 255]).await?;
        broken.shutdown().await?;
        drop(broken);
        until(|| observed.active_streams() == 0).await?;
        assert_eq!(
            a.handle()
                .request(b_id, ECHO_PROTOCOL, b"alive\0\xff")
                .await?,
            b"alive\0\xff"
        );
        until(|| observed.active_streams() == 0).await?;
    }
    stop.cancel();
    serving.await??;
    assert!(!directory.join("peer.sock").exists());
    assert_eq!(observed.active_streams(), 0);
    a.shutdown().await?;
    Ok(())
}

#[test]
fn test_object_replies_distinguish_payloads_and_bounded_failures() -> io::Result<()> {
    let payload = b"opaque\0\xffobject";
    assert_eq!(
        object_payload(&object_reply(ObjectStatus::Found, payload))?,
        payload
    );
    let missing = object_reply(ObjectStatus::Missing, &[]);
    assert_eq!(
        object_payload(&missing).err().map(|error| error.kind()),
        Some(io::ErrorKind::NotFound)
    );
    let invalid = object_reply(ObjectStatus::InvalidDigest, &[]);
    assert_eq!(
        object_payload(&invalid).err().map(|error| error.kind()),
        Some(io::ErrorKind::InvalidData)
    );
    assert!(object_payload(b"unversioned bytes").is_err());
    Ok(())
}

#[test]
fn test_objects_answer_by_content_digest() {
    let object = b"opaque object\0\xff bytes".to_vec();
    let digest = ContentDigest::of(&object);
    let objects = Objects(BTreeMap::from([(digest.clone(), object.clone())]));
    let found = objects.reply(digest.hex().as_bytes());
    assert_eq!(object_payload(&found).ok(), Some(object.as_slice()));
    let missing = objects.reply(ContentDigest::of(b"missing").hex().as_bytes());
    assert!(object_payload(&missing).is_err());
    assert!(object_payload(&objects.reply(b"not a digest")).is_err());
}
