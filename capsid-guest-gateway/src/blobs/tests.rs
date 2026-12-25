use std::{
    array,
    collections::BTreeMap,
    future,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use capsid_core::{sync::lock, testing::Result};

use super::*;

// The workers that answer, and how much each has of one blob.
struct Workers(Mutex<BTreeMap<NodeId, u64>>);

impl Holders for Workers {
    fn step(&self, holder: NodeId, request: HolderRequest) -> Stepping<'_> {
        let mut holding = lock(&self.0);
        let reply = match (holding.get(&holder).copied(), request.step) {
            (None, _) => Err(Error::busy("no route to the worker")),
            (Some(held), BlobStep::Receive { .. }) => Ok(BlobReply::Held(held)),
            (Some(_), BlobStep::Hold { from, bytes, .. }) => {
                let copied = holding.get(&from) == Some(&bytes);
                if copied {
                    holding.insert(holder, bytes);
                }
                Ok(BlobReply::Holding(copied))
            }
            (Some(_), _) => Ok(BlobReply::Done),
        };
        Box::pin(async move { reply })
    }
}

fn transfer<const N: usize>(held: [(NodeId, u64); N]) -> Transfer {
    let workers = Arc::new(Workers(Mutex::new(BTreeMap::from(held))));
    Transfer::new(workers, ProjectId::DEFAULT, None, || {
        Box::pin(future::ready(Ok(None)))
    })
}

#[tokio::test]
async fn test_a_blob_spreads_from_the_worker_that_took_its_bytes() -> Result {
    let ranked: [NodeId; 5] = array::from_fn(|_| NodeId::new());
    let [unreachable, second, third, taker, partial] = ranked;
    let digest = ContentDigest::of(b"one");
    let mut whole = transfer([(second, 0), (third, 0), (taker, 3), (partial, 1)]);
    assert_eq!(whole.spread(&ranked, &digest, 3).await?, [second, third]);

    let mut parts = transfer([(second, 0), (partial, 1)]);
    assert!(parts.spread(&ranked, &digest, 3).await.is_err());

    // The next piece goes on where the last ones went.
    assert_eq!(parts.taker(&ranked, &digest, 3).await?, (partial, 1));
    let reached = [unreachable, second];
    assert_eq!(parts.taker(&reached, &digest, 3).await?, (second, 0));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn test_a_long_transfer_is_admitted_again() -> Result {
    let node = NodeId::new();
    let asked = Arc::new(AtomicUsize::new(0));
    let workers = Arc::new(Workers(Mutex::new(BTreeMap::from([(node, 0)]))));
    let mut transfer = {
        let asked = Arc::clone(&asked);
        Transfer::new(workers, ProjectId::DEFAULT, None, move || {
            let refused = asked.fetch_add(1, Ordering::Relaxed) == 0;
            Box::pin(future::ready(if refused {
                Err(Error::busy("no leader"))
            } else {
                Ok(None)
            }))
        })
    };
    let finish = || BlobStep::Finish {
        upload: UploadId::new(),
    };
    for (waited, expected) in [
        (Duration::ZERO, 0),
        (RENEWAL_INTERVAL, 1),
        // The leader didn't answer, so the next step asks once more.
        (Duration::ZERO, 2),
        (Duration::ZERO, 2),
        (RENEWAL_INTERVAL, 3),
    ] {
        time::advance(waited).await;
        transfer.step(node, 0, finish()).await?;
        assert_eq!(asked.load(Ordering::Relaxed), expected);
    }
    Ok(())
}

#[test]
fn test_a_grant_covers_one_transfer() {
    let project = ProjectId::new();
    let upload = UploadId::new();
    let (digest, other) = (ContentDigest::of(b"one"), ContentDigest::of(b"two"));
    let covers = |access: &BlobAccess, project, most, step: &BlobStep| {
        let grant = BlobGrant {
            project: ProjectId::DEFAULT,
            access: access.clone(),
        };
        let request = HolderRequest {
            project,
            most,
            step: step.clone(),
            voucher: None,
        };
        grant.check(&request).is_ok()
    };
    let join = |upload| BlobStep::Join {
        upload,
        parts: Vec::new(),
    };
    let hold = |digest: &ContentDigest, bytes| BlobStep::Hold {
        digest: digest.clone(),
        bytes,
        from: NodeId::new(),
    };
    let read = |digest: &ContentDigest| BlobStep::Read {
        digest: digest.clone(),
        offset: 0,
    };
    let access = [
        BlobAccess::Upload { upload, most: 10 },
        BlobAccess::Write {
            digest: digest.clone(),
            bytes: 3,
        },
        BlobAccess::Read {
            digest: digest.clone(),
        },
    ];
    let steps = [
        // The step, how many bytes at most, and which of the grants cover it.
        (join(upload), 10, [true, false, false]),
        (join(upload), 11, [false, false, false]),
        (join(UploadId::new()), 10, [false, false, false]),
        (hold(&digest, 3), 3, [false, true, false]),
        (hold(&digest, 4), 4, [false, false, false]),
        (hold(&other, 3), 3, [false, false, false]),
        (read(&digest), 0, [false, true, true]),
        (read(&other), 0, [false, false, false]),
    ];
    for (step, most, expected) in steps {
        for (access, expected) in access.iter().zip(expected) {
            assert_eq!(covers(access, ProjectId::DEFAULT, most, &step), expected);
            assert!(!covers(access, project, most, &step));
        }
    }
}
