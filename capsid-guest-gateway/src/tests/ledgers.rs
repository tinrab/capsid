use std::sync::{Arc, Mutex};

use axum::{
    body::{self, Body},
    http::{HeaderMap, HeaderValue, StatusCode, header::CONTENT_TYPE},
    response::Response,
};
use capsid_core::{sync::lock, testing::Result};
use capsid_error::Error;
use capsid_model::{
    LedgerId, RequestId,
    ledger::{
        Answer, Appended, Call, MAX_WAIT_MS, PageHeader, SNAPSHOT_PART_BYTES, SnapshotRef, Tail,
        Writer,
    },
};
use capsid_protocol::{ContentDigest, entries, guest::SNAPSHOT_INDEX_HEADER};
use serde_json::Value;

use crate::ledgers::{
    AppendQuery, Calling, EpochQuery, Ledger, LedgerCalls, ReadQuery, batch, snapshot_index,
};

// A sequencer that records each call and answers from a script.
#[derive(Default)]
struct Fake {
    calls: Mutex<Vec<(Call, Vec<Vec<u8>>)>>,

    refuse: bool,
}

impl LedgerCalls for Fake {
    fn call(&self, _: LedgerId, call: Call, bodies: Vec<Vec<u8>>) -> Calling<'_> {
        lock(&self.calls).push((call.clone(), bodies.clone()));
        Box::pin(async move {
            Ok(match call {
                Call::Append { .. } if self.refuse => {
                    return Err(Error::conflict("epoch 1 is stale; the ledger's epoch is 2"));
                }
                Call::Append { .. } => (
                    Answer::Appended(Appended {
                        start: 1,
                        end: capsid_core::len_u64(bodies.len()),
                        tail: 3,
                        epoch: 0,
                    }),
                    Vec::new(),
                ),
                Call::Tail { .. } => (
                    Answer::Tail(Tail {
                        first: 1,
                        next: 7,
                        epoch: 2,
                        holder: None,
                        snapshot: None,
                    }),
                    Vec::new(),
                ),
                Call::Read { from, .. } => (
                    Answer::Page(PageHeader {
                        next: from + 1,
                        tail: from + 1,
                        snapshot: None,
                        entries: Vec::new(),
                    }),
                    Vec::new(),
                ),
                Call::PutSnapshot { offset, last, .. } => {
                    let size = offset + capsid_core::len_u64(bodies[0].len());
                    if last {
                        (Answer::Snapshot(snapshot(size)), Vec::new())
                    } else {
                        (Answer::Part { offset: size }, Vec::new())
                    }
                }
                Call::GetSnapshot { offset, .. } => (
                    Answer::SnapshotPart {
                        snapshot: snapshot(6),
                        offset,
                    },
                    vec![if offset == 0 {
                        b"abc".to_vec()
                    } else {
                        b"def".to_vec()
                    }],
                ),
                other => return Err(Error::internal(format!("unexpected call {other:?}"))),
            })
        })
    }
}

fn snapshot(size_bytes: u64) -> SnapshotRef {
    SnapshotRef {
        index: 4,
        size_bytes,
        digest: ContentDigest::of(b"snapshot"),
        epoch: 0,
        holder: None,
        objects: false,
    }
}

fn ledger(fake: &Arc<Fake>) -> Ledger {
    Ledger {
        calls: Arc::clone(fake) as Arc<dyn LedgerCalls>,
        ledger: LedgerId::new(),
        writer: Writer::Operator,
    }
}

async fn json(response: Response) -> Result<(StatusCode, Value)> {
    let status = response.status();
    let bytes = body::to_bytes(response.into_body(), usize::MAX).await?;
    Ok((status, serde_json::from_slice(&bytes)?))
}

#[test]
fn test_an_append_body_is_frames_or_one_entry() -> Result {
    let plain = HeaderMap::new();
    assert_eq!(batch(&plain, b"one entry")?, vec![b"one entry".to_vec()]);
    let mut framed = HeaderMap::new();
    framed.insert(
        CONTENT_TYPE,
        HeaderValue::from_static(entries::CONTENT_TYPE),
    );
    let body = entries::encode(&[b"a".as_slice(), b"bc"])?;
    assert_eq!(batch(&framed, &body)?, vec![b"a".to_vec(), b"bc".to_vec()]);
    assert!(batch(&framed, &[]).is_err());
    assert!(batch(&framed, &body[..body.len() - 1]).is_err());
    assert_eq!(snapshot_index("latest")?, None);
    assert_eq!(snapshot_index("12")?, Some(12));
    assert!(snapshot_index("soon").is_err());
    Ok(())
}

#[tokio::test]
async fn test_a_refused_write_names_the_next_index_and_epoch() -> Result {
    let fake = Arc::new(Fake {
        refuse: true,
        ..Fake::default()
    });
    let response = ledger(&fake)
        .append(
            RequestId::new(),
            AppendQuery::default(),
            &HeaderMap::new(),
            Body::from("x"),
        )
        .await;
    let (status, body) = json(response).await?;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        (body["next"].as_u64(), body["epoch"].as_u64()),
        (Some(7), Some(2))
    );

    let fake = Arc::new(Fake::default());
    let response = ledger(&fake)
        .append(
            RequestId::new(),
            AppendQuery {
                expect_next: Some(1),
                epoch: None,
            },
            &HeaderMap::new(),
            Body::from("x"),
        )
        .await;
    let (status, body) = json(response).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["end"].as_u64(), Some(1));
    assert!(matches!(
        lock(&fake.calls)[0].0,
        Call::Append {
            expect_next: Some(1),
            ..
        }
    ));
    Ok(())
}

// A page has its header even when it holds no entries, also after the
// longest wait.
#[tokio::test]
async fn test_a_page_is_its_header_then_its_entries() -> Result {
    let fake = Arc::new(Fake::default());
    for wait_ms in [None, Some(MAX_WAIT_MS)] {
        let response = ledger(&fake)
            .read(ReadQuery {
                from: Some(5),
                wait_ms,
                ..ReadQuery::default()
            })
            .await;
        let bytes = body::to_bytes(response.into_body(), usize::MAX).await?;
        let frames = entries::decode(&bytes, 10, u64::MAX)?;
        let header: PageHeader = serde_json::from_slice(&frames[0])?;
        assert_eq!(header.next, 6);
        assert_eq!(frames.len(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn test_snapshots_stream_in_parts() -> Result {
    let fake = Arc::new(Fake::default());
    let size = usize::try_from(SNAPSHOT_PART_BYTES)? + 10;
    let response = ledger(&fake)
        .put_snapshot(
            RequestId::new(),
            4,
            EpochQuery::default(),
            false,
            Body::from(vec![7; size]),
        )
        .await;
    let (status, body) = json(response).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["size_bytes"].as_u64(),
        Some(capsid_core::len_u64(size))
    );
    let parts: Vec<(u64, bool, usize)> = lock(&fake.calls)
        .iter()
        .filter_map(|(call, bodies)| match call {
            Call::PutSnapshot { offset, last, .. } => Some((*offset, *last, bodies[0].len())),
            _ => None,
        })
        .collect();
    assert_eq!(
        parts,
        [
            (0, false, usize::try_from(SNAPSHOT_PART_BYTES)?),
            (SNAPSHOT_PART_BYTES, true, 10)
        ]
    );

    let response = ledger(&fake).get_snapshot(None).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(SNAPSHOT_INDEX_HEADER)
            .map(HeaderValue::as_bytes),
        Some(b"4".as_slice())
    );
    let bytes = body::to_bytes(response.into_body(), usize::MAX).await?;
    assert_eq!(bytes.as_ref(), b"abcdef");
    Ok(())
}
