mod brokers;
mod children;
mod events;
mod identity;
mod ledgers;
mod secrets;

use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use capsid_authority::Commits;
use capsid_core::testing::Result;
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{
    AttemptId, InstanceId, LedgerId, NodeId, RequestId,
    ledger::{LedgerOperation, LedgerReply, Page, Query},
    time::UnixMillis,
};
use capsid_store::ControllerStore;
use tokio::time::Instant;

use super::*;

// A guest call decided at `now`, on this host's boot.
fn execute(
    root: &StateRoot,
    store: &mut ControllerStore,
    keyring: &Keyring,
    node: Option<NodeId>,
    call: &GuestCall,
    now: UnixMillis,
) -> capsid_error::Result<GuestReply> {
    let boot = capsid_host::boot_time()?;
    crate::execute(root, store, keyring, node, call, now, &boot)
}

fn page(entries: usize) -> GuestReply {
    let entry = serde_json::json!({
        "index": 1, "writer": {"kind": "operator"}, "request": RequestId::new(),
        "committed_ms": 1, "data": null,
    });
    let entries = (0..entries)
        .map(|_| serde_json::from_value(entry.clone()))
        .collect::<Result<_, _>>()
        .unwrap_or_default();
    GuestReply::Ledger(LedgerReply::Page(Page {
        snapshot: None,
        entries,
        next: 1,
        tail: 1,
    }))
}

fn read(ledger: LedgerId, wait_ms: u64) -> GuestCall {
    GuestCall {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        operation: GuestOperation::Ledger {
            ledger,
            operation: LedgerOperation::Read {
                query: Query::default(),
                wait_ms,
            },
        },
    }
}

#[tokio::test]
async fn test_an_empty_read_waits_for_an_append_to_its_ledger() -> Result {
    let commits = Arc::new(Commits::default());
    let (ledger, other) = (LedgerId::new(), LedgerId::new());
    let appended = Arc::new(AtomicBool::new(false));
    let decisions = Arc::new(AtomicUsize::new(0));
    let append = {
        let (commits, appended) = (Arc::clone(&commits), Arc::clone(&appended));
        tokio::spawn(async move {
            // An append to another ledger does not wake the reader.
            tokio::time::sleep(Duration::from_millis(100)).await;
            commits.committed(other);
            tokio::time::sleep(Duration::from_millis(100)).await;
            appended.store(true, Ordering::SeqCst);
            commits.committed(ledger);
        })
    };
    let started = Instant::now();
    let reply = decide_waiting(&commits, &read(ledger, 5_000), || {
        let (appended, decisions) = (Arc::clone(&appended), Arc::clone(&decisions));
        async move {
            decisions.fetch_add(1, Ordering::SeqCst);
            Ok::<_, io::Error>(page(usize::from(appended.load(Ordering::SeqCst))))
        }
    })
    .await?;
    append.await.map_err(io::Error::other)?;
    assert!(
        matches!(reply, GuestReply::Ledger(LedgerReply::Page(page)) if page.entries.len() == 1)
    );
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(decisions.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn test_a_read_with_entries_or_no_wait_returns_at_once() -> Result {
    let commits = Commits::default();
    let ledger = LedgerId::new();
    let reply = decide_waiting(&commits, &read(ledger, 5_000), || async {
        Ok::<_, io::Error>(page(1))
    })
    .await?;
    assert!(
        matches!(reply, GuestReply::Ledger(LedgerReply::Page(page)) if page.entries.len() == 1)
    );
    let started = Instant::now();
    decide_waiting(&commits, &read(ledger, 0), || async {
        Ok::<_, io::Error>(page(0))
    })
    .await?;
    assert!(started.elapsed() < Duration::from_millis(500));
    Ok(())
}
