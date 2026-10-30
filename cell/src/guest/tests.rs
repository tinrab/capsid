use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use super::*;
use crate::ledger::{Page, committed};

fn page(entries: usize) -> GuestReply {
    let entry = serde_json::json!({
        "index": 1, "writer": {"kind": "operator"}, "request": RequestId::new(),
        "committed_millis": 1, "data": null,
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

#[tokio::test]
async fn an_empty_read_waits_for_an_append_instead_of_polling() -> io::Result<()> {
    let appended = Arc::new(AtomicBool::new(false));
    let decisions = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let append = {
        let appended = Arc::clone(&appended);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            appended.store(true, Ordering::SeqCst);
            committed();
        })
    };
    let started = Instant::now();
    let reply = decide_waiting(5_000, || {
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
    // Commits in other tests may add a decision; polling would make dozens.
    assert!(decisions.load(Ordering::SeqCst) <= 4);
    Ok(())
}

#[tokio::test]
async fn a_read_with_entries_or_no_wait_returns_at_once() -> io::Result<()> {
    let reply = decide_waiting(5_000, || async { Ok::<_, io::Error>(page(1)) }).await?;
    assert!(
        matches!(reply, GuestReply::Ledger(LedgerReply::Page(page)) if page.entries.len() == 1)
    );
    let started = Instant::now();
    decide_waiting(0, || async { Ok::<_, io::Error>(page(0)) }).await?;
    assert!(started.elapsed() < Duration::from_millis(500));
    Ok(())
}
