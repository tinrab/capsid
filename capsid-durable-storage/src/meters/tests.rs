use std::time::Duration;

use capsid_core::testing::Result;
use capsid_model::DurableClassId;

use super::*;

#[test]
fn test_a_report_is_sent_again_until_taken_and_counts_each_shard() -> Result {
    let meters = Meters::default();
    let class = DurableClassId::new();
    meters.request(class, 1);
    meters.request(class, 1);
    meters.commit(class, 2, Duration::from_millis(30));
    meters.key_size(class, "room", 4, 8192);
    let report = meters
        .report(vec![((class, 2), 4096), ((class, 3), 0)])
        .ok_or("nothing to report")?;
    let shard = |index: u16| {
        report
            .shards
            .iter()
            .find(|used| used.shard == index)
            .cloned()
    };
    assert_eq!(shard(1).map(|used| used.requests), Some(2));
    assert_eq!(
        shard(2).map(|used| (used.commits, used.stored_bytes)),
        Some((1, Some(4096)))
    );
    assert_eq!(shard(3).and_then(|used| used.stored_bytes), Some(0));
    assert_eq!(report.commit_times[0].times.count(), 1);
    assert_eq!(report.keys[0].bytes, 8192);

    // Until the controller takes it, the same report goes again, and what
    // was counted since waits for the next.
    meters.request(class, 1);
    assert_eq!(meters.report(Vec::new()).as_ref(), Some(&report));
    meters.taken(report.sequence);
    let next = meters.report(Vec::new()).ok_or("nothing to report")?;
    assert!(next.sequence > report.sequence);
    assert_eq!(next.shards.len(), 1);
    assert_eq!(next.shards[0].requests, 1);
    assert!(next.keys.is_empty() && next.commit_times.is_empty());
    meters.taken(next.sequence);
    assert_eq!(meters.report(Vec::new()), None);
    Ok(())
}
