use capsid_core::{
    testing::Result,
    units::{KIB, bytes_usize},
};

use super::*;

fn target() -> PublicationTarget {
    PublicationTarget {
        revision: RevisionId::new(),
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
    }
}

#[test]
fn test_a_route_to_the_most_replicas_fits_a_state_file() -> Result {
    const MAX_STATE_FILE_BYTES: usize = bytes_usize(512 * KIB);
    let route = Route {
        version: versions::STATE_RECORD,
        generation: u64::MAX,
        targets: (0..MAX_ROUTED_ATTEMPTS).map(|_| target()).collect(),
        split: None,
    };
    assert!(route.valid());
    assert!(serde_json::to_vec_pretty(&route)?.len() < MAX_STATE_FILE_BYTES / 4);
    Ok(())
}

#[test]
fn test_route_generations_reject_backwards_and_same_generation_target_changes() {
    let current = Route {
        version: versions::STATE_RECORD,
        generation: 4,
        targets: vec![target()],
        split: None,
    };
    assert!(current.follows(Some(&current)));
    assert!(
        !Route {
            generation: 3,
            ..current.clone()
        }
        .follows(Some(&current))
    );
    assert!(
        !Route {
            targets: Vec::new(),
            ..current.clone()
        }
        .follows(Some(&current))
    );
    assert!(
        Route {
            generation: 5,
            targets: Vec::new(),
            ..current.clone()
        }
        .follows(Some(&current))
    );
    assert!(
        !Route {
            version: versions::STATE_RECORD + 1,
            generation: 5,
            ..current.clone()
        }
        .follows(Some(&current))
    );
}

// The backend each of the first `count` picks tries first, among two
// canaries `c0` and `c1` and two others `o0` and `o1`.
fn firsts(percent: Option<u8>, count: usize) -> Vec<&'static str> {
    (0..count)
        .map(|turn| {
            ordered(vec!["o0", "c0", "o1", "c1"], turn, percent, |backend| {
                backend.starts_with('c')
            })[0]
        })
        .collect()
}

#[test]
fn test_a_split_spreads_its_share_and_rotates_within_each_revision() {
    let picks = firsts(Some(10), 100);
    let canaries: Vec<usize> = (0..100)
        .filter(|turn| picks[*turn].starts_with('c'))
        .collect();
    assert_eq!(canaries, (0..10).map(|n| n * 10 + 9).collect::<Vec<_>>());
    assert_eq!(picks[9], "c0");
    assert_eq!(picks[19], "c1");
    assert_eq!(picks[29], "c0");
    assert_eq!(&picks[..3], ["o0", "o1", "o0"]);

    for percent in [1, 25, 50, 99] {
        let count = firsts(Some(percent), 1000)
            .iter()
            .filter(|backend| backend.starts_with('c'))
            .count();
        assert_eq!(count, usize::from(percent) * 10, "{percent}");
    }

    // Without a split, every backend takes its turn.
    assert_eq!(firsts(None, 4), ["o0", "c0", "o1", "c1"]);
}

#[test]
fn test_a_split_with_an_empty_revision_sends_everything_to_the_other() {
    for turn in 0..100 {
        let order = ordered(vec!["o0", "o1"], turn, Some(50), |b| b.starts_with('c'));
        assert_eq!(order.len(), 2);
        let order = ordered(vec!["c0"], turn, Some(50), |b| b.starts_with('c'));
        assert_eq!(order, ["c0"]);
    }

    // The group a pick does not fall to still follows, for failover.
    assert_eq!(
        ordered(vec!["o0", "c0"], 0, Some(10), |b| b.starts_with('c')),
        ["o0", "c0"]
    );
    assert_eq!(
        ordered(vec!["o0", "c0"], 9, Some(10), |b| b.starts_with('c')),
        ["c0", "o0"]
    );
}
