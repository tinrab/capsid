use super::*;
use crate::testing::publication_target;

#[test]
fn test_route_generations_reject_backwards_and_same_generation_target_changes() {
    let current = Route {
        version: versions::STATE_RECORD,
        generation: 4,
        targets: vec![publication_target()],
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
