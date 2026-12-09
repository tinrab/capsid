use uuid::Uuid;

use super::*;

fn node(byte: u8) -> NodeId {
    NodeId::from_uuid(Uuid::from_bytes([byte; 16]))
}

#[test]
fn test_a_refusal_is_summed_up_by_its_most_hopeful_reason() {
    let refusal = Refusal::new(vec![
        WorkerRejection {
            node: node(2),
            rejection: Rejection::Unavailable,
        },
        WorkerRejection {
            node: node(1),
            rejection: Rejection::Capacity {
                resource: Resource::Memory,
            },
        },
        WorkerRejection {
            node: node(3),
            rejection: Rejection::Runtime,
        },
    ]);
    assert_eq!(
        refusal.to_string(),
        "placement blocked: compatible workers lack unreserved memory; waiting for capacity"
    );
    assert_eq!(
        refusal
            .workers
            .iter()
            .map(|worker| worker.node)
            .collect::<Vec<_>>(),
        vec![node(1), node(3), node(2)]
    );
    assert_eq!(
        Refusal::new(Vec::new()).to_string(),
        "placement blocked: no online enrolled worker is available"
    );
}

#[test]
fn test_a_blocked_record_keeps_a_bounded_list_of_workers() {
    let refusal = Refusal::new(
        (0..=u8::MAX)
            .take(MAX_LISTED_WORKERS + 1)
            .map(|byte| WorkerRejection {
                node: node(byte),
                rejection: Rejection::Unavailable,
            })
            .collect(),
    );
    let blocked = Blocked::new(&refusal.to_string(), Some(&refusal));
    assert_eq!(blocked.workers.len(), MAX_LISTED_WORKERS);
    assert_eq!(blocked.reason, refusal.to_string());
    assert_eq!(
        Blocked::new("quota", None).workers,
        [] as [WorkerRejection; 0]
    );
}
