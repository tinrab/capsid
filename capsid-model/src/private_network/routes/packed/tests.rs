use capsid_core::{
    testing::Result,
    units::{KIB, bytes_usize},
};
use capsid_protocol::ContentDigest;

use super::*;
use crate::{
    AttemptId, FaultId, NodeId, ProjectId, durable::Limits, fault::ReplicaFault,
    private_network::Fencing, time::UnixMillis, workload::MAX_REPLICAS,
};

fn endpoints(count: u16) -> Vec<Endpoint> {
    (0..count)
        .map(|_| Endpoint {
            instance: InstanceId::new(),
            attempt: AttemptId::new(),
            node: NodeId::new(),
        })
        .collect()
}

#[test]
fn test_replicas_share_their_lists_and_every_route_reads_back() -> Result {
    const LIST_BYTES: usize = bytes_usize(64 * KIB);
    let port = NonZeroU16::new(8080).ok_or("zero port")?;
    let service = ServiceId::new();
    let (callers, backends) = (endpoints(MAX_REPLICAS), endpoints(MAX_REPLICAS));
    let mut routes = Routes {
        calls: callers
            .iter()
            .map(|caller| CallRoute {
                caller: *caller,
                address: Ipv4Addr::new(198, 19, 0, 1),
                port,
                service,
                backends: backends.clone(),
                canary: None,
                wakes: None,
            })
            .collect(),
        serves: backends
            .iter()
            .map(|backend| ServeRoute {
                backend: *backend,
                service,
                port,
                callers: callers.clone(),
                http: Vec::new(),
                identities: BTreeMap::new(),
            })
            .collect(),
        durables: vec![DurableRoute {
            class: DurableClassId::new(),
            project: ProjectId::DEFAULT,
            shard: 3,
            shards: 64,
            generation: 2,
            owner: Some(backends[0]),
            replicas: vec![backends[0].node],
            previous: Vec::new(),
            clients: vec![backends[0].node],
            storage_mib: 1024,
            call_only: false,
            fencing: Fencing::Key,
            storage_full: true,
        }],
        removed_durables: vec![DurableClassId::new()],
        seats: vec![Seat {
            class: DurableClassId::new(),
            project: ProjectId::DEFAULT,
            key: "room-42".to_owned(),
            instance: backends[0].instance,
            generation: 4,
            since: 2,
            port: NonZeroU16::MIN,
            serial: true,
            shard: Some(3),
            clients: vec![backends[0].node],
            limits: Limits::default(),
        }],
        ledgers: vec![LedgerRoute {
            ledger: LedgerId::new(),
            project: ProjectId::DEFAULT,
            generation: 5,
            sequencer: backends[0].node,
            replicas: vec![backends[0].node],
            previous: Vec::new(),
            clients: vec![backends[0].node],
            max_bytes: 1 << 30,
            batch_bytes: 1 << 20,
            append_rate: 200,
            snapshot_bytes: 1 << 28,
            keep_snapshots: 3,
            storage_full: false,
            spent: Some("the budget is used up".to_owned()),
            holder: None,
            settled: true,
            call_only: false,
            copying: true,
            faults: vec![ReplicaFault {
                fault: FaultId::new(),
                ends_at: UnixMillis::from_ms(5_000),
                node: backends[0].node,
                delay_ms: Some(100),
            }],
        }],
        held_ledgers: vec![LedgerId::new()],
        sleepers: vec![Sleeper {
            instance: InstanceId::new(),
            arrived: vec![],
        }],
        faults: vec![CallFault {
            fault: FaultId::new(),
            ends_at: UnixMillis::from_ms(5_000),
            between: [backends[0].instance].into(),
            and: [InstanceId::new()].into(),
            delay_ms: None,
        }],
        blob_copies: vec![BlobCopy {
            project: ProjectId::DEFAULT,
            digest: ContentDigest::of(b"blob"),
            bytes: 4,
            sources: vec![NodeId::new()],
        }],
    };
    // One backend admits fewer, and keeps a list of its own.
    routes.serves[0].callers.truncate(1);
    let packed = Packed::from(routes.clone());
    assert_eq!((packed.backends.len(), packed.callers.len()), (1, 2));

    let bytes = serde_json::to_vec(&routes)?;
    assert!(bytes.len() < 8 * LIST_BYTES, "{}", bytes.len());
    assert_eq!(serde_json::from_slice::<Routes>(&bytes)?, routes);
    Ok(())
}

#[test]
fn test_a_route_to_a_missing_list_is_refused() -> Result {
    let mut packed = Packed::from(Routes {
        calls: vec![CallRoute {
            caller: endpoints(1)[0],
            address: Ipv4Addr::LOCALHOST,
            port: NonZeroU16::MIN,
            service: ServiceId::new(),
            backends: endpoints(1),
            canary: None,
            wakes: None,
        }],
        serves: Vec::new(),
        durables: Vec::new(),
        removed_durables: Vec::new(),
        seats: Vec::new(),
        ledgers: Vec::new(),
        held_ledgers: Vec::new(),
        sleepers: Vec::new(),
        faults: Vec::new(),
        blob_copies: Vec::new(),
    });
    packed.backends.clear();
    let bytes = serde_json::to_vec(&packed)?;
    assert!(serde_json::from_slice::<Routes>(&bytes).is_err());
    Ok(())
}
