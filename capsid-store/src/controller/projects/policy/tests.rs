use std::{
    collections::{BTreeMap, BTreeSet},
    net::Ipv4Addr,
    num::NonZeroU16,
};

use capsid_database::StoreError;
use capsid_model::{
    EgressPolicy, InstanceSpec, Isolation, NodeId, PublishedPort, RequestId, Runtime,
    cluster::Labels,
    project::{CreateRequest, EgressMode, PortRange, Quota, UpdateRequest},
    time::UnixMillis,
};
use capsid_placement::{
    Candidate,
    node::{Capability, Capacity, Report, Scheduling},
};

use crate::{
    ControllerStore, NewInstance,
    testing::{self, Result},
};

fn project(store: &mut ControllerStore) -> Result {
    let team = store.create_project(
        &CreateRequest {
            request_id: RequestId::new(),
            name: "team-a".into(),
            quota: Quota::default(),
            policy: None,
            labels: Default::default(),
        },
        UnixMillis::from_ms(1),
    )?;
    store.set_scope(Some(team.id));
    Ok(())
}

fn update(store: &mut ControllerStore, update: UpdateRequest) -> Result {
    let scope = store.scope;
    store.set_scope(None);
    store.update_project("team-a", &update)?;
    store.set_scope(scope);
    Ok(())
}

fn create(store: &mut ControllerStore, spec: InstanceSpec) -> capsid_database::Result<()> {
    store.create_instance(NewInstance::new(RequestId::new(), spec))?;
    Ok(())
}

fn denied(result: capsid_database::Result<()>) -> Result<String> {
    match result {
        Err(StoreError::Denied(message)) => Ok(message.into_owned()),
        Err(error) => Err(error.into()),
        Ok(()) => Err("the policy admitted what it does not allow".into()),
    }
}

fn published(name: &str, bind: Ipv4Addr, host: u16) -> Result<InstanceSpec> {
    Ok(InstanceSpec {
        published_ports: vec![PublishedPort {
            bind_address: bind,
            host_port: NonZeroU16::new(host).ok_or("a zero port")?,
            guest_port: NonZeroU16::new(80).ok_or("a zero port")?,
        }],
        ..testing::small_spec(name)
    })
}

fn worker(labels: &[(&str, &str)]) -> Result<Candidate> {
    let node = NodeId::new();
    let labels: BTreeMap<String, String> = labels
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect();
    Ok(Candidate {
        node,
        report: Report {
            restore: None,
            peer_network: None,
            ingress: None,
            capabilities: [Capability::RemoteVolumes, Capability::Execution].into(),
            id: node,
            execution_error: None,
            boot_id: "test".into(),
            architecture: "x86_64".into(),
            operating_system: "linux".into(),
            runtimes: BTreeSet::from([Runtime::Firecracker]),
            diagnostic_unjailed: true,
            minimum_isolation: Default::default(),
            scheduling: Some(Scheduling {
                labels: Labels::try_from(labels)?,
                public_egress: false,
                overhead_mib: 128,
                public_egress_mib: 256,
            }),
            capacity: Capacity {
                logical_cpus: 8,
                memory_total_mib: 4096,
                memory_available_mib: 4096,
                storage_total_bytes: 8 << 30,
                storage_available_bytes: 8 << 30,
                gpus: Default::default(),
            },
        },
    })
}

#[test]
fn test_each_policy_field_refuses_what_it_does_not_allow() -> Result {
    let mut store = testing::store()?;
    project(&mut store)?;

    let runc = InstanceSpec {
        runtime: Runtime::Docker,
        isolation: Isolation::Standard,
        ..testing::small_spec("runc")
    };
    assert!(denied(create(&mut store, runc))?.contains("--runtimes "));

    let mut gpu = testing::small_spec("gpu");
    gpu.resources.gpus = 1;
    assert!(denied(create(&mut store, gpu.clone()))?.contains("--gpus-allowed true"));
    update(
        &mut store,
        UpdateRequest {
            gpus: Some(true),
            ..UpdateRequest::default()
        },
    )?;
    create(&mut store, gpu)?;

    assert_eq!(
        denied(create(
            &mut store,
            published("web", Ipv4Addr::LOCALHOST, 8080)?
        ))?,
        "project team-a does not allow published host ports; a cluster admin can change this \
         with `capsid project set team-a --host-ports 20000-20999`"
    );
    update(
        &mut store,
        UpdateRequest {
            host_ports: Some(Some(PortRange {
                first: 20000,
                last: 20999,
            })),
            ..UpdateRequest::default()
        },
    )?;
    assert!(
        denied(create(
            &mut store,
            published("web", Ipv4Addr::LOCALHOST, 8080)?
        ))?
        .contains("allows host ports 20000-20999, not 8080")
    );
    assert!(
        denied(create(
            &mut store,
            published("web", Ipv4Addr::UNSPECIFIED, 20001)?
        ))?
        .contains("--public-bind true")
    );
    create(&mut store, published("web", Ipv4Addr::LOCALHOST, 20001)?)?;

    update(
        &mut store,
        UpdateRequest {
            egress: Some(EgressMode::None),
            ..UpdateRequest::default()
        },
    )?;
    let open = InstanceSpec {
        egress: EgressPolicy::Public,
        ..testing::small_spec("open")
    };
    assert!(denied(create(&mut store, open))?.contains("--egress public"));
    Ok(())
}

#[test]
fn test_placement_labels_choose_workers_and_keep_the_project_off_the_controller() -> Result {
    let mut store = testing::store()?;
    project(&mut store)?;
    update(
        &mut store,
        UpdateRequest {
            placement: Some(Labels::try_from(BTreeMap::from([(
                "tenant".to_owned(),
                "a".to_owned(),
            )]))?),
            ..UpdateRequest::default()
        },
    )?;
    assert!(denied(create(&mut store, testing::small_spec("local")))?.contains("placement labels"));

    let candidates = [worker(&[])?, worker(&[("tenant", "a")])?];
    let refused = store.create_instance(
        NewInstance::new(RequestId::new(), testing::small_spec("pinned"))
            .targeted(candidates[0].node, &candidates),
    );
    assert!(matches!(refused, Err(StoreError::Denied(_))));
    let placed = store
        .create_instance(
            NewInstance::new(RequestId::new(), testing::small_spec("placed"))
                .scheduled(&candidates),
        )?
        .instance;
    assert_eq!(placed.worker, Some(candidates[1].node));
    Ok(())
}
