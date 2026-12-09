use std::{
    collections::{BTreeMap, BTreeSet},
    net::Ipv4Addr,
    num::NonZeroU16,
};

use capsid_core::{Category, testing::Result};
use capsid_database::StoreError;
use capsid_model::{
    EgressPolicy, InstanceSpec, Isolation, NodeId, PublishedPort, RequestId, Runtime,
    cluster::Labels,
    placement::Tolerations,
    profile::{Ceiling, LimitsUpdate, PolicyUpdate, ProfileUpdate},
    project::{CreateRequest, EgressMode, PortRange},
    time::UnixMillis,
};
use capsid_placement::{
    Candidate,
    node::{Capability, Capacity, Report, Scheduling},
};

use crate::{ControllerStore, NewInstance, scope::Scope, testing};

fn project(store: &mut ControllerStore) -> Result {
    store.put_profile(None, "plan", &ProfileUpdate::default())?;
    let team = store.create_project(
        &CreateRequest {
            request_id: RequestId::new(),
            path: "team-a".into(),
            kind: None,
            profile: Some("plan".into()),
            labels: Default::default(),
        },
        UnixMillis::from_ms(1),
    )?;
    store.set_scope(Scope::Project(team.id));
    Ok(())
}

fn update(store: &mut ControllerStore, policy: PolicyUpdate) -> Result {
    store.put_profile(
        None,
        "plan",
        &ProfileUpdate {
            policy,
            ..ProfileUpdate::default()
        },
    )?;
    Ok(())
}

fn create(store: &mut ControllerStore, spec: InstanceSpec) -> capsid_database::Result<()> {
    store.create_instance(NewInstance::new(RequestId::new(), spec))?;
    Ok(())
}

fn denied(result: capsid_database::Result<()>) -> Result<String> {
    match result {
        Err(error) if error.category() == Category::PermissionDenied => Ok(error.to_string()),
        Err(error) if error.category() == Category::PermissionDenied => Ok(error.to_string()),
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
                taints: Default::default(),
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
        PolicyUpdate {
            gpus: Some(true),
            ..PolicyUpdate::default()
        },
    )?;
    create(&mut store, gpu)?;

    assert_eq!(
        denied(create(
            &mut store,
            published("web", Ipv4Addr::LOCALHOST, 8080)?
        ))?,
        "project team-a's profile plan does not allow published host ports; the provider can \
         change this with `capsid profile set plan --host-ports 20000-20999` or give the project \
         another profile"
    );
    update(
        &mut store,
        PolicyUpdate {
            host_ports: Some(Some(PortRange {
                first: 20000,
                last: 20999,
            })),
            ..PolicyUpdate::default()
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
        PolicyUpdate {
            egress: Some(EgressMode::None),
            ..PolicyUpdate::default()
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
        PolicyUpdate {
            placement: Some(Labels::try_from(BTreeMap::from([(
                "tenant".to_owned(),
                "a".to_owned(),
            )]))?),
            ..PolicyUpdate::default()
        },
    )?;
    assert!(denied(create(&mut store, testing::small_spec("local")))?.contains("placement labels"));

    let candidates = [worker(&[])?, worker(&[("tenant", "a")])?];
    let refused = store.create_instance(
        NewInstance::new(RequestId::new(), testing::small_spec("pinned"))
            .targeted(candidates[0].node, &candidates),
    );
    assert!(matches!(refused, Err(ref error) if error.category() == Category::PermissionDenied));
    let placed = store
        .create_instance(
            NewInstance::new(RequestId::new(), testing::small_spec("placed"))
                .scheduled(&candidates),
        )?
        .instance;
    assert_eq!(placed.worker, Some(candidates[1].node));
    Ok(())
}

#[test]
fn test_instance_ceilings_refuse_larger_instances_and_name_the_layer() -> Result {
    let mut store = testing::store()?;
    project(&mut store)?;
    let mut big = testing::small_spec("big");
    big.resources.vcpus = 4;
    create(&mut store, big.clone())?;

    store.put_profile(
        None,
        "plan",
        &ProfileUpdate {
            limits: LimitsUpdate {
                ceilings: vec![(Ceiling::InstanceVcpus, Some(2))],
                ..LimitsUpdate::default()
            },
            ..ProfileUpdate::default()
        },
    )?;
    let mut bigger = testing::small_spec("bigger");
    bigger.resources = big.resources;
    let refused = denied(create(&mut store, bigger))?;
    assert!(
        refused.contains("profile plan limits instance_vcpus to 2, and this asks for 4"),
        "{refused}"
    );

    store.restrict_project(&LimitsUpdate {
        ceilings: vec![(Ceiling::InstanceMemoryMib, Some(256))],
        ..LimitsUpdate::default()
    })?;
    let mut wide = testing::small_spec("wide");
    wide.resources.memory_mib = 512;
    let refused = denied(create(&mut store, wide))?;
    assert!(
        refused.contains("project team-a restricts instance_memory_mib to 256"),
        "{refused}"
    );
    Ok(())
}

#[test]
fn test_tolerations_come_from_the_policy_and_bound_what_a_spec_names() -> Result {
    let mut store = testing::store()?;
    project(&mut store)?;
    let mut pool = worker(&[("pool", "x")])?;
    if let Some(scheduling) = &mut pool.report.scheduling {
        scheduling.taints = "pool=x".parse()?;
    }
    let candidates = [pool];
    let schedule = |store: &mut ControllerStore, spec: InstanceSpec| {
        store
            .create_instance(NewInstance::new(RequestId::new(), spec).scheduled(&candidates))
            .map(|creation| creation.instance.worker)
    };
    assert!(matches!(
        schedule(&mut store, testing::small_spec("untolerated")),
        Err(StoreError::Unplaced(_))
    ));
    let mut tolerant = testing::small_spec("tolerant");
    tolerant.placement.tolerate = "pool=x".parse()?;
    assert!(
        denied(schedule(&mut store, tolerant.clone()).map(|_| ()))?
            .contains("--tolerations pool=x")
    );

    // A listed taint is tolerated by every instance of the project.
    update(
        &mut store,
        PolicyUpdate {
            tolerations: Some(Tolerations::Only("pool=x".parse()?)),
            ..PolicyUpdate::default()
        },
    )?;
    assert_eq!(
        schedule(&mut store, testing::small_spec("granted"))?,
        Some(candidates[0].node)
    );
    assert_eq!(schedule(&mut store, tolerant)?, Some(candidates[0].node));
    let mut other = testing::small_spec("other");
    other.placement.tolerate = "gpu=yes".parse()?;
    assert!(denied(schedule(&mut store, other).map(|_| ()))?.contains("--tolerations gpu=yes"));
    Ok(())
}

#[test]
fn test_the_priority_ceiling_refuses_higher_priorities() -> Result {
    let mut store = testing::store()?;
    project(&mut store)?;
    store.put_profile(
        None,
        "plan",
        &ProfileUpdate {
            limits: LimitsUpdate {
                ceilings: vec![(Ceiling::InstancePriority, Some(40))],
                ..LimitsUpdate::default()
            },
            ..ProfileUpdate::default()
        },
    )?;
    let mut low = testing::small_spec("low");
    low.priority = 40.try_into()?;
    create(&mut store, low)?;
    assert!(
        denied(create(&mut store, testing::small_spec("default")))?.contains("instance_priority")
    );
    Ok(())
}
