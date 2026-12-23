use std::{
    collections::{BTreeMap, BTreeSet},
    net::Ipv4Addr,
    num::NonZeroU16,
};

use capsid_core::{Category, testing::Result};
use capsid_database::StoreError;
use capsid_model::{
    EgressPolicy, InstanceSpec, NodeId, PublishedPort, RequestId, Runtime, RuntimeMode,
    cluster::Labels,
    gpu::Kind,
    placement::Tolerations,
    profile::{Ceiling, LimitsUpdate, PolicyUpdate, ProfileUpdate},
    project::{CreateRequest, EgressMode, PortRange},
    standby::Standby,
    testing::gpu,
    time::{BootId, UnixMillis},
};
use capsid_placement::{
    Candidate,
    node::{Capability, Capacity, Report, Scheduling},
};

use crate::{ControllerStore, scope::Scope, testing, testing::new_instance};

fn project(store: &mut ControllerStore) -> Result {
    store.put_profile(
        None,
        &testing::valid_name("plan"),
        &ProfileUpdate::default(),
    )?;
    let team = store.create_project(
        &CreateRequest {
            request_id: RequestId::new(),
            path: "team-a".into(),
            kind: None,
            profile: Some(testing::valid_name("plan")),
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
        &testing::valid_name("plan"),
        &ProfileUpdate {
            policy,
            ..ProfileUpdate::default()
        },
    )?;
    Ok(())
}

fn create(store: &mut ControllerStore, spec: InstanceSpec) -> capsid_database::Result<()> {
    store.create_instance(new_instance(RequestId::new(), spec))?;
    Ok(())
}

fn denied(result: capsid_database::Result<()>) -> Result<String> {
    match result {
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
            edge: None,
            edge_tls: None,
            edge_addresses: None,
            ingress: None,
            capabilities: [Capability::Volumes, Capability::Execution].into(),
            id: node,
            execution_error: None,
            boot_id: BootId::new(),
            architecture: "x86_64".into(),
            operating_system: "linux".into(),
            runtimes: BTreeSet::from([Runtime::Firecracker]),
            guest_assets: None,
            mode: RuntimeMode::Confined,
            settled_at: Default::default(),
            scheduling: Some(Scheduling {
                labels: Labels::try_from(labels)?,
                taints: Default::default(),
                public_egress: false,
                overhead_mib: 128,
                public_egress_mib: 256,
                gpu_headroom_percent: 0,
            }),
            capacity: Capacity {
                logical_cpus: 8,
                vcpus: 8,
                memory_total_mib: 4096,
                memory_available_mib: 4096,
                storage_total_bytes: 8 << 30,
                storage_available_bytes: 8 << 30,
                checkpoint_total_bytes: 1 << 40,
                checkpoint_free_bytes: 1 << 40,
                gpus: Vec::new(),
            },
        },
    })
}

#[test]
fn test_each_policy_field_refuses_what_it_does_not_allow() -> Result {
    let mut store = testing::store()?;
    project(&mut store)?;

    let docker = InstanceSpec {
        runtime: Runtime::Docker,
        ..testing::small_spec("docker")
    };
    assert!(denied(create(&mut store, docker))?.contains("--runtimes "));

    let mut gpu = testing::small_spec("gpu");
    gpu.runtime = Runtime::Gvisor;
    gpu.resources.gpu = Some("any".parse()?);
    assert!(denied(create(&mut store, gpu.clone()))?.contains("--gpu-kinds all"));
    update(
        &mut store,
        PolicyUpdate {
            gpu_kinds: Some("l4-24gb".parse()?),
            gpu_runtimes: Some(BTreeSet::new()),
            ..PolicyUpdate::default()
        },
    )?;
    let mut other = gpu.clone();
    other.resources.gpu = Some("l4-24gb,h100-80gb".parse()?);
    assert!(denied(create(&mut store, other))?.contains("not h100-80gb"));
    assert!(denied(create(&mut store, gpu.clone()))?.contains("--gpu-runtimes gvisor"));
    update(
        &mut store,
        PolicyUpdate {
            gpu_runtimes: Some(BTreeSet::from([Runtime::Gvisor])),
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
         change this with `capsid profile put plan --host-ports 20000-20999` or give the project \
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

    update(
        &mut store,
        PolicyUpdate {
            standby: Some(Standby::Asleep),
            ..PolicyUpdate::default()
        },
    )?;
    let mut saved = InstanceSpec {
        standby: Standby::Always,
        ..testing::small_spec("saved")
    };
    assert!(denied(create(&mut store, saved.clone()))?.contains("--standby always"));
    saved.standby = Standby::Asleep;
    create(&mut store, saved)?;
    Ok(())
}

#[test]
fn test_placement_labels_choose_the_workers_a_project_may_use() -> Result {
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
    let candidates = [worker(&[])?, worker(&[("tenant", "a")])?];
    let refused = store.create_instance(
        new_instance(RequestId::new(), testing::small_spec("pinned"))
            .targeted(candidates[0].node, &candidates),
    );
    assert!(matches!(refused, Err(ref error) if error.category() == Category::PermissionDenied));
    let placed = store
        .create_instance(
            new_instance(RequestId::new(), testing::small_spec("placed")).scheduled(&candidates),
        )?
        .instance;
    assert_eq!(placed.worker, candidates[1].node);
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
        &testing::valid_name("plan"),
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
            .create_instance(new_instance(RequestId::new(), spec).scheduled(&candidates))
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
        candidates[0].node
    );
    assert_eq!(schedule(&mut store, tolerant)?, candidates[0].node);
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
        &testing::valid_name("plan"),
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

#[test]
fn test_a_kind_that_a_project_has_enough_of_gives_way_to_its_next_choice() -> Result {
    let mut store = testing::store()?;
    project(&mut store)?;
    store.put_profile(
        None,
        &testing::valid_name("plan"),
        &ProfileUpdate {
            limits: LimitsUpdate {
                gpu_kinds: vec![(Kind::create("h100-80gb")?, Some(1))],
                ..LimitsUpdate::default()
            },
            policy: PolicyUpdate {
                gpu_kinds: Some("h100-80gb,l4-24gb".parse()?),
                ..PolicyUpdate::default()
            },
            ..ProfileUpdate::default()
        },
    )?;
    let mut worker = worker(&[])?;
    worker.report.runtimes = BTreeSet::from([Runtime::Gvisor]);
    worker.report.capacity.gpus = vec![
        gpu("a", "a100-80gb"),
        gpu("h1", "h100-80gb"),
        gpu("h2", "h100-80gb"),
        gpu("l", "l4-24gb"),
    ];
    let workers = [worker];
    let mut place = |name: &str, request: &str| -> Result<_> {
        let mut spec = testing::small_spec(name);
        spec.runtime = Runtime::Gvisor;
        spec.resources.gpu = Some(request.parse()?);
        Ok(store
            .create_instance(new_instance(RequestId::new(), spec).scheduled(&workers))
            .map(|created| created.instance.gpu_kind.map(|kind| kind.to_string())))
    };
    assert_eq!(place("one", "h100-80gb")??.as_deref(), Some("h100-80gb"));
    let Err(refused) = place("two", "h100-80gb")? else {
        return Err("the limit of a kind admitted another".into());
    };
    assert_eq!(refused.category(), Category::QuotaExceeded);
    assert!(refused.to_string().contains("uses 1 of 1 h100-80gb GPUs"));
    assert_eq!(
        place("three", "h100-80gb,l4-24gb")??.as_deref(),
        Some("l4-24gb")
    );
    // The policy leaves out the kind that has room.
    assert!(place("four", "any")?.is_err());
    Ok(())
}
