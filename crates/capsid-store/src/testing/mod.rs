pub mod children;
pub mod management;
pub mod oidc;
pub mod scripts;
pub mod sleepers;
pub mod workers;
pub mod workspace;

use std::collections::BTreeSet;

use capsid_authority::Authority;
use capsid_core::{
    len_u64,
    testing::Result,
    units::{GIB, MIB},
};
use capsid_host::secret::{Keyring, SealingKey};
pub use capsid_model::testing::{image, image_id, publication_target, valid_name};
use capsid_model::{
    Instance, InstanceSpec, NodeId, ProjectId, RequestId, Resources, Runtime, RuntimeMode,
    cluster::{Labels, Marks},
    event,
    profile::{LimitsUpdate, ProfileUpdate},
    project::{CreateRequest, Limit, Project},
    run::RunSource,
    testing::instance_spec,
    time::{BootId, UnixMillis},
    volume::backup::Content,
};
use capsid_placement::{
    Candidate,
    node::{Capability, Capacity, Report, Scheduling},
};
use capsid_protocol::ContentDigest;
pub use capsid_worker_journal::testing::{accept_execution, enrolled_journal};
use uuid::Uuid;

use crate::{ControllerStore, EventFilter, NewInstance, NewSeal, WorkerContact, scope::Scope};

// The worker that has a fixture's instances and volumes, unless a test names
// another.
pub fn node() -> NodeId {
    NodeId::from_uuid(Uuid::from_u128(1))
}

// What a worker reports of a backup it sent.
pub fn backup_content() -> Content {
    Content {
        manifest: ContentDigest::of(b"backup"),
        bytes: 32 * MIB,
        written_bytes: MIB,
    }
}

pub fn new_instance<'a>(request: RequestId, spec: InstanceSpec) -> NewInstance<'a> {
    NewInstance::new(request, spec, UnixMillis::now()).on(node())
}

// A run whose image is still pulled.
pub fn pulled() -> RunSource {
    RunSource::Awaited {
        request: RequestId::new(),
    }
}

// Creates an instance, which its worker reports as running and ready.
pub fn running_instance(
    store: &mut ControllerStore,
    instance: NewInstance<'_>,
) -> Result<Instance> {
    let created = store.create_instance(instance)?.instance;
    sleepers::observe_running(store, &created)
}

// The projects above `path` exist already.
pub fn project(store: &mut ControllerStore, path: &str) -> Result<ProjectId> {
    let request = CreateRequest {
        request_id: RequestId::new(),
        path: path.into(),
        kind: None,
        profile: None,
        labels: Default::default(),
    };
    Ok(store.create_project(&request, UnixMillis::from_ms(1))?.id)
}

// The state in each event of a kind, oldest first.
pub fn event_states(store: &ControllerStore, kind: event::Kind) -> Result<Vec<String>> {
    let page = store.list_events(&EventFilter {
        scope: Scope::All,
        after: None,
        kinds: vec![kind],
        name: None,
        limit: event::MAX_LIMIT,
    })?;
    Ok(page.events.into_iter().map(|event| event.state).collect())
}

// A project under a profile of its own name that sets `limits`.
pub fn limited_project(
    store: &mut ControllerStore,
    name: &str,
    limits: Vec<(Limit, Option<u64>)>,
) -> Result<Project> {
    let profile = ProfileUpdate {
        limits: LimitsUpdate {
            limits,
            ..LimitsUpdate::default()
        },
        ..ProfileUpdate::default()
    };
    store.put_profile(None, &valid_name(name), &profile)?;
    let request = CreateRequest {
        request_id: RequestId::new(),
        path: name.into(),
        kind: None,
        profile: Some(valid_name(name)),
        labels: Default::default(),
    };
    Ok(store.create_project(&request, UnixMillis::from_ms(1))?)
}

pub fn spec(name: impl Into<String>) -> InstanceSpec {
    InstanceSpec {
        name: valid_name(name),
        ..instance_spec()
    }
}

pub fn small_spec(name: impl Into<String>) -> InstanceSpec {
    InstanceSpec {
        image: image_id('a'),
        argv: vec!["/bin/true".to_owned()],
        resources: Resources {
            vcpus: 1,
            memory_mib: 128,
            writable_mib: 32,
            gpu: None,
            memory_reserve_mib: None,
            shm_mib: None,
        },
        ..spec(name)
    }
}

// A controller store in its own temporary directory, for tests that never reopen
// it.
pub fn store() -> capsid_database::Result<ControllerStore> {
    ControllerStore::open(&Authority::ephemeral()?)
}

// Creates the store's keyring, sealed by one Shamir share, and returns it
// unsealed.
pub fn keyring(store: &mut ControllerStore) -> capsid_database::Result<Keyring> {
    let root = SealingKey::random()?;
    store.create_keyring(
        &root,
        &NewSeal::Shamir {
            shares: 1,
            threshold: 1,
        },
        UnixMillis::from_ms(1),
    )?;
    Ok(Keyring::unsealed(root))
}

// A store with an unsealed keyring, scoped to a new project `acme`.
pub fn keyed_project() -> Result<(ControllerStore, Keyring, ProjectId)> {
    let mut store = store()?;
    let keyring = keyring(&mut store)?;
    let project = project(&mut store, "acme")?;
    store.set_scope(Scope::Project(project));
    Ok((store, keyring, project))
}

// A worker the leader hears from.
pub fn contact(node: NodeId) -> WorkerContact {
    WorkerContact {
        node,
        online: true,
        silent_ms: 0,
        labels: Labels::default(),
        ingress: true,
    }
}

pub fn online(nodes: &[NodeId]) -> Vec<WorkerContact> {
    nodes.iter().map(|node| contact(*node)).collect()
}

pub fn silent(node: NodeId, silent_ms: u64) -> WorkerContact {
    WorkerContact {
        online: false,
        silent_ms,
        ..contact(node)
    }
}

// A node report with the given capabilities and ample capacity.
pub fn reporting(capabilities: &[Capability]) -> Report {
    Report {
        restore: Vec::new(),
        peer_network: None,
        edge: None,
        edge_tls: None,
        edge_addresses: None,
        capabilities: capabilities.iter().copied().collect(),
        ingress: None,
        scheduling: None,
        execution_error: None,
        leaving_ms: None,
        id: NodeId::new(),
        boot_id: BootId::new(),
        architecture: "x86_64".into(),
        operating_system: "linux".into(),
        runtimes: BTreeSet::from([Runtime::Firecracker]),
        guest_assets: None,
        mode: RuntimeMode::Confined,
        settled_at: Default::default(),
        capacity: Capacity {
            logical_cpus: 1,
            vcpus: 1,
            memory_total_mib: 1024,
            memory_sizes_mib: 1024,
            memory_reserved_mib: 0,
            memory_granted_mib: 0,
            memory_available_mib: 1024,
            storage_total_bytes: 1 << 30,
            storage_available_bytes: 1 << 30,
            checkpoint_total_bytes: 1 << 40,
            checkpoint_free_bytes: 1 << 40,
            gpus: Vec::new(),
        },
    }
}

// A worker with room for what the fixtures create.
pub fn candidate(node: NodeId) -> Candidate {
    let mut report = reporting(&[Capability::Execution, Capability::Volumes]);
    report.id = node;
    report.capacity = Capacity {
        logical_cpus: 8,
        vcpus: 8,
        memory_total_mib: 16_384,
        memory_sizes_mib: 16_384,
        memory_reserved_mib: 0,
        memory_granted_mib: 0,
        memory_available_mib: 16_384,
        storage_total_bytes: 64 * GIB,
        storage_available_bytes: 64 * GIB,
        checkpoint_total_bytes: 1 << 40,
        checkpoint_free_bytes: 1 << 40,
        gpus: Vec::new(),
    };
    report.scheduling = Some(Scheduling {
        public_egress: true,
        overhead_mib: 128,
        public_egress_mib: 256,
        gpu_headroom_percent: 0,
    });
    Candidate {
        node,
        marks: Marks::default(),
        report,
    }
}

// A worker that few instances fill, without public egress.
pub fn small_candidate(node: NodeId, cpus: usize) -> Candidate {
    let mut worker = candidate(node);
    worker.report.capacity = Capacity {
        logical_cpus: cpus,
        vcpus: len_u64(cpus),
        memory_total_mib: 4096,
        memory_sizes_mib: 4096,
        memory_reserved_mib: 0,
        memory_granted_mib: 0,
        memory_available_mib: 4096,
        storage_total_bytes: 8 * GIB,
        storage_available_bytes: 8 * GIB,
        ..worker.report.capacity
    };
    if let Some(scheduling) = &mut worker.report.scheduling {
        scheduling.public_egress = false;
    }
    worker
}
