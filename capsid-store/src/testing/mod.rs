pub mod children;
pub mod egress;
pub mod management;
pub mod oidc;
pub mod scripts;
pub mod sleepers;
pub mod workers;
pub mod workspace;

use std::{collections::BTreeSet, num::NonZeroU64, path::Path};

use capsid_authority::Authority;
use capsid_core::{testing::Result, units::GIB};
use capsid_host::secret::{Keyring, SealingKey};
pub use capsid_model::testing::{image_id, valid_name};
use capsid_model::{
    ClusterId, InstanceSpec, NodeId, ProjectId, RequestId, Resources, Runtime, RuntimeMode,
    Standby,
    cluster::{Labels, Role, WorkerSession},
    event,
    profile::{LimitsUpdate, ProfileUpdate},
    project::{CreateRequest, Limit, Project},
    time::{BootId, UnixMillis},
};
use capsid_placement::{
    Candidate,
    node::{Capability, Capacity, Report, Scheduling},
};
use capsid_protocol::ContentDigest;
use capsid_worker_journal::WorkerJournal;
use uuid::Uuid;

use crate::{ControllerStore, EventFilter, NewInstance, NewSeal, scope::Scope};

// The worker that has a fixture's instances and volumes, unless a test names
// another.
pub fn node() -> NodeId {
    NodeId::from_uuid(Uuid::from_u128(1))
}

pub fn new_instance<'a>(request: RequestId, spec: InstanceSpec) -> NewInstance<'a> {
    NewInstance::new(request, spec, UnixMillis::now()).on(node())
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
    store.put_profile(None, name, &profile)?;
    let request = CreateRequest {
        request_id: RequestId::new(),
        path: name.into(),
        kind: None,
        profile: Some(name.into()),
        labels: Default::default(),
    };
    Ok(store.create_project(&request, UnixMillis::from_ms(1))?)
}

pub fn spec(name: impl Into<String>) -> InstanceSpec {
    InstanceSpec {
        image_mib: 0,
        lifetime_ms: None,
        sleep_after_ms: None,
        standby: Standby::None,
        standby_every_ms: None,
        runtime: Runtime::Firecracker,
        workspaces: Vec::new(),
        private_network: None,
        secrets: Default::default(),
        ledgers: Default::default(),
        buckets: Default::default(),
        kms: Default::default(),
        ca: Default::default(),
        children: None,
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        bundles: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        exposed_ports: Vec::new(),
        events: Default::default(),
        functions: Default::default(),
        durables: Default::default(),
        name: valid_name(name),
        image: image_id('0'),
        argv: vec!["/app/hello".to_owned()],
        environment: Default::default(),
        process: Default::default(),
        resources: Resources::default(),
        identity: Default::default(),
        placement: Default::default(),
        priority: Default::default(),
        preemptible: false,
        datasets: Vec::new(),
        tags: Default::default(),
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
            shm_mib: None,
        },
        ..spec(name)
    }
}

// A controller store in its own temporary directory, for tests that never reopen it.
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

// Opens the worker journal at `path` as a worker enrolled in a new cluster
// that has accepted the first controller epoch, and returns its session.
pub fn enrolled_journal(path: &Path) -> capsid_database::Result<(WorkerJournal, WorkerSession)> {
    let mut journal = WorkerJournal::open(path)?;
    let cluster = ClusterId::new();
    journal.join_cluster(cluster, &ContentDigest::of(b"cluster CA"), Role::Worker)?;
    let agent = journal.begin_agent()?.tag;
    journal.accept_controller_epoch(NonZeroU64::MIN)?;
    let session = WorkerSession {
        cluster,
        node: journal.node_id()?,
        agent,
        controller_epoch: NonZeroU64::MIN,
    };
    Ok((journal, session))
}

// A node report with the given capabilities and ample capacity.
pub fn reporting(capabilities: &[Capability]) -> Report {
    Report {
        restore: None,
        peer_network: None,
        edge: None,
        edge_tls: None,
        edge_addresses: None,
        capabilities: capabilities.iter().copied().collect(),
        ingress: None,
        scheduling: None,
        execution_error: None,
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
        memory_available_mib: 16_384,
        storage_total_bytes: 64 * GIB,
        storage_available_bytes: 64 * GIB,
        checkpoint_total_bytes: 1 << 40,
        checkpoint_free_bytes: 1 << 40,
        gpus: Vec::new(),
    };
    report.scheduling = Some(Scheduling {
        labels: Labels::default(),
        taints: Labels::default(),
        public_egress: true,
        overhead_mib: 128,
        public_egress_mib: 256,
        gpu_headroom_percent: 0,
    });
    Candidate { node, report }
}
