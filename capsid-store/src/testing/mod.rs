pub mod children;
pub mod egress;
pub mod management;
pub mod workspace;

use std::{collections::BTreeSet, num::NonZeroU64, path::Path};

use capsid_authority::Authority;
use capsid_host::secret::{Keyring, SealingKey};
use capsid_model::{
    ClusterId, InstanceSpec, Name, NodeId, RequestId, Resources, Runtime,
    cluster::{Role, WorkerSession},
    profile::{LimitsUpdate, ProfileUpdate},
    project::{CreateRequest, Limit, Project},
    time::{BootTime, UnixMillis},
};
use capsid_placement::node::{Capability, Capacity, Report};
use capsid_protocol::ContentDigest;
use capsid_worker_journal::WorkerJournal;

use crate::{ControllerStore, NewSeal};

pub type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

pub fn valid_name(value: impl Into<String>) -> Name {
    let value = value.into();
    Name::create(value.clone()).unwrap_or_else(|error| panic!("invalid test name {value}: {error}"))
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

// A well-formed prepared image identity made of one repeated hex digit.

pub fn image_id(digit: char) -> ContentDigest {
    ContentDigest::from_hex(&digit.to_string().repeat(64))
        .unwrap_or_else(|error| panic!("invalid test image digit {digit}: {error}"))
}

pub fn spec(name: impl Into<String>) -> InstanceSpec {
    InstanceSpec {
        lifetime_ms: None,
        isolation: Default::default(),
        runtime: Runtime::Firecracker,
        workspaces: Vec::new(),
        private_network: None,
        secrets: Default::default(),
        ledgers: Default::default(),
        children: None,
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        bundles: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        exposed_ports: Vec::new(),
        script_host: false,
        events: Default::default(),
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
            gpus: 0,
        },
        ..spec(name)
    }
}

// The host's boot time now, for store methods that stamp the current boot.
pub fn boot() -> BootTime {
    capsid_host::boot_time().unwrap_or_else(|error| panic!("cannot read the boot time: {error}"))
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
        capabilities: capabilities.iter().copied().collect(),
        ingress: None,
        scheduling: None,
        execution_error: None,
        id: NodeId::new(),
        boot_id: "test".into(),
        architecture: "x86_64".into(),
        operating_system: "linux".into(),
        runtimes: BTreeSet::from([Runtime::Firecracker]),
        diagnostic_unjailed: true,
        minimum_isolation: Default::default(),
        capacity: Capacity {
            logical_cpus: 1,
            memory_total_mib: 1024,
            memory_available_mib: 1024,
            storage_total_bytes: 1 << 30,
            storage_available_bytes: 1 << 30,
            gpus: Default::default(),
        },
    }
}
