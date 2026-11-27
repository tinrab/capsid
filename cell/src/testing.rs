use std::{
    io::{self, Read, Write},
    mem,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    num::NonZeroU64,
    path::Path,
    process,
    sync::atomic::{AtomicU16, Ordering},
};

use cell_host::StateLayout;
use cell_model::{
    ClusterId, InstanceSpec, Name, Resources, Runtime, RuntimeMode,
    cluster::{Role, WorkerSession},
    time::{BootTime, UnixMillis},
};
use cell_protocol::ContentDigest;
use cell_vmm::{Drivers, Firecracker};

use crate::{
    controller::Core,
    management::{self, Disposal},
    preparation::{self, BuilderConcurrency},
    pruning, pull,
    storage::ArtifactCache,
    store::{ControllerStore, StoreError, WorkerJournal},
    worker::{Worker, WorkerConfig},
};

pub(crate) type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

const FIRST_PORT: u16 = 20_000;

const LAST_PORT: u16 = 32_000;

static NEXT: AtomicU16 = AtomicU16::new(0);

pub(crate) fn free_address() -> io::Result<SocketAddr> {
    // A per-process start keeps concurrent test binaries apart.
    let start = FIRST_PORT + (process::id() % 4_000) as u16;
    let _ = NEXT.compare_exchange(0, start, Ordering::Relaxed, Ordering::Relaxed);
    for _ in FIRST_PORT..LAST_PORT {
        let port = NEXT.fetch_add(1, Ordering::Relaxed);
        if !(FIRST_PORT..LAST_PORT).contains(&port) {
            NEXT.store(FIRST_PORT, Ordering::Relaxed);
            continue;
        }
        if let Ok(listener) = TcpListener::bind((Ipv4Addr::LOCALHOST, port)) {
            return listener.local_addr();
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AddrInUse,
        "no free loopback test port",
    ))
}

// The host side of a fake guest's forwarding port: answers the Firecracker
// vsock CONNECT line and reads the forwarding request.
pub(crate) fn accept_forwarding(
    stream: &mut (impl Read + Write),
) -> io::Result<cell_protocol::forwarding::Request> {
    let mut line = Vec::new();
    while !line.ends_with(b"\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte)?;
        line.push(byte[0]);
    }
    if line != format!("CONNECT {}\n", cell_protocol::ports::FORWARDING).as_bytes() {
        return Err(io::Error::other("unexpected vsock request"));
    }

    stream.write_all(b"OK 1026\n")?;
    cell_protocol::read_frame(stream)
}

pub(crate) fn valid_name(value: impl Into<String>) -> Name {
    let value = value.into();
    Name::create(value.clone()).unwrap_or_else(|error| panic!("invalid test name {value}: {error}"))
}

// A well-formed prepared image identity made of one repeated hex digit.
pub(crate) fn image_id(digit: char) -> ContentDigest {
    ContentDigest::from_hex(&digit.to_string().repeat(64))
        .unwrap_or_else(|error| panic!("invalid test image digit {digit}: {error}"))
}

pub(crate) fn spec(name: impl Into<String>) -> InstanceSpec {
    InstanceSpec {
        isolation: Default::default(),
        runtime: Runtime::Firecracker,
        workspaces: Vec::new(),
        private_network: None,
        secret_environment: Default::default(),
        ledgers: Default::default(),
        children: None,
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        name: valid_name(name),
        image: image_id('0'),
        argv: vec!["/app/hello".to_owned()],
        environment: Default::default(),
        process: Default::default(),
        resources: Resources::default(),
    }
}

pub(crate) fn small_spec(name: impl Into<String>) -> InstanceSpec {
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

// Drivers that are never executed.
pub(crate) fn drivers() -> Drivers {
    Drivers {
        executable: "/unused/cell".into(),
        firecracker: Some(Firecracker {
            firecracker: "/unused/firecracker".into(),
            jailer: "/unused/jailer".into(),
        }),
        docker: None,
    }
}

pub(crate) fn worker(state: &Path) -> crate::error::Result<Worker> {
    Worker::open(WorkerConfig::new(
        state.to_owned(),
        RuntimeMode::DiagnosticUnjailed,
        drivers(),
    ))
}

// A controller core over a fresh state directory, as the control actor owns it.
pub(crate) fn core(state: &Path) -> crate::error::Result<Core> {
    let worker = worker(state)?;
    let images = preparation::Controller::open(
        state.to_owned(),
        None,
        RuntimeMode::DiagnosticUnjailed,
        drivers(),
        BuilderConcurrency::default(),
    )?;
    let management = management::Controller::open(
        state,
        RuntimeMode::DiagnosticUnjailed,
        drivers(),
        None,
        Disposal::Release,
    )?;
    let store = ControllerStore::open(&state.controller_db())?;
    ArtifactCache::configure(state, None)?;
    Ok(Core {
        root: state.to_owned(),
        store,
        worker,
        images,
        pruner: pruning::Controller::open(state)?,
        pulls: pull::Controller::open(state, Default::default())?,
        management,
        pool_claims: Default::default(),
        secret_key: None,
    })
}

// Drops the core's controller store before opening it again: a store opened
// while another handle is alive shares that live group instead of replaying.
pub(crate) fn reopen_store(core: &mut Core) -> crate::error::Result<()> {
    drop(mem::replace(
        &mut core.store,
        ControllerStore::open(Path::new(":memory:"))?,
    ));
    core.store = ControllerStore::open(&core.root.controller_db())?;
    Ok(())
}

// Fixes the boot and wall times the store stamps on job runs and workload events.
pub(crate) fn fix_clock(store: &ControllerStore, boot: BootTime, wall: UnixMillis) {
    store.connection.clock().fix(boot, wall);
}

// A controller store in its own temporary directory, for tests that never reopen it.
pub(crate) fn store() -> Result<ControllerStore, StoreError> {
    ControllerStore::open(Path::new(":memory:"))
}

// Opens the worker journal at `path` as a worker enrolled in a new cluster
// that has accepted the first controller epoch, and returns its session.
pub(crate) fn enrolled_journal(path: &Path) -> Result<(WorkerJournal, WorkerSession), StoreError> {
    let mut journal = WorkerJournal::open(path)?;
    let cluster = ClusterId::new();
    journal.join_cluster(cluster, &"b".repeat(64), Role::Worker)?;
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
